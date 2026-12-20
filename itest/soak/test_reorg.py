#!/usr/bin/env python3
"""The soak's reorg fault against a real regtest bitcoind (#82). test-reorg.sh starts the chain and runs
this; REORG_WORK is its work directory and REORG_BCLI its bitcoin-cli.

Core Lightning sets a funding transaction's locktime to the tip (anti-fee-sniping). The soak's reorg
lowered the tip with invalidateblock, bitcoind cleaned its mempool at that height, and such a
transaction, no longer final there, was dropped for good: in soak run 3, four of Core Lightning's
channels waited for their funding transactions forever. A real reorganisation keeps them, and so must
the soak's: one in a replaced block and one in the mempool are both mined again.
"""

import importlib.util
import json
import os
from pathlib import Path

HERE = Path(__file__).resolve().parent


def load_driver(work, bcli):
    """soak.py as a module, its chain the test's bitcoind and every node command a stand-in."""
    (work / "soak").mkdir(parents=True, exist_ok=True)
    os.environ.update({
        "W": str(work), "NET": "regtest", "BCLI": bcli, "MADDR": "set-below", "SOAK_MINUTES": "1",
        "SOAK_BLOCK_SECS": "30", "SOAK_AUDIT_SECS": "600", "SOAK_FAULT_SECS": "1800", "SOAK_SEED": "1",
        "SOAK_NODES": "alice=unused", "SOAK_ADDRS": "alice=unused", "LNC_SELLER": "false",
        "LNC_BUYER": "false", "LNC_CAROL": "false", "INSTANCE_DB": str(work / "missing.db"),
        "SOAK_CLN_DIR": str(work / "chris"),
    })
    spec = importlib.util.spec_from_file_location("soak_under_test", HERE / "soak.py")
    driver = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(driver)
    return driver


def main():
    driver = load_driver(Path(os.environ["REORG_WORK"]) / "w", os.environ["REORG_BCLI"])
    b = driver.bcli
    driver.MADDR = b("getnewaddress")
    driver.mine(109)
    # The first block the reorg takes out pays elsewhere, so that a replacement mined to MADDR in the
    # same second cannot be the same block (`mine_apart`, checked at the end on its own).
    b("generatetodescriptor", "1", "raw(6a0101)")

    def locked_at_tip():
        """A wallet payment whose locktime is the tip, as Core Lightning funds a channel."""
        tip = int(b("getblockcount"))
        raw = b("createrawtransaction", "[]", json.dumps({b("getnewaddress"): 1}), str(tip))
        funded = json.loads(b("fundrawtransaction", raw))["hex"]
        signed = json.loads(b("signrawtransactionwithwallet", funded))["hex"]
        tx = json.loads(b("decoderawtransaction", signed))
        assert tx["locktime"] == tip, tx["locktime"]
        assert any(i["sequence"] < 0xFFFFFFFF for i in tx["vin"]), "the locktime would not count"
        return b("sendrawtransaction", signed)

    def final_anywhere():
        """A wallet payment with locktime 0: final at any height, so bitcoind takes it back into its
        mempool when the reorg lowers the tip, where a block mined from the mempool would find it."""
        raw = b("createrawtransaction", "[]", json.dumps({b("getnewaddress"): 1}))
        signed = json.loads(b("signrawtransactionwithwallet", json.loads(b("fundrawtransaction", raw))["hex"]))["hex"]
        assert json.loads(b("decoderawtransaction", signed))["locktime"] == 0
        return b("sendrawtransaction", signed)

    in_block = locked_at_tip()
    plain = final_anywhere()
    driver.mine(1)
    in_mempool = locked_at_tip()
    height = int(b("getblockcount"))
    replaced = b("getblockhash", str(height - 1))
    assert json.loads(b("gettransaction", in_block))["blockhash"] == b("getblockhash", str(height))

    driver.reorg(2)

    assert b("getblockhash", str(height - 1)) != replaced, "no block was replaced"
    assert int(b("getblockcount")) == height + 1, "a reorg of 2 mines 3 blocks"
    lost = []
    for where, txid in (("in a replaced block", in_block), ("in the mempool", in_mempool)):
        confirmations = json.loads(b("gettransaction", txid))["confirmations"]
        print(f"a payment locked at the tip, {where}: {confirmations} confirmation(s) after the reorg")
        if confirmations < 1:
            lost.append(where)
    assert not lost, "lost by the reorg: " + ", ".join(lost)
    print("ok: the soak's reorg keeps what a real one keeps")

    # The replacement blocks are empty, and what the replaced ones held comes back a block above
    # the old tip: put back at its old height in another position, a funding transaction can take
    # the short channel id another channel still holds, and Core Lightning aborts for good (#100).
    for h in (height - 1, height):
        mined = json.loads(b("getblock", b("getblockhash", str(h)), "1"))["tx"][1:]
        assert not mined, f"replacement block {h} holds {len(mined)} transaction(s)"
    assert json.loads(b("gettransaction", plain))["blockheight"] == height + 1, "not above the old tip"
    print("ok: the soak's replacement blocks are empty, and the replaced transactions come back above them")

    # A reorg straight after the miner's block: its replacement, mined in the same second with the
    # same transactions, must still be a different block.
    driver.mine(1)
    tip = b("getbestblockhash")
    driver.reorg(1)
    assert b("getblockhash", str(height + 2)) != tip, "the block was not replaced"
    print("ok: a reorg straight after a block replaces it")

    # A chain listed child first, as the mempool may list it: every link must get back in.
    def spend(prev):
        """An unsent payment to the wallet, from `prev`'s (txid, vout, spk, amount), or funded if None."""
        to = b("getnewaddress")
        if prev is None:
            raw = b("createrawtransaction", "[]", json.dumps({to: 1}))
            signed = json.loads(b("signrawtransactionwithwallet", json.loads(b("fundrawtransaction", raw))["hex"]))
        else:
            txid, vout, spk, amount = prev
            raw = b("createrawtransaction", json.dumps([{"txid": txid, "vout": vout}]),
                    json.dumps({to: round(amount - 0.0001, 8)}))
            signed = json.loads(b("signrawtransactionwithwallet", raw, json.dumps(
                [{"txid": txid, "vout": vout, "scriptPubKey": spk, "amount": amount}])))
        assert signed["complete"], signed
        tx = json.loads(b("decoderawtransaction", signed["hex"]))
        out = next(o for o in tx["vout"] if o["scriptPubKey"].get("address") == to)
        return signed["hex"], (tx["txid"], out["n"], out["scriptPubKey"]["hex"], float(out["value"]))

    chain, prev = [], None
    for _ in range(4):
        raw, prev = spend(prev)
        chain.append(raw)
    held = driver.send_again(list(reversed(chain)))
    assert held == len(chain), f"{held} of a {len(chain)}-link chain listed child first got back in"
    print(f"ok: a {len(chain)}-link chain listed child first gets back in whole")


if __name__ == "__main__":
    main()
