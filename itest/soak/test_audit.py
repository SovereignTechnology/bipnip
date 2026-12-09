#!/usr/bin/env python3
"""Checks of the soak driver's auditor without a chain or nodes, in a scratch work directory (#68).
Standard library only; run where tests run (Kata):

    kata-run --cwd ~/Projects/bipnip -- python3 itest/soak/test_audit.py

Each check loads soak.py afresh with stand-in commands: every node command fails, so the auditor
sees no HTLCs and no channels, only what a check puts in front of it.
"""

import importlib.util
import os
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent


def load_driver(work):
    """soak.py as a module, its environment pointed at `work`."""
    (work / "soak").mkdir(parents=True, exist_ok=True)
    (work / "carol").mkdir(exist_ok=True)
    (work / "carol" / "lnd.log").write_text("")
    stubs = work / "bin"
    stubs.mkdir(exist_ok=True)
    cln = stubs / "lightning-cli"
    cln.write_text("#!/bin/sh\nexit 1\n")
    cln.chmod(0o755)
    # A chain at height 100 that answers nothing else: the audit reads the height every time,
    # before it lists the HTLCs it checks against it.
    bcli = stubs / "bitcoin-cli"
    bcli.write_text('#!/bin/sh\n[ "$1" = getblockcount ] && { echo 100; exit 0; }\nexit 1\n')
    bcli.chmod(0o755)
    os.environ.update({
        "W": str(work), "NET": "regtest", "BCLI": str(bcli), "MADDR": "unused", "SOAK_MINUTES": "1",
        "SOAK_BLOCK_SECS": "30", "SOAK_AUDIT_SECS": "600", "SOAK_FAULT_SECS": "1800", "SOAK_SEED": "1",
        "SOAK_NODES": "alice=unused", "SOAK_ADDRS": "alice=unused", "LNC_SELLER": "false",
        "LNC_BUYER": "false", "LNC_CAROL": "false", "INSTANCE_DB": str(work / "missing.db"),
        "SOAK_CLN_DIR": str(work / "chris"), "PATH": f"{stubs}:{os.environ.get('PATH', '/usr/bin:/bin')}",
    })
    spec = importlib.util.spec_from_file_location("soak_under_test", HERE / "soak.py")
    driver = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(driver)
    return driver


def check_run_past_its_deadline():
    """A run past its deadline is a run-stuck finding, named with its kind, and the audit ends normally."""
    with tempfile.TemporaryDirectory() as tmp:
        driver = load_driver(Path(tmp))
        driver.runs.append({"agent": "alice", "run": "r1", "kind": "lease",
                            "started": time.time() - 100, "deadline": time.time() - 1})
        driver.audit({})
        stuck = [f for f in driver.findings if f["kind"] == "run-stuck"]
        assert len(stuck) == 1, driver.findings
        assert stuck[0]["money"] is True and stuck[0]["run_kind"] == "lease", stuck[0]


def check_a_lease_stuck_offering_is_not_money():
    """A lease past its deadline while still offering is stuck, but it holds nothing (#83)."""
    with tempfile.TemporaryDirectory() as tmp:
        driver = load_driver(Path(tmp))
        driver.runs.append({"agent": "alice", "run": "r1", "kind": "lease",
                            "started": time.time() - 100, "deadline": time.time() - 1})

        def listed(_agent, method, *_args, **_kwargs):
            runs = [{"run": "r1", "state": "offering", "finished": False}] if method == "lease.list" else []
            return {"result": {"runs": runs}}

        driver.call = listed
        driver.audit({})
        stuck = [f for f in driver.findings if f["kind"] == "run-stuck"]
        assert len(stuck) == 1, driver.findings
        assert stuck[0]["money"] is False and stuck[0]["state"] == "offering", stuck[0]


def stuck_after_audit(kind, run_id, state):
    """The run-stuck findings of one audit that sees one run of `kind`, past its deadline, in `state`."""
    with tempfile.TemporaryDirectory() as tmp:
        driver = load_driver(Path(tmp))
        driver.runs.append({"agent": "alice", "run": run_id, "kind": kind,
                            "started": time.time() - 100, "deadline": time.time() - 1})

        def listed(_agent, method, *_args, **_kwargs):
            runs = [{"run": run_id, "state": state, "finished": False}] if method == f"{kind}.list" else []
            return {"result": {"runs": runs}}

        driver.call = listed
        driver.audit({})
        return [f for f in driver.findings if f["kind"] == "run-stuck"]


def check_a_seller_offer_nobody_took_is_not_money():
    """A seller's offer the instance listed and nobody took holds nothing: no invoice before a take
    (#98). A ring's `open` holds channels, and stays money."""
    stuck = stuck_after_audit("lease", "seller-1", "open")
    assert len(stuck) == 1 and stuck[0]["money"] is False, stuck
    stuck = stuck_after_audit("ring", "ring-1", "open")
    assert len(stuck) == 1 and stuck[0]["money"] is True, stuck
    stuck = stuck_after_audit("lease", "buyer-1", "open")
    assert len(stuck) == 1 and stuck[0]["money"] is True, stuck


def check_an_untaken_offer_gets_until_an_hour_past_its_expiry():
    """When a take fails, the seller's run may wait for its offer's expiry and the agent's hour
    after it (#98): its deadline moves there, and never earlier than it was."""
    with tempfile.TemporaryDirectory() as tmp:
        driver = load_driver(Path(tmp))
        now = time.time()
        driver.runs.append({"agent": "alice", "run": "seller-1", "kind": "lease",
                            "started": now, "deadline": now + 100})

        def listed(_agent, method, *_args, **_kwargs):
            runs = [{"run": "seller-1", "state": "open", "offered": {"expires_at": 5_000_000_000}}]
            return {"result": {"runs": runs if method == "lease.list" else []}}

        driver.call = listed
        expires = driver.offer_expiry("alice", "seller-1")
        assert expires == 5_000_000_000, expires
        assert driver.offer_expiry("alice", "seller-2") is None
        driver.extend_deadline("alice", "seller-1", expires + driver.OFFER_ANSWER_GRACE_SECS)
        assert driver.runs[0]["deadline"] == 5_000_003_600, driver.runs[0]
        driver.extend_deadline("alice", "seller-1", now)
        assert driver.runs[0]["deadline"] == 5_000_003_600, "a deadline never moves earlier"


def check_a_ring_that_never_filled_is_not_money():
    """A ring run before its roster is fixed holds nothing: a bond is asked for only after the
    commit (#99). From the commit on it stays money."""
    for state in ("offering", "joining", "seated"):
        stuck = stuck_after_audit("ring", "ring-1", state)
        assert len(stuck) == 1 and stuck[0]["money"] is False, (state, stuck)
    stuck = stuck_after_audit("ring", "ring-1", "committed")
    assert len(stuck) == 1 and stuck[0]["money"] is True, stuck


class FixedDraw:
    """A ring of alice (creator), chris and erin, without a bond."""

    def sample(self, population, k):
        return ["alice", "chris", "erin"][:k]

    def choice(self, options):
        return 3 if options == [2, 3, 4] else options[0]

    def random(self):
        return 0.9


def ring_with_joins(work, refused):
    """Runs the soak's ring() once, with the members in `refused` failing to join; the driver,
    and the create request it sent."""
    driver = load_driver(work)
    driver.rng = FixedDraw()
    driver.ADDRS = {name: "127.0.0.1:1" for name in driver.AGENTS}
    sent = {}

    def ask(agent, method, params):
        if method == "ring.create":
            sent.update(params)
            return {"result": {"run": f"ring-{agent}"}}
        if agent in refused:
            return {"error": {"code": "node", "message": "its node does not answer"}}
        return {"result": {"run": f"ring-{agent}"}}

    driver.ask = ask
    driver.order_of = lambda *_args: "order-1"
    driver.ring()
    return driver, sent


def check_a_ring_a_member_could_not_join_waits_for_its_expiry():
    """A ring a member could not join cannot fill: its runs wait for the instance to cancel it at
    the slots' expiry, and the failed join is noted (#99). A ring that filled keeps its deadline."""
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        before = time.time()
        driver, sent = ring_with_joins(work, {"chris"})
        assert sent["expires_in_secs"] == driver.RING_SLOTS_SECS, sent
        deadlines = {r["agent"]: r["deadline"] for r in driver.runs}
        assert set(deadlines) == {"alice", "erin"}, deadlines
        expiry = before + driver.RING_SLOTS_SECS + driver.INSTANCE_HOUSEKEEPING_SECS + 2 * driver.AUDIT
        assert all(d >= expiry for d in deadlines.values()), (deadlines, expiry)
        journal = (work / "soak" / "journal.jsonl").read_text()
        assert '"kind": "ring-not-joined", "member": "chris"' in journal, journal

    with tempfile.TemporaryDirectory() as tmp:
        before = time.time()
        driver, sent = ring_with_joins(Path(tmp), set())
        deadlines = [r["deadline"] for r in driver.runs]
        assert len(deadlines) == 3, driver.runs
        assert all(d < before + driver.ring_deadline(sent) + 60 for d in deadlines), deadlines


def check_a_failing_audit_does_not_end_the_soak():
    """An exception inside one audit is a driver-error finding, and the caller goes on."""
    with tempfile.TemporaryDirectory() as tmp:
        driver = load_driver(Path(tmp))

        def broken(*_args, **_kwargs):
            raise RuntimeError("a bug in the driver")

        driver.call = broken
        driver.audit_safely({})
        assert [f["kind"] for f in driver.findings] == ["driver-error"], driver.findings
        assert driver.findings[0]["money"] is False


def check_a_ring_with_bonds_is_given_its_bond_grace():
    """A ring with bonds that ends `partial` is closed only once bipnipd's bond grace is past its
    window: its deadline covers that, so it is not stuck for it (#77). Without bonds, the window."""
    with tempfile.TemporaryDirectory() as tmp:
        driver = load_driver(Path(tmp))
        create = {"open_window_secs": 1800}
        assert driver.ring_deadline(create) == 1800 + 3600
        # 6 blocks at three times the mean (30 s here), as a lease's blocks are counted.
        bonded = driver.ring_deadline({**create, "bond_sat": 20_000})
        assert bonded == 1800 + 6 * 30 * 3 + 3600, bonded
        # Run 3's ring took 1 h 56 min at 600 s blocks: inside its deadline at that block time.
        driver.BLOCK = 600
        assert driver.ring_deadline({**create, "bond_sat": 20_000}) > 116 * 60


if __name__ == "__main__":
    failed = 0
    for check in (check_run_past_its_deadline, check_a_lease_stuck_offering_is_not_money,
                  check_a_seller_offer_nobody_took_is_not_money,
                  check_an_untaken_offer_gets_until_an_hour_past_its_expiry,
                  check_a_ring_that_never_filled_is_not_money,
                  check_a_ring_a_member_could_not_join_waits_for_its_expiry,
                  check_a_failing_audit_does_not_end_the_soak,
                  check_a_ring_with_bonds_is_given_its_bond_grace):
        try:
            check()
            print(f"ok   {check.__name__}", flush=True)
        except Exception as e:  # report every check, then fail
            failed += 1
            print(f"FAIL {check.__name__}: {type(e).__name__}: {e}", flush=True)
    print("AUDIT CHECKS PASS" if not failed else f"AUDIT CHECKS FAIL: {failed}", flush=True)
    sys.exit(1 if failed else 0)
