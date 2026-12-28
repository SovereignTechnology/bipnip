#!/usr/bin/env python3
"""The soak's driver and auditor. run-soak.sh sets the scene (chain, nodes, channels, settings) and
hands over; this runs the long part. Standard library only.

Runs for SOAK_MINUTES, then lets what is under way finish (up to SOAK_DRAIN_SECS).

Threads:
- the miner: one block at a time, at random (exponential) intervals averaging SOAK_BLOCK_SECS;
- the workload: leases and rings between the agents, through their daemons' sockets;
- fiat: trades through upstream mostro-cli (itest/ln/fiat.py), one at a time;
- faults: at random intervals averaging SOAK_FAULT_SECS, an agent or the instance killed, the
  instance's LND node restarted, a relay taken away, or the chain reorganised;
- the auditor: every SOAK_AUDIT_SECS, and once at the end.

Money findings (a run stuck past its deadline, an HTLC run into its own expiry, a run that spent or opened
more than its grant) fail the soak. Other findings (a preimage stored unsealed, a secret in a log, a
process that died) are reported, and fail it too. A soak without findings passes only if everything in it has ended
too; otherwise it is incomplete (exit code 3). The journal is $W/soak/journal.jsonl; the report $W/soak/report.json.
"""

import json
import os
import random
import shlex
import signal
import socket
import sqlite3
import subprocess
import sys
import threading
import time
from pathlib import Path

W = os.environ["W"]
NET = os.environ["NET"]
BCLI = shlex.split(os.environ["BCLI"])
MADDR = os.environ["MADDR"]
MINUTES = int(os.environ["SOAK_MINUTES"])
DRAIN = int(os.environ.get("SOAK_DRAIN_SECS", "86400"))
BLOCK = int(os.environ["SOAK_BLOCK_SECS"])
AUDIT = int(os.environ["SOAK_AUDIT_SECS"])
FAULT = int(os.environ["SOAK_FAULT_SECS"])
SEED = int(os.environ["SOAK_SEED"])
NODES = dict(kv.split("=", 1) for kv in os.environ["SOAK_NODES"].split(","))
ADDRS = dict(kv.split("=", 1) for kv in os.environ["SOAK_ADDRS"].split(","))
LNC = {"alice": shlex.split(os.environ["LNC_SELLER"]), "bob": shlex.split(os.environ["LNC_BUYER"]),
       "carol": shlex.split(os.environ["LNC_CAROL"])}
DB = os.environ["INSTANCE_DB"]
AGENTS = ["alice", "bob", "chris", "erin"]
SELLERS = ["alice", "bob", "chris"]  # an LDK Server sells no lease

rng = random.Random(SEED)
stop = threading.Event()
chain_lock = threading.Lock()
journal_lock = threading.Lock()
JOURNAL = open(f"{W}/soak/journal.jsonl", "a", buffering=1)
findings = []
stats = {"blocks": 0, "leases": 0, "rings": 0, "fiat": {}, "faults": {}, "finished": {}}
quiet_until = {}  # process name -> time it may be down until (a fault in progress)
# Lightning node -> time it may be down until: a node fault in progress (carol's restart). Apart from
# quiet_until, since an agent and its node share a name and an agent's restart leaves its node up.
node_quiet_until = {}


def note(kind, **fields):
    entry = {"t": round(time.time()), "kind": kind, **fields}
    with journal_lock:
        JOURNAL.write(json.dumps(entry) + "\n")
    short = " ".join(f"{k}={v}" for k, v in fields.items() if not isinstance(v, (dict, list)))
    print(f"[soak {time.strftime('%H:%M:%S', time.gmtime())}] {kind} {short}"[:300], flush=True)


def finding(kind, money, **fields):
    findings.append({"kind": kind, "money": money, **fields})
    note("FINDING", what=kind, money=money, **fields)


def run(argv, timeout=60):
    """A command's exit code and output; a command that hangs past `timeout` counts as failed
    (it must never take a driver thread or the auditor down with it)."""
    try:
        done = subprocess.run(argv, capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired as e:
        return 124, str(e.stdout or ""), f"timed out after {timeout} s"
    return done.returncode, done.stdout, done.stderr


# --- processes the soak starts, stops and restarts -------------------------------------------
class Proc:
    def __init__(self, name, spec):
        self.name, self.spec, self.p = name, spec, None
        self.log = Path(f"{W}/soak/{name}.log")

    def start(self):
        env = dict(os.environ, **self.spec.get("env", {}))
        out = open(self.log, "a")
        self.p = subprocess.Popen(self.spec["argv"], stdout=out, stderr=subprocess.STDOUT,
                                  stdin=subprocess.DEVNULL, env=env, start_new_session=True)

    def alive(self):
        return self.p is not None and self.p.poll() is None

    def kill(self, sig=signal.SIGKILL):
        if self.alive():
            self.p.send_signal(sig)
            try:
                self.p.wait(timeout=60)
            except subprocess.TimeoutExpired:
                self.p.kill()
                self.p.wait()

    def ready(self, timeout=180):
        want = self.spec["ready"]
        deadline = time.time() + timeout
        while time.time() < deadline:
            if not self.alive():
                return False
            if "port" in want:
                try:
                    socket.create_connection(("127.0.0.1", want["port"]), timeout=2).close()
                    return True
                except OSError:
                    pass
            elif "log" in want:
                if want["log"] in self.log.read_text(errors="replace"):
                    return True
            elif "socket" in want:
                if call_path(want["socket"], "status", timeout=10).get("ok"):
                    return True
            time.sleep(2)
        return False


def call_path(path, method, params=None, timeout=60):
    """One request to an agent's socket; the final line, or a stand-in error."""
    request = {"v": 1, "method": method}
    if params is not None:
        request["params"] = params
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
            s.settimeout(timeout)
            s.connect(path)
            s.sendall((json.dumps(request) + "\n").encode())
            buf = b""
            while True:
                chunk = s.recv(65536)
                if not chunk:
                    break
                buf += chunk
        lines = [json.loads(line) for line in buf.decode().splitlines() if line.strip()]
        finals = [line for line in lines if "ok" in line]
        return finals[-1] if finals else {"ok": False, "error": {"code": "no-answer", "message": ""}}
    except (OSError, ValueError) as e:
        return {"ok": False, "error": {"code": "socket", "message": str(e)}}


def call(agent, method, params=None, timeout=60):
    return call_path(f"{W}/{agent}-agent/agent.sock", method, params, timeout)


# --- the chain ------------------------------------------------------------------------------------
def bcli(*args):
    code, out, err = run([*BCLI, *args])
    if code != 0:
        raise RuntimeError(f"bitcoin-cli {args[0]}: {err.strip()[:200]}")
    return out.strip()


def mine(n=1):
    bcli("generatetoaddress", str(n), MADDR)
    stats["blocks"] += n


def miner():
    while not stop.wait(rng.expovariate(1 / BLOCK)):
        with chain_lock:
            try:
                mine(1)
            except RuntimeError as e:
                note("miner-error", error=str(e))


def reorg(depth):
    """Replaces the last `depth` blocks with `depth` + 1 new ones, as a longer competing chain would.

    invalidateblock lowers the tip first, and bitcoind cleans its mempool at that lower height. A
    transaction whose locktime is the old tip (anti-fee-sniping: Core Lightning's funding transactions,
    for one) is not final there, so it was dropped, whether it sat in a replaced block or in the
    mempool. Nothing sends it again, and its channel waited for it forever (#82). A real reorganisation
    switches chains before it cleans the mempool, at full height. So the transactions of the replaced
    blocks and of the mempool are sent again here once the chain is back at its old height, and the
    last block takes them. The new blocks never repeat the old ones, and they are empty: none of
    those transactions comes back at the height it had (`mine_apart`, #100)."""
    with chain_lock:
        height = int(bcli("getblockcount"))
        first = bcli("getblockhash", str(height - depth + 1))
        txs = []
        for h in range(height - depth + 1, height + 1):
            block_hash = bcli("getblockhash", str(h))
            for tx in json.loads(bcli("getblock", block_hash, "2"))["tx"][1:]:  # not the coinbase
                txs.append(tx.get("hex") or bcli("getrawtransaction", tx["txid"], "false", block_hash))
        for txid in json.loads(bcli("getrawmempool")):
            code, out, _ = run([*BCLI, "getrawtransaction", txid])
            if code == 0:  # not mined or replaced since the list was read
                txs.append(out.strip())
        bcli("invalidateblock", first)
        mine_apart(depth)
        sent = send_again(txs)
        mine(1)
    note("fault", what="reorg", depth=depth, from_height=height, sent_again=sent)


def mine_apart(n):
    """Mines `n` empty blocks whose coinbase pays a one-off script (an OP_RETURN), so that none can
    be the very block just taken out: mined to the same address in the same second with the same
    transactions, it would be, and bitcoind refuses it ("block not accepted").

    Empty, because after invalidateblock the mempool holds the replaced blocks' transactions, and
    a block mined from it puts them back at the same heights in other positions. Core Lightning
    v26.06.10 aborts for good when a funding transaction lands on the short channel id another of
    its channels still holds (#100; itest/ln/cln-reorg-crash.sh). Mined in the block after these,
    every new id is above the old tip, and the ids still change."""
    for _ in range(n):
        bcli("generateblock", f"raw(6a08{os.urandom(8).hex()})", "[]")
    stats["blocks"] += n


def send_again(txs):
    """Sends `txs` (raw, parents first where known) to bitcoind again; a child listed before its
    parent goes on the next pass, and passes go on while one gets a transaction in, so a chain listed
    child first still arrives whole. Those the node still has are taken as they are, and those it
    refuses for good (a conflict, already mined) are left. How many it holds now."""
    held, left = 0, list(txs)
    while left:
        later = []
        for tx in left:
            code, _, err = run([*BCLI, "sendrawtransaction", tx])
            if code == 0:
                held += 1
            elif "missingorspent" in err or "missing-inputs" in err:
                later.append(tx)
        if len(later) == len(left):
            break
        left = later
    return held


# --- the workload ---------------------------------------------------------------------------------
runs = []  # {agent, run, kind, started, deadline, own_deadline}; own_deadline is never extended
runs_lock = threading.Lock()


def track(agent, result, kind, deadline):
    run_id = (result.get("result") or {}).get("run")
    if run_id:
        with runs_lock:
            now = time.time()
            runs.append({"agent": agent, "run": run_id, "kind": kind,
                         "started": now, "deadline": now + deadline, "own_deadline": now + deadline})
    return run_id


def ask(agent, method, params):
    """A request that may be parked: approved when the policy allows it otherwise, as an operator
    who set those limits would."""
    answer = call(agent, method, params)
    error = answer.get("error") or {}
    if error.get("code") == "needs-approval":
        note("parked", agent=agent, method=method, why=error.get("message", "")[:200])
        if "max_runs" in error.get("message", ""):
            call(agent, "deny", {"approval": error["approval"]})
            return answer
        answer = call(agent, "approve", {"approval": error["approval"]})
    return answer


def order_of(agent, run_id, list_method, timeout=300):
    deadline = time.time() + timeout
    while time.time() < deadline and not stop.is_set():
        listed = call(agent, list_method)
        for r in (listed.get("result") or {}).get("runs", []):
            if r.get("run") == run_id and r.get("order_id"):
                return r["order_id"]
        time.sleep(5)
    return None


def lease():
    seller = rng.choice(SELLERS)
    buyer = rng.choice([a for a in AGENTS if a != seller])
    blocks = rng.choice([6, 12, 24, 36])
    offer = {"min_capacity_sat": 200_000, "max_capacity_sat": 600_000, "duration_blocks": blocks,
             "fee_base_sat": 1_000, "fee_ppm": 2_500, "feerate_sat_vb": 2,
             "upfront_percent": rng.choice([50, 100])}
    if rng.random() < 0.3:
        offer["bond_sat"] = 20_000  # the buyer's bond, held by the instance's node
    setup = 3600 + blocks * BLOCK * 3
    answer = ask(seller, "lease.offer", offer)
    run_id = track(seller, answer, "lease", setup + 3600)
    if not run_id:
        note("lease-not-started", seller=seller, error=answer.get("error"))
        return
    order = order_of(seller, run_id, "lease.list")
    if not order:
        note("lease-no-order", seller=seller, run=run_id)
        return
    take = {"order_id": order, "capacity_sat": rng.randrange(200_000, 600_001, 1_000),
            "node_address": ADDRS[buyer]}
    answer = ask(buyer, "lease.take", take)
    if track(buyer, answer, "lease", setup + 3600):
        stats["leases"] += 1
        note("lease", seller=seller, buyer=buyer, order=order, blocks=blocks, capacity=take["capacity_sat"])
    else:
        note("lease-not-taken", buyer=buyer, order=order, error=answer.get("error"))
        # Nobody will take this offer: its seller run ends an hour past the offer's expiry,
        # which can be later than the lease's own deadline (#98). The audit reads that expiry.
        mark_untaken(seller, run_id)


# The agent's OFFER_ANSWER_GRACE_SECS: an offer's run ends this long past the offer's expiry when
# the instance never answered it or nobody took it (#83, #98).
OFFER_ANSWER_GRACE_SECS = 3600


def mark_untaken(seller, run_id):
    """Notes that the take of the offer behind a seller's run failed: while the seller's listing
    shows the offer untaken, the audit gives the run until an hour past the offer's expiry."""
    with runs_lock:
        for r in runs:
            if r["agent"] == seller and r["run"] == run_id:
                r["untaken"] = True


def mark_unfilled(agent, run_id, deadline):
    """Notes that this run's ring cannot fill (a member could not join it, or the instance never
    answered its offer): while the run's listing shows the roster still open, the audit gives it
    until `deadline`."""
    with runs_lock:
        for r in runs:
            if r["agent"] == agent and r["run"] == run_id:
                r["unfilled"] = True
                r["deadline"] = max(r["deadline"], deadline)


# bipnipd closes a ring with bonds whose window ended only once this many blocks have passed it
# (`bond_grace_blocks`, its default, which the soak's instance keeps): the bonds wait for its
# graph to show the channels.
RING_BOND_GRACE_BLOCKS = 6


def ring_deadline(create):
    """How long a ring created with `create` may run before it counts as stuck: its window, then the
    bond grace (blocks are random, so three times their mean, as for a lease), then an hour. A ring
    that ends `partial` takes all of it, and is not stuck for that (#77)."""
    grace = RING_BOND_GRACE_BLOCKS * BLOCK * 3 if "bond_sat" in create else 0
    return create["open_window_secs"] + grace + 3600


# How long a ring's slots stay open (the agent's default, given explicitly so the soak knows it),
# and how often bipnipd expires the rings that did not fill and tells their members (#99).
RING_SLOTS_SECS = 86_400
INSTANCE_HOUSEKEEPING_SECS = 60
# The agent's RING_ANSWER_GRACE_SECS: a ring run whose offer or take the instance never answered
# ends this long past the ring's expiry (#108).
RING_ANSWER_GRACE_SECS = 3600


def ring_window():
    """How long the members of a ring have to open their channels. An LDK member counts the one it receives only after
    six blocks, and the instance's graph shows a channel after as many (#79): room for three times that, so
    that a bond taken in spite of it is worth a look. A ring with bonds may ask for 48 hours at most."""
    return min(max(1800, 3 * 6 * BLOCK), 48 * 3600)


def ring():
    members = rng.sample(AGENTS, rng.choice([2, 3, 4]))
    creator = members[0]
    create = {"capacity_sat": 250_000, "slots": len(members), "feerate_sat_vb": 2,
              "open_window_secs": ring_window(), "expires_in_secs": RING_SLOTS_SECS, "node_address": ADDRS[creator]}
    if rng.random() < 0.3:
        create["bond_sat"] = 20_000  # every member's bond, held by the instance's node
    answer = ask(creator, "ring.create", create)
    # After the answer: the agent dates the ring's expiry when it makes the offer, after we ask
    # and before it answers. The instance and the agent end the ring's runs from that expiry.
    created = time.time()
    run_id = track(creator, answer, "ring", ring_deadline(create))
    if not run_id:
        note("ring-not-started", creator=creator, error=answer.get("error"))
        return
    order = order_of(creator, run_id, "ring.list")
    if not order:
        note("ring-no-order", creator=creator, run=run_id)
        # The instance never answered the offer (it reached a relay while the instance was down,
        # say): nobody can join, and the run ends an hour past the ring's expiry (#108).
        mark_unfilled(creator, run_id, created + RING_SLOTS_SECS + RING_ANSWER_GRACE_SECS + 2 * AUDIT)
        return
    seats, unfilled = [(creator, run_id)], False
    for member in members[1:]:
        answer = ask(member, "ring.join", {"order_id": order, "feerate_sat_vb": 2, "node_address": ADDRS[member]})
        joined = track(member, answer, "ring", ring_deadline(create))
        if joined:
            seats.append((member, joined))
        else:
            unfilled = True
            note("ring-not-joined", member=member, order=order, error=answer.get("error"))
    if unfilled:
        # The ring cannot fill: the instance cancels it at its expiry, and only then do the
        # members' runs end (#99).
        for agent, seat in seats:
            mark_unfilled(agent, seat, created + RING_SLOTS_SECS + INSTANCE_HOUSEKEEPING_SECS + 2 * AUDIT)
    stats["rings"] += 1
    note("ring", members=",".join(members), order=order)


def under_way():
    with runs_lock:
        return sum(1 for r in runs if not r.get("done"))


def still_open(starting):
    """What the end of a soak waits for: every run, and `starting`, the thread that starts them. One it is
    starting is not among the runs before its agent has answered, so the thread is looked at first."""
    return int(starting.is_alive()) + under_way()


def workload():
    while not stop.wait(rng.uniform(60, 180)):
        if under_way() >= 8:
            continue
        try:
            (lease if rng.random() < 0.6 else ring)()
        except Exception as e:  # a bug in the driver is reported, not fatal
            note("driver-error", error=repr(e)[:300])


def fiat():
    code, out, err = run([sys.executable, os.environ["FIAT_PY"], "setup"], timeout=300)
    if code != 0:
        finding("fiat-setup", False, output=(out + err)[-500:])
        return
    while not stop.wait(rng.uniform(120, 420)):
        trade = rng.choice(["sell", "buy", "cancel", "dispute"])
        code, out, err = run([sys.executable, os.environ["FIAT_PY"], trade], timeout=1200)
        result = "ok" if code == 0 else "failed"
        n = sum(stats["fiat"].values()) + 1
        Path(f"{W}/soak/fiat-{n:03d}-{trade}.log").write_text(out + err)
        stats["fiat"][f"{trade}-{result}"] = stats["fiat"].get(f"{trade}-{result}", 0) + 1
        note("fiat", trade=trade, result=result, tail=(out + err)[-300:] if code else "")


# --- faults ---------------------------------------------------------------------------------------
def restart(proc, down_secs):
    quiet_until[proc.name] = time.time() + down_secs + 300
    proc.kill()
    time.sleep(down_secs)
    proc.start()
    if not proc.ready():
        finding("did-not-come-back", False, process=proc.name)


def carol_peers():
    """carol's connected peers, or None when listpeers fails, which is not the same as no peers."""
    code, out, _ = run([*LNC["carol"], "listpeers"])
    if code != 0:
        return None
    try:
        return {p["pub_key"] for p in json.loads(out).get("peers", [])}
    except (ValueError, KeyError, TypeError):
        return None


def restart_carol():
    for _ in range(3):
        before = carol_peers()
        if before is not None:
            break
        time.sleep(5)
    else:
        # Without the peers she has now there is nothing to check her recovery against: skip this
        # restart rather than make one that goes unchecked.
        note("fault-error", what="carol", error="listpeers failed before the restart; restart skipped")
        return
    node_quiet_until["carol"] = time.time() + 900
    run([*LNC["carol"], "stop"])
    time.sleep(rng.uniform(10, 60))
    argv = Path(f"{W}/soak/carol.argv").read_text().split("\n")
    with open(f"{W}/carol/lnd.log", "a") as out:
        started = subprocess.Popen([a for a in argv if a], stdout=out, stderr=subprocess.STDOUT,
                                   stdin=subprocess.DEVNULL, start_new_session=True)
    Path(NODE_PIDS["carol"]).write_text(f"{started.pid}\n")
    deadline = time.time() + 300
    while True:
        code, out, _ = run([*LNC["carol"], "getinfo"])
        if code == 0 and json.loads(out).get("synced_to_chain"):
            break
        if time.time() > deadline:
            finding("did-not-come-back", True, process="carol (the instance's LND)")
            return
        time.sleep(5)
    # Every peer she had must reconnect: an HTLC on the channel of one that does not is stranded until it
    # expires, and shows only hours later as htlc-stuck (#65).
    deadline = time.time() + 300
    missing, failed = before, False
    while True:
        now = carol_peers()  # a failed query means not back yet, never back
        failed = now is None
        if not failed:
            missing = before - now
            if not missing:
                return
        if time.time() > deadline:
            finding("peers-not-back", False, process="carol (the instance's LND)",
                    missing=len(missing), had=len(before), query_failed=failed)
            return
        time.sleep(5)


def faults(procs):
    while not stop.wait(rng.expovariate(1 / FAULT)):
        what = rng.choices(["agent", "instance", "relay", "carol", "reorg"], [35, 20, 15, 15, 15])[0]
        stats["faults"][what] = stats["faults"].get(what, 0) + 1
        try:
            if what == "agent":
                name = rng.choice(AGENTS)
                note("fault", what="agent killed", agent=name)
                restart(procs[name], rng.uniform(5, 30))
            elif what == "instance":
                note("fault", what="instance killed")
                restart(procs["instance"], rng.uniform(5, 60))
            elif what == "relay":
                secs = rng.uniform(60, 300)
                note("fault", what="relay2 down", secs=round(secs))
                restart(procs["relay2"], secs)
            elif what == "carol":
                note("fault", what="carol (the instance's LND) restarted")
                restart_carol()
            else:
                reorg(rng.choice([1, 2, 3]))
        except Exception as e:
            note("fault-error", what=what, error=repr(e)[:300])


# --- the auditor ----------------------------------------------------------------------------------
# An HTLC this close to its own expiry was neither settled nor given back in time: the hop before
# it must now go on chain to take it back, a force close that no lease, ring, bond or trade should
# ever need (#67). Ten blocks: LND's own go-on-chain delta. A payment held for long but well
# within its lock is not a finding: a lease's upfront share is held by design until the channel
# confirms, and a bond for the length of a lease.
HTLC_EXPIRY_MARGIN = 10
htlc_reported = set()
bonds_reported = set()
db_misses = 0  # audits in a row that could not read the instance's database


def lnd_htlcs(node):
    """(node, payment hash, expiry height) of each HTLC pending on the node's channels."""
    code, out, _ = run([*LNC[node], "listchannels"])
    if code != 0:
        return []
    return [(node, h["hash_lock"], int(h.get("expiration_height") or 0))
            for c in json.loads(out).get("channels", []) for h in c.get("pending_htlcs", [])]


def cln_htlcs():
    code, out, _ = run(["lightning-cli", f"--network={NET}", f"--lightning-dir={os.environ['SOAK_CLN_DIR']}",
                        "listpeerchannels"])
    if code != 0:
        return []
    return [("chris", h["payment_hash"], int(h.get("expiry") or 0))
            for c in json.loads(out).get("channels", []) for h in c.get("htlcs", [])]


# --- the nodes ------------------------------------------------------------------------------------
# The driver starts no node (run-soak.sh does) and holds no process for one: Core Lightning even
# runs as a daemon that the VM's first process never reaps, so a dead node lingers as a zombie.
# A node is alive when it answers, and each audit asks every one (#97).
NODE_DOWN_AUDITS = 2  # audits in a row a node may not answer before it counts as down
DB_UNREAD_AUDITS = 3  # audits in a row the instance's database may not be readable


def node_probes():
    """The command that asks each node for its info."""
    probes = {name: [*cmd, "getinfo"] for name, cmd in LNC.items()}
    probes["chris"] = ["lightning-cli", f"--network={NET}", f"--lightning-dir={os.environ['SOAK_CLN_DIR']}",
                       "getinfo"]
    erin = Path(f"{W}/soak/erin.probe")  # one word a line, as run-soak.sh writes it
    if erin.is_file():
        probes["erin"] = [a for a in erin.read_text().split("\n") if a]
    return probes


NODE_PROBES = node_probes()
NODE_LOGS = {"alice": f"{W}/alice/lnd.log", "bob": f"{W}/bob/lnd.log", "carol": f"{W}/carol/lnd.log",
             "chris": f"{W}/chris/log", "erin": f"{W}/erin/server.log"}
node_misses = {}  # node -> audits in a row it did not answer
node_starts = []  # nodes the driver started again, in order


def log_tail(path, size=400):
    try:
        with open(path, "rb") as f:
            f.seek(0, os.SEEK_END)
            f.seek(max(0, f.tell() - size))
            return f.read().decode(errors="replace")
    except OSError as e:
        return f"(no log: {e.strerror})"


# Each node's pid, as run-soak.sh and the driver record it (Core Lightning writes its own).
NODE_PIDS = {"alice": f"{W}/soak/alice.pid", "bob": f"{W}/soak/bob.pid", "carol": f"{W}/soak/carol.pid",
             "chris": f"{W}/chris/lightningd.pid", "erin": f"{W}/soak/erin.pid"}


def recorded_pid(node):
    try:
        text = Path(NODE_PIDS[node]).read_text().strip()
    except (KeyError, OSError):
        return None
    return int(text) if text.isdigit() else None


def running(pid, argv):
    """True while `pid` is a live process (not a zombie) running exactly `argv`, the node's own
    command line: a pid the system gave to another process since, another node of the same program
    included, is not ours to stop."""
    try:
        stat = Path(f"/proc/{pid}/stat").read_text()
        cmdline = Path(f"/proc/{pid}/cmdline").read_bytes()
    except OSError:
        return False
    state = stat.rsplit(")", 1)[-1].split()[0]
    return state != "Z" and cmdline.decode(errors="replace").split("\0")[:-1] == list(argv)


def stop_node(node, argv):
    """Ends the node's recorded process if it still runs: a node that stopped answering but did
    not exit holds its data directory's lock, and a second one started there exits at once. True
    once nothing of ours holds it."""
    pid = recorded_pid(node)
    if pid is None or not running(pid, argv):
        return True
    for sig, wait in ((signal.SIGTERM, 60), (signal.SIGKILL, 20)):
        try:
            os.kill(pid, sig)
        except ProcessLookupError:
            return True
        for _ in range(wait):
            time.sleep(0.5)
            if not running(pid, argv):
                return True
    note("fault-error", what="node restart", node=node, error="its old process does not end")
    return False


def start_node(node):
    """Starts `node` again from the command line run-soak.sh left for it, once its old process is
    gone; False when there is no command line or the old process does not end."""
    path = Path(f"{W}/soak/{node}.argv")
    if not path.is_file():
        note("fault-error", what="node restart", node=node, error="no command line on file")
        return False
    argv = [a for a in path.read_text().split("\n") if a]
    if not stop_node(node, argv):
        return False
    # Into the node's own log, so the tail a later finding shows is this attempt's.
    with open(NODE_LOGS.get(node, f"{W}/soak/{node}-restart.out"), "a") as out:
        started = subprocess.Popen(argv, stdout=out, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                                   start_new_session=True)
    if node != "chris":  # lightningd goes to the background and records its own pid
        Path(NODE_PIDS[node]).write_text(f"{started.pid}\n")
    node_starts.append(node)
    note("node-restarted", node=node)
    return True


def watch_nodes(now):
    """A node that does not answer on NODE_DOWN_AUDITS audits in a row is down: a finding, and the
    driver starts it once again. One still down at the next audit is reported once more and left
    alone: a node that cannot start (chris on run 5: Core Lightning aborted at the same assertion
    each time) must not be started in a loop. A node that answers again starts over. Not money in
    itself: the runs and HTLCs it strands are audited on their own."""
    for node, probe in NODE_PROBES.items():
        if now < node_quiet_until.get(node, 0):
            continue  # a fault in progress (carol's restart)
        code, _, err = run(probe)
        if time.time() < node_quiet_until.get(node, 0):
            continue  # a fault that began while the probe ran
        if code == 0:
            node_misses.pop(node, None)
            continue
        misses = node_misses[node] = node_misses.get(node, 0) + 1
        if misses == NODE_DOWN_AUDITS:
            finding("node-down", False, node=node, error=err.strip()[-200:], log_tail=log_tail(NODE_LOGS.get(node, "")))
            start_node(node)
        elif misses == NODE_DOWN_AUDITS + 1:
            finding("node-down", False, node=node, after_restart=True, error=err.strip()[-200:],
                    log_tail=log_tail(NODE_LOGS.get(node, "")))


def audit_safely(procs, final=False):
    """One audit. A bug in the driver's own audit is a finding, not the end of the soak: on alpha one
    took the miner, workload, fault and fiat threads down with it, 8 hours into 7 days (#68)."""
    try:
        audit(procs, final)
    except Exception as e:  # anything: the soak must outlive its own bugs, and say so
        finding("driver-error", False, where="audit", error=repr(e)[:300])


def check_ring_end(r, seen):
    """A ring that was filled and has ended. Every agent here keeps its word, so each member opened its channel. Not
    money in itself: where it costs a bond, that is a finding of its own. Run 11 had 20 and reported none (#140)."""
    if r["kind"] == "ring" and seen.get("state") in ("success", "partial") and not seen.get("channel"):
        finding("ring-not-opened", False, agent=r["agent"], run=r["run"], order=seen.get("order_id"))


def audit_db(final):
    """What the instance's database shows. Each audit reads all of it, so one that could not is made up for by the next;
    but if several in a row cannot, or the last, nobody knows whether a bond was taken: a finding."""
    global db_misses
    try:
        with sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=10) as db:
            # Bonds: every agent here keeps its word, so the instance took none (once per bond; #140).
            taken = "SELECT id, kind, order_id FROM liquidity_bonds WHERE slashed_at IS NOT NULL"
            for bond, kind, order in db.execute(taken):
                if bond not in bonds_reported:
                    bonds_reported.add(bond)
                    finding("bond-taken", True, bond_of=kind, order=str(order))
            # Preimages at rest: every one sealed.
            for table in ("orders", "bonds", "liquidity_bonds"):
                n = db.execute(f"SELECT COUNT(*) FROM {table} WHERE preimage IS NOT NULL "
                               "AND preimage NOT LIKE 'sealed1:%'").fetchone()[0]
                if n:
                    finding("preimage-unsealed", False, table=table, rows=n)
        db_misses = 0
    except sqlite3.Error as e:
        db_misses += 1
        note("audit-db-error", error=str(e)[:200])
        if final or db_misses == DB_UNREAD_AUDITS:
            finding("db-unread", False, audits=db_misses, error=str(e)[:200])


def audit(procs, final=False):
    now = time.time()
    # Processes: one that died outside a fault is a finding, and is started again.
    for name, proc in procs.items():
        if not proc.alive() and now > quiet_until.get(name, 0):
            finding("process-died", False, process=name, log_tail=proc.log.read_text(errors="replace")[-400:])
            proc.start()
    watch_nodes(now)
    # Runs: finished, or within their deadline.
    lists = {}
    for agent in AGENTS:
        for method in ("lease.list", "ring.list"):
            for r in (call(agent, method).get("result") or {}).get("runs", []):
                lists[(agent, r.get("run"))] = r
    with runs_lock:
        for r in runs:
            seen = lists.get((r["agent"], r["run"]))
            finished = bool(seen and seen.get("finished"))
            if r.get("done"):
                if finished and r.pop("overdue", False):  # reported as stuck, and ended after all
                    check_ring_end(r, seen)
                continue
            state = (seen or {}).get("state")
            # A take or a join is saved and sent before its answer, which a restart can lose: a
            # run marked untaken or unfilled may be taken or filled after all. It gets its extra
            # time only while its listing shows it waiting, and its own deadline back after that.
            if r.get("untaken") and seen and not finished:
                if state in ("offering", "open"):
                    # Its run ends an hour past the offer's expiry (#98), read from the seller's
                    # listing: the seller may be restarting when one asks.
                    expires = (seen.get("offered") or {}).get("expires_at")
                    if isinstance(expires, int):
                        r["deadline"] = max(r["deadline"], expires + OFFER_ANSWER_GRACE_SECS + 2 * AUDIT)
                        r["expiry_known"] = True
                else:
                    r["untaken"] = False
                    r["deadline"] = r["own_deadline"]
            if r.get("unfilled") and seen and not finished and state not in ("offering", "joining", "seated"):
                r["unfilled"] = False
                r["deadline"] = r["own_deadline"]
            if r.get("untaken") and not r.get("expiry_known") and not finished and not final:
                continue  # not judged before its expiry is known, except at the end
            if seen and seen.get("finished"):
                r["done"] = True
                key = f"{r['kind']}-{seen.get('state')}"
                stats["finished"][key] = stats["finished"].get(key, 0) + 1
                check_ring_end(r, seen)
            elif now > r["deadline"]:
                r["done"] = r["overdue"] = True
                state = (seen or {}).get("state")
                # A lease still offering, or a seller's offer listed and not taken, holds nothing:
                # no invoice is made before a take. Stuck, but not money. The agent ends either
                # from an hour past the offer's expiry, on a step whose relay fetch works (#83,
                # #98). A ring's `open` holds channels: still money. A ring run before its roster
                # is fixed holds nothing either: a bond is asked for only after the commit, and
                # the instance cancels a ring that did not fill at its expiry (#99).
                untaken = state == "offering" or (state == "open" and r["run"].startswith("seller-"))
                unfilled = state in ("offering", "joining", "seated")
                money = not ((r["kind"] == "lease" and untaken) or (r["kind"] == "ring" and unfilled))
                # run_kind, not kind: kind is finding()'s own first argument (#68).
                finding("run-stuck", money, agent=r["agent"], run=r["run"], run_kind=r["kind"],
                        state=state, waiting_on=(seen or {}).get("waiting_on"))
    # HTLCs run into their own expiry (once per node and hash). The height is read first: the
    # miner runs in its own thread, and an HTLC listed after a block was mined was still pending
    # at that height, so a finding never pairs an HTLC that resolved with a later height.
    height = int(bcli("getblockcount"))
    held = lnd_htlcs("alice") + lnd_htlcs("bob") + lnd_htlcs("carol") + cln_htlcs()
    if held:
        for node, payment_hash, expiry in held:
            if expiry and height + HTLC_EXPIRY_MARGIN >= expiry and (node, payment_hash) not in htlc_reported:
                htlc_reported.add((node, payment_hash))
                finding("htlc-stuck", True, node=node, hash=payment_hash, expiry=expiry, height=height)
    # Grants: no run paid or opened more than it was granted.
    for agent in AGENTS:
        for grant_file in Path(f"{W}/{agent}-agent/policy").glob("grant-*.json"):
            try:
                grant = json.loads(grant_file.read_text())
            except ValueError:
                continue
            ask_ = grant.get("ask", {})
            allowance = (ask_.get("fee_sat", 0) + ask_.get("bond_sat", 0)) * 1000
            paid = sum(p.get("msat", 0) for p in grant.get("paid", []))
            if paid > allowance or grant.get("opened_sat", 0) > ask_.get("capacity_sat", 0):
                finding("over-grant", True, agent=agent, run=grant.get("run"), paid_msat=paid,
                        allowance_msat=allowance, opened=grant.get("opened_sat"))
    audit_db(final)
    # Secrets in logs: no nsec in any log.
    for log in list(Path(f"{W}/soak").glob("*.log")) + [Path(f"{W}/carol/lnd.log")]:
        if "nsec1" in log.read_text(errors="replace"):
            finding("secret-in-log", False, log=log.name)
    note("audit", final=final, runs=len(runs), under_way=under_way(), findings=len(findings))


def verdict(unfinished):
    """The soak's last line and its exit code. One that ends with something still open is not a clean one: what that
    comes to is not known."""
    if findings:
        return f"SOAK FAIL: {len(findings)} findings, {sum(f['money'] for f in findings)} about money", 1
    ran = (f"{MINUTES} min, {stats['blocks']} blocks, {stats['leases']} leases, {stats['rings']} rings, "
           f"fiat {stats['fiat']}, faults {stats['faults']}, no findings")
    if unfinished:
        return f"SOAK INCOMPLETE: {unfinished} runs had not ended after {DRAIN} s more; {ran}", 3
    return f"SOAK PASS: {ran}", 0


def main():
    specs = json.load(open(f"{W}/soak/procs.json"))
    procs = {name: Proc(name, spec) for name, spec in specs.items()}
    for name in ["relay1", "relay2", "instance", *AGENTS]:
        procs[name].start()
        if not procs[name].ready():
            print(procs[name].log.read_text(errors="replace")[-2000:], flush=True)
            print(f"[soak] FAIL: {name} did not start", flush=True)
            sys.exit(1)
    note("start", chain=NET, minutes=MINUTES, block_secs=BLOCK, fault_secs=FAULT, seed=SEED)
    starting = threading.Thread(target=workload, daemon=True)
    threads = [threading.Thread(target=t, args=a, daemon=True) for t, a in
               [(miner, ()), (fiat, ()), (faults, (procs,))]]
    for t in [starting, *threads]:
        t.start()
    end = time.time() + MINUTES * 60
    while time.time() < end:
        time.sleep(min(AUDIT, max(1, end - time.time())))
        audit_safely(procs)
    stop.set()
    # Let what is under way finish: mine on, without faults, for up to SOAK_DRAIN_SECS.
    drain_end = time.time() + DRAIN
    while still_open(starting) and time.time() < drain_end:
        with chain_lock:
            mine(1)
        time.sleep(30)
        audit_safely(procs)
    audit_safely(procs, final=True)
    unfinished = still_open(starting)
    report = {"chain": NET, "seed": SEED, "minutes": MINUTES, "block_secs": BLOCK, "stats": stats,
              "findings": findings, "unfinished": unfinished}
    Path(f"{W}/soak/report.json").write_text(json.dumps(report, indent=1))
    print(json.dumps(report), flush=True)
    for proc in procs.values():
        proc.kill(signal.SIGTERM)
    line, code = verdict(unfinished)
    print(f"[soak] {line}", flush=True)
    sys.exit(code)


if __name__ == "__main__":
    main()
