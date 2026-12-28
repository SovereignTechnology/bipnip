#!/usr/bin/env python3
"""Checks of the soak driver's auditor without a chain or nodes, in a scratch work directory (#68).
Standard library only; run where tests run (Kata):

    kata-run --cwd ~/Projects/bipnip -- python3 itest/soak/test_audit.py

Each check loads soak.py afresh with stand-in commands: every node command fails, so the auditor
sees no HTLCs and no channels, only what a check puts in front of it.
"""

import importlib.util
import json
import os
import signal
import sqlite3
import subprocess
import sys
import tempfile
import threading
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
    # The instance's database, with nothing in it.
    with sqlite3.connect(work / "mostro.db") as db:
        for table in ("orders", "bonds"):
            db.execute(f"CREATE TABLE IF NOT EXISTS {table} (preimage TEXT)")
        db.execute("CREATE TABLE IF NOT EXISTS liquidity_bonds "
                   "(id TEXT, kind TEXT, order_id TEXT, preimage TEXT, slashed_at INTEGER)")
    os.environ.update({
        "W": str(work), "NET": "regtest", "BCLI": str(bcli), "MADDR": "unused", "SOAK_MINUTES": "1",
        "SOAK_BLOCK_SECS": "30", "SOAK_AUDIT_SECS": "600", "SOAK_FAULT_SECS": "1800", "SOAK_SEED": "1",
        "SOAK_NODES": "alice=unused", "SOAK_ADDRS": "alice=unused", "LNC_SELLER": "false",
        "LNC_BUYER": "false", "LNC_CAROL": "false", "INSTANCE_DB": str(work / "mostro.db"),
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
    after it (#98). The audit reads that expiry from the seller's listing, on every audit until it
    has it: a seller restarting when the take failed, or at an audit, is no finding. A deadline
    never moves earlier, a run somebody took gets no more time, and once the expiry is known a
    seller that stops answering does not keep the run from being judged."""
    with tempfile.TemporaryDirectory() as tmp:
        driver = load_driver(Path(tmp))
        now = time.time()
        # The take fails while the seller restarts: nothing answers its socket.
        driver.ask = lambda _agent, method, _params: (
            {"result": {"run": "seller-1"}} if method == "lease.offer" else {"error": {"code": "socket"}})
        driver.order_of = lambda *_args, **_kwargs: "order-1"
        driver.SELLERS[:] = ["alice"]
        driver.ADDRS.update({agent: "unused" for agent in driver.AGENTS})
        driver.lease()
        assert driver.runs[0].get("untaken") is True, driver.runs[0]
        driver.runs[0]["deadline"] = now - 1
        driver.runs.append({"agent": "alice", "run": "seller-2", "kind": "lease",
                            "started": now, "deadline": now - 1})
        expires = {"seller-1": None, "seller-2": int(now) + 10_000}

        def listed(_agent, method, *_args, **_kwargs):
            if method != "lease.list" or expires["seller-1"] is None:
                return {"ok": False, "error": {"code": "socket", "message": "restarting"}}
            runs = [{"run": r, "state": "open", "offered": {"expires_at": e}} for r, e in expires.items()]
            return {"result": {"runs": runs}}

        driver.call = listed
        driver.audit({})
        stuck = [f for f in driver.findings if f["kind"] == "run-stuck"]
        assert [f["run"] for f in stuck] == ["seller-2"], "only the run somebody took is judged: " + str(stuck)
        assert not driver.runs[0].get("done"), "judged before its expiry was known"
        expires["seller-1"] = int(now) + 10_000
        driver.audit({})
        late = expires["seller-1"] + driver.OFFER_ANSWER_GRACE_SECS + 2 * driver.AUDIT
        assert driver.runs[0]["deadline"] == late and not driver.runs[0].get("done"), driver.runs[0]
        assert len([f for f in driver.findings if f["kind"] == "run-stuck"]) == 1, driver.findings
        expires["seller-1"] = int(now) - 10_000
        driver.audit({})
        assert driver.runs[0]["deadline"] == late, "a deadline never moves earlier"
        driver.runs[0]["deadline"] = now - 1
        expires["seller-1"] = None  # the seller stops answering
        driver.audit({})
        stuck = [f for f in driver.findings if f["kind"] == "run-stuck"]
        assert [f["run"] for f in stuck] == ["seller-2", "seller-1"], stuck


def check_a_take_whose_answer_was_lost_keeps_the_lease_deadline():
    """A take is saved and sent before its answer, so a restart can lose only the answer. When the
    seller then shows the run taken, it gets the lease's own deadline back, not the offer's."""
    with tempfile.TemporaryDirectory() as tmp:
        driver = load_driver(Path(tmp))
        driver.ask = lambda _agent, method, _params: (
            {"result": {"run": "seller-1"}} if method == "lease.offer" else {"error": {"code": "socket"}})
        driver.order_of = lambda *_args, **_kwargs: "order-1"
        driver.SELLERS[:] = ["alice"]
        driver.ADDRS.update({agent: "unused" for agent in driver.AGENTS})
        driver.lease()
        own = driver.runs[0]["deadline"]
        seller = {"state": "open"}

        def listed(_agent, method, *_args, **_kwargs):
            runs = [{"run": "seller-1", "state": seller["state"],
                     "offered": {"expires_at": int(own) + 86_400}}]
            return {"result": {"runs": runs if method == "lease.list" else []}}

        driver.call = listed
        driver.audit({})
        assert driver.runs[0]["deadline"] > own, "an untaken offer gets until past its expiry"
        seller["state"] = "invoiced"
        driver.audit({})
        assert driver.runs[0]["deadline"] == own, driver.runs[0]
        assert not [f for f in driver.findings if f["kind"] == "run-stuck"], driver.findings


def check_an_untaken_offer_that_finished_is_done_before_its_expiry_is_known():
    """A run marked untaken whose seller lists it finished, before any listing gave its offer's
    expiry, is done: it frees its workload slot and does not hold up the drain."""
    with tempfile.TemporaryDirectory() as tmp:
        driver = load_driver(Path(tmp))
        driver.ask = lambda _agent, method, _params: (
            {"result": {"run": "seller-1"}} if method == "lease.offer" else {"error": {"code": "socket"}})
        driver.order_of = lambda *_args, **_kwargs: "order-1"
        driver.SELLERS[:] = ["alice"]
        driver.ADDRS.update({agent: "unused" for agent in driver.AGENTS})
        driver.lease()

        def listed(_agent, method, *_args, **_kwargs):
            runs = [{"run": "seller-1", "state": "canceled", "finished": True}]
            return {"result": {"runs": runs if method == "lease.list" else []}}

        driver.call = listed
        driver.audit({})
        assert driver.runs[0].get("done") and driver.under_way() == 0, driver.runs[0]
        assert not [f for f in driver.findings if f["kind"] == "run-stuck"], driver.findings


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


def check_a_ring_filled_after_all_gets_its_own_deadline_back():
    """A join is saved and sent before its answer, so a restart can lose only the answer, and the
    ring fills after all. Once its runs list the roster fixed, they get their own deadline back."""
    with tempfile.TemporaryDirectory() as tmp:
        before = time.time()
        driver, sent = ring_with_joins(Path(tmp), {"chris"})
        own = before + driver.ring_deadline(sent) + 60
        assert all(r["deadline"] > own for r in driver.runs), "unfilled: extended"
        roster = {"state": "seated"}

        def listed(agent, method, *_args, **_kwargs):
            runs = [{"run": f"ring-{agent}", "state": roster["state"]}] if method == "ring.list" else []
            return {"result": {"runs": runs}}

        driver.call = listed
        driver.audit({})
        assert all(r["deadline"] > own for r in driver.runs), "still unfilled: still extended"
        roster["state"] = "committed"
        driver.audit({})
        assert all(r["deadline"] < own for r in driver.runs), driver.runs
        assert not [f for f in driver.findings if f["kind"] == "run-stuck"], driver.findings


def check_a_ring_without_an_order_waits_until_an_hour_past_its_expiry():
    """A ring whose creator never got an order (its offer reached a relay while the instance was
    down) ends an hour past the ring's expiry, and holds nothing until then: no false run-stuck
    before, and no money after (#108)."""
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        driver = load_driver(work)
        driver.rng = FixedDraw()
        driver.ADDRS = {name: "127.0.0.1:1" for name in driver.AGENTS}
        agent = {}

        def ask(agent_name, method, params):
            # The agent dates the offer's expiry when it makes the offer, after the driver asked
            # and before it answers: here, a moment later (CodeRabbit, #109).
            time.sleep(0.2)
            agent["now"] = time.time()
            return {"result": {"run": f"ring-{agent_name}"}}

        driver.ask = ask
        driver.order_of = lambda *_args: None
        driver.ring()
        assert '"kind": "ring-no-order", "creator": "alice"' in (work / "soak" / "journal.jsonl").read_text()
        [run] = driver.runs
        expiry = agent["now"] + driver.RING_SLOTS_SECS + driver.RING_ANSWER_GRACE_SECS + 2 * driver.AUDIT
        assert run["deadline"] >= expiry, (run, expiry)
        assert run.get("unfilled"), run

        def listed(agent, method, *_args, **_kwargs):
            runs = [{"run": "ring-alice", "state": "offering"}] if method == "ring.list" else []
            return {"result": {"runs": runs}}

        driver.call = listed
        driver.audit({})
        assert not [f for f in driver.findings if f["kind"] == "run-stuck"], driver.findings
        assert driver.runs[0]["deadline"] >= expiry, driver.runs[0]
    stuck = stuck_after_audit("ring", "ring-1", "offering")
    assert len(stuck) == 1 and stuck[0]["money"] is False, stuck


def check_a_node_down_is_reported_and_started_once():
    """A node that does not answer on two audits in a row is a node-down finding and is started
    again once; still down an audit later, it is reported once more and left alone (#97). A node
    that answers is never reported, and one in a node fault's quiet time is not asked; its agent's
    quiet time does not cover it."""
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        driver = load_driver(work)
        started = work / "started"
        (work / "soak" / "chris.argv").write_text(f"sh\n-c\necho chris >> {started}\n")
        (work / "chris").mkdir()
        (work / "chris" / "log").write_text("lightningd: FATAL SIGNAL 6\n")
        driver.NODE_PROBES = {"alice": ["true"], "chris": ["false"], "carol": ["false"]}
        driver.node_quiet_until["carol"] = time.time() + 3600
        driver.quiet_until["chris"] = time.time() + 3600  # chris's agent restarting, not its node
        for _ in range(5):
            driver.audit({})
        down = [f for f in driver.findings if f["kind"] == "node-down"]
        assert [f["node"] for f in down] == ["chris", "chris"], driver.findings
        assert all(f["money"] is False for f in down), down
        assert "after_restart" not in down[0] and down[1]["after_restart"] is True, down
        assert "FATAL SIGNAL 6" in down[0]["log_tail"], down[0]
        assert driver.node_starts == ["chris"], driver.node_starts
        for _ in range(50):  # the start is a real process: give it a moment to write
            if started.exists():
                break
            time.sleep(0.1)
        assert started.read_text() == "chris\n", "started once, from its command line"

        # Back up, then down again later: a new outage, reported and started again.
        driver.NODE_PROBES["chris"] = ["true"]
        driver.audit({})
        driver.NODE_PROBES["chris"] = ["false"]
        driver.audit({})
        driver.audit({})
        assert driver.node_starts == ["chris", "chris"], driver.node_starts


def check_a_node_fault_that_begins_during_a_probe_is_not_a_miss():
    """carol's restart can begin while her probe runs: that failure is the fault's, not a miss, even
    when she already missed once (#97)."""
    with tempfile.TemporaryDirectory() as tmp:
        driver = load_driver(Path(tmp))
        driver.NODE_PROBES = {"carol": ["false"]}
        driver.node_misses["carol"] = 1

        def probe_during_restart(_argv, timeout=60):
            driver.node_quiet_until["carol"] = time.time() + 900  # restart_carol, meanwhile
            return 1, "", "connection refused"

        driver.run = probe_during_restart
        driver.watch_nodes(time.time())
        assert not driver.findings and driver.node_starts == [], driver.findings
        assert driver.node_misses == {"carol": 1}, driver.node_misses


def check_a_hung_node_is_stopped_before_it_starts_again():
    """A node that stops answering but does not exit still holds its data directory: the driver ends
    its recorded process before it starts the node again, and records the new one (#97). A pid now
    running anything but the node's own command line, another node of the same program included,
    is left alone."""
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        driver = load_driver(work)
        (work / "alice").mkdir()
        # Stand-ins that keep no pipe of the test's open: a leftover would hold its output for minutes.
        quiet = {"stdout": subprocess.DEVNULL, "stderr": subprocess.DEVNULL}
        hung = subprocess.Popen(["sleep", "300"], **quiet)
        others = subprocess.Popen(["sleep", "299"], **quiet)  # pid recorded for bob, not bob's command
        fresh = None
        try:
            (work / "soak" / "alice.pid").write_text(f"{hung.pid}\n")
            (work / "soak" / "alice.argv").write_text("sleep\n300\n")
            driver.NODE_PROBES = {"alice": ["false"]}
            driver.audit({})
            driver.audit({})
            assert [f["node"] for f in driver.findings if f["kind"] == "node-down"] == ["alice"], driver.findings
            assert hung.wait(timeout=10) == -signal.SIGTERM, "the hung node was not stopped"
            fresh = int((work / "soak" / "alice.pid").read_text())
            assert fresh != hung.pid and driver.running(fresh, ["sleep", "300"]), "the new node is not recorded"
            bob = ["sleep", "300"]  # the same program as the process behind the pid, another command line
            assert driver.stop_node("bob", bob) and others.poll() is None, "no pid file: nothing to stop"
            (work / "soak" / "bob.pid").write_text(f"{others.pid}\n")
            assert driver.stop_node("bob", bob) and others.poll() is None, "another process's pid"
        finally:
            for pid in (hung.pid, others.pid, fresh):
                if pid:
                    try:
                        os.kill(pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
            hung.wait()
            others.wait()


def check_erin_is_asked_with_her_probe_word_for_word():
    """erin's probe comes one word a line, so a helper path with a space stays one word (#97)."""
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        (work / "soak").mkdir(parents=True)
        probe = ["env", "LDK_ADDR=127.0.0.1:1", "/opt/my builds/ldk-wallet", "id"]
        (work / "soak" / "erin.probe").write_text("\n".join(probe) + "\n")
        driver = load_driver(work)
        assert driver.NODE_PROBES.get("erin") == probe, driver.NODE_PROBES.get("erin")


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


def check_a_ring_member_that_never_opened_is_a_finding():
    """In a ring that was filled, each member opens its channel: one that ended without is a finding, once. Run 11 had
    20 of them, and nobody was told (#140)."""
    opened = {"finished": True, "state": "partial", "channel": "aa:0", "order_id": "order-1"}
    cases = [
        (opened, 0),
        ({**opened, "state": "success"}, 0),
        ({**opened, "channel": None}, 1),
        # A ring that never filled: nobody was asked to open.
        ({**opened, "state": "canceled", "channel": None}, 0),
        ({**opened, "state": "expired", "channel": None}, 0),
        # Still under way.
        ({**opened, "state": "open", "channel": None, "finished": False}, 0),
    ]
    for listed, expected in cases:
        with tempfile.TemporaryDirectory() as tmp:
            driver = load_driver(Path(tmp))
            driver.AGENTS = ["alice"]
            driver.call = lambda _agent, method, *_: {"result": {"runs": [{"run": "ring-1", **listed}]
                                                                if method == "ring.list" else []}}
            driver.runs.append({"agent": "alice", "run": "ring-1", "kind": "ring",
                                "started": time.time() - 100, "deadline": time.time() + 100})
            driver.audit({})
            driver.audit({})
            found = [f for f in driver.findings if f["kind"] == "ring-not-opened"]
            assert len(found) == expected, (listed, driver.findings)
            assert all(f["order"] == "order-1" and f["agent"] == "alice" for f in found), found


def check_a_bond_the_instance_took_is_money():
    """Every agent of the soak keeps its word, so a bond taken, from a ring's member or a lease's buyer, is a money
    finding, once for each. Runs 3 to 11 had 22 of them, and nobody was told (#140)."""
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        driver = load_driver(work)
        with sqlite3.connect(driver.DB) as db:
            db.execute("INSERT INTO liquidity_bonds VALUES ('b1', 'ring', 'o1', 'sealed1:00', NULL)")
        driver.audit({})
        assert not [f for f in driver.findings if f["kind"] == "bond-taken"], driver.findings
        with sqlite3.connect(driver.DB) as db:
            db.execute("UPDATE liquidity_bonds SET slashed_at = 1")
            db.execute("INSERT INTO liquidity_bonds VALUES ('b2', 'lease', 'o2', 'sealed1:00', 2)")
        driver.audit({})
        driver.audit({})
        taken = sorted((f["bond_of"], f["order"], f["money"]) for f in driver.findings if f["kind"] == "bond-taken")
        assert taken == [("lease", "o2", True), ("ring", "o1", True)], driver.findings


def check_a_database_nobody_could_read_is_a_finding():
    """An audit that cannot read the instance's database does not know whether a bond was taken. One such audit is made
    up for by the next; three in a row, or the last one, are a finding."""
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        driver = load_driver(work)
        driver.NODE_PROBES = {}
        readable = driver.DB
        for _ in range(2):  # two that fail, one that does not: no finding
            driver.DB = str(work / "missing.db")
            driver.audit({})
            driver.audit({})
            driver.DB = readable
            driver.audit({})
        assert not driver.findings, driver.findings
        driver.DB = str(work / "missing.db")
        for _ in range(5):
            driver.audit({})
        assert [(f["kind"], f["money"]) for f in driver.findings] == [("db-unread", False)], driver.findings
    with tempfile.TemporaryDirectory() as tmp:
        driver = load_driver(Path(tmp))
        driver.DB = str(Path(tmp) / "missing.db")
        driver.audit({}, final=True)
        assert [f["kind"] for f in driver.findings] == ["db-unread"], driver.findings


def check_a_soak_with_something_open_does_not_pass():
    """No findings, but a run that had not ended when the soak did: neither clean nor failed."""
    with tempfile.TemporaryDirectory() as tmp:
        driver = load_driver(Path(tmp))
        line, code = driver.verdict(0)
        assert line.startswith("SOAK PASS") and code == 0, line
        line, code = driver.verdict(2)
        assert line.startswith("SOAK INCOMPLETE: 2 runs") and code == 3, line
        driver.finding("over-grant", True)
        line, code = driver.verdict(2)
        assert line == "SOAK FAIL: 1 findings, 1 about money" and code == 1, line


def check_a_late_ring_is_still_looked_at_when_it_ends():
    """A ring reported as stuck that ends after all, without this member's channel: that is said too, once."""
    with tempfile.TemporaryDirectory() as tmp:
        driver = load_driver(Path(tmp))
        driver.AGENTS, driver.NODE_PROBES = ["alice"], {}
        listed = {"run": "ring-1", "finished": False, "state": "open", "channel": None, "order_id": "order-1"}
        driver.call = lambda _agent, method, *_: {"result": {"runs": [listed] if method == "ring.list" else []}}
        driver.runs.append({"agent": "alice", "run": "ring-1", "kind": "ring",
                            "started": time.time() - 100, "deadline": time.time() - 1})
        driver.audit({})
        assert [f["kind"] for f in driver.findings] == ["run-stuck"], driver.findings
        listed.update(finished=True, state="partial")
        driver.audit({})
        driver.audit({})
        assert [f["kind"] for f in driver.findings] == ["run-stuck", "ring-not-opened"], driver.findings


def check_a_ring_has_time_for_six_blocks():
    """An LDK member counts a channel after six blocks, and so does the instance's graph: the window leaves room for
    three times as many (#79). With the fast blocks of a short run it stays at half an hour."""
    with tempfile.TemporaryDirectory() as tmp:
        driver, sent = ring_with_joins(Path(tmp), refused=())
        assert sent["open_window_secs"] == 1800, sent
        driver.BLOCK = 600
        driver.ring()
        assert sent["open_window_secs"] == 3 * 3600, sent
        # A ring with bonds may not ask for more than 48 hours, however slow the blocks are.
        driver.BLOCK = 10_000
        driver.ring()
        assert sent["open_window_secs"] == 48 * 3600, sent


def check_a_run_that_is_being_started_when_the_soak_ends_is_waited_for():
    """The offer went out and its answer has not come: no run is listed yet, but there may be one."""
    with tempfile.TemporaryDirectory() as tmp:
        driver = load_driver(Path(tmp))
        asked, answer = threading.Event(), threading.Event()

        def lease():
            asked.set()
            answer.wait(30)
            driver.track("alice", {"result": {"run": "seller-1"}}, "lease", 3600)

        driver.lease = driver.ring = lease
        driver.rng.uniform = lambda *_: 0
        starting = threading.Thread(target=driver.workload, daemon=True)
        starting.start()
        assert asked.wait(30)
        driver.stop.set()
        assert driver.under_way() == 0 and driver.still_open(starting) == 1
        answer.set()
        starting.join(30)
        assert driver.under_way() == 1 and driver.still_open(starting) == 1
        driver.runs[0]["done"] = True
        assert driver.still_open(starting) == 0


def plant_grant(work, agent, run, ask, paid_msat, opened_sat):
    """A grant file as the agent writes it (`daemon/policy.rs` Grant, every field), where it keeps them."""
    policy = work / f"{agent}-agent" / "policy"
    policy.mkdir(parents=True, exist_ok=True)
    grant = {"run": run, "at": int(time.time()) - 60,
             "ask": {"fee_sat": 0, "capacity_sat": 0, "bond_sat": 0, "peer": None, "feerate_sat_vb": 0,
                     **ask},
             "approved": False,
             "paid": [{"hash": f"{i:064x}", "msat": msat} for i, msat in enumerate(paid_msat, 1)],
             "opened_sat": opened_sat}
    (policy / f"grant-{run}.json").write_text(json.dumps(grant))


def check_a_planted_overspent_grant_fails_the_soak():
    """H1's planted fault: a throwaway run's grant that paid or opened more than it was granted is
    a money finding, so the soak fails on it. A grant used to the last sat is not."""
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        driver = load_driver(work)
        # Used to the last millisat of fee + bond, and a channel of exactly its capacity.
        plant_grant(work, "alice", "buyer-fits", {"fee_sat": 1_000, "bond_sat": 20_000}, [1_000_000, 20_000_000], 0)
        plant_grant(work, "bob", "seller-fits", {"capacity_sat": 500_000}, [], 500_000)
        driver.audit({})
        assert not [f for f in driver.findings if f["kind"] == "over-grant"], driver.findings
        # One millisat over in payments, and one sat over in a channel.
        plant_grant(work, "alice", "buyer-over", {"fee_sat": 1_000, "bond_sat": 20_000}, [1_000_001, 20_000_000], 0)
        plant_grant(work, "chris", "seller-over", {"capacity_sat": 500_000}, [], 500_001)
        driver.audit({})
        over = sorted((f["agent"], f["run"]) for f in driver.findings if f["kind"] == "over-grant")
        assert over == [("alice", "buyer-over"), ("chris", "seller-over")], driver.findings
        assert all(f["money"] is True for f in driver.findings if f["kind"] == "over-grant"), driver.findings


def answering(path, answer):
    """A stand-in command at `path` that prints `answer` as JSON, whatever it is asked."""
    path.write_text(f"#!/bin/sh\ncat <<'END'\n{json.dumps(answer)}\nEND\n")
    path.chmod(0o755)
    return [str(path)]


def check_a_payment_close_to_its_expiry_is_money():
    """A payment ten blocks from its expiry on either kind of node is a money finding, once; one block more is not."""
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        driver = load_driver(work)  # its chain is at height 100
        close, not_yet, on_cln = ("aa" * 32, "bb" * 32, "cc" * 32)
        driver.LNC["alice"] = answering(work / "bin" / "alice-lncli", {"channels": [{"pending_htlcs": [
            {"hash_lock": close, "expiration_height": 110}, {"hash_lock": not_yet, "expiration_height": 111}]}]})
        answering(work / "bin" / "lightning-cli", {"channels": [{"htlcs": [{"payment_hash": on_cln, "expiry": 109}]}]})
        for _ in range(2):
            driver.audit({})
            stuck = [f for f in driver.findings if f["kind"] == "htlc-stuck"]
            assert sorted((f["node"], f["hash"]) for f in stuck) == [("alice", close), ("chris", on_cln)], stuck
        assert all(f["money"] is True for f in stuck), stuck


def check_an_unsealed_preimage_is_reported():
    """A preimage in the instance's database that is not sealed is a finding, in each table that holds any."""
    tables = ("orders", "bonds", "liquidity_bonds")
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        driver = load_driver(work)
        with sqlite3.connect(driver.DB) as db:
            for table in tables:
                db.executemany(f"INSERT INTO {table} (preimage) VALUES (?)", [(None,), ("sealed1:0011",)])
        driver.audit({})
        assert not [f for f in driver.findings if f["kind"] == "preimage-unsealed"], driver.findings
        with sqlite3.connect(driver.DB) as db:
            for table in tables:
                db.execute(f"INSERT INTO {table} (preimage) VALUES ('0011')")
        driver.audit({})
        bare = [(f["table"], f["rows"]) for f in driver.findings if f["kind"] == "preimage-unsealed"]
        assert bare == [(table, 1) for table in tables], driver.findings


def check_a_secret_key_in_a_log_is_reported():
    """The beginning of a secret key in a process's log, or in that of the instance's node, is a finding."""
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        driver = load_driver(work)
        (work / "soak" / "alice.log").write_text("the key npub1 is public\n")
        driver.audit({})
        assert not [f for f in driver.findings if f["kind"] == "secret-in-log"], driver.findings
        (work / "soak" / "alice.log").write_text("the key nsec1 is not\n")
        (work / "carol" / "lnd.log").write_text("nor is nsec1 here\n")
        driver.audit({})
        leaked = sorted(f["log"] for f in driver.findings if f["kind"] == "secret-in-log")
        assert leaked == ["alice.log", "lnd.log"], driver.findings


if __name__ == "__main__":
    failed = 0
    for check in (check_run_past_its_deadline, check_a_lease_stuck_offering_is_not_money,
                  check_a_seller_offer_nobody_took_is_not_money,
                  check_an_untaken_offer_gets_until_an_hour_past_its_expiry,
                  check_a_take_whose_answer_was_lost_keeps_the_lease_deadline,
                  check_an_untaken_offer_that_finished_is_done_before_its_expiry_is_known,
                  check_a_ring_that_never_filled_is_not_money,
                  check_a_ring_a_member_could_not_join_waits_for_its_expiry,
                  check_a_ring_filled_after_all_gets_its_own_deadline_back,
                  check_a_ring_without_an_order_waits_until_an_hour_past_its_expiry,
                  check_a_node_down_is_reported_and_started_once,
                  check_a_node_fault_that_begins_during_a_probe_is_not_a_miss,
                  check_a_hung_node_is_stopped_before_it_starts_again,
                  check_erin_is_asked_with_her_probe_word_for_word,
                  check_a_failing_audit_does_not_end_the_soak,
                  check_a_ring_with_bonds_is_given_its_bond_grace,
                  check_a_ring_member_that_never_opened_is_a_finding,
                  check_a_bond_the_instance_took_is_money,
                  check_a_database_nobody_could_read_is_a_finding,
                  check_a_soak_with_something_open_does_not_pass,
                  check_a_late_ring_is_still_looked_at_when_it_ends,
                  check_a_ring_has_time_for_six_blocks,
                  check_a_run_that_is_being_started_when_the_soak_ends_is_waited_for,
                  check_a_planted_overspent_grant_fails_the_soak,
                  check_a_payment_close_to_its_expiry_is_money,
                  check_an_unsealed_preimage_is_reported,
                  check_a_secret_key_in_a_log_is_reported):
        try:
            check()
            print(f"ok   {check.__name__}", flush=True)
        except Exception as e:  # report every check, then fail
            failed += 1
            print(f"FAIL {check.__name__}: {type(e).__name__}: {e}", flush=True)
    print("AUDIT CHECKS PASS" if not failed else f"AUDIT CHECKS FAIL: {failed}", flush=True)
    sys.exit(1 if failed else 0)
