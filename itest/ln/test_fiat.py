#!/usr/bin/env python3
"""Checks of fiat.py's setup without an instance, nodes or relays, in a scratch work directory (#111).
Standard library only; run where tests run (Kata):

    kata-run --cwd ~/Projects/bipnip -- python3 itest/ln/test_fiat.py

A stand-in mostro-cli answers every identity command, and answers `admaddsolver` the way the
check asks: it stores the solver in a scratch copy of the instance's `users` table, or does not,
and reports success or the lost confirmation that upstream mostro-cli prints.
"""

import importlib.util
import os
import sqlite3
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
# A solver key in the form test-key prints it (hex), which is how the instance stores it too: a
# repeated byte, not a real key.
HEX = "5a" * 32
LOST = "Solver was NOT added: no confirmation from Mostro (Timeout waiting for DM event)."

STUB = r'''#!/usr/bin/env python3
import os, sqlite3, sys, time
w = os.environ["W"]
args = [a for a in sys.argv[1:] if a not in ("--output", "json")]
if args[:1] != ["admaddsolver"]:
    if args[:2] == ["identity", "init"] and os.environ.get("STUB_INIT_HANG"):
        time.sleep(20)
    print('{"status": "ok", "data": {}}')
    sys.exit(0)
calls = os.path.join(w, "adds")
n = len(open(calls).read().split()) + 1 if os.path.exists(calls) else 1
open(calls, "a").write(f"{n}\n")
plan = open(os.path.join(w, "plan")).read().split()
step = plan[min(n, len(plan)) - 1]  # store-lost | lost | store-ok | hang
if step == "hang":  # an add the instance never answers, as mostro-cli waits on it
    time.sleep(20)
with sqlite3.connect(os.environ["INSTANCE_DB"]) as db:
    there = db.execute("SELECT 1 FROM users WHERE pubkey = ?", (os.environ["STUB_SOLVER_HEX"],)).fetchone()
    if step.startswith("store") and not there:
        db.execute("INSERT INTO users (pubkey, is_solver, category, created_at) VALUES (?, 1, 2, ?)",
                   (os.environ["STUB_SOLVER_HEX"], int(time.time())))
if step.endswith("ok") and not there:
    print("Solver added successfully")
    sys.exit(0)
print(os.environ["STUB_LOST"])
sys.exit(1)
'''


def load_fiat(work, plan):
    """fiat.py as a module, its environment pointed at `work`, with a stand-in mostro-cli that
    follows `plan`: one word per `admaddsolver` call, the last one repeated."""
    db = work / "mostro.db"
    with sqlite3.connect(db) as conn:
        conn.execute("CREATE TABLE users (pubkey char(64) primary key not null, is_admin integer not null "
                     "default 0, is_solver integer not null default 0, category integer not null default 0, "
                     "created_at integer not null)")
    (work / "plan").write_text(" ".join(plan))
    stub = work / "mostro-cli"
    stub.write_text(STUB)
    stub.chmod(0o755)
    os.environ.update({
        "W": str(work), "MCLI": str(stub), "INSTANCE_DB": str(db), "INSTANCE_NSEC": "unused",
        "SOLVER_PUB": HEX, "LNC_SELLER": "false", "LNC_BUYER": "false",
        "STUB_SOLVER_HEX": HEX, "STUB_LOST": LOST,
    })
    spec = importlib.util.spec_from_file_location("fiat_under_test", HERE / "fiat.py")
    fiat = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(fiat)
    fiat.SOLVER_SETTLE_SECS = 0.2
    return fiat


def adds(work):
    return len((work / "adds").read_text().split())


def check_a_solver_key_that_is_not_hex_fails_the_setup():
    """SOLVER_PUB is the hex test-key prints: anything else fails setup before any request."""
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        fiat = load_fiat(work, ["store-ok"])
        os.environ["SOLVER_PUB"] = "npub1" + "q" * 58
        try:
            fiat.setup()
        except fiat.Fail as e:
            assert "not a hex public key" in str(e), e
        else:
            raise AssertionError("setup passed with a solver key that is not hex")
        assert not (work / "adds").exists(), "a request went out"


def check_a_solver_added_is_set_up_once():
    """The instance adds the solver and its confirmation comes: one request."""
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        fiat = load_fiat(work, ["store-ok"])
        fiat.setup()
        assert adds(work) == 1, adds(work)


def check_a_lost_confirmation_is_read_from_the_instances_database():
    """Run 9 (#111): the instance stored the solver and mostro-cli never saw its answer. Setup is
    done, and the request does not go again: a second add of the same solver fails in the instance,
    which stays silent on it."""
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        fiat = load_fiat(work, ["store-lost"])
        fiat.setup()
        assert adds(work) == 1, adds(work)


def check_a_request_never_read_goes_again():
    """The instance never read the first request (nothing stored): it goes again, and lands."""
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        fiat = load_fiat(work, ["lost", "store-ok"])
        fiat.setup()
        assert adds(work) == 2, adds(work)


def check_a_solver_never_added_fails_the_setup():
    """Nothing stored after every try: setup fails, and says why."""
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        fiat = load_fiat(work, ["lost"])
        try:
            fiat.setup()
        except fiat.Fail as e:
            assert "could not add a solver" in str(e), e
        else:
            raise AssertionError("setup passed without a solver")
        assert adds(work) == fiat.SOLVER_TRIES, adds(work)


def check_a_hung_add_gives_up_within_the_setup_limit():
    """Every try hangs (#111 review): setup gives up by SETUP_SECS, whatever the tries, so it
    fails inside the limit soak puts on `fiat.py setup` instead of being killed by it."""
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        fiat = load_fiat(work, ["hang"])
        fiat.SETUP_SECS = 3
        began = time.monotonic()
        try:
            fiat.setup()
        except fiat.Fail as e:
            assert "could not add a solver" in str(e), e
        else:
            raise AssertionError("setup passed without a solver")
        took = time.monotonic() - began
        assert took < 10, f"setup took {took:.0f} s, past its {fiat.SETUP_SECS} s limit"


def check_slow_identities_count_against_the_setup_limit():
    """The identities hang (#111 review): their time counts against SETUP_SECS too, so setup
    still fails inside soak's limit, and says which step it was on."""
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        fiat = load_fiat(work, ["store-ok"])
        os.environ["STUB_INIT_HANG"] = "1"
        fiat.SETUP_SECS = 3
        began = time.monotonic()
        try:
            fiat.setup()
        except fiat.Fail as e:
            assert "identity init" in str(e), e
        else:
            raise AssertionError("setup passed with its identities hung")
        finally:
            del os.environ["STUB_INIT_HANG"]
        took = time.monotonic() - began
        assert took < 10, f"setup took {took:.0f} s, past its {fiat.SETUP_SECS} s limit"
        assert not (work / "adds").exists(), "the solver was asked for after the limit"


if __name__ == "__main__":
    failed = 0
    for check in (check_a_solver_key_that_is_not_hex_fails_the_setup, check_a_solver_added_is_set_up_once,
                  check_a_lost_confirmation_is_read_from_the_instances_database,
                  check_a_request_never_read_goes_again, check_a_solver_never_added_fails_the_setup,
                  check_a_hung_add_gives_up_within_the_setup_limit,
                  check_slow_identities_count_against_the_setup_limit):
        try:
            check()
            print(f"ok   {check.__name__}", flush=True)
        except Exception as e:  # report every check, then fail
            failed += 1
            print(f"FAIL {check.__name__}: {type(e).__name__}: {e}", flush=True)
    print("FIAT CHECKS PASS" if not failed else f"FIAT CHECKS FAIL: {failed}", flush=True)
    sys.exit(1 if failed else 0)
