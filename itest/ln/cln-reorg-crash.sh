#!/usr/bin/env bash
# A Core Lightning abort after a chain reorganisation, reproduced on regtest. In a throwaway Kata VM
# with network, as root:
#
#   kata-run --cwd ~/Projects/bipnip --net -- bash itest/ln/cln-reorg-crash.sh
#
# lightningd keeps every channel's short channel id in a table that refuses duplicates (an assert in
# channel_scid_map_add). A channel whose funding was reorganised out while it was CHANNELD_NORMAL (or
# later) keeps its id in that table until its funding is seen again. When the new chain puts another
# of the node's funding transactions at that same height and index first, lightningd aborts
# (FATAL SIGNAL 6), and again at every start, since it meets the same block first thing.
#
# The release run-cln.sh pins (bitcoind, Core Lightning), no hold plugin. One regtest bitcoind with no
# peers; per scenario three fresh nodes: t (the node under test) opens one channel to p1 ("first",
# funded at 3000 perkw) and one to p2 ("second", 2000 perkw). Both funding transactions confirm in the
# same block H, at indexes 1 and 2, and both channels reach CHANNELD_NORMAL. Then block H is replaced
# (a reorganisation of depth 1) and one block is mined on top:
#
#   shift    the soak's reorg before #100 (itest/soak/soak.py reorg(1)): invalidateblock H, 1 block
#            from the mempool to a one-off script, the replaced transactions sent again, 1 block.
#            The mempool holds one more transaction (locktime 0, 25 sat/vB), so the new H is
#            [E, first, second]: first moves to H x 2, which second still holds. Then t is started
#            again without the developer options, and once more after the stale ids are cleared
#            from its database.
#   swap     the new H holds the two funding transactions in the opposite order.
#   holdout  the new H holds second only; first confirms a block later (what a locktime at the tip
#            does to a transaction in the soak's reorg).
#   same     the new H holds both in their old order: no id changes (control).
#   empty    the new H is empty and both confirm a block later: every new id is above the old tip
#            (control).
#
# Exits 0 when every scenario does what v26.06.10 was seen to do: shift, swap and holdout abort in
# channel_scid_map_add, shift's restart aborts again, the database fix starts cleanly, same and empty
# run on. Any other exit: read the RESULT lines and the summary; a changed outcome can be a fix
# or a step that failed. The RPC password is made per run; every key here is a throwaway regtest
# value inside the VM.

set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
W=${ITEST_WORK:-/tmp/bipnip-cln-reorg}
[[ "$W" =~ ^/[A-Za-z0-9/._-]+$ ]] || { echo "ITEST_WORK must be a plain absolute path"; exit 1; }
rm -rf "$W"; mkdir -p "$W"/{dl,bin,btc,cln}
. "$HERE/cache.sh"   # $C and fetch: downloads kept between runs
log() { printf '[repro %s] %s\n' "$(date -u +%H:%M:%S)" "$*"; }
fail() { log "FAIL: $*"; exit 1; }
jget() { python3 -c 'import json,sys
d=json.load(sys.stdin)
for k in sys.argv[1:]: d=d[k]
print(d)' "$@"; }
wait_until() { local secs=$1; shift; local t=0; until "$@" >/dev/null 2>&1; do sleep 1; t=$((t+1)); [ "$t" -lt "$secs" ] || return 1; done; }
# What is printed of a node's log: never anything that looks like a credential or an invoice.
clean() { grep -v -E 'nsec|macaroon|password|lnbc|lntb|lnbcrt' | cut -c1-260; }

pin() { sed -n "s/^$1=//p" "$HERE/run-cln.sh"; }
BTC_V=$(pin BTC_V); BTC_SHA=$(pin BTC_SHA); CLN_V=$(pin CLN_V); CLN_SHA=$(pin CLN_SHA)
[[ "$BTC_V" =~ ^[0-9.]+$ && "$BTC_SHA" =~ ^[0-9a-f]{64}$ ]] || fail "no bitcoind pin in run-cln.sh"
[[ "$CLN_V" =~ ^v[0-9.]+$ && "$CLN_SHA" =~ ^[0-9a-f]{64}$ ]] || fail "no Core Lightning pin in run-cln.sh"

log "tools"
export DEBIAN_FRONTEND=noninteractive
apt-get update -qq
apt-get install -y -qq python3 curl xz-utils ca-certificates libpq5 libsqlite3-0 libsodium23 zlib1g >/dev/null

log "downloads (sha256-pinned, the run-cln.sh pins)"
fetch "https://bitcoincore.org/bin/bitcoin-core-$BTC_V/bitcoin-$BTC_V-x86_64-linux-gnu.tar.gz" "$BTC_SHA" "$W/dl/btc.tgz"
fetch "https://github.com/ElementsProject/lightning/releases/download/$CLN_V/clightning-$CLN_V-Ubuntu-22.04-amd64.tar.xz" "$CLN_SHA" "$W/dl/cln.txz"
tar xzf "$W/dl/btc.tgz" -C "$W/dl"; cp "$W/dl/bitcoin-$BTC_V/bin/"{bitcoind,bitcoin-cli} "$W/bin/"
tar xJf "$W/dl/cln.txz" -C "$W/cln"
CLN_BIN=$(dirname "$(find "$W/cln" -type f -name lightningd | sed -n 1p)")
export PATH=$W/bin:$CLN_BIN:$PATH
log "lightningd $(lightningd --version), $(bitcoind --version | sed -n 1p)"

log "bitcoind regtest, no peers"
cat > "$W/btc/bitcoin.conf" <<'CONF'
regtest=1
server=1
fallbackfee=0.0002
[regtest]
connect=0
listen=0
dnsseed=0
rpcuser=repro
rpcport=18443
rpcbind=127.0.0.1
rpcallowip=127.0.0.1
CONF
RPC_PASS=$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')
printf 'rpcpassword=%s\n' "$RPC_PASS" >> "$W/btc/bitcoin.conf"
bitcoind -datadir="$W/btc" -daemon >/dev/null
b() { bitcoin-cli -datadir="$W/btc" "$@"; }
trap 'for p in "$W"/*/*/lightningd.pid; do [ -f "$p" ] && kill "$(cat "$p")" 2>/dev/null; done; b stop >/dev/null 2>&1 || true' EXIT
wait_until 60 b getblockchaininfo || fail "bitcoind did not start"
b createwallet miner >/dev/null
MADDR=$(b -rpcwallet=miner getnewaddress)
mine() { b generatetoaddress "$1" "$MADDR" >/dev/null; }
mine 101
# The soak's mine_apart: a coinbase paying a one-off script, so a replacement can never be the very
# block it replaces.
one_off() { python3 -c 'import os; print("raw(6a08" + os.urandom(8).hex() + ")")'; }

# --- nodes ----------------------------------------------------------------------------------------
# Developer options only make the run quicker (bitcoind polled every second); shift's restart runs
# without them.
DEV=(--developer --dev-bitcoind-poll=1)
start_node() { # scenario, name, p2p port, grpc port, extra options...
  local d=$W/$1/$2 port=$3 grpc=$4; local name=$2; shift 4
  mkdir -p "$d"
  lightningd --network=regtest --lightning-dir="$d" --daemon --log-file="$d/log" --log-level=debug \
    --pid-file="$d/lightningd.pid" \
    --bitcoin-rpcconnect=127.0.0.1 --bitcoin-rpcport=18443 --bitcoin-rpcuser=repro \
    --bitcoin-rpcpassword="$RPC_PASS" --bitcoin-cli="$W/bin/bitcoin-cli" \
    --addr="127.0.0.1:$port" --alias="$name" --grpc-port="$grpc" --force-feerates=1000 \
    "$@" >> "$d/start.out" 2>&1
}
cl() { local d=$W/$1/$2; shift 2; lightning-cli --network=regtest --lightning-dir="$d" "$@"; }
alive() { local p=$W/$1/$2/lightningd.pid; [ -f "$p" ] && kill -0 "$(cat "$p")" 2>/dev/null; }
stop_node() {
  cl "$1" "$2" stop >/dev/null 2>&1 || true
  wait_until 30 bash -c "! kill -0 \$(cat '$W/$1/$2/lightningd.pid' 2>/dev/null) 2>/dev/null" \
    || kill -9 "$(cat "$W/$1/$2/lightningd.pid")" 2>/dev/null || true
}
count_in_log() { local n; n=$(grep -c -F -- "$2" "$W/$1/t/log" 2>/dev/null) || true; echo "${n:-0}"; }
fatal_count() { count_in_log "$1" 'FATAL SIGNAL'; }
t_height() { cl "$1" t getinfo | jget blockheight; }
t_at() { [ "$(t_height "$1")" -ge "$2" ]; }

# t's channels: peer, funding txid, short channel id, state.
channels() {
  { cl "$1" t listpeerchannels | python3 -c 'import json,sys
names = dict(kv.split("=") for kv in sys.argv[1:])
for c in json.load(sys.stdin)["channels"]:
    print("    t channel to %s: funding %s:%s, scid %s, %s" % (names.get(c["peer_id"], c["peer_id"][:12]),
          c.get("funding_txid", "?")[:16], c.get("funding_outnum", "?"), c.get("short_channel_id", "none"),
          c["state"]))' "${ID1}=p1" "${ID2}=p2"; } || echo "    (t does not answer)"
}
both_normal() {
  [ "$(cl "$1" t listpeerchannels | python3 -c 'import json,sys
cs = json.load(sys.stdin)["channels"]
print(sum(1 for c in cs if c["state"] == "CHANNELD_NORMAL" and c.get("short_channel_id")))')" -eq 2 ]
}

# Where a transaction confirmed, as the short channel id of its output 0 (blocks H to the tip).
where_is() {
  local h tip i
  tip=$(b getblockcount)
  for h in $(seq "$H" "$tip"); do
    i=$(b getblock "$(b getblockhash "$h")" 1 | python3 -c 'import json,sys
t = json.load(sys.stdin)["tx"]
print(t.index(sys.argv[1]) if sys.argv[1] in t else "")' "$1")
    [ -n "$i" ] && { echo "${h}x${i}x0"; return; }
  done
  echo unconfirmed
}
layout() { # height, label=txid...
  local h=$1; shift
  b getblock "$(b getblockhash "$h")" 1 | python3 -c 'import json,sys
names = {v: k for k, v in (kv.split("=", 1) for kv in sys.argv[2:]) if v}
t = json.load(sys.stdin)["tx"]
print("block %s: [%s]" % (sys.argv[1], ", ".join(["coinbase"] + [names.get(x, "other " + x[:8]) for x in t[1:]])))' "$h" "$@"
}

# t's log from line $2 on, what bears on the reorganisation and the abort.
excerpt() {
  { tail -n +"$2" "$W/$1/t/log" \
    | grep -E 'Removing stale block|Adding block|REORG|reorganized|reorged|Short channel id changed|Chain reorganization|FATAL SIGNAL|backtrace|BROKEN' \
    | clean | tail -n "${3:-45}" | sed 's/^/    /'; } || true
}

# After a reorganisation: did t abort, or come through to the tip and run on for 10 s?
await() { # scenario, height, fatal count before
  local s=$1 want=$2 before=$3 i
  for i in $(seq 150); do
    [ "$(fatal_count "$s")" -gt "$before" ] && { echo aborted; return; }
    if t_at "$s" "$want" 2>/dev/null; then
      sleep 10
      [ "$(fatal_count "$s")" -gt "$before" ] && { echo aborted; return; }
      alive "$s" t && { echo "ran on"; return; }
      echo "died without a FATAL SIGNAL line"; return
    fi
    sleep 1
  done
  echo "neither aborted nor reached block $want in 150 s"
}
scid_map_aborts() { count_in_log "$1" '(channel_scid_map_add)'; }
result() { echo "$2" > "$W/$1.result"; log "RESULT $1: $2"; }

# --- one scenario's set-up: two channels of t funded in block H --------------------------------------
# Sets H, HHASH, FIRST (index 1, t-p1), SECOND (index 2, t-p2), ID1, ID2, PORT1, PORT2.
setup() {
  local s=$1 base=$2 n i
  # Nothing of an earlier scenario's left in the mempool (the peers' force-closes): block H holds
  # exactly the two funding transactions.
  for i in 1 2 3 4; do [ "$(b getmempoolinfo | jget size)" -eq 0 ] && break; mine 1; done
  [ "$(b getmempoolinfo | jget size)" -eq 0 ] || fail "$s: the mempool does not empty"
  i=0
  for n in t p1 p2; do
    i=$((i+1))
    start_node "$s" "$n" $((base+i)) $((base+10+i)) "${DEV[@]}" \
      || { log "$s: $n refused the developer options, started without"; start_node "$s" "$n" $((base+i)) $((base+10+i)); } \
      || { cat "$W/$s/$n/start.out"; fail "$s: $n did not start"; }
    wait_until 60 cl "$s" "$n" getinfo || fail "$s: $n does not answer"
  done
  PORT1=$((base+2)); PORT2=$((base+3))
  ID1=$(cl "$s" p1 getinfo | jget id); ID2=$(cl "$s" p2 getinfo | jget id)
  for i in 1 2 3; do b -rpcwallet=miner sendtoaddress "$(cl "$s" t newaddr p2tr | jget p2tr)" 1 >/dev/null; done
  mine 1
  coins() { [ "$(cl "$s" t listfunds | python3 -c 'import json,sys; print(sum(1 for o in json.load(sys.stdin)["outputs"] if o["status"] == "confirmed"))')" -ge 3 ]; }
  wait_until 90 coins || fail "$s: t's wallet did not see its coins"
  cl "$s" t connect "$ID1" 127.0.0.1 "$PORT1" >/dev/null
  cl "$s" t connect "$ID2" 127.0.0.1 "$PORT2" >/dev/null
  local f1 f2
  f1=$(cl "$s" t -k fundchannel id="$ID1" amount=500000 feerate=3000perkw)
  f2=$(cl "$s" t -k fundchannel id="$ID2" amount=500000 feerate=2000perkw)
  [ "$(echo "$f1" | jget outnum)" = 0 ] && [ "$(echo "$f2" | jget outnum)" = 0 ] || fail "$s: a funding output is not output 0"
  FIRST=$(echo "$f1" | jget txid); SECOND=$(echo "$f2" | jget txid)
  log "$s: funding locktimes: first $(b getrawtransaction "$FIRST" 1 | jget locktime), second $(b getrawtransaction "$SECOND" 1 | jget locktime), tip $(b getblockcount)"
  mine 1
  H=$(b getblockcount); HHASH=$(b getblockhash "$H")
  [ "$(b getblock "$HHASH" 1 | python3 -c 'import json,sys; print(",".join(json.load(sys.stdin)["tx"][1:]))')" = "$FIRST,$SECOND" ] \
    || { layout "$H" first="$FIRST" second="$SECOND"; fail "$s: block $H is not [first, second]"; }
  wait_until 90 both_normal "$s" || { channels "$s"; fail "$s: the channels did not reach CHANNELD_NORMAL"; }
  wait_until 60 t_at "$s" "$H" || fail "$s: t did not reach block $H"
  log "$s: $(layout "$H" first="$FIRST" second="$SECOND"); t before the reorganisation:"
  channels "$s"
}

# Replace block H by `generateblock` with the given transactions, then mine one block on top.
replace_h() {
  b invalidateblock "$HHASH"
  local txid json="["
  for txid in "$FIRST" "$SECOND"; do wait_until 10 b getmempoolentry "$txid" || fail "$txid is not back in the mempool"; done
  for txid in "$@"; do json+="\"$txid\","; done
  json="${json%,}]"
  b generateblock "$(one_off)" "$json" >/dev/null
  mine 1
}

# The soak's reorg(depth) as it was before #100, step for step (itest/soak/soak.py now mines the
# replacement blocks empty): the replaced blocks' transactions and the mempool's are
# kept, the first replaced block invalidated, `depth` blocks mined from the mempool to a one-off
# script, the kept transactions sent again, one block mined.
soak_reorg() {
  local depth=$1 height first h txid raw tx
  local -a txs=()
  height=$(b getblockcount); first=$(b getblockhash $((height - depth + 1)))
  for h in $(seq $((height - depth + 1)) "$height"); do
    while read -r raw; do txs+=("$raw"); done < <(b getblock "$(b getblockhash "$h")" 2 \
      | python3 -c 'import json,sys
for t in json.load(sys.stdin)["tx"][1:]: print(t["hex"])')
  done
  for txid in $(b getrawmempool | python3 -c 'import json,sys; print(" ".join(json.load(sys.stdin)))'); do
    raw=$(b getrawtransaction "$txid" 2>/dev/null) && txs+=("$raw")
  done
  b invalidateblock "$first"
  b generatetodescriptor "$depth" "$(one_off)" >/dev/null
  for tx in "${txs[@]}"; do b sendrawtransaction "$tx" >/dev/null 2>&1 || true; done
  mine 1
}

# A transaction of the miner's wallet with locktime 0 and 25 sat/vB: final at any height, and ahead of
# both funding transactions in a block template.
extra_tx() {
  local raw funded signed
  raw=$(b createrawtransaction '[]' "{\"$MADDR\":0.1}")
  funded=$(b -rpcwallet=miner -named fundrawtransaction hexstring="$raw" options='{"fee_rate":25}' | jget hex)
  signed=$(b -rpcwallet=miner signrawtransactionwithwallet "$funded" | jget hex)
  b sendrawtransaction "$signed"
}

# One scenario: set up, replace block H as `$2` says, see what t does.
scenario() {
  local s=$1 base=$2 mark before outcome E="" frames
  log "=== $s ==="
  setup "$s" "$base"
  mark=$(( $(wc -l < "$W/$s/t/log") + 1 ))
  before=$(fatal_count "$s"); frames=$(scid_map_aborts "$s")
  case $s in
    shift)
      E=$(extra_tx)
      [ "$(b getrawtransaction "$E" 1 | jget locktime)" = 0 ] || fail "shift: the extra transaction's locktime is not 0"
      [ "$(b getmempoolinfo | jget size)" -eq 1 ] || fail "shift: the mempool holds more than the extra transaction"
      soak_reorg 1 ;;
    swap) replace_h "$SECOND" "$FIRST" ;;
    holdout) replace_h "$SECOND" ;;
    same) replace_h "$FIRST" "$SECOND" ;;
    empty) replace_h ;;
  esac
  local tip; tip=$(b getblockcount)
  [ "$(b getblockhash "$H")" != "$HHASH" ] || fail "$s: block $H was not replaced"
  log "$s: new $(layout "$H" first="$FIRST" second="$SECOND" E="$E"); $(layout "$tip" first="$FIRST" second="$SECOND" E="$E")"
  log "$s: first now at $(where_is "$FIRST"), second at $(where_is "$SECOND")"
  outcome=$(await "$s" "$tip" "$before")
  log "$s: t $outcome; its log from the reorganisation on:"
  excerpt "$s" "$mark"
  if [ "$outcome" = aborted ]; then
    if [ "$(scid_map_aborts "$s")" -gt "$frames" ] && grep -q -F '(change_scid)' "$W/$s/t/log"; then
      outcome="aborted in channel_scid_map_add (change_scid)"
    fi
  else
    channels "$s"
  fi
  RESULT=$outcome
}

# --- the scenarios ----------------------------------------------------------------------------------
run_shift() {
  scenario shift 20000
  local first_result=$RESULT
  local tip mark before outcome
  tip=$(b getblockcount)

  log "shift: start t again, without the developer options"
  local frames
  mark=$(( $(wc -l < "$W/shift/t/log") + 1 )); before=$(fatal_count shift); frames=$(scid_map_aborts shift)
  log "shift: t starting at $(date -u +%H:%M:%S)"
  start_node shift t 20001 20011 || log "shift: lightningd's start exited non-zero"
  outcome=$(await shift "$tip" "$before")
  log "shift: restarted t $outcome; its log from the start on:"
  excerpt shift "$mark" 30
  if [ "$outcome" = aborted ] && [ "$(scid_map_aborts shift)" -gt "$frames" ]; then
    outcome="aborted in channel_scid_map_add again"
  fi

  log "shift: clear the ids of t's channels funded at block $H or above from its database, start t again"
  stop_node shift t
  python3 - "$W/shift/t/regtest/lightningd.sqlite3" "$H" <<'PY'
import sqlite3, sys
db = sqlite3.connect(sys.argv[1])
low = int(sys.argv[2]) << 40
for dbid, scid in db.execute("SELECT id, scid FROM channels WHERE scid >= ?", (low,)).fetchall():
    print("    channel dbid %d: scid %dx%dx%d cleared" % (dbid, scid >> 40, (scid >> 16) & 0xFFFFFF, scid & 0xFFFF))
db.execute("UPDATE channels SET scid = NULL WHERE scid >= ?", (low,))
db.commit()
PY
  local mark2 before2 fixed
  mark2=$(( $(wc -l < "$W/shift/t/log") + 1 )); before2=$(fatal_count shift)
  start_node shift t 20001 20011 "${DEV[@]}" || log "shift: lightningd's start exited non-zero"
  fixed=$(await shift "$tip" "$before2")
  if [ "$fixed" = "ran on" ]; then
    mine 2
    tip=$(b getblockcount)
    wait_until 60 t_at shift "$tip" || true
    sleep 5
    [ "$(fatal_count shift)" -gt "$before2" ] && fixed="aborted after the fix" || { alive shift t || fixed="died after the fix"; }
  fi
  log "shift: t after the fix: $fixed; its log from that start on:"
  excerpt shift "$mark2" 25
  channels shift || true
  log "shift: first at $(where_is "$FIRST"), second at $(where_is "$SECOND")"
  result shift "$first_result | restart: $outcome | after clearing the ids: $fixed"
  for n in t p1 p2; do stop_node shift "$n"; done
}
run_one() {
  scenario "$1" "$2"
  result "$1" "$RESULT"
  for n in t p1 p2; do stop_node "$1" "$n"; done
}

set +e
# A scenario that fails part-way leaves its nodes behind: stopped here.
stop_all() { for n in t p1 p2; do stop_node "$1" "$n"; done; }
( set -e; run_shift ); [ $? -eq 0 ] || { result shift "set-up or step failed (see above)"; stop_all shift; }
base=20100
for s in swap holdout same empty; do
  ( set -e; run_one "$s" "$base" ); [ $? -eq 0 ] || { result "$s" "set-up or step failed (see above)"; stop_all "$s"; }
  base=$((base + 100))
done
set -e

log "=== summary (lightningd $(lightningd --version)) ==="
ok=1
expect() { # scenario, expected result (a prefix)
  local got; got=$(cat "$W/$1.result" 2>/dev/null || echo "no result")
  if [[ "$got" == "$2"* ]]; then log "as expected  $1: $got"; else log "UNEXPECTED   $1: $got (expected: $2)"; ok=0; fi
}
expect shift "aborted in channel_scid_map_add (change_scid) | restart: aborted in channel_scid_map_add again | after clearing the ids: ran on"
expect swap "aborted in channel_scid_map_add"
expect holdout "aborted in channel_scid_map_add"
expect same "ran on"
expect empty "ran on"
[ "$ok" = 1 ] || fail "a scenario did not behave as described"
log "REPRODUCED: a depth-1 reorganisation that moves one of t's funding transactions onto the position of another of its channels aborts lightningd in channel_scid_map_add, and again at the next start"
