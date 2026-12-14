#!/usr/bin/env bash
# What LND (the release run-lnd.sh pins) says of a channel that a lease watches, where that can mislead the
# watch (#104). In a throwaway Kata VM with network, as root:
#
#   kata-run --cwd ~/Projects/bipnip --net -- bash itest/ln/lnd-reorg-watch.sh
#
# One regtest bitcoind (txindex) with no peers and two LND nodes: alice opens private channels to bob.
#
#   moved         a channel is active; its funding block H and the two above it are replaced by empty
#                 blocks (the soak's reorg since #103), and the funding tx confirms again at H+3. Shown:
#                 the height in the channel's short channel id, where the wallet and bitcoind put the
#                 funding tx, and what that makes of a count of confirmations from the id; and whether
#                 the block the id names still holds the funding tx, beside the block LND's chain RPC
#                 (ChainKit, all a node that did not fund the channel can ask: #106) names there.
#   remote-force  bob closes a channel on chain while alice's node is up. Shown, before the close confirms
#                 and at 1, 2, 3 and 4 confirmations: whether alice still lists it as open, and where else
#                 it appears (pending, closed).
#   remote-coop   the same for a close bob starts cooperatively.
#
# Prints one VIEW line per look, then a RESULT line per thing the lease watch relies on (#104), and exits 0
# when LND still does all that v0.21.5 was seen to do: it keeps a moved channel's short channel id while
# its wallet follows the funding tx, its chain RPC names bitcoind's blocks (so the peer, with no wallet
# record, can find the funding tx itself), and lists a channel its peer closed on chain, open and active, until
# the close has three confirmations (LndBackend::close_lag_blocks is 2), then gives the close height. Any
# other exit: read the RESULT lines; a changed answer can be a fixed LND (the lag can then shrink) or a
# step that failed. Every key here is a throwaway regtest value inside the VM; nothing printed is a
# credential.

set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
W=${ITEST_WORK:-/tmp/bipnip-lnd-reorg}
[[ "$W" =~ ^/[A-Za-z0-9/._-]+$ ]] || { echo "ITEST_WORK must be a plain absolute path"; exit 1; }
rm -rf "$W"; mkdir -p "$W"/{dl,bin,btc}
. "$HERE/cache.sh"   # $C and fetch: downloads kept between runs
log() { printf '[watch %s] %s\n' "$(date -u +%H:%M:%S)" "$*"; }
fail() { log "FAIL: $*"; exit 1; }
jget() { python3 -c 'import json,sys
d=json.load(sys.stdin)
for k in sys.argv[1:]: d=d[k]
print(d)' "$@"; }
wait_until() { local secs=$1; shift; local t=0; until "$@" >/dev/null 2>&1; do sleep 1; t=$((t+1)); [ "$t" -lt "$secs" ] || return 1; done; }

pin() { sed -n "s/^$1=//p" "$HERE/run-lnd.sh"; }
BTC_V=$(pin BTC_V); BTC_SHA=$(pin BTC_SHA); LND_V=$(pin LND_V); LND_SHA=$(pin LND_SHA)
[[ "$BTC_V" =~ ^[0-9.]+$ && "$BTC_SHA" =~ ^[0-9a-f]{64}$ ]] || fail "no bitcoind pin in run-lnd.sh"
[[ "$LND_V" =~ ^v[0-9.]+-beta$ && "$LND_SHA" =~ ^[0-9a-f]{64}$ ]] || fail "no LND pin in run-lnd.sh"

log "tools"
export DEBIAN_FRONTEND=noninteractive
if ! command -v python3 >/dev/null || ! command -v curl >/dev/null; then
  apt-get update -qq
  apt-get install -y -qq python3 curl ca-certificates >/dev/null
fi

log "downloads (sha256-pinned): bitcoind $BTC_V, LND $LND_V"
fetch "https://bitcoincore.org/bin/bitcoin-core-$BTC_V/bitcoin-$BTC_V-x86_64-linux-gnu.tar.gz" "$BTC_SHA" "$W/dl/btc.tgz"
fetch "https://github.com/lightningnetwork/lnd/releases/download/$LND_V/lnd-linux-amd64-$LND_V.tar.gz" "$LND_SHA" "$W/dl/lnd.tgz"
tar xzf "$W/dl/btc.tgz" -C "$W/dl"; cp "$W/dl/bitcoin-$BTC_V/bin/"{bitcoind,bitcoin-cli} "$W/bin/"
tar xzf "$W/dl/lnd.tgz" -C "$W/dl"; cp "$W/dl/lnd-linux-amd64-$LND_V/"{lnd,lncli} "$W/bin/"
export PATH=$W/bin:$PATH

log "bitcoind regtest"
# A password made for this run only, for bitcoind and both nodes.
RPC_PASS=$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')
cat > "$W/btc/bitcoin.conf" <<CONF
regtest=1
server=1
txindex=1
fallbackfee=0.0002
[regtest]
rpcuser=itest
rpcpassword=$RPC_PASS
rpcport=18443
rpcbind=127.0.0.1
rpcallowip=127.0.0.1
zmqpubrawblock=tcp://127.0.0.1:28332
zmqpubrawtx=tcp://127.0.0.1:28333
CONF
bitcoind -datadir="$W/btc" -daemon
BCLI="bitcoin-cli -datadir=$W/btc"
wait_until 60 $BCLI getblockchaininfo
$BCLI createwallet miner >/dev/null
MADDR=$($BCLI -rpcwallet=miner getnewaddress)
$BCLI generatetoaddress 101 "$MADDR" >/dev/null

declare -A RPC=([alice]=10009 [bob]=10010) REST=([alice]=8081 [bob]=8082) P2P=([alice]=9735 [bob]=9736)
for n in alice bob; do
  mkdir -p "$W/$n"
  lnd --lnddir="$W/$n" --bitcoin.regtest --bitcoin.node=bitcoind \
    --bitcoind.rpchost=127.0.0.1:18443 --bitcoind.rpcuser=itest --bitcoind.rpcpass="$RPC_PASS" \
    --bitcoind.zmqpubrawblock=tcp://127.0.0.1:28332 --bitcoind.zmqpubrawtx=tcp://127.0.0.1:28333 \
    --noseedbackup --rpclisten=127.0.0.1:${RPC[$n]} --restlisten=127.0.0.1:${REST[$n]} \
    --listen=127.0.0.1:${P2P[$n]} --alias="$n" --trickledelay=1000 > "$W/$n/lnd.log" 2>&1 &
done
lnc() { local n=$1; shift; lncli --lnddir="$W/$n" --network=regtest --rpcserver=127.0.0.1:${RPC[$n]} "$@"; }
at_tip() { # $1 node: synced, and at bitcoind's tip
  local tip; tip=$($BCLI getblockcount)
  lnc "$1" getinfo | python3 -c 'import json,sys
d=json.load(sys.stdin); sys.exit(0 if d["synced_to_chain"] and d["block_height"]==int(sys.argv[1]) else 1)' "$tip"
}
settle() { for n in alice bob; do wait_until 120 at_tip "$n" || fail "$n did not reach the tip"; done; sleep 3; }
mine() { $BCLI generatetoaddress "$1" "$MADDR" >/dev/null; settle; }
settle

log "fund alice"
$BCLI -rpcwallet=miner sendtoaddress "$(lnc alice newaddress p2wkh | jget address)" 5 >/dev/null
mine 6
BOB=$(lnc bob getinfo | jget identity_pubkey)
lnc alice connect "$BOB@127.0.0.1:${P2P[bob]}" >/dev/null

# Opens a private 400000 sat channel alice -> bob, confirms it, waits until alice lists it active; prints
# its outpoint.
open_channel() {
  local tx point
  tx=$(lnc alice openchannel --node_key "$BOB" --local_amt 400000 --private | jget funding_txid)
  mine 1
  active() { lnc alice listchannels | python3 -c 'import json,sys
sys.exit(0 if any(c["channel_point"].startswith(sys.argv[1]) and c["active"] for c in json.load(sys.stdin)["channels"]) else 1)' "$1"; }
  wait_until 60 active "$tx" || fail "channel $tx never active"
  point=$(lnc alice listchannels | python3 -c 'import json,sys
print(next(c["channel_point"] for c in json.load(sys.stdin)["channels"] if c["channel_point"].startswith(sys.argv[1])))' "$tx")
  echo "$point"
}

# What the block at the height in node $1's short channel id for channel $2 (outpoint) holds at the id's
# transaction index, as bitcoind says, and whether LND's chain RPC (ChainKit, what a node that did not fund
# the channel can ask: #106) names the same block at that height. Prints one line of fields; "-" when the
# node does not list the channel.
scid_block() {
  local n=$1 point=$2 scid h idx lnd_hash btc_hash
  scid=$(lnc "$n" listchannels | python3 -c 'import json,sys
c = [c for c in json.load(sys.stdin)["channels"] if c["channel_point"] == sys.argv[1]]
print(next((str(c[0][k]) for k in ("scid", "chan_id", "scid_str") if c and str(c[0].get(k, "")).isdigit()), "0"))' "$point")
  if [ "$scid" = 0 ]; then echo "scid_block=- chainkit=-"; return; fi
  h=$(( scid >> 40 )); idx=$(( (scid >> 16) & 0xffffff ))
  btc_hash=$($BCLI getblockhash "$h")
  lnd_hash=$(lnc "$n" chain getblockhash "$h" 2> "$W/v-chainkit.err" | jget block_hash 2>> "$W/v-chainkit.err" || true)
  $BCLI getblock "$btc_hash" 1 | python3 -c 'import json,sys
txs = json.load(sys.stdin)["tx"]; idx = int(sys.argv[2])
held = idx < len(txs) and txs[idx] == sys.argv[1]
print("scid_block=" + ("holds_funding" if held else "OTHER"), end=" ")' "${point%%:*}" "$idx"
  # The hash's bytes come in the chain's internal order (the reverse of bitcoind's) or, if lncli turns
  # them round, in bitcoind's: either names the same block.
  if [ -z "$lnd_hash" ]; then echo "chainkit=ERROR($(tr '\n' ' ' < "$W/v-chainkit.err" | cut -c1-160))"
  elif [ "$lnd_hash" = "$btc_hash" ]; then echo "chainkit=agrees(display-order)"
  elif [ "$(python3 -c 'import sys; print(bytes.fromhex(sys.argv[1])[::-1].hex())' "$lnd_hash")" = "$btc_hash" ]; then
    echo "chainkit=agrees(internal-order)"
  else echo "chainkit=DIFFERS"; fi
}

# One look at the channel $3 (outpoint) from node $2, labelled $1: what each of LND's lists says of it,
# beside where bitcoind has its funding tx and whether its funding output is spent.
view() {
  local label=$1 n=$2 point=$3 tip
  tip=$($BCLI getblockcount)
  lnc "$n" listchannels > "$W/v-open.json"
  lnc "$n" pendingchannels > "$W/v-pending.json"
  lnc "$n" closedchannels > "$W/v-closed.json"
  lnc "$n" listchaintxns > "$W/v-txns.json"
  $BCLI getrawtransaction "${point%%:*}" true > "$W/v-fund.json"
  { $BCLI gettxout "${point%%:*}" "${point##*:}" true || true; } > "$W/v-utxo.json"
  scid_block "$n" "$point" > "$W/v-scid.txt"
  python3 - "$label" "$n" "$point" "$tip" "$W" <<'PY' | tee -a "$W/views.txt"
import json, sys
label, node, point, tip, w = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4]), sys.argv[5]
txid = point.split(":")[0]
load = lambda name: json.load(open(f"{w}/{name}"))
out = [f"VIEW {label} node={node} tip={tip}"]
fund = load("v-fund.json")
real = tip - fund["confirmations"] + 1 if fund.get("confirmations") else None
out.append(f"funding_height(bitcoind)={real}")
utxo = open(f"{w}/v-utxo.json").read().strip()
out.append("funding_output=" + ("unspent" if utxo else "SPENT"))
chans = [c for c in load("v-open.json")["channels"] if c["channel_point"] == point]
if chans:
    c = chans[0]
    # lncli prints the short channel id under a name that changed between releases: take the first
    # decimal one (the gRPC field the backend reads is the uint64 chan_id).
    scid = next((str(c[k]) for k in ("scid", "chan_id", "scid_str") if str(c.get(k, "")).isdigit()), "0")
    h = int(scid) >> 40
    out.append(f"listchannels=LISTED active={c['active']} scid_height={h} confs_from_scid={tip - h + 1 if 0 < h <= tip else 0} flags={c.get('chan_status_flags')}")
else:
    out.append("listchannels=absent")
pend = load("v-pending.json")
for key in ("pending_open_channels", "waiting_close_channels", "pending_force_closing_channels", "pending_closing_channels"):
    for p in pend.get(key) or []:
        if (p.get("channel") or {}).get("channel_point") == point:
            extra = {k: p[k] for k in ("closing_txid", "limbo_balance", "maturity_height", "blocks_til_maturity") if k in p}
            out.append(f"pending:{key} {json.dumps(extra)}")
closed = [c for c in load("v-closed.json")["channels"] if c["channel_point"] == point]
if closed:
    c = closed[0]
    out.append(f"closedchannels=LISTED close_height={c.get('close_height')} type={c.get('close_type')} initiator={c.get('close_initiator')}")
else:
    out.append("closedchannels=absent")
txs = [t for t in load("v-txns.json")["transactions"] if t["tx_hash"] == txid]
out.append("wallet_tx=" + (f"block_height={txs[0].get('block_height')} confs={txs[0].get('num_confirmations')}" if txs else "absent"))
out.append(open(f"{w}/v-scid.txt").read().strip())
print(" | ".join(out))
PY
}

lndlog() { # $1 node, $2 outpoint: what its log says of that channel since the mark $3 (a line count)
  # Diagnostics only: a log with no such line must not stop the script before its RESULT checks.
  { tail -n "+$3" "$W/$1/lnd.log" | grep -F "${2%%:*}" | grep -E 'FNDG|CNCT|NTFN|BTWL|HSWC' \
    | sed "s/${2%%:*}/<funding>/g" | cut -c1-220 | head -20 | sed 's/^/  LOG /'; } || true
}

# --- moved ------------------------------------------------------------------------------------------
log "moved: a reorg moves an active channel's funding tx up three blocks"
P1=$(open_channel)
H=$(( $($BCLI getblockcount) ))
mine 2
view "moved:before" alice "$P1"
view "moved:before" bob "$P1"
MARK=$(wc -l < "$W/alice/lnd.log")
$BCLI invalidateblock "$($BCLI getblockhash "$H")"
for _ in 1 2 3; do $BCLI generateblock "$MADDR" '[]' >/dev/null; done
$BCLI getrawmempool | grep -q "${P1%%:*}" || fail "the funding tx is not back in the mempool"
mine 1
view "moved:after" alice "$P1"
view "moved:after" bob "$P1"
mine 3
view "moved:after+3" alice "$P1"
view "moved:after+3" bob "$P1"
lndlog alice "$P1" "$MARK"

# --- remote-force -----------------------------------------------------------------------------------
log "remote-force: bob closes the moved channel on chain"
MARK=$(wc -l < "$W/alice/lnd.log")
lnc bob closechannel --force --funding_txid "${P1%%:*}" --output_index "${P1##*:}" >/dev/null
settle
view "remote-force:mempool" alice "$P1"
for k in 1 2 3 4; do
  mine 1
  if [ "$k" = 1 ]; then CF=$($BCLI getblockcount); fi
  view "remote-force:+$k" alice "$P1"
done
lndlog alice "$P1" "$MARK"

# --- remote-coop ------------------------------------------------------------------------------------
log "remote-coop: a fresh channel, closed cooperatively by bob"
P2=$(open_channel)
mine 2
MARK=$(wc -l < "$W/alice/lnd.log")
lnc bob closechannel --funding_txid "${P2%%:*}" --output_index "${P2##*:}" >/dev/null
settle
view "remote-coop:mempool" alice "$P2"
for k in 1 2 3 4; do
  mine 1
  if [ "$k" = 1 ]; then CC=$($BCLI getblockcount); fi
  view "remote-coop:+$k" alice "$P2"
done
lndlog alice "$P2" "$MARK"

# --- what the watch relies on -------------------------------------------------------------------------
DIFFS=0
expect() { # $1 label, $2 node, $3 regex the VIEW line must match, $4 what that means
  local line
  line=$(grep -F "VIEW $1 node=$2 " "$W/views.txt" | head -1 || true)
  if [[ "$line" =~ $3 ]]; then
    log "RESULT ok   $1 ($2): $4"
  else
    log "RESULT DIFF $1 ($2): expected $4"
    DIFFS=$((DIFFS + 1))
  fi
}
M=$((H + 3))
expect "moved:after+3" alice "funding_height\(bitcoind\)=$M .*scid_height=$H .*wallet_tx=block_height=$M " \
  "the channel id keeps block $H, the wallet follows the funding tx to $M"
expect "moved:after+3" bob "funding_height\(bitcoind\)=$M .*scid_height=$H .*wallet_tx=absent" \
  "the peer keeps block $H too, and has no wallet record of the funding tx"
expect "moved:before" bob "scid_block=holds_funding chainkit=agrees" \
  "before the reorg, the id's block holds the funding tx at its index; LND's chain RPC names that block"
expect "moved:after+3" bob "scid_block=OTHER chainkit=agrees" \
  "after it, the id's block does not hold the funding tx: LND's chain RPC lets the peer see its id is stale"
expect "remote-force:+1" alice "funding_output=SPENT .*listchannels=LISTED active=True" \
  "a close by the peer confirmed in $CF: still listed, open and active"
expect "remote-force:+2" alice "funding_output=SPENT .*listchannels=LISTED active=True" \
  "a block later: still listed, open and active"
expect "remote-force:+3" alice "listchannels=absent .*pending:pending_force_closing_channels" \
  "at the close's third confirmation: gone from the list, pending"
expect "remote-force:+4" alice "closedchannels=LISTED close_height=$CF " \
  "a block later: closed, at height $CF"
expect "remote-coop:mempool" alice "listchannels=absent .*pending:waiting_close_channels" \
  "a cooperative close by the peer: gone from the list as soon as it is sent"
expect "remote-coop:+4" alice "closedchannels=LISTED close_height=$CC " \
  "and later closed, at height $CC"
if [ "$DIFFS" -ne 0 ]; then
  log "$DIFFS RESULT line(s) differ from what LND $LND_V was first seen to do: see above"
  exit 1
fi
log "done: LND $LND_V behaves as the lease watch expects"
