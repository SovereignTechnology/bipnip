#!/usr/bin/env bash
# The soak's reorg fault against a real regtest bitcoind (#82), in a throwaway Kata VM with network:
#
#   kata-run --cwd ~/Projects/bipnip --net -- bash itest/soak/test-reorg.sh
#
# Starts the soak's sha256-pinned bitcoind with no peers and runs test_reorg.py: a payment whose
# locktime is the tip, as Core Lightning funds its channels, must come through the soak's reorg as
# through a real one, from a replaced block and from the mempool alike.

set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
LN=$HERE/../ln
W=${REORG_WORK:-/tmp/bipnip-reorg-test}
# soak.py takes its bitcoin-cli as one string (shlex), so the path stays plain.
[[ "$W" =~ ^/[A-Za-z0-9/._-]+$ ]] || { echo "REORG_WORK must be a plain absolute path"; exit 1; }
rm -rf "$W"
mkdir -p "$W/bin" "$W/btc" "$W/dl"
. "$LN/cache.sh"   # $C and fetch: downloads kept between runs

BTC_V=$(sed -n 's/^BTC_V=//p' "$HERE/run-soak.sh")
BTC_SHA=$(sed -n 's/^BTC_SHA=//p' "$HERE/run-soak.sh")
[[ "$BTC_V" =~ ^[0-9.]+$ && "$BTC_SHA" =~ ^[0-9a-f]{64}$ ]] || { echo "no bitcoind pin in run-soak.sh"; exit 1; }
fetch "https://bitcoincore.org/bin/bitcoin-core-$BTC_V/bitcoin-$BTC_V-x86_64-linux-gnu.tar.gz" "$BTC_SHA" "$W/dl/btc.tgz"
tar xzf "$W/dl/btc.tgz" -C "$W/dl"
cp "$W/dl/bitcoin-$BTC_V/bin/"{bitcoind,bitcoin-cli} "$W/bin/"

cat > "$W/btc/bitcoin.conf" <<'CONF'
regtest=1
server=1
fallbackfee=0.0002
[regtest]
connect=0
listen=0
dnsseed=0
rpcport=18543
rpcbind=127.0.0.1
rpcallowip=127.0.0.1
CONF
BCLI=("$W/bin/bitcoin-cli" "-datadir=$W/btc")   # cookie auth: no password in the conf
"$W/bin/bitcoind" -datadir="$W/btc" >/dev/null &
BTC_PID=$!
# Stopped over RPC, then waited for: a run started right after this one wipes the same directory.
trap '"${BCLI[@]}" stop >/dev/null 2>&1 || true; wait "$BTC_PID" 2>/dev/null || true' EXIT
for _ in $(seq 60); do "${BCLI[@]}" getblockcount >/dev/null 2>&1 && break; sleep 1; done
"${BCLI[@]}" -named createwallet wallet_name=miner >/dev/null

REORG_WORK="$W" REORG_BCLI="${BCLI[*]}" python3 "$HERE/test_reorg.py"
