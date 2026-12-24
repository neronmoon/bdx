#!/usr/bin/env bash
# Protocol self-test of crawler/ against real libtorrent clients on localhost: PASS/FAIL per feature.
# Usage: exp/06-peer-reach/selftest.sh
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$ROOT"
cargo build --release --quiet --manifest-path crawler/Cargo.toml || exit 1
BIN=crawler/target/release/bdx-crawler
TMP="$(mktemp -d)"
trap 'kill $SW 2>/dev/null; rm -rf "$TMP"' EXIT
mkfifo "$TMP/ctl"
/usr/bin/python3 -W ignore exp/06-peer-reach/local_swarm.py "$TMP" < "$TMP/ctl" > "$TMP/swarm.out" 2>&1 &
SW=$!
exec 3> "$TMP/ctl"   # keeps the swarm's stdin open; "connect a|e PORT" lines go here
for _ in $(seq 150); do grep -q "^{" "$TMP/swarm.out" && break; sleep 0.2; done
INFO="$(grep -m1 "^{" "$TMP/swarm.out")"
[ -n "$INFO" ] || { echo "FAIL swarm: $(cat "$TMP/swarm.out")"; exit 1; }
IH=$(echo "$INFO" | /usr/bin/python3 -c 'import json,sys; print(json.load(sys.stdin)["ih"])')
A=$(echo "$INFO" | /usr/bin/python3 -c 'import json,sys; print(json.load(sys.stdin)["a"])')
E=$(echo "$INFO" | /usr/bin/python3 -c 'import json,sys; print(json.load(sys.stdin)["e"])')
echo "swarm: $INFO"
fails=0
check() { # name, jq-like python condition on PROBE dict, probe args...
  local name="$1" cond="$2"; shift 2
  local out; out="$($BIN probe --ih "$IH" "$@" 2>/dev/null | grep PROBE)"
  if echo "$out" | /usr/bin/python3 -c "import json,sys; p=json.load(sys.stdin)['PROBE']; s=p['peer']; sys.exit(0 if ($cond) else 1)" 2>/dev/null; then
    echo "PASS $name"
  else
    echo "FAIL $name: $out"; fails=$((fails+1))
  fi
}
check tcp            "p['ok'] and s['ok_tcp']==1"                 --peers 127.0.0.1:$A --utp 0
check utp            "p['ok'] and s['ok_utp']==1"                 --peers 127.0.0.1:$A --utp 2
check race           "p['ok']"                                    --peers 127.0.0.1:$A --utp 1
check dead-then-good "p['ok'] and s['conn_fail']>=1"              --peers 127.0.0.1:1,127.0.0.1:$A --par 1 --utp 1
check pex+holepunch  "p['ok'] and s['pex_sessions']>=1 and s['hp_rdv']>=1 and s['hp_ok']>=1" \
                     --peers 127.0.0.1:$A --utp 2 --hp 1 --hp-wait-ms 6000 --settle-ms 3000
check mse-plain-dropped "not p['ok'] and s['f_handshake']>=1"     --peers 127.0.0.1:$E --utp 0 --mse 0 --fetch-secs 4
check mse-fallback   "p['ok'] and s['ok_mse']==1"                 --peers 127.0.0.1:$E --utp 0 --mse 1
check mse-over-utp   "p['ok'] and s['ok_mse']==1 and s['ok_utp']==1" --peers 127.0.0.1:$E --utp 2 --mse 2
check tcp-v6         "p['ok'] and s['ok_tcp']==1 and s['ok_v6']==1" --peers "[::1]:$A" --utp 0 --ipv6 1
check utp-v6         "p['ok'] and s['ok_utp']==1 and s['ok_v6']==1" --peers "[::1]:$A" --utp 2 --ipv6 1
check dial-rate      "p['ok'] and s['dial_wait']>=1"              --peers 127.0.0.1:1,127.0.0.1:2,127.0.0.1:$A --par 3 --utp 0 --dial-rate 5
# trap: a seed dials our listening port, we take the metadata from it (A: plain TCP, E: uTP + forced MSE)
trap_check() { # name, seed, python condition on TRAP dict
  local name="$1" seed="$2" cond="$3" port out
  port=$(/usr/bin/python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1])')
  $BIN trap --ih "$IH" --trap-port "$port" --secs 15 --utp 1 > "$TMP/trap.out" 2>/dev/null &
  local tp=$!
  for _ in $(seq 50); do grep -q LISTENING "$TMP/trap.out" && break; sleep 0.1; done
  echo "connect $seed $port" >&3
  wait $tp
  out="$(grep TRAP "$TMP/trap.out")"
  if echo "$out" | /usr/bin/python3 -c "import json,sys; t=json.load(sys.stdin)['TRAP']; s=t['trap']; sys.exit(0 if ($cond) else 1)" 2>/dev/null; then
    echo "PASS $name"
  else
    echo "FAIL $name: $out"; fails=$((fails+1))
  fi
}
trap_check trap-tcp-plain a "t['ok'] and s['in_tcp']>=1 and s['in_plain']>=1"
trap_check trap-utp-mse   e "t['ok'] and s['in_utp']>=1 and s['in_mse']>=1"
# WebTorrent: a node WebTorrent seed + local WebSocket tracker (npm deps in wt-peer/)
if [ -d exp/06-peer-reach/wt-peer/node_modules/webtorrent ]; then
  (cd exp/06-peer-reach/wt-peer && exec node seed.js 40 > "$TMP/wt.out" 2>&1) &
  WTP=$!
  for _ in $(seq 100); do grep -q "^{" "$TMP/wt.out" && break; sleep 0.2; done
  WIH=$(grep -m1 "^{" "$TMP/wt.out" | /usr/bin/python3 -c 'import json,sys; print(json.load(sys.stdin)["ih"])')
  WTR=$(grep -m1 "^{" "$TMP/wt.out" | /usr/bin/python3 -c 'import json,sys; print(json.load(sys.stdin)["tracker"])')
  IH="$WIH" check webtorrent "p['ok'] and s['ok_wt']==1" --peers "" --wt "$WTR" --wt-local 1 --fetch-secs 1
  kill $WTP 2>/dev/null
else
  echo "SKIP webtorrent (cd exp/06-peer-reach/wt-peer && npm install && npm install-scripts approve node-datachannel)"
fi
echo "fails=$fails"
exit $fails
