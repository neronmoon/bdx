#!/usr/bin/env bash
# Ramp the crawler up step by step on a fresh server, with a watchdog.
# Runs ON the server (copy next to bdx-crawler). Each step: crawler for STEP_SECS at the given pps
# inside a systemd scope with memory/CPU caps; every 2 s the watchdog pings outside hosts and checks
# free memory. 3 failed pings in a row or low memory -> kill the crawler and stop the ladder.
# Usage: ladder.sh [STEP_SECS] PPS1 PPS2 ...      e.g. ladder.sh 30 1000 2000 5000
# Env: FLAGS (protocol flags, default: plain TCP only), CONC (meta-conc, default pps/4), TAG (output name prefix),
#      GUARD (kernel cap on outgoing TCP SYN and uTP SYN per second each, default 1200; 0 = off).
# The kernel guard (nftables, table inet bdxguard) is a backstop for the crawler's own --dial-rate:
# a bug that dials too fast gets its extra SYNs dropped instead of the IP null-routed.
# Output: data/ladder/<pps>.log (crawler log), data/ladder/summary.txt (one line per step).
set -u
cd "$(dirname "$0")"
SECS=${1:-30}; shift || true
STEPS=("${@:-1000 2000 5000}")
OUT=data/ladder; mkdir -p "$OUT"
ulimit -n 65535
IF=$(ip route show default | awk '{print $5; exit}')
rx() { cat /sys/class/net/$IF/statistics/rx_bytes; }
tx() { cat /sys/class/net/$IF/statistics/tx_bytes; }
cpu() { awk '/^cpu /{print $2+$3+$4+$6+$7+$8, $5}' /proc/stat; }  # busy idle (jiffies)
online() { ping -c1 -W2 8.8.8.8 >/dev/null 2>&1 || ping -c1 -W2 1.1.1.1 >/dev/null 2>&1; }
guard_setup() {
  local r=${GUARD:-1200}
  nft delete table inet bdxguard 2>/dev/null
  [ "$r" = 0 ] && return
  nft -f - <<NFT
table inet bdxguard {
  chain out {
    type filter hook output priority 0; policy accept;
    tcp flags & (syn | ack) == syn limit rate over $r/second burst 100 packets counter drop
    udp sport 51413 @th,64,8 0x41 limit rate over $r/second burst 100 packets counter drop
  }
}
NFT
}
guard_drops() { nft list table inet bdxguard 2>/dev/null | grep -o 'packets [0-9]*' | awk '{s+=$2} END{print s+0}'; }
memavail_mb() { awk '/MemAvailable/{print int($2/1024)}' /proc/meminfo; }

guard_setup
for pps in ${STEPS[@]}; do
  if ! online; then echo "ABORT before $pps: offline" | tee -a $OUT/summary.txt; exit 1; fi
  conc=${CONC:-$(( pps / 4 ))}; [ $conc -lt 200 ] && conc=200
  name="${TAG:-}$pps"
  r0=$(rx); t0=$(tx); read b0 i0 < <(cpu); g0=$(guard_drops)
  systemd-run --scope --quiet -p MemoryMax=900M -p MemorySwapMax=0 -p CPUQuota=85% --unit="bdx-ladder-$name-$$" \
    ./bdx-crawler --duration "$SECS" --pps "$pps" --gp-share 0.7 --meta-conc "$conc" \
      ${FLAGS:---near 0 --utp 0 --pex 0 --mse 0} --nodes data/nodes.txt \
      --out "$OUT/$name.tsv" --meta-out "$OUT/$name.meta.jsonl" > "$OUT/$name.log" 2>&1 &
  pid=$!
  fails=0; reason=ok; minmem=99999
  while kill -0 $pid 2>/dev/null; do
    sleep 2
    m=$(memavail_mb); [ $m -lt $minmem ] && minmem=$m
    if online; then fails=0; else fails=$((fails+1)); fi
    if [ $fails -ge 3 ]; then reason=OFFLINE; pkill -f "bdx-crawler --duration" ; break; fi
    if [ $m -lt 300 ]; then reason=LOWMEM; pkill -f "bdx-crawler --duration"; break; fi
  done
  wait $pid 2>/dev/null
  r1=$(rx); t1=$(tx); read b1 i1 < <(cpu)
  busy=$(( (b1-b0)*100 / ((b1-b0)+(i1-i0)+1) ))
  sum=$(grep -o 'SUMMARY.*' "$OUT/$name.log" | tail -1 | grep -oE '"(meta_per_s|resp_ratio|unique_ih|cpu_s|meta_ok)":[0-9.]+' | tr '\n' ' ')
  line="${TAG:-}pps=$pps conc=$conc $reason rx=$(( (r1-r0)*8/SECS/1000000 ))Mbit/s tx=$(( (t1-t0)*8/SECS/1000000 ))Mbit/s cpu_busy=${busy}% minmem=${minmem}MB guard_drops=$(( $(guard_drops) - g0 )) $sum"
  echo "$line" | tee -a $OUT/summary.txt
  [ "$reason" != ok ] && exit 1
  sleep 20   # let the network settle; the next step re-checks connectivity first
done
echo DONE | tee -a $OUT/summary.txt
