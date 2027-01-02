#!/usr/bin/env bash
# queen.sh <prefix> <dedup seconds> <part>... (controller, set q): the published QueenMQ points again with the broker /root/p3/bin/c62
# (namespaces c62fbed09): grid3.sh, a fresh cluster, a trimmed disk and an empty page cache a point, 70 s of load,
# completed messages kept 1,800 s, binary push with zstd, framed pops. Parts: 3m 1kb ceiling.
set -u
PFX=$1; export DEDUP=$2; shift 2
S=/root/kvq/q/queen/scripts; R=/root/kvq/q/queen/runs; mkdir -p $R
export QBIN=c62 DUR=70 OUTF=grid-$PFX.jsonl
log() { echo "[$(date -u +%H:%M:%S)] $*"; }
pt() { # pt <name> <partitions> <rate> [payload]
  local n=$1 p=$2 r=$3; export PAYLOAD=${4:-256} EXTRA_ENV=""; [ $p -ge 10000000 ] && EXTRA_ENV=QUEEN_CONSUME_IDLE_UNLOAD_S=30
  PFX=$PFX-$n RATES=$r bash $S/grid3.sh $p > /root/kvq/q/last.log 2>&1
  L=$(python3 /root/kvq/ctl/row.py queen $r $R/$PFX-$n-p$p-r$r/$r $PFX-$n-p$p-r$r); log "queen $L"
  case "$L" in *" OK "*) return 0 ;; *) return 1 ;; esac
}
for part in "$@"; do
  log "== queen $PFX (dedup ${DEDUP}s) part $part"
  case $part in
    3m)  for p in 1000 10 100 10000 50000 100000 1000000 10000000; do pt 3m $p 3000000; done ;;
    1kb) for p in 10 100 1000 10000 100000 1000000 10000000; do pt 1kb $p 1000000 1024; done ;;
    ceiling) for r in 3500000 4000000 4500000 5000000 5500000 6000000; do pt max 1000 $r || pt max2 1000 $r || break; done ;;
  esac
  log "== queen $PFX part $part DONE"
done
