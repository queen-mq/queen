#!/usr/bin/env bash
# kafka.sh <part>... (controller, set k): the published Kafka points again, 4.3.1, XFS, thread pools 24/12/12, page cache
# written out from 1 GiB; a fresh cluster, a trimmed disk and an empty page cache for every point. Parts: 3m 1kb ceiling fsync share.
set -u
H=/root/kvq/k/kafka-pulsar; . $H/hosts.env; RUNS=$H/runs/kafka; SFX=${SFX:-v3}; DBB=${DBB:-1073741824}
KP=num.io.threads=24,num.network.threads=12,num.replica.fetchers=12
log() { echo "[$(date -u +%H:%M:%S)] $*"; }
prep() { for h in "${B_PUB[@]}"; do ssh root@$h "pgrep -f '[k]afka.Kafka' > /dev/null || { rm -rf /root/bench/data/kafka; fstrim /root/p3; sync; echo 3 > /proc/sys/vm/drop_caches; }; if [ $DBB = 0 ]; then sysctl -qw vm.dirty_background_ratio=5; else sysctl -qw vm.dirty_background_bytes=$DBB; fi" < /dev/null & done
  for h in "${L_PUB[@]}"; do ssh root@$h 'pkill -9 -x kload; true' < /dev/null & done; wait; }
pt() { # pt <tag> <rate> KEY=VAL... : up to two tries (a try that never loaded); returns 0 when carried
  local tag=$1 rate=$2 a; shift 2
  for a in "" -r; do
    prep; bash $H/kafka/run.sh $tag$a $rate TOPICS=1 "$@" > /root/kvq/k/last.log 2>&1
    if [ -f $RUNS/$tag$a/DONE ]; then L=$(python3 /root/kvq/ctl/row.py kafka $rate $RUNS/$tag$a $tag$a); log "kafka $L"; case "$L" in *" OK "*) return 0 ;; *) return 1 ;; esac; fi
    log "kafka $tag$a FAILED: $(tail -1 $RUNS/$tag$a/FAILED 2>/dev/null)"
    if ls $RUNS/$tag$a/loaders/l1/p0.json > /dev/null 2>&1; then L=$(python3 /root/kvq/ctl/row.py kafka $rate $RUNS/$tag$a $tag$a) && log "kafka $L"; return 1; fi
  done; return 1
}
shape() { case $1 in 10) echo "PARTITIONS=10 CONSUMERS=1" ;; 100) echo "PARTITIONS=100 CONSUMERS=11" ;; *) echo "PARTITIONS=$1 CONSUMERS=33" ;; esac
  [ $1 -ge 25000 ] && echo "READY_TIMEOUT=1800 GROUP_TIMEOUT=900s GOMEMLIMIT=9GiB"; }
for part in "$@"; do
  log "== kafka part $part"
  case $part in
    3m)  for p in 1000 10 100 10000 25000 50000 100000; do pt 1x$p-3000k-$SFX 3000000 $(shape $p) KPROPS=$KP; done ;;
    1kb) for p in 10 100 1000 10000 25000 50000 100000; do pt 1x$p-1000k-p1k-$SFX 1000000 $(shape $p) PAYLOAD=1024 KPROPS=$KP; done ;;
    ceiling) for r in 4000 5000 6000 7000 8000 10000; do pt 1x1000-${r}k-$SFX ${r}000 $(shape 1000) KPROPS=$KP || break; done ;;
    fsync) for p in 100 1000 10000; do pt 1x$p-3000k-$SFX-fsync 3000000 $(shape $p) KPROFILE=fsync KPROPS=$KP; done
           pt 1x1000-1000k-p1k-$SFX-fsync 1000000 $(shape 1000) PAYLOAD=1024 KPROFILE=fsync KPROPS=$KP ;;
    share) for p in 100 1000 10000; do pt 1x$p-3000k-$SFX-share 3000000 $(shape $p) GROUP_PROTOCOL=share KPROPS=$KP,group.share.max.size=300; done ;;
    again) for p in 1000 10000; do pt 1x$p-3000k-$SFX-fsync 3000000 $(shape $p) KPROFILE=fsync KPROPS=$KP; done   # the points that moved during their run, once more
           pt 1x10000-1000k-p1k-$SFX 1000000 $(shape 10000) PAYLOAD=1024 KPROPS=$KP; pt 1x1000-10000k-$SFX 10000000 $(shape 1000) KPROPS=$KP ;;
    fs) for p in 10 100 1000 10000; do pt 1x$p-3000k-$SFX 3000000 $(shape $p) KPROPS=$KP; done ;;   # after refs.sh; SFX names the filesystem
  esac
  log "== kafka part $part DONE"
done
