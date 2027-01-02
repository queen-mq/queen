#!/usr/bin/env bash
# txn.sh <queen|kafka> (controller): the transactions page's experiment again on its set: consume, transform, produce exactly
# once; 200 partitions, 10 messages a transaction, the offered rate doubling from 9,000 msg/s until one is not carried;
# then 1 and 100 messages a transaction, then 10,000 and 100,000 partitions at 9,000 msg/s. QueenMQ: dedup 3600 s,
# binary bodies (the Go client's), broker defaults. Kafka: the tuned pools, classic groups as published.
set -u
export BATCH=10   # every published point: 10 messages a request from the feeder (run.sh's own default is 100)
S=$1; [ $S = queen ] && H=/root/kvq/q/kafka-pulsar || H=/root/kvq/k/kafka-pulsar
. $H/hosts.env; log() { echo "[$(date -u +%H:%M:%S)] $*"; }
if [ $S = queen ]; then
  for h in "${B_PUB[@]}"; do ssh root@$h 'mkdir -p /root/qr' < /dev/null; scp -q /root/kvq/ctl/qr-shim.sh root@$h:/root/qr/qc.sh; ssh root@$h 'chmod +x /root/qr/qc.sh; printf "P=\$(cat /root/qr/pid1); top -H -b -n 1 -d 2 -p \$P | head -30\n" > /root/qr/thr.sh' < /dev/null; done
  export QBIN=/root/p3/bin/c62/queen QEXTRA="" LX="-dedup-window 3600 -txn-wire bin -push-wire bin -push-zstd -ack-counts -pop-frames"
else
  export KPROPS=num.io.threads=24,num.network.threads=12,num.replica.fetchers=12
  for h in "${B_PUB[@]}"; do ssh root@$h 'sysctl -qw vm.dirty_background_bytes=1073741824' < /dev/null; done
fi
for part in ${PARTS_OF:-C S W L B1 B2}; do
  case $part in
    C)  SYSTEMS=$S POINTS=C CEILING="9000 18000 36000 72000 144000 288000 576000" bash $H/txn/grid.sh ;;
    S)  SYSTEMS=$S POINTS=S bash $H/txn/grid.sh ;;
    W)  SYSTEMS=$S POINTS=W bash $H/txn/grid.sh ;;
    L)  SYSTEMS=$S POINTS=L bash $H/txn/grid.sh ;;
    B1) SYSTEMS=$S POINTS=B B_PARTS=10000 bash $H/txn/grid.sh ;;
    B2) SYSTEMS=$S POINTS=B B_PARTS=100000 bash $H/txn/grid.sh ;;
  esac > /root/kvq/txn-$S-$part.log 2>&1
  python3 $H/report/report.py --txn --csv $(ls -d $H/runs/txn/$S/*/ | grep -v partial | while read -r d; do [ -f $d/DONE ] && echo $d; done) > /root/kvq/txn-$S.csv 2>/dev/null
  for d in $H/runs/txn/$S/*/; do case $d in *partial*) ;; *) echo "$(basename $d): $([ -f $d/DONE ] && grep -E '^verifier:' $d/summary.txt | cut -c1-200 || echo FAILED $(tail -1 $d/FAILED 2>/dev/null))" ;; esac; done > /root/kvq/txn-$S.verdicts
  log "txn $S part $part DONE"; cat /root/kvq/txn-$S.verdicts; column -s, -t < /root/kvq/txn-$S.csv 2>/dev/null
done
