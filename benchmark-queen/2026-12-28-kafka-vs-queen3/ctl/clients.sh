#!/usr/bin/env bash
# clients.sh <facade|native|kafka> (controller): the Kafka clients page's points again: 200 partitions at 300k, 600k, 1M, 1.5M, 2M msg/s,
# then 1M on 10,000, 50,000 and 100,000 partitions; 256 B, 100 a request. facade = franz-go against QueenMQ's Kafka door
# (classic groups, dedup window 900 s = the door's default), native = qload (dedup 3600 s), kafka = Kafka 4.3.1 itself.
set -u
M=$1; H=/root/kvq/k/kafka-pulsar; [ $M = kafka ] || H=/root/kvq/q/kafka-pulsar
. $H/hosts.env; log() { echo "[$(date -u +%H:%M:%S)] $*"; }
KP=num.io.threads=24,num.network.threads=12,num.replica.fetchers=12
up() { local i=0 h ok t
  for h in "${B_PUB[@]}"; do ssh root@$h '/root/p3/qc.sh stop; pkill -9 -x queen; /root/p3/qc.sh wipe; sysctl -qw vm.dirty_background_ratio=5' < /dev/null > /dev/null 2>&1 & done; wait
  for h in "${B_PUB[@]}"; do i=$((i+1)); ssh root@$h "BIN=/root/p3/bin/c62/queen EXTRA='QUEEN_KAFKA_EMBEDDED=true QUEEN_KAFKA_NODE_ID=$i QUEEN_TOKEN=kafka-facade QUEEN_KAFKA_ADVERTISED_ADDR=$h:9092' /root/p3/qc.sh start" < /dev/null & done; wait
  for t in $(seq 1 60); do ok=0; for h in "${B_PUB[@]}"; do curl -s -m 2 http://$h:6632/health | grep -q '"status":"healthy"' && ok=$((ok+1)); done; [ $ok = 3 ] && { sleep 5; return 0; }; sleep 1; done; return 1; }
pt() { # pt <partitions> <rate> <consumers a process>
  local p=$1 r=$2 c=$3 t=1x$1-$(($2 / 1000))k-cl L big=""; [ $p -ge 25000 ] && big="READY_TIMEOUT=900 GROUP_TIMEOUT=900s GOMEMLIMIT=9GiB"
  case $M in
    native) PARTS=$p CONS=$c TEN=0 POPW=10 POPB=1000 QBIN=c62 STEP_PY=gstep.py DEDUP=3600 CRET=1800 TXNW= GRID_OUT=grid-cl.jsonl \
              QEXTRA="-push-wire bin -push-zstd -ack-counts -pop-frames -tail 30s" bash /root/kvq/q/queen/scripts/mrun.sh cl-p$p-r$r 1 sync 5 70 $r > /root/kvq/q/last-cl.log 2>&1
            L=$(python3 /root/kvq/ctl/row.py queen $r /root/kvq/q/queen/runs/cl-p$p-r$r/$r native-$t) ;;
    facade) up || { log "facade $t FAILED: cluster not healthy"; return 1; }
            bash $H/kafka/run.sh $t $r TOPICS=1 PARTITIONS=$p CONSUMERS=$c TARGET=queen GROUP_PROTOCOL=classic WARM=0 $big > /root/kvq/q/last-cl.log 2>&1
            L=$(python3 /root/kvq/ctl/row.py kafka $r $H/runs/queen-kafka/$t facade-$t) || L="facade $t FAILED $(tail -1 $H/runs/queen-kafka/$t/FAILED 2>/dev/null)" ;;
    kafka)  for h in "${B_PUB[@]}"; do ssh root@$h 'sysctl -qw vm.dirty_background_bytes=1073741824; fstrim /root/p3' < /dev/null; done
            bash $H/kafka/run.sh $t $r TOPICS=1 PARTITIONS=$p CONSUMERS=$c KPROPS=$KP $big > /root/kvq/k/last-cl.log 2>&1
            L=$(python3 /root/kvq/ctl/row.py kafka $r $H/runs/kafka/$t kafka-$t) || L="kafka $t FAILED $(tail -1 $H/runs/kafka/$t/FAILED 2>/dev/null)" ;;
  esac
  log "clients $L"
}
for r in ${RATES:-300000 600000 1000000 1500000 2000000}; do pt 200 $r 22; done
for p in ${PSET:-10000 50000 100000}; do pt $p 1000000 33; done
log "clients $M DONE"
