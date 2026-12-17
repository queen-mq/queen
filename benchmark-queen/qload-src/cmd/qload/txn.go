package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"mqload/internal/core"

	queen "github.com/smartpricing/queen/clients/client-go/v2"
)

// txnWorkers: the -txn pipeline workers of this process (global indices cons-offset .. +consumers-1). Each one:
// fill a batch from <topic>-in (leased pops, up to -txn-size messages over up to -pop-width partitions, the first
// pop long-polls, the batch is topped up for at most -txn-linger after its first message), then ONE
// POST /api/v1/transaction: every input acked with its lease (the fence: a lease that ran out rolls the whole
// transaction back) + the transformed messages pushed to the same partition of <topic>-out. A rolled-back or failed
// transaction is never retried: its leases run out and the inputs are redelivered.
type txnWorkers struct {
	run      *core.Run
	cli      *qhttp
	qf       *queenFlags
	tx       *core.TxnConfig
	stats    *core.TxnStats
	in, out  string
	stopping atomic.Bool
	wg       sync.WaitGroup
	popErrs  atomic.Int64
	kvSeq    atomic.Int64 // -txn-kv-keys: the next key's turn
	kvPrefix string       // -txn-kv-keys: the input queue's name after its namespace ("workflows.orders" -> "orders")
}

func newWorkers(run *core.Run, cli *qhttp, qf *queenFlags, tx *core.TxnConfig, stats *core.TxnStats) *txnWorkers {
	w := &txnWorkers{run: run, cli: cli, qf: qf, tx: tx, stats: stats, in: core.InTopic(run.Cfg), out: core.OutTopic(run.Cfg)}
	w.kvPrefix = w.in[strings.LastIndexByte(w.in, '.')+1:]
	return w
}

func (w *txnWorkers) start() {
	cfg := w.run.Cfg
	for i := 0; i < cfg.Consumers; i++ {
		w.wg.Add(1)
		go w.loop(cfg.ConsOffset + i)
	}
	fmt.Printf("  [txn] %d workers (ci %d..%d of %d): %s -> %s, txn-size %d, linger %v, pop width %d, lease %ds\n",
		cfg.Consumers, cfg.ConsOffset, cfg.ConsOffset+cfg.Consumers-1, cfg.ConsTotal, w.in, w.out, w.tx.Size, w.tx.Linger, w.qf.popWidth, w.qf.lease)
}

func (w *txnWorkers) loop(ci int) {
	defer w.wg.Done()
	for !w.stopping.Load() {
		msgs := w.fill()
		if len(msgs) > 0 {
			w.commit(ci, msgs) // what was popped is committed even when stopping: we hold its leases
		}
	}
}

// fill pops until -txn-size messages or -txn-linger after the first one. Pops are never cancelled half-way (a
// cancelled pop could lease messages nobody commits until the lease runs out).
func (w *txnWorkers) fill() []qmsg {
	N := w.tx.Size
	var msgs []qmsg
	var deadline time.Time
	for len(msgs) < N && !w.stopping.Load() {
		wait := w.qf.popTimeout
		if !deadline.IsZero() {
			rem := time.Until(deadline)
			if rem < time.Millisecond {
				break
			}
			wait = min(wait, rem)
		}
		req := popReq{queue: w.in, batch: N - len(msgs), width: w.qf.popWidth, wait: true,
			timeoutMs: max(1, int(wait.Milliseconds())), autoAck: false, leaseS: w.qf.lease}
		ctx, cancel := context.WithTimeout(context.Background(), w.qf.timeout+wait)
		ms, err := w.cli.pop(ctx, req)
		cancel()
		if err != nil {
			if n := w.popErrs.Add(1); n <= 5 || n%1000 == 0 {
				w.run.NoteErr("pop-in", err)
			}
			if len(msgs) > 0 {
				break
			}
			time.Sleep(5 * time.Millisecond)
			continue
		}
		if len(ms) == 0 {
			continue
		}
		w.stats.Received(len(ms))
		msgs = append(msgs, ms...)
		if deadline.IsZero() {
			deadline = time.Now().Add(w.tx.Linger)
		}
	}
	return msgs
}

func (w *txnWorkers) commit(ci int, msgs []qmsg) {
	b, err := w.body(ci, msgs)
	if err != nil {
		w.stats.Failed("txn", err)
		return
	}
	w.send(b, len(msgs))
}

// body: the /transaction request for one step (acks with their leases, the outputs, KV, timers).
func (w *txnWorkers) body(ci int, msgs []qmsg) ([]byte, error) {
	bin := w.qf.txnWire == "bin"
	size := 64 + len(w.out)
	for i := range msgs {
		size += 200 + len(msgs[i].Data) + len(w.out) + len(msgs[i].Partition) + 48
	}
	b := make([]byte, 0, size)
	b = append(b, `{"operations":[`...)
	for i := range msgs {
		if i > 0 && bin {
			b = append(b, ',')
		}
		b = appendAckOp(b, &msgs[i], true)
		if !bin {
			b = append(b, ',')
		}
	}
	// -txn-wire bin: the outputs leave the JSON and travel as frames, one group
	// for each run of messages of one partition (a pop hands them over that way).
	var batches []queen.PushBatch
	if bin {
		for i := range msgs {
			n := len(batches)
			if n == 0 || batches[n-1].Partition != msgs[i].Partition {
				batches = append(batches, queen.PushBatch{Queue: w.out, Partition: msgs[i].Partition})
				n++
			}
			batches[n-1].Payloads = append(batches[n-1].Payloads, core.Transform(msgs[i].Data, ci))
		}
		b = append(b, `],"requiredLeases":[`...)
	} else {
		b = append(b, `{"type":"push","items":[`...)
		for i := range msgs {
			if i > 0 {
				b = append(b, ',')
			}
			b = append(b, `{"queue":"`...)
			b = append(b, w.out...)
			b = append(b, `","partition":`...)
			b = jsonString(b, msgs[i].Partition)
			b = append(b, `,"payload":`...)
			b = append(b, core.Transform(msgs[i].Data, ci)...)
			b = append(b, '}')
		}
		b = append(b, `]}],"requiredLeases":[`...)
	}
	seen := map[string]bool{}
	for i := range msgs {
		if l := msgs[i].LeaseID; l != "" && !seen[l] {
			if len(seen) > 0 {
				b = append(b, ',')
			}
			seen[l] = true
			b = jsonString(b, l)
		}
	}
	b = append(b, ']')
	if w.qf.txnKV || w.qf.kvKeys > 0 {
		b = append(b, `,"kv":[`...)
		n := 0
		if w.qf.txnKV {
			// -txn-kv: the step's state, one key per entity (partition) it touched.
			keys := map[string]bool{}
			for i := range msgs {
				p := msgs[i].Partition
				if keys[p] {
					continue
				}
				if n > 0 {
					b = append(b, ',')
				}
				keys[p] = true
				n++
				b = append(b, `{"op":"put","ns":"wf","key":`...)
				b = jsonString(b, w.in+"/"+p)
				b = append(b, `,"value":{"n":`...)
				b = strconv.AppendInt(b, int64(len(msgs)), 10)
				b = append(b, `},"ttlSeconds":3600}`...)
			}
		}
		if w.qf.kvKeys > 0 {
			// -txn-kv-keys K: one more key a transaction, "<pipeline>-<i>" in namespace -txn-kv-ns, i walking
			// 0..K-1 in turn: K keys live once a lap is shorter than the TTL, with no partition behind them.
			i := (w.kvSeq.Add(1) - 1) % int64(w.qf.kvKeys)
			if n > 0 {
				b = append(b, ',')
			}
			b = append(b, `{"op":"put","ns":`...)
			b = jsonString(b, w.qf.kvNs)
			b = append(b, `,"key":`...)
			b = jsonString(b, w.kvPrefix+"-"+strconv.FormatInt(i, 10))
			b = append(b, `,"value":{"orders":`...)
			b = strconv.AppendInt(b, int64(len(msgs)), 10)
			b = append(b, `,"seen":`...)
			b = strconv.AppendInt(b, time.Now().Unix(), 10)
			b = append(b, `},"ttlSeconds":`...)
			b = strconv.AppendInt(b, int64(w.qf.kvKeysTTL.Seconds()), 10)
			b = append(b, '}')
		}
		b = append(b, ']')
	}
	if w.qf.timerQueue != "" {
		// -txn-timer-queue: one reminder per entity, replaced at its next step (so it fires only if the entity
		// goes quiet for -txn-timer-delay). Its fired message's transactionId names the step that set it.
		b = append(b, `,"timers":[`...)
		seen := map[string]bool{}
		for i := range msgs {
			p := msgs[i].Partition
			if seen[p] {
				continue
			}
			if len(seen) > 0 {
				b = append(b, ',')
			}
			seen[p] = true
			b = append(b, `{"op":"schedule","queue":`...)
			b = jsonString(b, w.qf.timerQueue)
			b = append(b, `,"timerKey":`...)
			b = jsonString(b, p)
			b = append(b, `,"partition":`...)
			b = jsonString(b, p)
			b = append(b, `,"delayMs":`...)
			b = strconv.AppendInt(b, w.qf.timerDelay.Milliseconds(), 10)
			b = append(b, `,"txn":`...)
			b = jsonString(b, "r-"+msgs[i].TransactionID)
			b = append(b, `,"payload":"`...)
			b = base64.StdEncoding.AppendEncode(b, []byte(`{"reminder":"`+p+`"}`))
			b = append(b, `"}`...)
		}
		b = append(b, ']')
	}
	b = append(b, '}')
	if bin {
		return queen.EncodeTransactionFrames(b, batches, true)
	}
	return b, nil
}

func (w *txnWorkers) send(b []byte, n int) {
	t := w.stats.Begin()
	ctx, cancel := context.WithTimeout(context.Background(), w.qf.timeout)
	// Routed by the input queue: the step's acks are of its partitions (its outputs in the same namespace keep the
	// transaction in one group).
	_, rb, err := w.cli.doRoute(ctx, queen.RouteHint{Queue: w.in}, "POST", "/api/v1/transaction", b)
	cancel()
	if err != nil {
		w.stats.Failed("txn", err)
		return
	}
	var r txnResp
	if jerr := json.Unmarshal(rb, &r); jerr != nil {
		w.stats.Failed("txn", fmt.Errorf("transaction answer: %v", jerr))
		return
	}
	if r.Success != nil && *r.Success && r.Error == "" {
		w.stats.Committed(t, n)
		return
	}
	w.stats.Aborted("txn-rollback", fmt.Errorf("%s: %s", r.Reason, r.Error))
}

// stop: every worker finishes its batch (commit) and exits.
func (w *txnWorkers) stop() {
	w.stopping.Store(true)
	done := make(chan struct{})
	go func() { w.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(w.qf.timeout + w.qf.popTimeout + w.tx.Linger + 5*time.Second):
		fmt.Println("WARN txn workers did not stop in time")
	}
}
