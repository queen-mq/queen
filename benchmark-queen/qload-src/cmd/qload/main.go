// qload — open-loop Queen load generator for the Kafka vs Redpanda vs Pulsar vs Queen benchmark (SPEC.md, and
// txn/run.sh for the transactional pipeline). Workload model, pacer, histograms, payloads, output lines, start
// barrier, transaction statistics, id ledger and verifier live in internal/core, shared with kload and pload; this
// file wires them to Queen 2.0's HTTP API.
//
// Producer: one POST /api/v1/push per unit (the unit's messages, one partition "p<entity>"), never retried, the
// pacer never blocks (each unit is its own goroutine under the -max-inflight cap), as goload's open loop.
//
// Plain mode: consumers pop the queue (queue mode, -pop-width partitions per pop, -pop-batch, long poll), take e2e,
// then ack the batch asynchronously under -ack-inflight (goload -manual-ack -ack-async).
//
// -txn: workers pop <topic>-in (leased, -pop-width partitions, up to -txn-size messages, filled for up to
// -txn-linger) and commit ONE POST /api/v1/transaction per batch: ack every input WITH its lease (the fence: a
// transaction whose lease ran out rolls back) + push the transformed messages to the same partition of
// <topic>-out. Readers pop <topic>-out like plain consumers (Queen only ever serves committed messages).
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"mqload/internal/core"

	queen "github.com/smartpricing/queen/clients/client-go/v2"
)

type queenFlags struct {
	urls       string
	conns      int
	timeout    time.Duration
	popWidth   int
	popBatch   int
	popTimeout time.Duration
	lease      int
	leaseTime  int
	complRet   int
	dedup      int
	retryLimit int
	configure  bool
	warmConc   int
	warmIdle   time.Duration
	leaseWait  time.Duration
	verifyConc int
	pushWire   string
	partPrefix string
	pushZstd   bool
	pushSpread int
	txnWire    string
	txnKV      bool
	timerQueue string
	kvKeys     int
	kvNs       string
	kvKeysTTL  time.Duration
	timerDelay time.Duration
	groups     int
	groupWhere string
	groupSub   string
	stampK     int
	place      string
	namespace  string
	route      string
	routeEvery time.Duration
	routeFoll  bool
	routeStick bool
	routeSeed  uint64

	url        string
	list       []string
	wheres     []string    // per group: its where ("" = a plain group)
	placements []placement // -place
}

// placement is one -place entry: namespace ns in raft group group.
type placement struct {
	ns    string
	group int
}

// The -route values.
const (
	routeNode      = "node"      // every request to url[i % n], as before routing existed
	routeNamespace = "namespace" // each message-path request to the leader of its queue's namespace's group
	routeMembers   = "members"   // ... to one of that group's members (followers forward to the leader)
)

// parsePlace reads -place: "ns=group,ns=group".
func parsePlace(raw string) ([]placement, error) {
	var out []placement
	seen := map[string]bool{}
	for _, part := range strings.Split(raw, ",") {
		if part = strings.TrimSpace(part); part == "" {
			continue
		}
		ns, g, ok := strings.Cut(part, "=")
		ns, g = strings.TrimSpace(ns), strings.TrimSpace(g)
		group, err := strconv.Atoi(g)
		if !ok || ns == "" || err != nil || group < 0 {
			return nil, fmt.Errorf("-place: %q is not namespace=group", part)
		}
		if seen[ns] {
			return nil, fmt.Errorf("-place: namespace %s is placed twice", ns)
		}
		seen[ns] = true
		out = append(out, placement{ns: ns, group: group})
	}
	return out, nil
}

func (q *queenFlags) register(fs *flag.FlagSet) {
	fs.StringVar(&q.urls, "urls", "http://127.0.0.1:6632", "broker base URLs, comma-separated: process i talks to url[i % n] (followers forward to the leader)")
	fs.IntVar(&maxConnsPerHost, "max-conns", 0, "the most connections this process opens to its broker (0 = no cap); past it requests wait for one, as in an SDK's pool")
	fs.StringVar(&tenantHeader, "tenant", "", "x-queen-tenant header on every request (a broker with QUEEN_TENANCY_HEADER=1): the tenant this process works as; empty = no header, the default tenant")
	fs.StringVar(&q.partPrefix, "partition-prefix", "", "MEMTEST: text put between the \"p\" and the entity number of every partition name (prod-length names)")
	fs.StringVar(&q.pushWire, "push-wire", "json", "push body: json | bin (the Go client's binary push body, answered with counts; needs a broker that accepts it)")
	fs.BoolVar(&popFrames, "pop-frames", false, "pops ask for the messages as the stored records (frames=true) and unpack them here")
	fs.BoolVar(&ackCounts, "ack-counts", false, "ack batches ask for the totals (\"answer\":\"counts\") instead of one object per message")
	fs.BoolVar(&q.pushZstd, "push-zstd", false, "with -push-wire bin: the messages framed and zstd-compressed by the client, kept by the broker as they are")
	fs.IntVar(&q.pushSpread, "push-spread", 1, "the messages of one push request in N consecutive partitions from the unit's own, in N runs (N > 1: one multi-partition request, which the broker plans as one multi-push)")
	fs.StringVar(&q.txnWire, "txn-wire", "json", "-txn: transaction body: json | bin (the Go client's binary transaction body: the acks as JSON, the pushes framed and zstd-compressed here, answered with counts; needs a broker that accepts it)")
	fs.BoolVar(&q.txnKV, "txn-kv", false, "-txn: every transaction also puts one KV key per input partition (ns wf, key <topic>/<partition>, ttl 1 h): a workflow step's entity state")
	fs.IntVar(&q.groups, "groups", 0, "plain mode: consumers in N consumer groups g0..g<N-1> instead of queue mode, global consumer i in group i % N (each group gets every message it takes: fan-out); 0 = queue mode")
	fs.StringVar(&q.groupWhere, "group-where", "", "plain mode: the groups' wheres, ';'-separated, group i takes the i-th (filtered groups; an empty one = a plain group); sets -groups when that is 0. E.g. \"data.k < 30;data.k >= 30 and data.k < 60\"")
	fs.StringVar(&q.groupSub, "group-sub", "", "subscriptionMode of the groups' first pop (\"all\"; empty = the broker's default, new)")
	fs.IntVar(&q.stampK, "stamp-k", 0, "every load message also carries \"k\":<j % N> (j its index in the push), so a where on data.k takes an exact share; 0 = off")
	fs.IntVar(&q.conns, "conns", 2048, "HTTP keep-alive connections kept per broker (MaxIdleConnsPerHost, goload's -idle-conns)")
	core.DurationVar(fs, &q.timeout, "timeout", 30*time.Second, "request timeout")
	fs.IntVar(&q.popWidth, "pop-width", 10, "partitions claimed per pop (workers and readers; the 09-30 grid's pop width)")
	fs.IntVar(&q.popBatch, "pop-batch", 1000, "messages per reader/consumer pop (goload -pop-batch)")
	core.DurationVar(fs, &q.popTimeout, "pop-timeout", 2*time.Second, "long-poll pop timeout (wait=true)")
	fs.IntVar(&q.lease, "lease", 30, "leaseSeconds of every pop (a transaction that outlives its lease rolls back and the messages are redelivered)")
	fs.IntVar(&q.leaseTime, "lease-time", 30, "configure: the queues' leaseTime (pops pass -lease anyway)")
	fs.IntVar(&q.complRet, "completed-retention", 3600, "configure: completedRetentionSeconds (the verifier re-reads <topic>-out after the run)")
	fs.IntVar(&q.dedup, "dedup-window", 0, "configure: dedupWindowSeconds (0 = off, as the 09-30 grid against Kafka/Pulsar)")
	fs.IntVar(&q.retryLimit, "retry-limit", 1000000, "configure: retryLimit (a redelivered input never goes to the DLQ)")
	fs.BoolVar(&q.configure, "configure", true, "with -create: configure the queues (POST /api/v1/configure)")
	fs.IntVar(&q.warmConc, "warm-conc", 16, "-warm: push/drain requests in flight")
	core.DurationVar(fs, &q.warmIdle, "warm-drain-idle", 10*time.Second, "-warm: the drain gives up after this long with no message out (ten million partitions: the first pops take over a minute, give it 300s)")
	fs.StringVar(&q.timerQueue, "txn-timer-queue", "", "-txn: every transaction also schedules one timer per input partition on this queue (timerKey = the partition, replaced at the entity's next step; it fires as a message there if the entity goes quiet)")
	fs.IntVar(&q.kvKeys, "txn-kv-keys", 0, "-txn: every transaction also puts one key \"<pipeline>-<i>\" in -txn-kv-ns, i walking 0..N-1 in turn (keys with no partition behind them; 0 = off)")
	fs.StringVar(&q.kvNs, "txn-kv-ns", "customers", "-txn-kv-keys: the keys' namespace")
	core.DurationVar(fs, &q.kvKeysTTL, "txn-kv-keys-ttl", time.Hour, "-txn-kv-keys: the keys' TTL")
	core.DurationVar(fs, &q.timerDelay, "txn-timer-delay", 10*time.Minute, "-txn-timer-queue: the timer's delay")
	core.DurationVar(fs, &q.leaseWait, "verify-lease-wait", 0, "-verify: wait until this long after the verifier started before reading the unprocessed rest of <topic>-in, so leases of stopped workers ran out (0 = -lease + 2s)")
	fs.IntVar(&q.verifyConc, "verify-conc", 16, "-verify: parallel poppers per scan")
	fs.StringVar(&q.place, "place", "", "setup: place namespaces in raft groups first, \"ns=group,...\" (PUT /api/v1/namespaces/<ns>; written once, the same again is fine), e.g. \"billing=1,shop=2\"")
	fs.StringVar(&q.namespace, "namespace", "", "configure: the namespace every queue is configured into (empty: the queue's name up to its first '.', none without one). Since 12-17 only this configure puts a queue in a namespace: with -configure=false a queue is in the tenant's default group whatever its name")
	fs.StringVar(&q.route, "route", routeNode, "where requests go: node (url[i % n], followers forward), namespace (each push, pop, ack and transaction to the leader of its queue's namespace's raft group, from the broker's routing map; anything it cannot place, and a node that failed, to url[i % n]) or members (as namespace, spread over the group's members)")
	core.DurationVar(fs, &q.routeEvery, "route-refresh", 5*time.Second, "-route: read the routing map again at least this often (also whenever an answer's headers say it went stale)")
	fs.BoolVar(&q.routeFoll, "route-followers", false, "-route members: a group's followers only (its leader only when it has none): the leader's CPU is the group's ceiling")
	fs.BoolVar(&q.routeStick, "route-sticky", false, "-route members: one node of each group for the whole run (by -loader-index), not the next one each request")
}

func (q *queenFlags) finalize(cfg *core.Config) error {
	for _, u := range strings.Split(q.urls, ",") {
		if u = strings.TrimRight(strings.TrimSpace(u), "/"); u != "" {
			q.list = append(q.list, u)
		}
	}
	if len(q.list) == 0 {
		return fmt.Errorf("-urls is empty")
	}
	q.url = q.list[cfg.LoaderIndex%len(q.list)]
	q.routeSeed = uint64(cfg.LoaderIndex) + 1
	if q.popWidth < 1 {
		q.popWidth = 1
	}
	if q.leaseWait <= 0 {
		q.leaseWait = time.Duration(q.lease+2) * time.Second
	}
	if q.groupWhere != "" {
		for _, w := range strings.Split(q.groupWhere, ";") {
			q.wheres = append(q.wheres, strings.TrimSpace(w))
		}
		if q.groups == 0 {
			q.groups = len(q.wheres)
		}
		if len(q.wheres) > q.groups {
			return fmt.Errorf("-group-where has %d wheres for -groups %d", len(q.wheres), q.groups)
		}
	}
	if q.groups < 0 || q.stampK < 0 {
		return fmt.Errorf("-groups and -stamp-k must be >= 0")
	}
	var err error
	if q.placements, err = parsePlace(q.place); err != nil {
		return err
	}
	switch q.route {
	case "":
		q.route = routeNode
	case routeNode, routeNamespace, routeMembers:
	default:
		return fmt.Errorf("-route %q: node, namespace or members", q.route)
	}
	for len(q.wheres) < q.groups {
		q.wheres = append(q.wheres, "")
	}
	return nil
}

// group is global consumer i's consumer group and where ("", "" = queue mode).
func (q *queenFlags) group(i int) (string, string) {
	if q.groups == 0 {
		return "", ""
	}
	g := i % q.groups
	return "g" + strconv.Itoa(g), q.wheres[g]
}

func fatal(format string, a ...any) {
	fmt.Printf("FATAL "+format+"\n", a...)
	os.Exit(1)
}

func main() {
	core.Init()
	fs := flag.NewFlagSet("qload", flag.ExitOnError)
	cfg := &core.Config{}
	cfg.Register(fs)
	tx := &core.TxnConfig{}
	tx.RegisterTxn(fs)
	qf := &queenFlags{}
	qf.register(fs)
	_ = fs.Parse(os.Args[1:])
	if err := cfg.Finalize(); err != nil {
		fatal("%v", err)
	}
	if err := tx.FinalizeTxn(cfg); err != nil {
		fatal("%v", err)
	}
	if err := qf.finalize(cfg); err != nil {
		fatal("%v", err)
	}
	if cfg.Partitions < 1 {
		fatal("qload needs -partitions >= 1 (partitions p0..p<P-1>)")
	}
	if qf.pushSpread > 1 {
		cfg.SpreadBlocks = qf.pushSpread // the picker walks blocks of -push-spread partitions (produce.go partOf)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() { <-ctx.Done(); stop() }() // after the first signal, a second one kills the process

	cli := newHTTP(qf.url, qf.conns, qf.timeout+qf.popTimeout, len(qf.list))
	if qf.route != routeNode {
		cli.router = newRouter(qf, cli)
		defer cli.router.Close()
	}
	if tx.Verify {
		if cli.router != nil {
			_ = cli.router.Refresh(ctx)
			cli.router.Start()
		}
		os.Exit(runVerify(ctx, cfg, tx, qf, cli))
	}

	run, err := core.NewRun(cfg, "qload")
	if err != nil {
		fatal("%v", err)
	}
	run.Pool.KeyMod = qf.stampK
	if tx.On && qf.groups > 0 {
		fatal("-groups and -group-where are for plain mode, not -txn")
	}
	mode := "plain: consumers pop+ack the queue"
	if qf.groups > 0 {
		mode = fmt.Sprintf("plain: consumers in %d groups pop+ack the queue (wheres %q, subscriptionMode %q, stamp-k %d)",
			qf.groups, qf.wheres, qf.groupSub, qf.stampK)
	}
	if tx.On {
		mode = fmt.Sprintf("txn: %s -> workers (txn-size %d, linger %v, one /transaction = acks with leases + pushes) -> %s, %d read-committed readers",
			core.InTopic(cfg), tx.Size, tx.Linger, core.OutTopic(cfg), tx.Readers)
	}
	run.Header(fmt.Sprintf("queen: url=%s (of %d) route=%s conns=%d timeout=%v pop-width=%d pop-batch=%d pop-timeout=%v lease=%ds | configure: namespace=%q leaseTime=%d completedRetention=%d dedup=%d retryLimit=%d | place=%q | %s",
		qf.url, len(qf.list), qf.route, qf.conns, qf.timeout, qf.popWidth, qf.popBatch, qf.popTimeout, qf.lease, qf.namespace, qf.leaseTime, qf.complRet, qf.dedup, qf.retryLimit, qf.place, mode))

	adm := &admin{cli: cli, qf: qf, cfg: cfg, run: run, txn: tx.On}
	if err := adm.setup(ctx); err != nil {
		fatal("%v", err)
	}
	if cfg.CreateOnly {
		fmt.Printf("[create] done: %s x %d partitions\n", strings.Join(adm.queues(), ", "), cfg.Partitions)
		return
	}

	var stats *core.TxnStats
	var workers *txnWorkers
	cons := &consumers{run: run, cli: cli, qf: qf}
	if tx.On {
		stats = run.EnableTxn(tx.IdsOut)
		workers = newWorkers(run, cli, qf, tx, stats)
		workers.start()
		cons.queue, cons.n, cons.stats = core.OutTopic(cfg), tx.Readers, stats
	} else {
		cons.queue, cons.n = cfg.TopicName(0), cfg.Consumers // one -topic-names name: that queue, not -topic's default
		if cfg.Topics > 1 {
			if cfg.Consumers > 0 && cfg.ConsTotal < cfg.Topics {
				fatal("-topics %d needs -cons-total >= %d (each consumer reads one queue)", cfg.Topics, cfg.Topics)
			}
			cons.multi, cons.queue = true, fmt.Sprintf("%d queues (%s .. %s)", cfg.Topics, cfg.TopicName(0), cfg.TopicName(cfg.Topics-1))
		}
	}
	cons.start()
	prods := newProducers(run, cli, qf, tx.On)

	t0 := run.WaitStart(ctx)
	run.Produce(ctx, t0, prods.send)
	run.WaitInflight(qf.timeout + 5*time.Second)
	var end time.Time
	if tx.On {
		end = run.DrainTxn(ctx.Done(), tx.IdleExit)
	} else {
		end = run.Drain(ctx)
	}
	run.StopReporter(end)
	if workers != nil {
		workers.stop()
	}
	cons.stop()
	prods.close()
	if s := cli.routeStats(); s != "" {
		fmt.Println(s)
		run.SetInfo("route_routed", cli.routed.Load())
		run.SetInfo("route_to_base", cli.unrouted.Load())
	}
	run.Finish(end)
}

// newRouter is -route's router: the broker's routing map, read from this process's node (url[i % n]).
func newRouter(qf *queenFlags, cli *qhttp) *queen.NamespaceRouter {
	return queen.NewNamespaceRouter(queen.NamespaceRouterOptions{
		URLs: qf.list,
		Fetch: func(ctx context.Context) ([]byte, error) {
			_, rb, err := cli.do(ctx, "GET", queen.RoutesPath, nil)
			return rb, err
		},
		Refresh:   qf.routeEvery,
		Members:   qf.route == routeMembers,
		Followers: qf.routeFoll,
		Sticky:    qf.routeStick,
		Seed:      qf.routeSeed,
	})
}
