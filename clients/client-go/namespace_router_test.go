package queen

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// The "namespace" load-balancing strategy against a fake cluster: every node
// is an httptest server that records what reached it; any of them answers
// the routing call (GET /api/v1/namespaces) with the map the test sets. No
// broker is needed (the rest of this package's suite wants one on :6632).

type fakeNode struct {
	id  uint64
	srv *httptest.Server
	mu  sync.Mutex
	// hits: "METHOD /path" of every request but the routing call.
	hits []string
	// answer, when set, answers a request that is not the routing call;
	// else 200 {}.
	answer func(w http.ResponseWriter, r *http.Request)
}

type fakeGroup struct {
	group   int
	leader  uint64 // 0: none known
	members []uint64
}

type fakeCluster struct {
	t     *testing.T
	nodes map[uint64]*fakeNode
	mu    sync.Mutex
	// routes is the routing call's answer; "" answers 404 (a broker
	// without it).
	routes string
	reads  atomic.Int64
}

func newFakeCluster(t *testing.T, ids ...uint64) *fakeCluster {
	t.Helper()
	c := &fakeCluster{t: t, nodes: map[uint64]*fakeNode{}}
	for _, id := range ids {
		n := &fakeNode{id: id}
		n.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet && r.URL.Path == RoutesPath {
				c.reads.Add(1)
				c.mu.Lock()
				body := c.routes
				c.mu.Unlock()
				if body == "" {
					http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(body))
				return
			}
			n.mu.Lock()
			n.hits = append(n.hits, r.Method+" "+r.URL.Path)
			answer := n.answer
			n.mu.Unlock()
			if answer != nil {
				answer(w, r)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{}`))
		}))
		t.Cleanup(n.srv.Close)
		c.nodes[id] = n
	}
	return c
}

func (c *fakeCluster) addr(id uint64) string {
	return strings.TrimPrefix(c.nodes[id].srv.URL, "http://")
}

func (c *fakeCluster) url(id uint64) string { return c.nodes[id].srv.URL }

// setMap makes every node answer this routing map.
func (c *fakeCluster) setMap(version string, def int, namespaces map[string]int, queues map[string]string, groups ...fakeGroup) {
	type node struct {
		ID      uint64 `json:"id"`
		Address string `json:"address"`
		Voter   bool   `json:"voter"`
	}
	type route struct {
		Group  int     `json:"group"`
		Leader *uint64 `json:"leader"`
		Nodes  []node  `json:"nodes"`
	}
	var ns []map[string]interface{}
	for n, g := range namespaces {
		ns = append(ns, map[string]interface{}{"namespace": n, "group": g})
	}
	var qs []map[string]interface{}
	for q, n := range queues {
		qs = append(qs, map[string]interface{}{"queue": q, "namespace": n})
	}
	var rs []route
	for _, g := range groups {
		r := route{Group: g.group}
		if g.leader != 0 {
			l := g.leader
			r.Leader = &l
		}
		for _, m := range g.members {
			r.Nodes = append(r.Nodes, node{ID: m, Address: c.addr(m), Voter: true})
		}
		rs = append(rs, r)
	}
	body, err := json.Marshal(map[string]interface{}{
		"version":    version,
		"namespaces": ns,
		"queues":     qs,
		"groups":     map[string]interface{}{"default": def, "tenantGroups": 1},
		"routes":     rs,
	})
	if err != nil {
		c.t.Fatal(err)
	}
	c.mu.Lock()
	c.routes = string(body)
	c.mu.Unlock()
}

// took is how many requests reached node id since the last clear, and
// clears them.
func (c *fakeCluster) took(id uint64) []string {
	n := c.nodes[id]
	n.mu.Lock()
	defer n.mu.Unlock()
	out := n.hits
	n.hits = nil
	return out
}

func (c *fakeCluster) clear() {
	for id := range c.nodes {
		c.took(id)
	}
}

// whoTook is the one node that got requests since the last clear (0 for
// none or several), with them.
func (c *fakeCluster) whoTook() (uint64, []string) {
	var who uint64
	var hits []string
	ids := make([]uint64, 0, len(c.nodes))
	for id := range c.nodes {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		if h := c.took(id); len(h) > 0 {
			if who != 0 {
				return 0, append(hits, h...)
			}
			who, hits = id, h
		}
	}
	return who, hits
}

// The billing map: the default group 0 on nodes 1 and 2 (node 1 leads),
// billing in group 1 on nodes 3 and 4 (node 4 leads), queue "invoices"
// configured into billing.
func (c *fakeCluster) billingMap(version string) {
	c.setMap(version, 0, map[string]int{"billing": 1}, map[string]string{"invoices": "billing"},
		fakeGroup{group: 0, leader: 1, members: []uint64{1, 2}},
		fakeGroup{group: 1, leader: 4, members: []uint64{3, 4}})
}

func namespaceClient(t *testing.T, urls []string, nr *NamespaceRoutingConfig) *Queen {
	t.Helper()
	q, err := New(ClientConfig{
		URLs:                  urls,
		LoadBalancingStrategy: string(StrategyNamespace),
		NamespaceRouting:      nr,
		RetryAttempts:         2,
		RetryDelayMillis:      1,
		EnableFailover:        true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { q.httpClient.Close() })
	// The router sleeps until an answer names a sub-cluster, which most of
	// these nodes' answers do not. Tests of the waking do not use this helper.
	routerOf(q).Start()
	return q
}

// reaches waits until every one of urls has answered q's router and gets
// requests with hint h.
func reaches(t *testing.T, q *Queen, h RouteHint, urls ...string) {
	t.Helper()
	seen := map[string]bool{}
	waitFor(t, fmt.Sprintf("%+v routed to %v", h, urls), func() bool {
		if u, _, ok := routerOf(q).Route(h); ok {
			seen[u] = true
		}
		for _, u := range urls {
			if !seen[u] {
				return false
			}
		}
		return true
	})
}

var invoices, orders = RouteHint{Queue: "invoices"}, RouteHint{Queue: "orders"}

// waitFor polls cond for up to 3 s.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	end := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(end) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func routerOf(q *Queen) *NamespaceRouter { return q.httpClient.GetLoadBalancer().NamespaceRouter() }

func TestRouteMapMirrorsTheBrokersRules(t *testing.T) {
	// Partition ids: group g >= 1 numbers from g << 40 (namespaces::pid_floor);
	// below the ranges, the default group's.
	for _, c := range []struct {
		pid string
		g   int
		ok  bool
	}{{"1", 0, false}, {"17", 0, false}, {fmt.Sprint(uint64(1) << 40), 1, true},
		{fmt.Sprint(uint64(2)<<40 + 99), 2, true}, {fmt.Sprint(uint64(63)<<40 + 1), 63, true},
		{fmt.Sprint(uint64(64) << 40), 64, true}, {fmt.Sprint(uint64(4095)<<40 + 7), 4095, true},
		{fmt.Sprint(uint64(4096) << 40), 0, false}, {"x", 0, false}} {
		if g, ok := GroupOfPartitionID(c.pid); g != c.g || ok != c.ok {
			t.Errorf("pid %s: %d %v, want %d %v", c.pid, g, ok, c.g, c.ok)
		}
	}
	// Lease ids: `g<g>.` (namespaces::tag_lease); untagged, the default
	// group's. Up to 4 digits (MAX_GROUPS = 4096).
	for _, c := range []struct {
		lease string
		g     int
		ok    bool
	}{{"g1.abc", 1, true}, {"g12.x", 12, true}, {"g64.x", 64, true}, {"g123.x", 123, true},
		{"g4095.x", 4095, true}, {"abc", 0, false}, {"g0.x", 0, false},
		{"g01.x", 0, false}, {"g1.", 0, false}, {"g4096.x", 0, false}, {"g10000.x", 0, false}} {
		if g, ok := GroupOfLease(c.lease); g != c.g || ok != c.ok {
			t.Errorf("lease %s: %d %v, want %d %v", c.lease, g, ok, c.g, c.ok)
		}
	}
	// KV namespaces (namespaces::namespace_of_kv_ns).
	for kv, ns := range map[string]string{
		"billing":             "billing",
		"queen-catalog":       "",
		"queen-locks":         "",
		"queen-cross":         "",
		"queen-pg":            "",
		"queen-feed":          "",
		"queen-locks.billing": "billing",
		"queen-pg.billing":    "billing",
		"queen-feed.billing":  "billing",
		"queen-locks.":        "queen-locks.",
		"queen-pg.":           "queen-pg.",
		"queen-feed.":         "queen-feed.",
	} {
		if got := NamespaceOfKV(kv); got != ns {
			t.Errorf("kv %s: %q, want %q", kv, got, ns)
		}
	}
	// A queue's namespace is its row's, never its name's.
	m := &RouteMap{DefaultGroup: 0, Namespaces: map[string]int{"billing": 1},
		Queues: map[string]string{"invoices": "billing"}}
	for h, g := range map[RouteHint]int{
		{Queue: "invoices"}: 1, {Queue: "billing.x"}: 0, {Namespace: "billing"}: 1,
		{Namespace: "shop"}: 0, {KVNamespace: "queen-locks.billing"}: 1,
		{KVNamespace: "queen-pg.billing"}: 1, {KVNamespace: "queen-feed.billing"}: 1,
		{KVNamespace: "queen-pg"}: 0, {KVNamespace: "queen-feed"}: 0, {}: 0,
		{PartitionID: fmt.Sprint(uint64(1) << 40), Queue: "orders"}: 1,
		{LeaseID: "g1.x", Queue: "orders"}:                          1,
		// Lease wins over PartitionID: after a move, the partition id still
		// names its birth group while the lease names who leased it now.
		{PartitionID: fmt.Sprint(uint64(1) << 40), LeaseID: "g2.x"}:             2,
		{PartitionID: fmt.Sprint(uint64(1) << 40), LeaseID: "untagged-on-home"}: 0,
	} {
		if got := m.GroupOf(h); got != g {
			t.Errorf("%+v: group %d, want %d", h, got, g)
		}
	}
	// ParseRouteMap also accepts subCluster aliases alongside group.
	scMap, err := ParseRouteMap([]byte(`{
		"version":"v-sc",
		"namespaces":[{"namespace":"billing","subCluster":2}],
		"queues":[{"queue":"invoices","namespace":"billing"}],
		"groups":{"default":0},
		"routes":[{"subCluster":2,"leader":9,"nodes":[{"id":9,"address":"n9:6632","voter":true}]}]
	}`))
	if err != nil {
		t.Fatalf("subCluster parse: %v", err)
	}
	if scMap.Namespaces["billing"] != 2 || scMap.Groups[2].Leader != 9 {
		t.Fatalf("subCluster map: %+v", scMap)
	}
	// An older broker's namespace list (no version, no routes) is no map.
	if _, err := ParseRouteMap([]byte(`{"namespaces":[],"queues":[],"groups":{"default":0}}`)); err == nil {
		t.Error("a list without version and routes read as a map")
	}
}

func TestNamespaceStrategySendsEachRequestToItsGroupsLeader(t *testing.T) {
	c := newFakeCluster(t, 1, 2, 3, 4)
	c.billingMap("v1")
	// Explicit leader-only mode: the client knows one node only, a follower of
	// the default group.
	q := namespaceClient(t, []string{c.url(2)}, &NamespaceRoutingConfig{RefreshMillis: 60000, LeaderOnly: true})
	reaches(t, q, invoices, c.url(4))
	reaches(t, q, orders, c.url(1))
	ctx := context.Background()
	group1 := fmt.Sprint(uint64(1)<<40 + 5)

	cases := []struct {
		what string
		call func()
		want uint64
	}{
		{"push of a queue configured into billing", func() {
			_, _ = q.Queue("invoices").Partition("p").Push(map[string]interface{}{"n": 1}).Execute(ctx)
		}, 4},
		{"push of a queue in no namespace", func() {
			_, _ = q.Queue("orders").Push(map[string]interface{}{"n": 1}).Execute(ctx)
		}, 1},
		{"push of a queue NAMED like billing but not configured into it", func() {
			_, _ = q.Queue("billing.x").Push(map[string]interface{}{"n": 1}).Execute(ctx)
		}, 1},
		{"pop of the billing queue", func() { _, _ = q.Queue("invoices").Batch(1).Wait(false).Pop(ctx) }, 4},
		{"discovery pop of billing", func() { _, _ = q.Queue("").Namespace("billing").Batch(1).Wait(false).Pop(ctx) }, 4},
		{"ack of a message of group 1's partitions", func() {
			_, _ = q.Ack(ctx, &Message{TransactionID: "t", PartitionID: group1, LeaseID: "g1.l"}, true, AckOptions{})
		}, 4},
		{"ack of a message of the default group", func() {
			_, _ = q.Ack(ctx, &Message{TransactionID: "t", PartitionID: "17", LeaseID: "l"}, true, AckOptions{})
		}, 1},
		{"batch ack in group 1", func() {
			_, _ = q.Ack(ctx, []*Message{{TransactionID: "a", PartitionID: group1, LeaseID: "g1.l"},
				{TransactionID: "b", PartitionID: group1, LeaseID: "g1.l"}}, true, AckOptions{})
		}, 4},
		{"renew of a group 1 lease", func() { _, _ = q.Renew(ctx, "g1.lease") }, 4},
		{"renew of an untagged lease", func() { _, _ = q.Renew(ctx, "lease") }, 1},
		{"KV read of billing", func() { _, _ = q.KV().Get(ctx, "billing", "k") }, 4},
		{"KV batch of billing's locks", func() {
			_, _ = q.KV().Batch(ctx, KVGetOp("queen-locks.billing", "k"))
		}, 4},
		{"KV read of billing's pg state", func() { _, _ = q.KV().Get(ctx, "queen-pg.billing", "src:a:pointer") }, 4},
		{"KV read of billing's feed state", func() { _, _ = q.KV().Get(ctx, "queen-feed.billing", "q1") }, 4},
		{"locks get in billing", func() { _, _ = q.Locks().GetIn(ctx, "billing", "invoice-run") }, 4},
		{"locks get in default", func() { _, _ = q.Locks().Get(ctx, "daily-report") }, 1},
		{"feed probe in billing", func() {
			r, _ := q.Feed(FeedOptions{Namespace: "billing"})
			defer r.Close()
			_, _ = r.Probe(ctx)
		}, 4},
		{"KV read of another namespace", func() { _, _ = q.KV().Get(ctx, "shop", "k") }, 1},
		{"timers of the billing queue", func() { _, _ = q.Timers().Peek(ctx, "invoices", "t1") }, 4},
		{"transaction acking in group 1", func() {
			_, _ = q.Transaction().Ack(&Message{TransactionID: "t", PartitionID: group1, LeaseID: "g1.l"}, "completed", AckOptions{}).
				Queue("invoices").Push([]interface{}{map[string]interface{}{"n": 1}}).Commit(ctx)
		}, 4},
	}
	for _, tc := range cases {
		c.clear()
		tc.call()
		who, hits := c.whoTook()
		if who != tc.want {
			t.Errorf("%s: reached node %d (%v), want node %d", tc.what, who, hits, tc.want)
		}
	}

	// The admin call reads the same map.
	m, err := q.Admin().Routes(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if m.Version != "v1" || m.Namespaces["billing"] != 1 || m.Queues["invoices"] != "billing" ||
		!m.Groups[1].HasLeader || m.Groups[1].Leader != 4 || len(m.Groups[1].Nodes) != 2 ||
		m.Groups[1].Nodes[1].Address != c.addr(4) {
		t.Fatalf("routes: %+v", m)
	}
}

// answers makes node id answer its requests as group group led by leader
// ("" for no leader header).
func (c *fakeCluster) answers(id uint64, group int, leader string) {
	n := c.nodes[id]
	n.mu.Lock()
	defer n.mu.Unlock()
	n.answer = func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(GroupHeader, fmt.Sprint(group))
		if leader != "" {
			w.Header().Set(GroupLeaderHeader, leader)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{}`))
	}
}

func pushInvoices(q *Queen) {
	_, _ = q.Queue("invoices").Partition("p").Push(map[string]interface{}{"n": 1}).Execute(context.Background())
}

func TestNamespaceStrategyFollowsAFailoverTheHeadersName(t *testing.T) {
	c := newFakeCluster(t, 1, 2, 3, 4)
	// Node 3 led before, so it has answered this client already.
	c.setMap("v0", 0, map[string]int{"billing": 1}, map[string]string{"invoices": "billing"},
		fakeGroup{group: 0, leader: 1, members: []uint64{1, 2}},
		fakeGroup{group: 1, leader: 3, members: []uint64{3, 4}})
	q := namespaceClient(t, []string{c.url(1)}, &NamespaceRoutingConfig{RefreshMillis: 60000, MinRefreshGapMillis: 1})
	reaches(t, q, invoices, c.url(3))
	c.billingMap("v1")
	if err := routerOf(q).Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	reaches(t, q, invoices, c.url(4))
	reads := c.reads.Load()

	// Node 4 says group 1 is led by node 3 now: the next request goes there,
	// and the map is read again.
	c.answers(4, 1, "3")
	c.clear()
	pushInvoices(q)
	if who, _ := c.whoTook(); who != 4 {
		t.Fatalf("the first push reached node %d, want 4", who)
	}
	pushInvoices(q)
	if who, hits := c.whoTook(); who != 3 {
		t.Fatalf("after node 4 named node 3: node %d (%v), want 3", who, hits)
	}
	waitFor(t, "a read of the map", func() bool { return c.reads.Load() > reads })

	// An answer that names the leader the map has asks for nothing.
	c.answers(4, 1, "4")
	c.billingMap("v1")
	waitFor(t, "the map's leader back", func() bool {
		pushInvoices(q)
		who, _ := c.whoTook()
		return who == 4
	})
	time.Sleep(20 * time.Millisecond)
	settled := c.reads.Load()
	for i := 0; i < 5; i++ {
		pushInvoices(q)
	}
	time.Sleep(50 * time.Millisecond)
	if got := c.reads.Load(); got != settled {
		t.Fatalf("answers that agree with the map read it %d times", got-settled)
	}
}

func TestNamespaceStrategyRereadsTheMapWhenAnotherGroupServed(t *testing.T) {
	c := newFakeCluster(t, 1, 2, 3, 4)
	c.billingMap("v1")
	q := namespaceClient(t, []string{c.url(1)}, &NamespaceRoutingConfig{RefreshMillis: 60000, MinRefreshGapMillis: 1})
	reaches(t, q, invoices, c.url(4))
	reads := c.reads.Load()

	// The queue left billing (deleted and configured anew elsewhere): node 4
	// served it as group 0's. The new map puts it in the default group.
	c.answers(4, 0, "1")
	c.setMap("v2", 0, map[string]int{"billing": 1}, map[string]string{},
		fakeGroup{group: 0, leader: 1, members: []uint64{1, 2}},
		fakeGroup{group: 1, leader: 4, members: []uint64{3, 4}})
	c.clear()
	pushInvoices(q)
	waitFor(t, "a read of the map", func() bool { return c.reads.Load() > reads })
	waitFor(t, "the new version", func() bool { return routerOf(q).Map().Version == "v2" })
	c.clear()
	pushInvoices(q)
	if who, hits := c.whoTook(); who != 1 {
		t.Fatalf("after the new map: node %d (%v), want 1", who, hits)
	}
}

func TestNamespaceStrategyRereadsTheMapWhenTheNodeNamesNoLeader(t *testing.T) {
	c := newFakeCluster(t, 1, 2, 3, 4)
	c.billingMap("v1")
	q := namespaceClient(t, []string{c.url(1)}, &NamespaceRoutingConfig{RefreshMillis: 60000, MinRefreshGapMillis: 1})
	reaches(t, q, invoices, c.url(4))
	reads := c.reads.Load()
	// Node 4 serves group 1 but knows no leader (an election): read again.
	c.answers(4, 1, "")
	pushInvoices(q)
	waitFor(t, "a read of the map", func() bool { return c.reads.Load() > reads })
}

func TestNamespaceStrategyRereadsTheMapOnAWrongGroupRefusal(t *testing.T) {
	c := newFakeCluster(t, 1, 2, 3, 4)
	c.billingMap("v1")
	q := namespaceClient(t, []string{c.url(1)}, &NamespaceRoutingConfig{RefreshMillis: 60000, MinRefreshGapMillis: 1})
	reaches(t, q, invoices, c.url(4))
	reads := c.reads.Load()
	n := c.nodes[4]
	n.mu.Lock()
	n.answer = func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"wrong_group: not in this raft group; group=0 placed=0","code":"wrong_group"}`))
	}
	n.mu.Unlock()
	pushInvoices(q)
	waitFor(t, "a read of the map", func() bool { return c.reads.Load() > reads })
}

func TestNamespaceStrategyRereadsTheMapEveryFewSeconds(t *testing.T) {
	c := newFakeCluster(t, 1, 2, 3, 4)
	c.billingMap("v1")
	q := namespaceClient(t, []string{c.url(1)}, &NamespaceRoutingConfig{RefreshMillis: 30})
	waitFor(t, "the map", func() bool { return routerOf(q).Map() != nil })
	// Group 1's leader moved to node 3, and nothing the client sent said so.
	c.setMap("v2", 0, map[string]int{"billing": 1}, map[string]string{"invoices": "billing"},
		fakeGroup{group: 0, leader: 1, members: []uint64{1, 2}},
		fakeGroup{group: 1, leader: 3, members: []uint64{3, 4}})
	waitFor(t, "the new version", func() bool { return routerOf(q).Map().Version == "v2" })
	reaches(t, q, invoices, c.url(3))
	c.clear()
	pushInvoices(q)
	if who, hits := c.whoTook(); who != 3 {
		t.Fatalf("after the periodic read: node %d (%v), want 3", who, hits)
	}
}

func TestNamespaceStrategyFallsBackToAnyNode(t *testing.T) {
	// No routing call (a broker of one group, or older): requests without a
	// key go round over the configured nodes, one with a key to its own node,
	// both as with "affinity".
	c := newFakeCluster(t, 1, 2)
	q := namespaceClient(t, []string{c.url(1), c.url(2)}, &NamespaceRoutingConfig{RefreshMillis: 60000})
	waitFor(t, "a read of the map", func() bool { return c.reads.Load() > 0 })
	for i := 0; i < 4; i++ {
		pushInvoices(q)
	}
	if a, b := len(c.took(1)), len(c.took(2)); a != 2 || b != 2 {
		t.Fatalf("without a map: %d and %d requests, want 2 and 2", a, b)
	}
	urls := []string{c.url(1), c.url(2)}
	ns := NewLoadBalancer(urls, StrategyNamespace, 128, 5000, true)
	affinity := NewLoadBalancer(urls, StrategyAffinity, 128, 5000, true)
	used := map[string]bool{}
	for i := 0; i < 50; i++ {
		key := fmt.Sprintf("q%d:*:g", i)
		got, want := ns.GetURL(key), affinity.GetURL(key)
		if got != want || got != ns.GetURL(key) {
			t.Fatalf("key %s goes to %s, with affinity to %s", key, got, want)
		}
		used[got] = true
	}
	if len(used) != 2 {
		t.Fatalf("50 keys went to %v, want both nodes", used)
	}

	// The leader of billing's group stops answering: the request is sent
	// again to a configured node and succeeds; the next ones skip the
	// leader while it is suspect, and go back to it after.
	c = newFakeCluster(t, 1, 2, 3, 4)
	c.billingMap("v1")
	q = namespaceClient(t, []string{c.url(1)}, &NamespaceRoutingConfig{RefreshMillis: 60000, SuspectMillis: 300})
	reaches(t, q, invoices, c.url(4))
	down := c.nodes[4]
	down.mu.Lock()
	down.answer = func(w http.ResponseWriter, r *http.Request) {
		hj, ok := w.(http.Hijacker)
		if !ok {
			t.Error("no hijacker")
			return
		}
		conn, _, _ := hj.Hijack()
		_ = conn.Close() // no answer at all
	}
	down.mu.Unlock()
	c.clear()
	res, err := q.Queue("invoices").Partition("p").Push(map[string]interface{}{"n": 1}).Execute(context.Background())
	if err != nil {
		t.Fatalf("the push failed with its leader down: %v", err)
	}
	_ = res
	if got := c.took(4); len(got) == 0 {
		t.Fatal("the first attempt did not go to the leader")
	}
	if got := c.took(1); len(got) != 1 {
		t.Fatalf("the retry: %v, want one request on the configured node", got)
	}
	pushInvoices(q)
	if who, _ := c.whoTook(); who != 1 {
		t.Fatalf("while the leader is suspect: node %d, want the configured node 1", who)
	}
	down.mu.Lock()
	down.answer = nil
	down.mu.Unlock()
	time.Sleep(350 * time.Millisecond)
	reaches(t, q, invoices, c.url(4))
	c.clear()
	pushInvoices(q)
	if who, _ := c.whoTook(); who != 4 {
		t.Fatalf("after the suspect time: node %d, want the leader 4", who)
	}
}

func TestNamespaceStrategySpreadsOverMembersWhenAsked(t *testing.T) {
	c := newFakeCluster(t, 1, 2, 3, 4)
	c.billingMap("v1")
	q := namespaceClient(t, []string{c.url(1)}, &NamespaceRoutingConfig{RefreshMillis: 60000, Members: true})
	reaches(t, q, invoices, c.url(3), c.url(4))
	c.clear()
	for i := 0; i < 6; i++ {
		pushInvoices(q)
	}
	three, four := len(c.took(3)), len(c.took(4))
	if three != 3 || four != 3 {
		t.Fatalf("over group 1's members: node 3 %d, node 4 %d, want 3 and 3", three, four)
	}
	for _, id := range []uint64{1, 2} {
		if got := c.took(id); len(got) != 0 {
			t.Fatalf("node %d of the default group got %v", id, got)
		}
	}
}

// Followers: a group's requests go to its members but its leader (node 4
// leads group 1 in billingMap); Sticky: to one of them, every time.
func TestNamespaceStrategySpreadsOverFollowersAndSticksWhenAsked(t *testing.T) {
	c := newFakeCluster(t, 1, 2, 3, 4)
	c.billingMap("v1")
	q := namespaceClient(t, []string{c.url(1)}, &NamespaceRoutingConfig{RefreshMillis: 60000, Members: true, Followers: true})
	reaches(t, q, invoices, c.url(3))
	c.clear()
	for i := 0; i < 6; i++ {
		pushInvoices(q)
	}
	if three, four := len(c.took(3)), len(c.took(4)); three != 6 || four != 0 {
		t.Fatalf("followers only: node 3 %d, node 4 (the leader) %d, want 6 and 0", three, four)
	}
	s := namespaceClient(t, []string{c.url(1)}, &NamespaceRoutingConfig{RefreshMillis: 60000, Members: true, Sticky: true})
	waitFor(t, "a node of group 1", func() bool { _, _, ok := routerOf(s).Route(invoices); return ok })
	c.clear()
	for i := 0; i < 6; i++ {
		pushInvoices(s)
	}
	if three, four := len(c.took(3)), len(c.took(4)); three+four != 6 || (three != 0 && four != 0) {
		t.Fatalf("sticky: node 3 %d, node 4 %d, want all 6 on one of them", three, four)
	}
}

func TestNamespaceStrategyKeepsToKnownURLsWhenAsked(t *testing.T) {
	c := newFakeCluster(t, 1, 2, 3, 4)
	c.billingMap("v1")
	q := namespaceClient(t, []string{c.url(1), c.url(3)}, &NamespaceRoutingConfig{RefreshMillis: 60000, KnownURLsOnly: true})
	waitFor(t, "the map", func() bool { return routerOf(q).Map() != nil })
	// Group 1's leader (node 4) is not a configured URL: any node.
	c.clear()
	pushInvoices(q)
	if got := c.took(4); len(got) != 0 {
		t.Fatalf("an unknown node was routed to: %v", got)
	}
	// The default group's leader (node 1) is one: routed.
	c.clear()
	_, _ = q.Queue("orders").Push(map[string]interface{}{"n": 1}).Execute(context.Background())
	if who, _ := c.whoTook(); who != 1 {
		t.Fatalf("orders reached node %d, want 1", who)
	}
}

func TestAdminPlacesANamespace(t *testing.T) {
	cs := newCaptureServer(t, okJSON(`{"namespace":"billing","group":1,"declared":true}`),
		okJSON(`{"namespace":"billing","group":1,"declared":true}`))
	q, err := New(ClientConfig{URL: cs.URL})
	if err != nil {
		t.Fatal(err)
	}
	out, err := q.Admin().PlaceNamespace(context.Background(), "billing", 1)
	if err != nil || out["declared"] != true {
		t.Fatalf("place: %v %v", out, err)
	}
	if _, err := q.Admin().GetNamespace(context.Background(), "billing"); err != nil {
		t.Fatal(err)
	}
	hits := cs.requests()
	if len(hits) != 2 || hits[0].Method != "PUT" || hits[0].Path != "/api/v1/namespaces/billing" ||
		string(hits[0].Body) != `{"group":1}` || hits[1].Method != "GET" || hits[1].Path != "/api/v1/namespaces/billing" {
		t.Fatalf("requests: %+v", hits)
	}
}

func TestNamespaceStrategyDefaultsToStickyFollowersAndReadsSubClusterHeaders(t *testing.T) {
	// Group 0: leader 1, follower 2. Group 1 (billing): leader 4, followers 3 & 5.
	c := newFakeCluster(t, 1, 2, 3, 4, 5)
	c.setMap("v1", 0, map[string]int{"billing": 1}, map[string]string{"invoices": "billing"},
		fakeGroup{group: 0, leader: 1, members: []uint64{1, 2}},
		fakeGroup{group: 1, leader: 4, members: []uint64{3, 4, 5}},
	)
	// Nil NamespaceRouting defaults to sticky followers.
	q := namespaceClient(t, []string{c.url(1)}, nil)
	waitFor(t, "a follower of group 1", func() bool { _, _, ok := routerOf(q).Route(invoices); return ok })
	c.clear()
	for i := 0; i < 6; i++ {
		pushInvoices(q)
	}
	if len(c.took(4)) != 0 {
		t.Fatalf("default namespace strategy hit leader 4: %d times", len(c.took(4)))
	}
	n3, n5 := len(c.took(3)), len(c.took(5))
	if n3+n5 != 6 || (n3 != 0 && n5 != 0) {
		t.Fatalf("default sticky follower: node 3=%d, node 5=%d, want all 6 on one follower", n3, n5)
	}
	// If the sticky follower fails, the next request stays in group 1 on the
	// other healthy follower instead of bouncing to node 1 (group 0).
	picked := uint64(3)
	other := uint64(5)
	if n5 == 6 {
		picked, other = 5, 3
	}
	routerOf(q).Failed(c.url(picked))
	reaches(t, q, invoices, c.url(other))
	c.clear()
	pushInvoices(q)
	if who, hits := c.whoTook(); who != other {
		t.Fatalf("failover from suspected follower %d: reached %d (%v), want peer follower %d", picked, who, hits, other)
	}

	// Sub-cluster headers (x-queen-sub-cluster / x-queen-sub-cluster-leader)
	// are observed the same as x-queen-group / x-queen-group-leader.
	// Node 3 led before, so it has answered this client already.
	mapLedBy := func(version string, leader uint64) {
		c.setMap(version, 0, map[string]int{"billing": 1}, map[string]string{"invoices": "billing"},
			fakeGroup{group: 0, leader: 1, members: []uint64{1, 2}},
			fakeGroup{group: 1, leader: leader, members: []uint64{3, 4, 5}},
		)
	}
	mapLedBy("v2", 3)
	q2 := namespaceClient(t, []string{c.url(1)}, &NamespaceRoutingConfig{RefreshMillis: 60000, MinRefreshGapMillis: 1, LeaderOnly: true})
	reaches(t, q2, invoices, c.url(3))
	mapLedBy("v3", 4)
	if err := routerOf(q2).Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	reaches(t, q2, invoices, c.url(4))
	n4 := c.nodes[4]
	n4.mu.Lock()
	n4.answer = func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(SubClusterHeader, "1")
		w.Header().Set(SubClusterLeaderHeader, "3")
		_, _ = w.Write([]byte(`{}`))
	}
	n4.mu.Unlock()
	c.clear()
	pushInvoices(q2)
	c.clear()
	pushInvoices(q2)
	if who, hits := c.whoTook(); who != 3 {
		t.Fatalf("after x-queen-sub-cluster-leader=3: reached %d (%v), want 3", who, hits)
	}

	// Node IDs are only unique inside a sub-cluster: two sub-clusters that
	// both number their nodes 1, 2, 3 must keep separate URL tables.
	m, err := ParseRouteMap([]byte(`{
		"version":"v-dup-ids",
		"namespaces":[{"namespace":"billing","subCluster":1}],
		"queues":[{"queue":"invoices","namespace":"billing"}],
		"groups":{"default":0},
		"routes":[
			{"subCluster":0,"leader":1,"nodes":[{"id":1,"address":"sc0-1:6632","voter":true},{"id":2,"address":"sc0-2:6632","voter":true}]},
			{"subCluster":1,"leader":1,"nodes":[{"id":1,"address":"sc1-1:6632","voter":true},{"id":2,"address":"sc1-2:6632","voter":true}]}
		]
	}`))
	if err != nil {
		t.Fatalf("dup-ids map: %v", err)
	}
	dupR := NewNamespaceRouter(NamespaceRouterOptions{URLs: []string{"http://sc0-1:6632"}})
	dupR.state.Store(dupR.derive(m))
	if u, g, ok := dupR.Route(RouteHint{Queue: "orders"}); !ok || g != 0 || u != "http://sc0-1:6632" {
		t.Fatalf("sc0 leader: %q %d %v, want http://sc0-1:6632", u, g, ok)
	}
	if u, g, ok := dupR.Route(RouteHint{Queue: "invoices"}); !ok || g != 1 || u != "http://sc1-1:6632" {
		t.Fatalf("sc1 leader: %q %d %v, want http://sc1-1:6632", u, g, ok)
	}
}

func TestAdminSetNamespaceAliases(t *testing.T) {
	cs := newCaptureServer(t, okJSON(`{"ok":true}`))
	q, err := New(ClientConfig{URL: cs.URL})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := q.Admin().SetNamespaceAliases(context.Background(), "billing", []string{"rates"}, []string{"invoice-run"}); err != nil {
		t.Fatal(err)
	}
	hits := cs.requests()
	if len(hits) != 1 || hits[0].Method != "PUT" || hits[0].Path != "/api/v1/namespaces/billing/aliases" ||
		string(hits[0].Body) != `{"kv":["rates"],"locks":["invoice-run"]}` {
		t.Fatalf("requests: %+v", hits)
	}
}

// ---- as the default strategy: nodes this client cannot reach, clusters
// without sub-clusters

// silentAddress accepts connections and never answers: a request to it waits
// for its timeout. The count is of the connections it got.
func silentAddress(t *testing.T) (string, *atomic.Int64) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	var got atomic.Int64
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			got.Add(1)
			t.Cleanup(func() { _ = conn.Close() })
		}
	}()
	return l.Addr().String(), &got
}

// mapNaming makes the cluster's map name these addresses as the default
// group's nodes, the first one leading.
func (c *fakeCluster) mapNaming(version string, addresses ...string) {
	var nodes []string
	for i, a := range addresses {
		nodes = append(nodes, fmt.Sprintf(`{"id":%d,"address":%q,"voter":true}`, i+1, a))
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.routes = fmt.Sprintf(`{"version":%q,"namespaces":[],"queues":[],"groups":{"default":0},"routes":[{"group":0,"leader":1,"nodes":[%s]}]}`,
		version, strings.Join(nodes, ","))
}

func TestARequestNeverWaitsForAnAddressThatDoesNotAnswer(t *testing.T) {
	c := newFakeCluster(t, 1)
	a, gotA := silentAddress(t)
	b, gotB := silentAddress(t)
	c.mapNaming("v1", a, b)
	q := namespaceClient(t, []string{c.url(1)}, &NamespaceRoutingConfig{Members: true, Followers: true, Sticky: true, SuspectMillis: 20})
	waitFor(t, "the map", func() bool { return routerOf(q).Map() != nil })
	c.clear()
	for i := 0; i < 20; i++ {
		start := time.Now()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, err := q.Queue("invoices").Push(map[string]interface{}{"n": i}).Execute(ctx)
		cancel()
		if took := time.Since(start); err != nil || took > time.Second {
			t.Fatalf("push %d took %v: %v", i, took, err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got := len(c.took(1)); got != 20 {
		t.Fatalf("the configured node took %d of 20", got)
	}
	if gotA.Load()+gotB.Load() == 0 {
		t.Fatal("the addresses were never tried")
	}
}

func TestAnotherClusterAtAnAddressOfTheMapGetsNoRequest(t *testing.T) {
	mine, other := newFakeCluster(t, 1), newFakeCluster(t, 9)
	mine.mapNaming("mine", other.addr(9))
	other.mapNaming("other", other.addr(9))
	q := namespaceClient(t, []string{mine.url(1)}, &NamespaceRoutingConfig{LeaderOnly: true, SuspectMillis: 10})
	waitFor(t, "the map", func() bool { return routerOf(q).Map() != nil })
	mine.clear()
	for i := 0; i < 10; i++ {
		pushInvoices(q)
		time.Sleep(10 * time.Millisecond)
	}
	if other.reads.Load() == 0 {
		t.Fatal("it was never asked for its map")
	}
	if got := other.took(9); len(got) != 0 {
		t.Fatalf("the other cluster got %v", got)
	}
	if got := len(mine.took(1)); got != 10 {
		t.Fatalf("the configured node took %d of 10", got)
	}
}

func TestANodeThatFailedIsAskedBeforeItGetsARequest(t *testing.T) {
	c := newFakeCluster(t, 1, 2)
	c.mapNaming("v1", c.addr(2))
	q := namespaceClient(t, []string{c.url(1)}, &NamespaceRoutingConfig{LeaderOnly: true, SuspectMillis: 10, MinRefreshGapMillis: 60000})
	reaches(t, q, invoices, c.url(2))
	// From here node 2 answers nothing, the map neither.
	var hung atomic.Int64
	c.nodes[2].srv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != RoutesPath {
			c.nodes[2].mu.Lock()
			c.nodes[2].hits = append(c.nodes[2].hits, r.URL.Path)
			c.nodes[2].mu.Unlock()
		} else {
			hung.Add(1)
		}
		conn, _, _ := w.(http.Hijacker).Hijack()
		_ = conn.Close()
	})
	c.clear()
	for i := 0; i < 10; i++ {
		pushInvoices(q)
		time.Sleep(15 * time.Millisecond)
	}
	// One request found it dead (net/http may send it twice on a kept
	// connection); after that, only the router asks.
	if got := c.took(2); len(got) == 0 || len(got) > 2 {
		t.Fatalf("the dead node got %v, want the one request that found it dead", got)
	}
	if got := len(c.took(1)); got != 10 {
		t.Fatalf("the configured node took %d of 10", got)
	}
	if hung.Load() == 0 {
		t.Fatal("the dead node was never asked again")
	}
}

func TestTheDefaultSendsNothingOfItsOwnUntilAnAnswerNamesASubCluster(t *testing.T) {
	c := newFakeCluster(t, 1, 2)
	c.mapNaming("v1", c.addr(2))
	q, err := New(ClientConfig{URL: c.url(1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { q.httpClient.Close() })
	if routerOf(q) == nil {
		t.Fatal("the default strategy has no router")
	}
	for i := 0; i < 3; i++ {
		pushInvoices(q)
	}
	time.Sleep(50 * time.Millisecond)
	if got := c.reads.Load(); got != 0 {
		t.Fatalf("%d reads of the map, want none", got)
	}
	c.answers(1, 0, "1")
	pushInvoices(q)
	reaches(t, q, invoices, c.url(2))
	c.clear()
	pushInvoices(q)
	if who, hits := c.whoTook(); who != 2 {
		t.Fatalf("after the map: node %d (%v), want 2", who, hits)
	}
}
