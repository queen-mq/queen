package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"mqload/internal/core"

	queen "github.com/smartpricing/queen/clients/client-go/v2"
)

func TestPlaceParsesNamespaceGroupPairs(t *testing.T) {
	got, err := parsePlace(" billing=1, shop=2 ,")
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(got) != "[{billing 1} {shop 2}]" {
		t.Fatalf("placements %v", got)
	}
	for _, bad := range []string{"billing", "billing=x", "=1", "billing=-1", "billing=1,billing=2"} {
		if _, err := parsePlace(bad); err == nil {
			t.Errorf("%q was taken", bad)
		}
	}
	q := &queenFlags{urls: "http://a", route: "anywhere"}
	if err := q.finalize(testCfg()); err == nil {
		t.Fatal("-route anywhere was taken")
	}
}

func TestQueuesAreConfiguredIntoTheNamespaceAskedFor(t *testing.T) {
	byName := &queenFlags{}
	if ns := byName.namespaceOf("orders.eu-3"); ns != "orders" {
		t.Fatalf("by name: %q", ns)
	}
	if ns := byName.namespaceOf("bench"); ns != "" {
		t.Fatalf("no dot: %q", ns)
	}
	asked := &queenFlags{namespace: "billing"}
	if ns := asked.namespaceOf("ns0.s1"); ns != "billing" {
		t.Fatalf("-namespace billing: %q", ns)
	}
}

// fakeBroker records every request (method, path, body) and answers /health, the placement, the configure and the
// routing call; node is what it answers every other request with.
type fakeBroker struct {
	srv    *httptest.Server
	mu     sync.Mutex
	hits   []string
	routes string
	down   bool
	placed map[string]int // namespace -> group, from its PUTs
}

func newFakeBroker(t *testing.T) *fakeBroker {
	b := &fakeBroker{placed: map[string]int{}}
	b.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		b.mu.Lock()
		down, routes := b.down, b.routes
		if r.URL.Path != queen.RoutesPath {
			b.hits = append(b.hits, strings.TrimSpace(r.Method+" "+r.URL.Path+" "+string(body)))
		}
		ns, isNs := strings.CutPrefix(r.URL.Path, "/api/v1/namespaces/")
		var placement []byte
		if isNs {
			if r.Method == "PUT" {
				var g struct{ Group int }
				_ = json.Unmarshal(body, &g)
				b.placed[ns] = g.Group
			}
			g, declared := b.placed[ns]
			placement, _ = json.Marshal(map[string]any{"namespace": ns, "group": g, "declared": declared})
		}
		b.mu.Unlock()
		if down {
			hj, _ := w.(http.Hijacker)
			conn, _, _ := hj.Hijack()
			_ = conn.Close()
			return
		}
		switch {
		case r.URL.Path == "/health":
			_, _ = w.Write([]byte(`{"status":"healthy","version":"t","raft":{"role":"leader","leader":true}}`))
		case r.URL.Path == queen.RoutesPath && routes != "":
			_, _ = w.Write([]byte(routes))
		case r.URL.Path == queen.RoutesPath:
			http.Error(w, "{}", http.StatusNotFound)
		case r.URL.Path == "/api/v1/configure":
			_, _ = w.Write([]byte(`{"options":{"leaseTime":30}}`))
		case r.URL.Path == "/api/v1/push":
			_, _ = w.Write([]byte(`[{"status":"queued"}]`))
		case isNs:
			_, _ = w.Write(placement)
		default:
			_, _ = w.Write([]byte(`{"namespace":"billing","group":1,"declared":true}`))
		}
	}))
	t.Cleanup(b.srv.Close)
	return b
}

func (b *fakeBroker) took() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := b.hits
	b.hits = nil
	return out
}

func (b *fakeBroker) addr() string { return strings.TrimPrefix(b.srv.URL, "http://") }

func TestSetupPlacesNamespacesAndConfiguresTheQueuesIntoOne(t *testing.T) {
	b := newFakeBroker(t)
	qf := &queenFlags{urls: b.srv.URL, place: "billing=1", namespace: "billing", configure: true}
	cfg := &core.Config{}
	fs := flag.NewFlagSet("qload-test", flag.ContinueOnError)
	cfg.Register(fs)
	if err := fs.Parse([]string{"-topic", "ns0.s1", "-topics", "1", "-partitions", "4", "-create=true"}); err != nil {
		t.Fatal(err)
	}
	if err := cfg.Finalize(); err != nil {
		t.Fatal(err)
	}
	if err := qf.finalize(cfg); err != nil {
		t.Fatal(err)
	}
	run, err := core.NewRun(cfg, "qload-test")
	if err != nil {
		t.Fatal(err)
	}
	a := &admin{cli: newHTTP(qf.url, 4, 5*time.Second, 1), qf: qf, cfg: cfg, run: run}
	if err := a.setup(context.Background()); err != nil {
		t.Fatal(err)
	}
	hits := b.took()
	if len(hits) != 4 || hits[0] != "GET /health" || hits[1] != "GET /api/v1/namespaces/billing" ||
		hits[2] != `PUT /api/v1/namespaces/billing {"group":1}` {
		t.Fatalf("requests: %q", hits)
	}
	var conf struct {
		Queue     string `json:"queue"`
		Namespace string `json:"namespace"`
	}
	if !strings.HasPrefix(hits[3], "POST /api/v1/configure ") ||
		json.Unmarshal([]byte(strings.TrimPrefix(hits[3], "POST /api/v1/configure ")), &conf) != nil ||
		conf.Queue != "ns0.s1" || conf.Namespace != "billing" {
		t.Fatalf("configure: %q", hits[3])
	}

	// The next step's setup finds it placed and leaves it (the broker refuses even the same placement again once a
	// queue is configured into the namespace).
	if err := a.setup(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, h := range b.took() {
		if strings.HasPrefix(h, "PUT ") {
			t.Fatalf("placed again: %q", h)
		}
	}
	// Placed in another group: refused here, before anything is configured.
	qf.placements = []placement{{ns: "billing", group: 2}}
	if err := a.setup(context.Background()); err == nil || !strings.Contains(err.Error(), "placed in group 1") {
		t.Fatalf("another group: %v", err)
	}
}

// routingMap is a map of two groups: 0 (the default) led by node 1 at addr0, 1 led by node 2 at addr1, with queue
// "invoices" configured into billing, placed in group 1.
func routingMap(addr0, addr1 string) string {
	return fmt.Sprintf(`{"version":"v1","namespaces":[{"namespace":"billing","group":1}],
		"queues":[{"queue":"invoices","namespace":"billing"}],"groups":{"default":0,"tenantGroups":1,"namespaceGroups":[1]},
		"routes":[{"group":0,"leader":1,"nodes":[{"id":1,"address":%q,"voter":true}]},
		          {"group":1,"leader":2,"nodes":[{"id":2,"address":%q,"voter":true}]}]}`, addr0, addr1)
}

func TestRoutedRequestsGoToTheirGroupsLeaderAndFallBackToTheNode(t *testing.T) {
	base, leader := newFakeBroker(t), newFakeBroker(t)
	base.routes = routingMap(base.addr(), leader.addr())
	qf := &queenFlags{urls: base.srv.URL, route: routeNamespace, routeEvery: time.Minute}
	if err := qf.finalize(testCfg()); err != nil {
		t.Fatal(err)
	}
	cli := newHTTP(qf.url, 4, 5*time.Second, len(qf.list))
	cli.router = newRouter(qf, cli)
	defer cli.router.Close()
	if err := cli.router.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	push := func(queue string) error {
		_, _, err := cli.doRoute(context.Background(), queen.RouteHint{Queue: queue}, "POST", "/api/v1/push", []byte(`{}`))
		return err
	}

	// A queue of billing: group 1's leader; one of no namespace: the default group's (here the base node itself).
	if err := push("invoices"); err != nil {
		t.Fatal(err)
	}
	if got := leader.took(); len(got) != 1 || len(base.took()) != 0 {
		t.Fatalf("invoices: leader took %q", got)
	}
	if err := push("orders"); err != nil {
		t.Fatal(err)
	}
	if got := base.took(); len(got) != 1 || len(leader.took()) != 0 {
		t.Fatalf("orders: base took %q", got)
	}
	// An ack batch goes where its first message's partition id says: group 1's range.
	msgs := []qmsg{{TransactionID: "t", PartitionID: fmt.Sprint(uint64(1)<<40 + 7), LeaseID: "g1.l"}}
	_, _ = cli.ackBatch(context.Background(), msgs, "")
	if got := leader.took(); len(got) != 1 || !strings.HasPrefix(got[0], "POST /api/v1/ack/batch") {
		t.Fatalf("ack: leader took %q", got)
	}

	// The leader stops answering: that request fails (qload never retries: it is counted as any failure), and the
	// next ones go to the base node while the leader is suspect.
	leader.mu.Lock()
	leader.down = true
	leader.mu.Unlock()
	if err := push("invoices"); err == nil {
		t.Fatal("a push to a node that did not answer succeeded")
	}
	leader.took()
	if err := push("invoices"); err != nil {
		t.Fatalf("the fallback to the base node: %v", err)
	}
	if got := base.took(); len(got) != 1 {
		t.Fatalf("while the leader is suspect: base took %q", got)
	}
	if cli.routed.Load() != 4 || cli.unrouted.Load() != 1 {
		t.Fatalf("routed %d, to base %d", cli.routed.Load(), cli.unrouted.Load())
	}
	if !strings.Contains(cli.routeStats(), "version=v1") {
		t.Fatalf("stats %q", cli.routeStats())
	}
}

func TestWithoutARoutingMapEveryRequestGoesToTheNode(t *testing.T) {
	base := newFakeBroker(t) // answers the routing call 404: a broker of one group, or an older one
	qf := &queenFlags{urls: base.srv.URL, route: routeNamespace, routeEvery: time.Minute}
	if err := qf.finalize(testCfg()); err != nil {
		t.Fatal(err)
	}
	cli := newHTTP(qf.url, 4, 5*time.Second, 1)
	cli.router = newRouter(qf, cli)
	defer cli.router.Close()
	if err := cli.router.Refresh(context.Background()); err == nil {
		t.Fatal("a 404 read as a map")
	}
	if _, _, err := cli.doRoute(context.Background(), queen.RouteHint{Queue: "invoices"}, "POST", "/api/v1/push", []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	if got := base.took(); len(got) != 1 || cli.unrouted.Load() != 1 {
		t.Fatalf("base took %q, unrouted %d", got, cli.unrouted.Load())
	}
}
