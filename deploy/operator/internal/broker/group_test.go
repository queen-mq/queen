package broker

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
)

// serveQuery answers each "METHOD path?query" with a status and a body, and
// records every request with its query.
func serveQuery(t *testing.T, group string, answers map[string][2]string) (*Client, *[]string) {
	t.Helper()
	var seen []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		key := r.Method + " " + r.URL.Path
		if r.URL.RawQuery != "" {
			key += "?" + r.URL.RawQuery
		}
		seen = append(seen, key)
		a, ok := answers[key]
		if !ok {
			http.NotFound(w, r)
			return
		}
		code, _ := strconv.Atoi(a[0])
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_, _ = io.WriteString(w, a[1])
	}))
	t.Cleanup(srv.Close)
	u, _ := url.Parse(srv.URL)
	host, port, _ := strings.Cut(u.Host, ":")
	p, _ := strconv.Atoi(port)
	return &Client{T: &hostTransport{Direct{HTTP: srv.Client(), Port: int32(p)}, host}, Group: group}, &seen
}

const (
	groupOne = `{"engine":"raft","group":1,"membership":{"nodeId":1,"source":"leader","leader":1,"term":2,"voters":[1,2,3],"learners":[],"promoteMaxLag":1000,"members":[]}}`
	// What a node of several groups answered before `?group=` was read on
	// the membership route: every group's.
	everyGroup = `{"engine":"raft","groups":[` +
		`{"group":0,"status":200,"body":{"engine":"raft","membership":{"nodeId":2,"source":"follower","leader":3,"voters":[1,2,3],"learners":[],"members":[]}}},` +
		`{"group":1,"status":200,"body":{"engine":"raft","membership":{"nodeId":1,"source":"leader","leader":1,"voters":[1,2,3],"learners":[4],"members":[]}}}]}`
	ownGroupOnly   = `{"engine":"raft","membership":{"nodeId":1,"source":"leader","leader":1,"term":2,"voters":[1,2,3],"learners":[],"members":[]}}`
	catalogsAnswer = `{"engine":"raft","group":4095,"catalog":true,"membership":{"nodeId":2,"source":"leader","leader":2,"term":5,"voters":[1,2,3],"learners":[],"members":[]}}`
)

// A sub-cluster's client names its group in every membership read and
// change, and probes through the broker's own probe of that group.
func TestAGroupClientNamesItsGroupEverywhere(t *testing.T) {
	ok := `{"engine":"raft","ok":true,"membership":{"leader":1,"voters":[1,2,3],"learners":[],"members":[]}}`
	c, seen := serveQuery(t, "1", map[string][2]string{
		"GET /api/v1/system/raft/membership?group=1":              {"200", groupOne},
		"POST /api/v1/system/raft/membership/learners?group=1":    {"200", ok},
		"POST /api/v1/system/raft/membership/promote?group=1":     {"200", ok},
		"DELETE /api/v1/system/raft/membership/members/4?group=1": {"200", ok},
		"PUT /api/v1/system/raft/probe?group=1":                   {"200", `{"applied":true}`},
	})
	ctx := context.Background()
	m, err := c.Membership(ctx, "p")
	if err != nil || m.Source != "leader" || len(m.Voters) != 3 {
		t.Fatalf("%+v %v", m, err)
	}
	if _, err := c.AddLearner(ctx, "p", 4, "r", "h"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Promote(ctx, "p", []int64{4}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Remove(ctx, "p", 4); err != nil {
		t.Fatal(err)
	}
	if err := c.Probe(ctx, "p"); err != nil {
		t.Fatal(err)
	}
	for _, s := range *seen {
		if strings.Contains(s, "/kv/") {
			t.Fatalf("a sub-cluster's probe is not a KV write, which goes to its namespace's home: %v", *seen)
		}
	}
	if len(*seen) != 5 {
		t.Fatalf("%v", *seen)
	}
}

// A node of several groups that answers every group's membership at once:
// the client takes the entry of its own group, never another's.
func TestAnAnswerOfEveryGroupGivesTheAskedOne(t *testing.T) {
	c, _ := serveQuery(t, "1", map[string][2]string{
		"GET /api/v1/system/raft/membership?group=1": {"200", everyGroup},
	})
	m, err := c.Membership(context.Background(), "p")
	if err != nil {
		t.Fatal(err)
	}
	if m.Source != "leader" || *m.Leader != 1 || len(m.Learners) != 1 {
		t.Fatalf("group 1's entry: %+v", m)
	}
	c2, _ := serveQuery(t, "2", map[string][2]string{
		"GET /api/v1/system/raft/membership?group=2": {"200", everyGroup},
	})
	if _, err := c2.Membership(context.Background(), "p"); RefusedCode(err) != "no_such_group" {
		t.Fatalf("a group the node did not list: %v", err)
	}
}

// The catalog's membership is the catalog's only when the answer says so: a
// node that runs no catalog answers with its one group's.
func TestTheCatalogsMembershipMustSayItIsTheCatalogs(t *testing.T) {
	c, _ := serveQuery(t, CatalogGroup, map[string][2]string{
		"GET /api/v1/system/raft/membership?group=catalog": {"200", ownGroupOnly},
	})
	if _, err := c.Membership(context.Background(), "p"); RefusedCode(err) != "not_the_catalog" {
		t.Fatalf("a node's own group taken for the catalog: %v", err)
	}
	c2, _ := serveQuery(t, CatalogGroup, map[string][2]string{
		"GET /api/v1/system/raft/membership?group=catalog": {"200", catalogsAnswer},
	})
	m, err := c2.Membership(context.Background(), "p")
	if err != nil || *m.Leader != 2 {
		t.Fatalf("%+v %v", m, err)
	}
}

// Sub-cluster 0's pods may still run a release without the probe route
// while the cluster turns into sub-clusters with an upgrade: their KV write
// lands in sub-cluster 0, the home. Any other sub-cluster has no such
// fallback: a KV write would prove nothing of it.
func TestAProbeOfSubClusterZeroFallsBackOnAnOlderBroker(t *testing.T) {
	c, seen := serveQuery(t, "0", map[string][2]string{
		"PUT /api/v1/kv/queen-operator/probe": {"200", `{"applied":true}`},
	})
	if err := c.Probe(context.Background(), "p"); err != nil {
		t.Fatalf("%v %v", err, *seen)
	}
	if len(*seen) != 2 || !strings.HasPrefix((*seen)[0], "PUT /api/v1/system/raft/probe?group=0") {
		t.Fatalf("%v", *seen)
	}
	c1, _ := serveQuery(t, "1", map[string][2]string{
		"PUT /api/v1/kv/queen-operator/probe": {"200", `{"applied":true}`},
	})
	if err := c1.Probe(context.Background(), "p"); err == nil {
		t.Fatalf("sub-cluster 1 proven by a write to the home")
	}
	c2, _ := serveQuery(t, "1", map[string][2]string{
		"PUT /api/v1/system/raft/probe?group=1": {"503", `{"applied":false,"code":"not_applied"}`},
	})
	if err := c2.Probe(context.Background(), "p"); err == nil {
		t.Fatalf("a probe that did not apply")
	}
}

// A cluster of one group: the requests of a broker that knows no groups.
func TestAClientWithoutAGroupSendsNoGroup(t *testing.T) {
	c, seen := serveQuery(t, "", map[string][2]string{
		"GET /api/v1/system/raft/membership":  {"200", ownGroupOnly},
		"PUT /api/v1/kv/queen-operator/probe": {"200", `{"applied":true}`},
	})
	if _, err := c.Membership(context.Background(), "p"); err != nil {
		t.Fatal(err)
	}
	if err := c.Probe(context.Background(), "p"); err != nil {
		t.Fatal(err)
	}
	for _, s := range *seen {
		if strings.Contains(s, "group=") {
			t.Fatalf("%v", *seen)
		}
	}
}

// A node of a cluster made of sub-clusters reports apply per group it runs:
// its health is read, and a failure in any group is a failure.
func TestTheHealthOfANodeOfSeveralGroupsIsRead(t *testing.T) {
	for _, c := range []struct {
		body   string
		failed bool
	}{
		{`{"status":"healthy","engine":"raft","version":"2.13.0","raft":{"role":"follower","leader":true,"term":1,"applied":78,"commit":78,"lag":0,"quorumAckMs":285,"apply":[{"apply":{"failure":null,"skipped":[]},"group":0}]}}`, false},
		{`{"status":"settling","engine":"raft","version":"2.13.0","raft":{"role":"stopped","leader":false,"term":2,"apply":[{"apply":{"failure":null,"skipped":[]},"group":0},{"apply":{"failure":{"index":9,"class":"deterministic"},"skipped":[]},"group":1}]}}`, true},
		{`{"status":"healthy","engine":"raft","version":"2.13.0","raft":{"role":"leader","leader":true,"term":1}}`, false},
	} {
		cl, _ := serveQuery(t, "1", map[string][2]string{"GET /health": {"200", c.body}})
		h, err := cl.Health(context.Background(), "queen-sc1-0")
		if err != nil {
			t.Fatalf("%s: %v", c.body, err)
		}
		if h.Raft.Role == "" || h.ApplyFailed() != c.failed {
			t.Fatalf("%s: role %q, failed %v", c.body, h.Raft.Role, h.ApplyFailed())
		}
	}
}

// A change of the catalog's members answers with the change's own result:
// its success is a success, though the answer carries no catalog mark (only
// a read must say it is the catalog's).
func TestACatalogChangeThatCommittedIsASuccess(t *testing.T) {
	ok := `{"engine":"raft","ok":true,"membership":{"leader":1,"voters":[1,2],"learners":[],"members":[]}}`
	c, _ := serveQuery(t, CatalogGroup, map[string][2]string{
		"DELETE /api/v1/system/raft/membership/members/3?group=catalog": {"200", ok},
		"POST /api/v1/system/raft/membership/learners?group=catalog":    {"200", ok},
		"POST /api/v1/system/raft/membership/promote?group=catalog":     {"200", ok},
	})
	ctx := context.Background()
	if m, err := c.Remove(ctx, "p", 3); err != nil || len(m.Voters) != 2 {
		t.Fatalf("%+v %v", m, err)
	}
	if _, err := c.AddLearner(ctx, "p", 3, "r", "h"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Promote(ctx, "p", []int64{3}); err != nil {
		t.Fatal(err)
	}
}

// A client of no group that meets a node of several groups (a cluster of
// sub-clusters whose list was emptied) reads the node's group 0: the
// cluster's own pods.
func TestAClientOfNoGroupReadsGroupZeroOfANodeOfSeveral(t *testing.T) {
	c, _ := serveQuery(t, "", map[string][2]string{
		"GET /api/v1/system/raft/membership": {"200", everyGroup},
	})
	m, err := c.Membership(context.Background(), "p")
	if err != nil || *m.Leader != 3 || m.Source != "follower" {
		t.Fatalf("group 0's entry: %+v %v", m, err)
	}
}
