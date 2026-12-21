package cmd

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	clierr "github.com/smartpricing/queen/clients/client-cli/v2/internal/errors"
)

func resetNamespaceFlags() {
	nsPlaceSkipConsumed = false
	nsPlaceWait = false
	nsAliasesKV = nil
	nsAliasesLocks = nil
	resetFlagChanged(namespacePlaceCmd, "skip-consumed", "wait")
	resetFlagChanged(namespaceAliasesCmd, "kv", "locks")
	resetPersistentFlagsChanged()
}

func runNamespaceCLI(t *testing.T, server string, args ...string) (string, string, error) {
	t.Helper()
	resetNamespaceFlags()
	t.Cleanup(resetNamespaceFlags)
	t.Setenv("QUEEN_TENANT", "")
	stop := captureStdio(t)
	err := runCLI(t, server, append([]string{"namespace"}, args...)...)
	out, errOut := stop()
	return out, errOut, err
}

func TestNamespaceListPreserved(t *testing.T) {
	var gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"namespaces":[{"name":"billing","queueCount":4,"taskCount":2}]}`))
	}))
	defer srv.Close()

	stdout, _, err := runNamespaceCLI(t, srv.URL, "list", "-o", "table")
	if err != nil {
		t.Fatalf("namespace list: %v", err)
	}
	if gotPath != "/api/v1/resources/namespaces" {
		t.Errorf("path = %q, want /api/v1/resources/namespaces", gotPath)
	}
	if !strings.Contains(stdout, "billing") || !strings.Contains(stdout, "4") {
		t.Errorf("unexpected namespace list table:\n%s", stdout)
	}
}

func TestNamespaceGetTableAndJSON(t *testing.T) {
	var gotPath, gotTenant string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotTenant = r.Header.Get("x-queen-tenant")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"namespace": "billing",
			"group": 1,
			"subCluster": 1,
			"placementVersion": 3,
			"declared": true,
			"aliases": {"kv": ["billing-state", "billing-cache"], "locks": ["invoice-run"]}
		}`))
	}))
	defer srv.Close()

	stdout, _, err := runNamespaceCLI(t, srv.URL, "get", "billing", "--tenant", "acme", "-o", "table")
	if err != nil {
		t.Fatalf("namespace get table: %v", err)
	}
	if gotPath != "/api/v1/namespaces/billing" {
		t.Errorf("path = %q, want /api/v1/namespaces/billing", gotPath)
	}
	if gotTenant != "acme" {
		t.Errorf("x-queen-tenant = %q, want acme", gotTenant)
	}
	for _, want := range []string{"NAMESPACE", "SUB-CLUSTER", "VERSION", "DECLARED", "KV ALIASES", "LOCK ALIASES", "billing", "1", "3", "yes", "billing-state,billing-cache", "invoice-run"} {
		if !strings.Contains(stdout, want) {
			t.Errorf("namespace get table missing %q:\n%s", want, stdout)
		}
	}

	stdout, _, err = runNamespaceCLI(t, srv.URL, "get", "billing", "-o", "json")
	if err != nil {
		t.Fatalf("namespace get json: %v", err)
	}
	var got map[string]any
	if err := json.Unmarshal([]byte(stdout), &got); err != nil {
		t.Fatalf("not json: %v\n%s", err, stdout)
	}
	if got["subCluster"] != float64(1) || got["placementVersion"] != float64(3) || got["declared"] != true {
		t.Errorf("unexpected json: %v", got)
	}
}

func TestNamespacePlaceWireAndWait(t *testing.T) {
	origPoll := movePollInterval
	movePollInterval = 5 * time.Millisecond
	t.Cleanup(func() { movePollInterval = origPoll })

	var putBodies []map[string]any
	polls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPut && r.URL.Path == "/api/v1/namespaces/billing":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			putBodies = append(putBodies, body)
			if body["subCluster"] == "auto" {
				w.WriteHeader(http.StatusAccepted)
				_, _ = w.Write([]byte(`{"move":"m-auto-1","subCluster":2}`))
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"namespace":"billing","subCluster":1,"group":1}`))
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/cluster/moves/m-auto-1":
			polls++
			step := "copyingMessages"
			if polls >= 2 {
				step = "keeping"
			}
			_, _ = w.Write([]byte(`{"id":"m-auto-1","step":"` + step + `","from":0,"to":2,"pausedMs":450}`))
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	// Numeric subCluster without --skip-consumed: skipConsumed must be omitted.
	stdout, _, err := runNamespaceCLI(t, srv.URL, "place", "billing", "1", "-o", "table")
	if err != nil {
		t.Fatalf("namespace place 1: %v", err)
	}
	if putBodies[0]["subCluster"] != float64(1) {
		t.Errorf("subCluster = %v, want 1", putBodies[0]["subCluster"])
	}
	if _, has := putBodies[0]["skipConsumed"]; has {
		t.Errorf("skipConsumed must be omitted when false: %v", putBodies[0])
	}
	if !strings.Contains(stdout, `namespace "billing" placed in sub-cluster 1`) {
		t.Errorf("unexpected place table output: %q", stdout)
	}

	// "auto" with --skip-consumed and --wait
	stdout, _, err = runNamespaceCLI(t, srv.URL, "place", "billing", "auto", "--skip-consumed", "--wait", "-o", "json")
	if err != nil {
		t.Fatalf("namespace place auto --wait: %v", err)
	}
	if putBodies[1]["subCluster"] != "auto" || putBodies[1]["skipConsumed"] != true {
		t.Errorf("unexpected auto body: %v", putBodies[1])
	}
	if polls < 2 {
		t.Errorf("expected at least 2 move polls, got %d", polls)
	}
	var finalMove map[string]any
	if err := json.Unmarshal([]byte(stdout), &finalMove); err != nil {
		t.Fatalf("wait output not json: %v\n%s", err, stdout)
	}
	if finalMove["id"] != "m-auto-1" || finalMove["step"] != "keeping" {
		t.Errorf("unexpected final move: %v", finalMove)
	}

	// Invalid sub-cluster arg rejected before HTTP call
	_, _, err = runNamespaceCLI(t, srv.URL, "place", "billing", "bogus")
	if clierr.CodeOf(err) != clierr.CodeUser {
		t.Errorf("invalid target should exit %d, got %d (%v)", clierr.CodeUser, clierr.CodeOf(err), err)
	}
}

func TestNamespaceAliasesWireAndRefusal(t *testing.T) {
	var gotBody map[string]any
	var gotPath string
	conflict := false

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		_ = json.NewDecoder(r.Body).Decode(&gotBody)
		w.Header().Set("Content-Type", "application/json")
		if conflict {
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"code":"alias_elsewhere","kvNamespace":"old-kv","subCluster":0,"error":"KV namespace \"old-kv\" holds data in sub-cluster 0"}`))
			return
		}
		_, _ = w.Write([]byte(`{"namespace":"billing","aliases":{"kv":["k1","k2"],"locks":["l1"]}}`))
	}))
	defer srv.Close()

	stdout, _, err := runNamespaceCLI(t, srv.URL, "aliases", "billing", "--kv", "k1,k2", "--locks", "l1", "-o", "json")
	if err != nil {
		t.Fatalf("namespace aliases: %v", err)
	}
	if gotPath != "/api/v1/namespaces/billing/aliases" {
		t.Errorf("path = %q", gotPath)
	}
	kv, _ := gotBody["kv"].([]any)
	locks, _ := gotBody["locks"].([]any)
	if len(kv) != 2 || kv[0] != "k1" || kv[1] != "k2" || len(locks) != 1 || locks[0] != "l1" {
		t.Errorf("unexpected aliases body: %v", gotBody)
	}
	if !strings.Contains(stdout, `"billing"`) {
		t.Errorf("unexpected aliases output: %s", stdout)
	}

	// Empty flags rejected client-side
	_, _, err = runNamespaceCLI(t, srv.URL, "aliases", "billing")
	if clierr.CodeOf(err) != clierr.CodeUser {
		t.Errorf("empty aliases should exit %d, got %d (%v)", clierr.CodeUser, clierr.CodeOf(err), err)
	}

	// 409 alias_elsewhere surfaces code + kvNamespace
	conflict = true
	_, _, err = runNamespaceCLI(t, srv.URL, "aliases", "billing", "--kv", "old-kv")
	if clierr.CodeOf(err) != clierr.CodeServer {
		t.Errorf("409 alias_elsewhere should exit %d, got %d (%v)", clierr.CodeServer, clierr.CodeOf(err), err)
	}
	if !strings.Contains(err.Error(), "alias_elsewhere") || !strings.Contains(err.Error(), "old-kv") {
		t.Errorf("error missing alias_elsewhere details: %v", err)
	}
}

func TestNamespaceRoutesTableAndJSON(t *testing.T) {
	const routesBody = `{
		"version": "deadbeef01",
		"groups": {"default": 0, "tenantGroups": 1, "namespaceGroups": [1, 2]},
		"namespaces": [{"namespace": "billing", "group": 1}],
		"queues": [{"queue": "invoices", "namespace": "billing"}],
		"routes": [
			{"group": 0, "leader": 1, "nodes": [{"id": 1, "address": "127.0.0.1:6632", "voter": true}]},
			{"group": 1, "leader": 2, "nodes": [{"id": 2, "address": "127.0.0.1:6633", "voter": true}]}
		]
	}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/v1/namespaces" {
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(routesBody))
	}))
	defer srv.Close()

	stdout, _, err := runNamespaceCLI(t, srv.URL, "routes", "-o", "table")
	if err != nil {
		t.Fatalf("namespace routes table: %v", err)
	}
	for _, want := range []string{
		"Version: deadbeef01",
		"Default group: 0",
		"Placed namespaces: 1",
		"Mapped queues: 1",
		"GROUP", "LEADER", "NODES", "NAMESPACES", "QUEUES",
		"1@127.0.0.1:6632", "2@127.0.0.1:6633", "billing", "invoices",
	} {
		if !strings.Contains(stdout, want) {
			t.Errorf("routes table missing %q:\n%s", want, stdout)
		}
	}

	stdout, _, err = runNamespaceCLI(t, srv.URL, "routes", "-o", "json")
	if err != nil {
		t.Fatalf("namespace routes json: %v", err)
	}
	var got map[string]any
	if err := json.Unmarshal([]byte(stdout), &got); err != nil {
		t.Fatalf("routes json parse: %v\n%s", err, stdout)
	}
	if got["version"] != "deadbeef01" {
		t.Errorf("version = %v", got["version"])
	}
}

func TestQueueConfigureAndCreateSendNamespace(t *testing.T) {
	srv, bodies := captureConfigure(t)
	t.Cleanup(func() {
		queueCfgNamespace = ""
		resetFlagChanged(queueConfigureCmd, "namespace")
		resetPersistentFlagsChanged()
	})
	resetPersistentFlagsChanged()

	if err := runQueenctl(t, srv.URL, "queue", "create", "invoices", "--namespace", "billing"); err != nil {
		t.Fatalf("queue create --namespace: %v", err)
	}
	if len(*bodies) != 1 {
		t.Fatalf("expected 1 configure call, got %d", len(*bodies))
	}
	if got := (*bodies)[0]["namespace"]; got != "billing" {
		t.Errorf("configure namespace = %v, want billing (body=%v)", got, (*bodies)[0])
	}
}
