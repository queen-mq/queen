package cmd

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	clierr "github.com/smartpricing/queen/clients/client-cli/v2/internal/errors"
)

func resetLockFlags() {
	lockGetNamespace = ""
	lockAcqTTL, lockAcqNamespace, lockAcqOwner, lockAcqLimit = "", "", "", 1
	lockRenewToken, lockRenewTTL, lockRenewNamespace, lockRenewSlot, lockRenewOwner = 0, "", "", 0, ""
	lockRelToken, lockRelNamespace, lockRelSlot = 0, "", 0

	resetFlagChanged(lockGetCmd, "namespace")
	resetFlagChanged(lockAcquireCmd, "ttl", "namespace", "owner", "limit")
	resetFlagChanged(lockRenewCmd, "token", "ttl", "namespace", "slot", "owner")
	resetFlagChanged(lockReleaseCmd, "token", "namespace", "slot")
	resetPersistentFlagsChanged()
}

func runLockCLI(t *testing.T, server string, args ...string) (string, string, error) {
	t.Helper()
	resetLockFlags()
	t.Cleanup(resetLockFlags)
	t.Setenv("QUEEN_TENANT", "")
	stop := captureStdio(t)
	err := runCLI(t, server, append([]string{"lock"}, args...)...)
	out, errOut := stop()
	return out, errOut, err
}

func TestLockAcquireOmitsNamespaceWhenEmptyAndSendsWhenSet(t *testing.T) {
	var seen []map[string]any
	var seenTenants []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/v1/locks" {
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
		}
		seenTenants = append(seenTenants, r.Header.Get("x-queen-tenant"))
		var body struct {
			Operations []map[string]any `json:"operations"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatalf("decode locks body: %v", err)
		}
		if len(body.Operations) != 1 {
			t.Fatalf("expected 1 op, got %d", len(body.Operations))
		}
		seen = append(seen, body.Operations[0])
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"results":[{"index":0,"op":"acquire","name":"job","acquired":true,"slot":0,"token":77,"owner":"w1"}]}`))
	}))
	defer srv.Close()

	// Default namespace: "namespace" must be omitted from the wire op.
	stdout, _, err := runLockCLI(t, srv.URL, "acquire", "job", "--ttl", "30s", "--owner", "w1", "-o", "json")
	if err != nil {
		t.Fatalf("lock acquire default: %v", err)
	}
	if _, hasNS := seen[0]["namespace"]; hasNS {
		t.Errorf("expected namespace omitted when empty, got %v", seen[0])
	}
	if seen[0]["op"] != "acquire" || seen[0]["name"] != "job" || seen[0]["ttlSeconds"] != float64(30) || seen[0]["owner"] != "w1" {
		t.Errorf("unexpected default op: %v", seen[0])
	}
	if _, hasLimit := seen[0]["limit"]; hasLimit {
		t.Errorf("expected limit omitted when --limit not passed, got %v", seen[0])
	}
	var got map[string]any
	if err := json.Unmarshal([]byte(stdout), &got); err != nil {
		t.Fatalf("output not json: %v\n%s", err, stdout)
	}
	if got["token"] != float64(77) || got["acquired"] != true {
		t.Errorf("unexpected acquire result: %v", got)
	}

	// Namespaced + semaphore limit + tenant header.
	stdout, _, err = runLockCLI(t, srv.URL, "acquire", "job", "--ttl", "2m", "--namespace", "billing", "--limit", "4", "--tenant", "acme", "-o", "table")
	if err != nil {
		t.Fatalf("lock acquire namespaced: %v", err)
	}
	if seen[1]["namespace"] != "billing" || seen[1]["ttlSeconds"] != float64(120) || seen[1]["limit"] != float64(4) {
		t.Errorf("unexpected namespaced op: %v", seen[1])
	}
	if seenTenants[1] != "acme" {
		t.Errorf("x-queen-tenant = %q, want acme", seenTenants[1])
	}
	if !strings.Contains(stdout, `acquired lock "job"`) || !strings.Contains(stdout, "token=77") {
		t.Errorf("unexpected table summary: %q", stdout)
	}
}

func TestLockAcquireHeldExitsEmpty(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"results":[{"index":0,"op":"acquire","name":"job","acquired":false,"reason":"held","holders":[{"slot":0,"owner":"other"}]}]}`))
	}))
	defer srv.Close()

	stdout, _, err := runLockCLI(t, srv.URL, "acquire", "job", "--ttl", "45", "-o", "json")
	if clierr.CodeOf(err) != clierr.CodeEmpty {
		t.Fatalf("held lock should exit %d, got %d (%v)", clierr.CodeEmpty, clierr.CodeOf(err), err)
	}
	var got map[string]any
	if err := json.Unmarshal([]byte(stdout), &got); err != nil {
		t.Fatalf("output not json: %v\n%s", err, stdout)
	}
	if got["acquired"] != false || got["reason"] != "held" {
		t.Errorf("unexpected held result: %v", got)
	}
}

func TestLockGetRenewAndReleaseWireAndTables(t *testing.T) {
	var ops []map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Operations []map[string]any `json:"operations"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		op := body.Operations[0]
		ops = append(ops, op)
		w.Header().Set("Content-Type", "application/json")
		switch op["op"] {
		case "get":
			_, _ = w.Write([]byte(`{"results":[{"index":0,"op":"get","name":"invoice-run","held":true,"holders":[{"slot":0,"owner":"w1","token":42,"since":"2026-12-20T09:00:00Z","expiresAt":"2026-12-20T09:01:00Z","renewedAt":"2026-12-20T09:00:30Z"}]}]}`))
		case "renew":
			if op["token"] == float64(999) {
				_, _ = w.Write([]byte(`{"results":[{"index":0,"op":"renew","name":"invoice-run","renewed":false,"reason":"lost","slot":1,"holders":[]}]}`))
				return
			}
			_, _ = w.Write([]byte(`{"results":[{"index":0,"op":"renew","name":"invoice-run","renewed":true,"slot":1,"token":43}]}`))
		case "release":
			if op["token"] == float64(999) {
				_, _ = w.Write([]byte(`{"results":[{"index":0,"op":"release","name":"invoice-run","released":false,"reason":"lost","slot":0,"holders":[]}]}`))
				return
			}
			_, _ = w.Write([]byte(`{"results":[{"index":0,"op":"release","name":"invoice-run","released":true,"slot":1}]}`))
		}
	}))
	defer srv.Close()

	// get with namespace in table format
	stdout, _, err := runLockCLI(t, srv.URL, "get", "invoice-run", "--namespace", "billing", "-o", "table")
	if err != nil {
		t.Fatalf("lock get: %v", err)
	}
	if ops[0]["op"] != "get" || ops[0]["name"] != "invoice-run" || ops[0]["namespace"] != "billing" {
		t.Errorf("unexpected get op: %v", ops[0])
	}
	for _, want := range []string{"Lock: invoice-run", "Namespace: billing", "Held: true", "SLOT", "OWNER", "TOKEN", "w1", "42"} {
		if !strings.Contains(stdout, want) {
			t.Errorf("lock get table missing %q:\n%s", want, stdout)
		}
	}

	// get without namespace omits field
	_, _, err = runLockCLI(t, srv.URL, "get", "invoice-run", "-o", "json")
	if err != nil {
		t.Fatalf("lock get default: %v", err)
	}
	if _, hasNS := ops[1]["namespace"]; hasNS {
		t.Errorf("lock get should omit empty namespace: %v", ops[1])
	}

	// renew success with --slot and --namespace
	stdout, _, err = runLockCLI(t, srv.URL, "renew", "invoice-run", "--token", "42", "--ttl", "1m", "--slot", "1", "--namespace", "billing", "-o", "table")
	if err != nil {
		t.Fatalf("lock renew: %v", err)
	}
	if ops[2]["op"] != "renew" || ops[2]["token"] != float64(42) || ops[2]["ttlSeconds"] != float64(60) || ops[2]["slot"] != float64(1) || ops[2]["namespace"] != "billing" {
		t.Errorf("unexpected renew op: %v", ops[2])
	}
	if !strings.Contains(stdout, "renewed lock") || !strings.Contains(stdout, "token=43") {
		t.Errorf("unexpected renew summary: %q", stdout)
	}

	// renew lost -> exit 4
	_, _, err = runLockCLI(t, srv.URL, "renew", "invoice-run", "--token", "999", "--ttl", "30s", "--slot", "1", "-o", "json")
	if clierr.CodeOf(err) != clierr.CodeEmpty {
		t.Errorf("lost renew should exit %d, got %d (%v)", clierr.CodeEmpty, clierr.CodeOf(err), err)
	}

	// release success with --slot and without --namespace
	stdout, _, err = runLockCLI(t, srv.URL, "release", "invoice-run", "--token", "43", "--slot", "1", "-o", "table")
	if err != nil {
		t.Fatalf("lock release: %v", err)
	}
	if ops[4]["op"] != "release" || ops[4]["token"] != float64(43) || ops[4]["slot"] != float64(1) {
		t.Errorf("unexpected release op: %v", ops[4])
	}
	if _, hasNS := ops[4]["namespace"]; hasNS {
		t.Errorf("lock release should omit empty namespace: %v", ops[4])
	}
	if !strings.Contains(stdout, `released lock "invoice-run" slot=1`) {
		t.Errorf("unexpected release summary: %q", stdout)
	}

	// release lost -> exit 4
	_, _, err = runLockCLI(t, srv.URL, "release", "invoice-run", "--token", "999", "-o", "json")
	if clierr.CodeOf(err) != clierr.CodeEmpty {
		t.Errorf("lost release should exit %d, got %d (%v)", clierr.CodeEmpty, clierr.CodeOf(err), err)
	}
}

func TestLockValidationAndServerErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"locks_bad_request","reason":"locks_bad_namespace","detail":"namespace cannot start with queen-"}`))
	}))
	defer srv.Close()

	// Missing --ttl
	_, _, err := runLockCLI(t, srv.URL, "acquire", "job")
	if clierr.CodeOf(err) != clierr.CodeUser {
		t.Errorf("missing --ttl should exit %d, got %d (%v)", clierr.CodeUser, clierr.CodeOf(err), err)
	}
	// Sub-second --ttl rejected
	_, _, err = runLockCLI(t, srv.URL, "acquire", "job", "--ttl", "500ms")
	if clierr.CodeOf(err) != clierr.CodeUser {
		t.Errorf("sub-second --ttl should exit %d, got %d (%v)", clierr.CodeUser, clierr.CodeOf(err), err)
	}
	// Missing --token on release
	_, _, err = runLockCLI(t, srv.URL, "release", "job")
	if clierr.CodeOf(err) != clierr.CodeUser {
		t.Errorf("missing --token should exit %d, got %d (%v)", clierr.CodeUser, clierr.CodeOf(err), err)
	}
	// Server 400 surfaces reason + detail cleanly
	_, _, err = runLockCLI(t, srv.URL, "get", "job", "--namespace", "queen-bad")
	if clierr.CodeOf(err) != clierr.CodeServer {
		t.Errorf("400 should exit %d, got %d (%v)", clierr.CodeServer, clierr.CodeOf(err), err)
	}
	if !strings.Contains(err.Error(), "locks_bad_namespace") || !strings.Contains(err.Error(), "queen-") {
		t.Errorf("error missing reason/detail: %v", err)
	}
}
