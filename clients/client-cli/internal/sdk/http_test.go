package sdk

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/smartpricing/queen/clients/client-cli/v2/internal/config"
	queen "github.com/smartpricing/queen/clients/client-go/v2"
)

func TestHTTPHelpersSendAuthTenantAndQuery(t *testing.T) {
	var gotMethod, gotPath, gotQuery, gotAuth, gotTenant, gotCT string
	var gotBody map[string]any

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotQuery = r.URL.RawQuery
		gotAuth = r.Header.Get("Authorization")
		gotTenant = r.Header.Get("x-queen-tenant")
		gotCT = r.Header.Get("Content-Type")
		gotBody = nil
		if r.Body != nil {
			_ = json.NewDecoder(r.Body).Decode(&gotBody)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	c, err := New(&config.Resolved{
		Server: srv.URL + "/",
		Token:  "secret-tok",
		Tenant: "acme",
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = c.Close(context.Background()) }()

	var out map[string]any
	if err := c.GetJSON(context.Background(), "/api/v1/cluster/moves?state=running", &out); err != nil {
		t.Fatalf("GetJSON: %v", err)
	}
	if gotMethod != http.MethodGet || gotPath != "/api/v1/cluster/moves" || gotQuery != "state=running" {
		t.Errorf("GET got %s %s?%s", gotMethod, gotPath, gotQuery)
	}
	if gotAuth != "Bearer secret-tok" {
		t.Errorf("Authorization = %q, want Bearer secret-tok", gotAuth)
	}
	if gotTenant != "acme" {
		t.Errorf("x-queen-tenant = %q, want acme", gotTenant)
	}
	if out["ok"] != true {
		t.Errorf("decoded out = %v", out)
	}

	if err := c.PostJSON(context.Background(), "/api/v1/cluster/moves", map[string]any{"to": 1}, &out); err != nil {
		t.Fatalf("PostJSON: %v", err)
	}
	if gotMethod != http.MethodPost || gotCT != "application/json" || gotBody["to"] != float64(1) {
		t.Errorf("POST got method=%s ct=%q body=%v", gotMethod, gotCT, gotBody)
	}

	if err := c.PutJSON(context.Background(), "/api/v1/cluster/homes/default", map[string]any{"subCluster": 2}, &out); err != nil {
		t.Fatalf("PutJSON: %v", err)
	}
	if gotMethod != http.MethodPut || gotPath != "/api/v1/cluster/homes/default" || gotBody["subCluster"] != float64(2) {
		t.Errorf("PUT got method=%s path=%s body=%v", gotMethod, gotPath, gotBody)
	}
}

func TestHTTPHelpersOmitEmptyAuthAndTenant(t *testing.T) {
	var hasAuth, hasTenant bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, hasAuth = r.Header["Authorization"]
		_, hasTenant = r.Header["X-Queen-Tenant"]
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()

	c, err := New(&config.Resolved{Server: srv.URL})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = c.Close(context.Background()) }()

	if err := c.PostJSON(context.Background(), "/api/v1/system/link/promote", nil, nil); err != nil {
		t.Fatalf("PostJSON nil body: %v", err)
	}
	if hasAuth || hasTenant {
		t.Errorf("expected no auth/tenant headers when empty; hasAuth=%v hasTenant=%v", hasAuth, hasTenant)
	}
}

func TestHTTPHelpersReturnStructuredHTTPError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Retry-After", "5")
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`{"code":"not_empty","error":"sub-cluster 1 still holds namespaces","namespaces":["billing"]}`))
	}))
	defer srv.Close()

	c, err := New(&config.Resolved{Server: srv.URL})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = c.Close(context.Background()) }()

	err = c.PostJSON(context.Background(), "/api/v1/cluster/sub-clusters/1/retire", nil, nil)
	if err == nil {
		t.Fatal("expected error on 409")
	}
	var he *queen.HTTPError
	if !errors.As(err, &he) {
		t.Fatalf("expected *queen.HTTPError, got %T: %v", err, err)
	}
	if he.StatusCode != http.StatusConflict || he.Code != "not_empty" {
		t.Errorf("HTTPError = status %d code %q, want 409 not_empty", he.StatusCode, he.Code)
	}
	if he.RetryAfterSeconds == nil || *he.RetryAfterSeconds != 5 {
		t.Errorf("RetryAfterSeconds = %v, want 5", he.RetryAfterSeconds)
	}
}

func TestHTTPHelpersHonorInsecureTLS(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"role":"primary"}`))
	}))
	defer srv.Close()

	strict, err := New(&config.Resolved{Server: srv.URL, Insecure: false})
	if err != nil {
		t.Fatalf("New strict: %v", err)
	}
	defer func() { _ = strict.Close(context.Background()) }()

	var out map[string]any
	if err := strict.GetJSON(context.Background(), "/api/v1/system/link", &out); err == nil {
		t.Fatal("strict TLS client unexpectedly accepted self-signed cert")
	}

	insecure, err := New(&config.Resolved{Server: srv.URL, Insecure: true})
	if err != nil {
		t.Fatalf("New insecure: %v", err)
	}
	defer func() { _ = insecure.Close(context.Background()) }()

	if err := insecure.GetJSON(context.Background(), "/api/v1/system/link", &out); err != nil {
		t.Fatalf("insecure TLS client failed: %v", err)
	}
	if out["role"] != "primary" {
		t.Errorf("got %v, want role=primary", out)
	}
}
