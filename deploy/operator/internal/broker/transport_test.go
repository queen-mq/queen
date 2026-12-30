package broker

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
)

// Through the API server's pod proxy a request's query reaches the pod as a
// query: `?group=1` must not be escaped into the proxied path, where the
// broker would answer for its whole node or for no route at all.
func TestTheAPIServerProxyPassesTheQueryOn(t *testing.T) {
	var gotPath, gotQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		gotPath, gotQuery = r.URL.Path, r.URL.RawQuery
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"applied":true}`)
	}))
	t.Cleanup(srv.Close)
	cfg := &rest.Config{Host: srv.URL, ContentConfig: rest.ContentConfig{
		GroupVersion:         &schema.GroupVersion{Version: "v1"},
		NegotiatedSerializer: scheme.Codecs.WithoutConversion(),
	}, APIPath: "/api"}
	rc, err := rest.RESTClientFor(cfg)
	if err != nil {
		t.Fatal(err)
	}
	tr := &ViaAPIServer{REST: rc, Namespace: "queen", Port: 6632}
	status, _, err := tr.Do(context.Background(), "queen-sc1-0", "PUT", "/api/v1/system/raft/probe?group=1", nil)
	if err != nil || status != 200 {
		t.Fatalf("%d %v", status, err)
	}
	if gotPath != "/api/v1/namespaces/queen/pods/queen-sc1-0:6632/proxy/api/v1/system/raft/probe" || gotQuery != "group=1" {
		t.Fatalf("path %q, query %q", gotPath, gotQuery)
	}
	// Without a query, as before.
	if _, _, err := tr.Do(context.Background(), "queen-0", "GET", "/health", nil); err != nil {
		t.Fatal(err)
	}
	if gotPath != "/api/v1/namespaces/queen/pods/queen-0:6632/proxy/health" || gotQuery != "" {
		t.Fatalf("path %q, query %q", gotPath, gotQuery)
	}
}

// A broker with JWT_ENABLED keeps the membership for the admin role: each call
// carries the operator's token, and none when it has none. A refused one says
// what the operator lacks, and a refusal that is not about the token does not.
func TestEveryCallCarriesTheAdminToken(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Host != "queen-1.queen-headless.queen.svc.cluster.local:6632":
			t.Errorf("asked %s", r.Host)
		case r.Header.Get("Authorization") == "Bearer the-admin-token" && r.Method == "DELETE":
			w.WriteHeader(http.StatusConflict)
			_, _ = io.WriteString(w, `{"ok":false,"code":"no_quorum","error":"two voters left"}`)
		case r.Header.Get("Authorization") == "Bearer the-admin-token":
			_, _ = io.WriteString(w, membership)
		case len(r.Header.Values("Authorization")) == 0:
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, `{"error":"Authentication required"}`)
		default:
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, `{"error":"Insufficient permissions"}`)
		}
	}))
	t.Cleanup(srv.Close)
	// Every pod's name leads to the test server.
	hc := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, srv.Listener.Addr().String())
	}}}
	with := func(token string) *Client {
		return &Client{T: &Direct{HTTP: hc, Domain: "queen-headless.queen.svc.cluster.local", Port: 6632, Token: token}}
	}
	m, err := with("the-admin-token").Membership(context.Background(), "queen-1")
	if err != nil || !m.IsVoter(1) {
		t.Fatalf("%+v %v", m, err)
	}
	for token, status := range map[string]int{"": 401, "an-app-token": 403} {
		_, err := with(token).Membership(context.Background(), "queen-1")
		var r *Refused
		if !errors.As(err, &r) || r.Status != status || !strings.Contains(err.Error(), "QUEEN_ADMIN_TOKEN") {
			t.Fatalf("token %q: %v", token, err)
		}
	}
	_, err = with("the-admin-token").Remove(context.Background(), "queen-1", 3)
	var r *Refused
	if !errors.As(err, &r) || r.Code != "no_quorum" || strings.Contains(err.Error(), "QUEEN_ADMIN_TOKEN") {
		t.Fatalf("%v", err)
	}
}
