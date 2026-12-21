package broker

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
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
