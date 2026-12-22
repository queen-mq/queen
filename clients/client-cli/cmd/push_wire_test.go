package cmd

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	clierr "github.com/smartpricing/queen/clients/client-cli/v2/internal/errors"
)

// bench took every 201 for a stored batch: with messages refused it printed a
// rate for the whole --total, and then waited for messages nobody had.
func TestBenchEndsWithAnErrorWhenAMessageIsRefused(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct{ Items []json.RawMessage }
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("push body is not JSON: %v", err)
		}
		out := make([]map[string]any, len(body.Items))
		for i := range out {
			out[i] = map[string]any{"status": "queued"}
		}
		out[0] = map[string]any{"status": "error", "error": "the queue is full"}
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(out)
	}))
	t.Cleanup(srv.Close)

	// 4 producers with 5 messages each, in batches of 5: 4 pushes, 1 refused in each.
	err := runQueenctl(t, srv.URL, "bench", "--auto-create=false", "--skip-pop", "--total", "20", "--batch", "5")
	if err == nil || !strings.Contains(err.Error(), "4 of 20 messages refused by the broker: the queue is full") {
		t.Fatalf("got: %v", err)
	}
	if code := clierr.CodeOf(err); code != clierr.CodeServer {
		t.Fatalf("exit code %d", code)
	}
}

// A push answers 201 with a status per message. A refused one was counted as
// `failed=1` on a line `--quiet` hides, and the command ended with exit code 0:
// a script went on as if every message was stored.
func TestPushEndsWithAnErrorWhenAMessageIsRefused(t *testing.T) {
	answer := func(status string) *httptest.Server {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var body struct {
				Items []struct {
					Payload struct{ N int }
				}
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Errorf("push body is not JSON: %v", err)
			}
			out := make([]map[string]any, len(body.Items))
			for i, item := range body.Items {
				out[i] = map[string]any{"status": "queued"}
				if item.Payload.N == 2 {
					out[i] = map[string]any{"status": status, "error": "its partition is held"}
				}
			}
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(out)
		}))
		t.Cleanup(srv.Close)
		return srv
	}
	file := filepath.Join(t.TempDir(), "events.ndjson")
	if err := os.WriteFile(file, []byte("{\"n\":1}\n{\"n\":2}\n{\"n\":3}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	saved := pushFile
	t.Cleanup(func() { pushFile = saved })

	for _, status := range []string{"error", "failed"} {
		err := runQueenctl(t, answer(status).URL, "push", "orders", "--file", file)
		if err == nil || !strings.Contains(err.Error(), "1 of 3 messages refused by the broker: its partition is held") {
			t.Fatalf("%s: %v", status, err)
		}
		if code := clierr.CodeOf(err); code != clierr.CodeServer {
			t.Fatalf("%s: exit code %d", status, code)
		}
	}
	for _, status := range []string{"queued", "duplicate"} {
		if err := runQueenctl(t, answer(status).URL, "push", "orders", "--file", file); err != nil {
			t.Fatalf("%s: %v", status, err)
		}
	}
}
