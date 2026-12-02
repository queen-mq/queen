// A cut or malformed answer is an error, never an answer (client 2.12).
//
// Until then Post dropped the error of reading the body: a 200 whose body
// was cut on its way did not parse, came back as {"raw": ...} with no error,
// and GetState read "no rows" from it. A window's reducer then started from
// an empty state, and its next cycle wrote that over the stored one. Found
// by reading the code on 2026-11-30; a dropped connection is enough.
package runtime

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

const wholeState = `{"rows":[{"key":"k","value":{"acc":41}}],"success":true}`

// cutAnswer answers 200 with the length of whole, sends its first keep bytes
// and drops the connection.
func cutAnswer(t *testing.T, w http.ResponseWriter, whole string, keep int) {
	t.Helper()
	hj, ok := w.(http.Hijacker)
	if !ok {
		t.Fatal("the test server cannot hijack its connection")
	}
	conn, buf, err := hj.Hijack()
	if err != nil {
		t.Fatalf("hijack: %v", err)
	}
	fmt.Fprintf(buf, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s",
		len(whole), whole[:keep])
	_ = buf.Flush()
	_ = conn.Close()
}

func TestGetStateFailsOnACutAnswer(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		cutAnswer(t, w, wholeState, 20)
	}))
	defer srv.Close()

	c := NewHTTPClient(srv.URL, "", 2000, 1)
	state, err := GetState(context.Background(), c, "q", "p", nil)
	if err == nil {
		t.Fatalf("a cut answer was taken for the state: %v", state)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("a cut answer is asked for again: %d calls, want 2", got)
	}
}

func TestGetStateReadsTheStateOnceTheAnswerIsWhole(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) == 1 {
			cutAnswer(t, w, wholeState, 20)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(wholeState))
	}))
	defer srv.Close()

	c := NewHTTPClient(srv.URL, "", 2000, 2)
	state, err := GetState(context.Background(), c, "q", "p", nil)
	if err != nil {
		t.Fatalf("the second answer was whole: %v", err)
	}
	row, _ := state["k"].(map[string]interface{})
	if row == nil || row["acc"] != float64(41) {
		t.Fatalf("state = %v, want k -> {acc: 41}", state)
	}
}

func TestGetStateFailsOnAnAnswerThatIsNotTheState(t *testing.T) {
	for _, body := range []string{
		``,                        // an empty 200
		`not json`,                // not JSON at all
		`{"rows":[{"key":"k"`,     // short, with a clean end
		`{"success":true}`,        // no rows
		`{"rows":null}`,           // rows that are not a list
		`{"rows":{"key":"k"}}`,    // the same
		`[{"key":"k","value":1}]`, // not an object
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(body))
		}))
		c := NewHTTPClient(srv.URL, "", 2000, 1)
		state, err := GetState(context.Background(), c, "q", "p", nil)
		srv.Close()
		if err == nil {
			t.Errorf("body %q was taken for the state: %v", body, state)
		}
	}
}

func TestGetStateTakesAnEmptyListForAnEmptyState(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"rows":[],"success":true}`))
	}))
	defer srv.Close()

	c := NewHTTPClient(srv.URL, "", 2000, 1)
	state, err := GetState(context.Background(), c, "q", "p", nil)
	if err != nil || len(state) != 0 {
		t.Fatalf("state = %v, err = %v; want an empty state and no error", state, err)
	}
}

// An error answer that is not JSON still names its status: only a 2xx must
// be the JSON the route answers.
func TestPostKeepsAnErrorAnswerThatIsNotJSON(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte("bad gateway page"))
	}))
	defer srv.Close()

	c := NewHTTPClient(srv.URL, "", 2000, 1)
	_, err := c.Post(context.Background(), "/streams/v1/state/get", map[string]interface{}{})
	he, ok := err.(*HTTPError)
	if !ok || he.Status != http.StatusBadRequest {
		t.Fatalf("err = %v, want the 400 as an HTTPError", err)
	}
}
