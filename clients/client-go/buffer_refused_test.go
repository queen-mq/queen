package queen

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

// A push answers 201 with a status per item. The buffer read only whether the
// request failed, so what the broker refused inside an answer was dropped and
// nobody was told. It goes back to the head of the buffer now, and after five
// attempts it is dropped loudly.

// refusingBroker stores pushed payloads, refusing each as often as it is told.
type refusingBroker struct {
	*httptest.Server
	status string

	mu       sync.Mutex
	refusals map[int]int // payload -> how often it is still refused
	requests [][]int
	stored   []int
	slow     chan struct{} // when set, a request waits for it
}

func newRefusingBroker(t *testing.T, status string, refusals map[int]int) *refusingBroker {
	b := &refusingBroker{status: status, refusals: refusals}
	b.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct{ Items []struct{ Payload int } }
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("push body: %v", err)
		}
		if b.slow != nil {
			<-b.slow
		}
		b.mu.Lock()
		defer b.mu.Unlock()
		var sent []int
		var answer []map[string]string
		for _, item := range body.Items {
			sent = append(sent, item.Payload)
			if b.refusals[item.Payload] > 0 {
				b.refusals[item.Payload]--
				answer = append(answer, map[string]string{"status": b.status, "error": "its partition is held"})
				continue
			}
			b.stored = append(b.stored, item.Payload)
			answer = append(answer, map[string]string{"status": "queued"})
		}
		b.requests = append(b.requests, sent)
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(answer)
	}))
	t.Cleanup(b.Close)
	return b
}

// buffered pushes 0..n-1 one by one through a buffer of three and flushes it.
func buffered(t *testing.T, b *refusingBroker, n int, onError func([]PushItem, error)) *Queen {
	t.Helper()
	client, err := New(ClientConfig{URL: b.URL, RetryAttempts: 1, OnBufferError: onError})
	if err != nil {
		t.Fatal(err)
	}
	config := BufferConfig{MessageCount: 3, TimeMillis: 60000, MaxSize: 12, RetryDelayMillis: 1}
	for i := 0; i < n; i++ {
		if _, err := client.Queue("q").Buffer(config).Push(i).Execute(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if err := client.FlushAllBuffers(context.Background()); err != nil {
		t.Fatal(err)
	}
	return client
}

func TestARefusedMessageGoesBackToTheHeadUntilItLands(t *testing.T) {
	for _, status := range []string{"error", "failed", "something-new"} {
		b := newRefusingBroker(t, status, map[int]int{1: 4, 2: 1})
		client := buffered(t, b, 5, func(items []PushItem, err error) {
			t.Errorf("%s: dropped %v: %v", status, items, err)
		})
		// 1 is refused four times, the most a message is without being
		// dropped, also while others join it in the batch.
		want := [][]int{{0, 1, 2}, {1, 2}, {1}, {1}, {1}, {3, 4}}
		if !reflect.DeepEqual(b.requests, want) {
			t.Errorf("%s: sent %v, want %v", status, b.requests, want)
		}
		if stats := client.GetBufferStats(); stats.TotalBufferedMessages != 0 || stats.DroppedMessages != 0 {
			t.Errorf("%s: %+v", status, stats)
		}
	}
}

func TestAMessageTheBrokerKeepsRefusingIsDroppedAndReported(t *testing.T) {
	b := newRefusingBroker(t, "error", map[int]int{1: 1000})
	var lost []PushItem
	var why error
	client := buffered(t, b, 3, func(items []PushItem, err error) { lost, why = append(lost, items...), err })

	if want := [][]int{{0, 1, 2}, {1}, {1}, {1}, {1}}; !reflect.DeepEqual(b.requests, want) {
		t.Errorf("sent %v, want %v", b.requests, want)
	}
	if len(lost) != 1 || lost[0].Payload != 1 {
		t.Fatalf("the hook got %v", lost)
	}
	if !strings.Contains(why.Error(), "1 buffered message(s) for q/Default refused by the broker 5 times and dropped: its partition is held") {
		t.Errorf("why: %v", why)
	}
	if stats := client.GetBufferStats(); stats.TotalBufferedMessages != 0 || stats.DroppedMessages != 1 {
		t.Errorf("%+v", stats)
	}
}

func TestWithoutAHookTheLossIsSaidOnStderr(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	saved := os.Stderr
	os.Stderr = w
	buffered(t, newRefusingBroker(t, "error", map[int]int{0: 1000}), 1, nil)
	os.Stderr = saved
	_ = w.Close()
	said, _ := io.ReadAll(r)
	if !strings.Contains(string(said), "[queen buffer] 1 buffered message(s) for q/Default refused by the broker 5 times") {
		t.Errorf("stderr: %q", said)
	}
}

// How often a message was refused is counted by its place at the head: it stays
// right when the next batch takes only some of the refused ones.
func TestTheCountsFollowTheirMessages(t *testing.T) {
	items := func(ids ...string) (out []PushItem) {
		for _, id := range ids {
			out = append(out, PushItem{TransactionID: id})
		}
		return out
	}
	mb := NewMessageBuffer("q/p", BufferConfig{}, nil, nil)
	mb.items = items("d", "e")
	refused := func(at ...int) *refusedItems { return &refusedItems{at: at, why: make([]string, len(at))} }

	again, dropped := mb.takeBack(items("a", "b", "c"), refused(0, 2))
	if !again || dropped != nil || !reflect.DeepEqual(mb.items, items("a", "c", "d", "e")) || !reflect.DeepEqual(mb.refusals, []int{1, 1}) {
		t.Fatalf("%v %v %v %v", again, dropped, mb.items, mb.refusals)
	}
	// Only "a" is in the next batch, and refused again; "c" keeps its one.
	mb.items = mb.items[1:]
	again, _ = mb.takeBack(items("a"), refused(0))
	if !again || !reflect.DeepEqual(mb.refusals, []int{2, 1}) {
		t.Fatalf("%v %v", again, mb.refusals)
	}
	// Both and "d": "a" lands.
	mb.items = mb.items[3:]
	again, _ = mb.takeBack(items("a", "c", "d"), refused(1, 2))
	if !again || !reflect.DeepEqual(mb.items, items("c", "d", "e")) || !reflect.DeepEqual(mb.refusals, []int{2, 1}) {
		t.Fatalf("%v %v %v", again, mb.items, mb.refusals)
	}
	mb.items = mb.items[2:]
	if again, _ = mb.takeBack(items("c", "d"), nil); again || mb.refusals != nil {
		t.Fatalf("%v %v", again, mb.refusals)
	}
}

// Close waits for a flush that is already running. It returned at once, and the
// batch that flush was holding ended with the process.
func TestCloseWaitsForTheFlushThatRuns(t *testing.T) {
	b := newRefusingBroker(t, "error", map[int]int{0: 1})
	b.slow = make(chan struct{})
	client, err := New(ClientConfig{URL: b.URL, RetryAttempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	config := BufferConfig{MessageCount: 100, TimeMillis: 1, RetryDelayMillis: 1}
	if _, err := client.Queue("q").Buffer(config).Push(0).Execute(context.Background()); err != nil {
		t.Fatal(err)
	}
	// The timer's flush holds the message in its request.
	for deadline := time.Now().Add(5 * time.Second); client.GetBufferStats().TotalBufferedMessages > 0; {
		if time.Now().After(deadline) {
			t.Fatal("the timer never flushed")
		}
		time.Sleep(time.Millisecond)
	}

	short, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := client.Close(short); err == nil {
		t.Error("closed while a message was still in a request")
	}
	close(b.slow)
	if err := client.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if !reflect.DeepEqual(b.stored, []int{0}) {
		t.Errorf("stored at the end of Close: %v", b.stored)
	}
}
