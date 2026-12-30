package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	clierr "github.com/smartpricing/queen/clients/client-cli/v2/internal/errors"
	queen "github.com/smartpricing/queen/clients/client-go/v2"
)

// What `queenctl apply` says and refuses before it writes.
//
// apply_test.go pins what a manifest binds and apply_wire_test.go what a write
// carries. This file is about everything between the two: the diff against the
// queues as they are, the manifests that would weaken a queue by leaving an
// option out, and the promise that nothing is written until every document has
// been read and checked.

// applyBroker is a broker as far as `apply` can tell: it lists the queues it
// was given, and records every call that writes, in order.
type applyBroker struct {
	srv *httptest.Server
	// listing is the body of GET /api/v1/resources/queues.
	listing string
	// refuse is a queue whose configure the broker refuses.
	refuse string
	// behind: the broker answers a configure before the history is all read.
	behind bool
	// onWrite, when set, runs as a write arrives.
	onWrite func()

	requests int
	writes   []string
	// options are those of each configure, in order.
	options []map[string]any
}

func newApplyBroker(t *testing.T, queues ...string) *applyBroker {
	t.Helper()
	b := &applyBroker{listing: `{"queues":[` + strings.Join(queues, ",") + `]}`}
	b.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b.requests++
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == queuesPath:
			_, _ = w.Write([]byte(b.listing))
		case r.URL.Path == "/api/v1/configure":
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Errorf("configure body is not JSON: %v", err)
			}
			b.writes = append(b.writes, fmt.Sprintf("configure %v", body["queue"]))
			options, _ := body["options"].(map[string]any)
			b.options = append(b.options, options)
			if b.onWrite != nil {
				b.onWrite()
			}
			if body["queue"] == b.refuse {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"no such luck","code":"bad_request"}`))
				return
			}
			_, _ = fmt.Fprintf(w, `{"configured":true,"options":{},"route":{},"catchingUp":%v}`, b.behind)
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/seek"):
			b.writes = append(b.writes, "seek "+r.URL.Path)
			_, _ = w.Write([]byte(`{"success":true}`))
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(b.srv.Close)
	return b
}

// listedQueue is one row of the listing: a queue at the broker's defaults, as
// 2.12.3 answers it, with the given options and top-level keys on top.
func listedQueue(t *testing.T, name string, options, top map[string]any) string {
	t.Helper()
	row := map[string]any{}
	if err := json.Unmarshal([]byte(`{"name":"","namespace":"","task":"","partitions":0,"options":{
	  "completedRetentionSeconds":0,"deadLetterQueue":true,"dedupWindowSeconds":3600,"delayedProcessing":0,
	  "dlqAfterMaxRetries":true,"encryptionEnabled":false,"leaseTime":300,"maxQueueSize":0,"maxSize":0,
	  "maxWaitTimeSeconds":0,"minPopWaitTime":0,"priority":0,"retentionEnabled":false,"retentionSeconds":0,
	  "retentionSinkHold":"","retentionSinkHoldMaxSeconds":604800,"retryDelay":1000,"retryLimit":3,"ttl":3600,
	  "windowBuffer":0}}`), &row); err != nil {
		t.Fatalf("fixture: %v", err)
	}
	row["name"] = name
	for k, v := range options {
		row["options"].(map[string]any)[k] = v
	}
	for k, v := range top {
		row[k] = v
	}
	b, err := json.Marshal(row)
	if err != nil {
		t.Fatalf("fixture: %v", err)
	}
	return string(b)
}

// runApply runs `queenctl apply -f <tmpfile>` with its output on, which
// applyManifest (always --quiet) does not show.
func runApply(t *testing.T, b *applyBroker, src string, extra ...string) (stdout string, err error) {
	t.Helper()
	reset := func() { applyFile, applyDryRun = "", false }
	reset()
	t.Cleanup(reset)
	path := filepath.Join(t.TempDir(), "manifest.yaml")
	if err := os.WriteFile(path, []byte(src), 0o600); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	stop := captureStdio(t)
	err = runCLI(t, b.srv.URL, append([]string{"apply", "-f", path}, extra...)...)
	stdout, _ = stop()
	return stdout, err
}

func wantCode(t *testing.T, err error, want int) {
	t.Helper()
	if got := clierr.CodeOf(err); got != want {
		t.Fatalf("exit code %d, want %d (error: %v)", got, want, err)
	}
}

func wantWrites(t *testing.T, b *applyBroker, want ...string) {
	t.Helper()
	if len(b.writes) != len(want) || (len(want) > 0 && !reflect.DeepEqual(b.writes, want)) {
		t.Fatalf("the broker received %v, want %v", b.writes, want)
	}
}

// The manifest most of this file applies: one queue that changes, by what it
// says and by what it leaves out, one that is new and one already as described.
const threeQueues = `kind: Queue
name: orders
config:
  leaseTime: 60
  retryLimit: 5
---
kind: Queue
name: emails
namespace: notify
config:
  leaseTime: 30
---
kind: Queue
name: audit
config:
  leaseTime: 300
  deadLetterQueue: null
`

const threeQueuesDiff = `Queue "orders": changes
  namespace: "billing" -> "" (not in the manifest: the default)
  retryLimit: 3 -> 5
  dedupWindowSeconds: 86400 -> 3600 (not in the manifest: the default)
Queue "emails": new
  namespace: "notify"
  leaseTime: 30
Queue "audit": no changes
`

func threeQueuesBroker(t *testing.T) *applyBroker {
	return newApplyBroker(t,
		listedQueue(t, "audit", nil, nil),
		listedQueue(t, "orders", map[string]any{"leaseTime": 60, "dedupWindowSeconds": 86400},
			map[string]any{"namespace": "billing"}))
}

// A dry run used to say `would apply Queue "orders"` whatever the file held. It
// is where a reset has to be visible: the two lines this manifest never wrote
// are the ones a reviewer cannot find in the file.
func TestApplyDryRunShowsWhatWouldChange(t *testing.T) {
	b := threeQueuesBroker(t)
	stdout, err := runApply(t, b, threeQueues, "--dry-run")
	wantCode(t, err, clierr.CodeOK)
	if want := threeQueuesDiff + "[dry-run] nothing was sent\n"; stdout != want {
		t.Fatalf("printed\n%s\nwant\n%s", stdout, want)
	}
	wantWrites(t, b)
}

// A real apply prints the same diff, before the first write: afterwards the old
// values are gone, and the log of the job is the only place left to read them.
// Every document is sent, the unchanged one included: the broker decides what a
// replacement does, and this command's list of defaults only describes it.
func TestApplyPrintsTheDiffAndSendsEveryDocument(t *testing.T) {
	b := threeQueuesBroker(t)
	stdout, err := runApply(t, b, threeQueues)
	wantCode(t, err, clierr.CodeOK)
	want := threeQueuesDiff + "applied Queue \"orders\"\napplied Queue \"emails\"\napplied Queue \"audit\"\n"
	if stdout != want {
		t.Fatalf("printed\n%s\nwant\n%s", stdout, want)
	}
	wantWrites(t, b, "configure orders", "configure emails", "configure audit")

	b = threeQueuesBroker(t)
	stdout, err = runApply(t, b, threeQueues, "--quiet")
	wantCode(t, err, clierr.CodeOK)
	if stdout != "" {
		t.Errorf("--quiet printed %q", stdout)
	}
}

// Exit code 4 is "success with nothing to do", so a job can branch on a dry run
// without reading it. A real apply keeps its 0: a job that applies the same file
// at every merge must not fail on the merges that change no queue.
func TestApplyDryRunExitsFourWhenNothingChanges(t *testing.T) {
	const src = "kind: Queue\nname: audit\nconfig:\n  leaseTime: 300\n"
	b := newApplyBroker(t, listedQueue(t, "audit", nil, nil))
	stdout, err := runApply(t, b, src, "--dry-run")
	wantCode(t, err, clierr.CodeEmpty)
	if !strings.Contains(stdout, `Queue "audit": no changes`) {
		t.Errorf("printed %q", stdout)
	}

	_, err = runApply(t, b, src)
	wantCode(t, err, clierr.CodeOK)
	wantWrites(t, b, "configure audit")
}

// A seek is not a state to compare: it moves the group every time it is sent.
func TestApplyDryRunCountsASeekAsAChange(t *testing.T) {
	b := newApplyBroker(t, listedQueue(t, "orders", nil, nil))
	stdout, err := runApply(t, b, `kind: Queue
name: orders
---
kind: ConsumerGroup
name: analyzer
queue: orders
seek-to: beginning
`, "--dry-run")
	wantCode(t, err, clierr.CodeOK)
	if !strings.Contains(stdout, `ConsumerGroup "analyzer": seeks "orders" to beginning`) {
		t.Errorf("printed %q", stdout)
	}
	wantWrites(t, b)
}

// applyResult is the document -o json prints.
type applyResult struct {
	DryRun    bool     `json:"dryRun"`
	Changed   bool     `json:"changed"`
	Refused   []string `json:"refused"`
	Documents []struct {
		Kind    string `json:"kind"`
		Name    string `json:"name"`
		Action  string `json:"action"`
		Status  string `json:"status"`
		Note    string `json:"note"`
		Changes []struct {
			Option     string `json:"option"`
			Current    any    `json:"current"`
			New        any    `json:"new"`
			InManifest bool   `json:"inManifest"`
		} `json:"changes"`
	} `json:"documents"`
}

func decodeApply(t *testing.T, stdout string) applyResult {
	t.Helper()
	var out applyResult
	if err := json.Unmarshal([]byte(stdout), &out); err != nil {
		t.Fatalf("-o json printed something else: %v\n%s", err, stdout)
	}
	return out
}

func TestApplyJSONCarriesTheDiff(t *testing.T) {
	stdout, err := runApply(t, threeQueuesBroker(t), threeQueues, "--dry-run", "-o", "json")
	wantCode(t, err, clierr.CodeOK)
	got := decodeApply(t, stdout)
	if !got.DryRun || !got.Changed || len(got.Documents) != 3 {
		t.Fatalf("got %+v", got)
	}
	for i, want := range []string{"orders change", "emails create", "audit none"} {
		if d := got.Documents[i]; d.Name+" "+d.Action != want || d.Status != "" {
			t.Errorf("document %d is %+v, want %q and no status", i, d, want)
		}
	}
	dedup := got.Documents[0].Changes[2]
	if dedup.Option != "dedupWindowSeconds" || dedup.Current != float64(86400) ||
		dedup.New != float64(3600) || dedup.InManifest {
		t.Errorf("the omitted option reads %+v", dedup)
	}
	if lease := got.Documents[1].Changes[1]; lease.Current != nil || !lease.InManifest {
		t.Errorf("a new queue has no current value: %+v", lease)
	}

	stdout, err = runApply(t, threeQueuesBroker(t), threeQueues, "-o", "json")
	wantCode(t, err, clierr.CodeOK)
	got = decodeApply(t, stdout)
	if got.DryRun || got.Documents[0].Status != "applied" {
		t.Errorf("a real apply reads %+v", got)
	}
}

// The omissions that damage a queue in a way a corrected manifest does not
// repair. Each is refused with everything else in the file, before any write,
// and each is one explicit line away from being accepted.
func TestApplyRefusesAWeakeningOmission(t *testing.T) {
	route := map[string]any{"route": map[string]any{
		"from":        []any{map[string]any{"queue": "orders", "where": "", "conditions": []any{}}},
		"partitionBy": "same"}}
	for _, tc := range []struct {
		option string
		queue  string
		keep   string
		mean   string
	}{
		{"encryptionEnabled", listedQueue(t, "q", map[string]any{"encryptionEnabled": true}, nil),
			"encryptionEnabled: true", "encryptionEnabled: false"},
		{"retentionSinkHold", listedQueue(t, "q", map[string]any{"retentionSinkHold": "default"}, nil),
			"retentionSinkHold: default", `retentionSinkHold: ""`},
		{"from", listedQueue(t, "q", nil, route), "from: orders", "from: null"},
	} {
		t.Run(tc.option, func(t *testing.T) {
			const other = "kind: Queue\nname: other\n---\n"
			for _, extra := range [][]string{nil, {"--dry-run"}} {
				b := newApplyBroker(t, tc.queue, listedQueue(t, "orders", nil, nil))
				stdout, err := runApply(t, b, other+"kind: Queue\nname: q\nconfig:\n  leaseTime: 60\n", extra...)
				wantCode(t, err, clierr.CodeUser)
				wantWrites(t, b)
				for _, want := range []string{`Queue "q"`, tc.option, tc.mean} {
					if !strings.Contains(err.Error(), want) {
						t.Errorf("%v: the refusal does not say %q: %v", extra, want, err)
					}
				}
				if !strings.Contains(stdout, "  "+tc.option+": ") {
					t.Errorf("%v: the diff is not printed with the refusal: %q", extra, stdout)
				}
			}
			for _, line := range []string{tc.keep, tc.mean} {
				b := newApplyBroker(t, tc.queue, listedQueue(t, "orders", nil, nil))
				_, err := runApply(t, b, "kind: Queue\nname: q\nconfig:\n  leaseTime: 60\n  "+line+"\n")
				if err != nil {
					t.Errorf("%q is explicit and was refused: %v", line, err)
				}
				wantWrites(t, b, "configure q")
			}
		})
	}
}

// The longest wait for the S3 sink is a protection with a length: a manifest that
// keeps the hold and drops a wait over the default lets retention delete, after
// seven days, messages the sink has not copied. A shorter wait goes up to the
// default, and a hold that is off or goes off has nothing to wait for.
func TestApplyRefusesAShorterSinkHoldByOmission(t *testing.T) {
	const month, day = 2592000, 86400
	for _, tc := range []struct {
		hold    string
		max     int
		config  string
		refused int
	}{
		{"lake", month, "retentionSinkHold: lake", 1},
		{"lake", month, "leaseTime: 60", 2}, // the hold is left out as well
		{"lake", month, "retentionSinkHold: lake\n  retentionSinkHoldMaxSeconds: 2592000", 0},
		{"lake", month, "retentionSinkHold: lake\n  retentionSinkHoldMaxSeconds: 604800", 0},
		{"lake", month, "retentionSinkHold: ''", 0},
		{"lake", day, "retentionSinkHold: lake", 0},
		{"", month, "retentionSinkHold: lake", 0},
		{"", month, "leaseTime: 60", 0},
	} {
		b := newApplyBroker(t, listedQueue(t, "q", map[string]any{
			"retentionSinkHold": tc.hold, "retentionSinkHoldMaxSeconds": tc.max}, nil))
		stdout, err := runApply(t, b, "name: q\nconfig:\n  "+tc.config+"\n", "-o", "json")
		if got := decodeApply(t, stdout).Refused; len(got) != tc.refused {
			t.Errorf("hold %q for %d, %q: refused %q, want %d", tc.hold, tc.max, tc.config, got, tc.refused)
		}
		if tc.refused == 0 {
			wantCode(t, err, clierr.CodeOK)
			continue
		}
		wantCode(t, err, clierr.CodeUser)
		wantWrites(t, b)
		if !strings.Contains(err.Error(), "retentionSinkHoldMaxSeconds: 604800") {
			t.Errorf("%q: the refusal does not name the way out: %v", tc.config, err)
		}
	}
}

// `encryptionEnabled:` with nothing after it is what an empty variable leaves in
// a templated manifest. It reads as null, which is the default, which is off: on
// an encrypted queue that is the same silence as leaving the line out.
func TestApplyRefusesABlankEncryptionOnAnEncryptedQueue(t *testing.T) {
	const src = "name: q\nconfig:\n  encryptionEnabled:\n"
	for _, extra := range [][]string{nil, {"--dry-run"}} {
		b := newApplyBroker(t, listedQueue(t, "q", map[string]any{"encryptionEnabled": true}, nil))
		_, err := runApply(t, b, src, extra...)
		wantCode(t, err, clierr.CodeUser)
		wantWrites(t, b)
		for _, want := range []string{"blank", "encryptionEnabled: false"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("%v: the refusal does not say %q: %v", extra, want, err)
			}
		}
	}
	// An alias to a null is a null, not the zero of the option's type.
	b := newApplyBroker(t, listedQueue(t, "q", map[string]any{"encryptionEnabled": true}, nil))
	_, err := runApply(t, b, "name: q\nconfig:\n  ttl: &none\n  encryptionEnabled: *none\n")
	wantCode(t, err, clierr.CodeUser)
	wantWrites(t, b)
	// Nothing is turned off on a queue that is not encrypted, or not there yet.
	for _, queues := range [][]string{nil, {listedQueue(t, "q", nil, nil)}} {
		b := newApplyBroker(t, queues...)
		_, err := runApply(t, b, src)
		wantCode(t, err, clierr.CodeOK)
		wantWrites(t, b, "configure q")
	}
}

// The same empty variable, on the two options of the S3 sink's hold.
func TestApplyRefusesABlankSinkHold(t *testing.T) {
	const month = 2592000
	for _, tc := range []struct {
		hold    string
		max     int
		config  string
		refused []string
	}{
		{"lake", month, "retentionSinkHold:\n  retentionSinkHoldMaxSeconds:", []string{`retentionSinkHold: ""`, "retentionSinkHoldMaxSeconds: 604800"}},
		{"lake", month, "retentionSinkHold: lake\n  retentionSinkHoldMaxSeconds: null", []string{"retentionSinkHoldMaxSeconds: 604800"}},
		{"lake", 604800, "retentionSinkHold:", []string{`retentionSinkHold: ""`}},
		// Nothing is held, or the wait goes up.
		{"lake", 86400, "retentionSinkHold: lake\n  retentionSinkHoldMaxSeconds:", nil},
		{"", month, "retentionSinkHold:\n  retentionSinkHoldMaxSeconds:", nil},
		{"lake", month, "retentionSinkHold: ''\n  retentionSinkHoldMaxSeconds:", nil},
	} {
		b := newApplyBroker(t, listedQueue(t, "q", map[string]any{
			"retentionSinkHold": tc.hold, "retentionSinkHoldMaxSeconds": tc.max}, nil))
		stdout, err := runApply(t, b, "name: q\nconfig:\n  "+tc.config+"\n", "-o", "json")
		got := decodeApply(t, stdout).Refused
		if len(got) != len(tc.refused) {
			t.Errorf("hold %q for %d, %q: refused %q, want %d", tc.hold, tc.max, tc.config, got, len(tc.refused))
			continue
		}
		for i, want := range tc.refused {
			if !strings.Contains(got[i], "blank") || !strings.Contains(got[i], want) {
				t.Errorf("%q: the refusal does not say blank and %q: %s", tc.config, want, got[i])
			}
		}
		if tc.refused == nil {
			wantCode(t, err, clierr.CodeOK)
			continue
		}
		wantCode(t, err, clierr.CodeUser)
		wantWrites(t, b)
	}
	// And on a queue that is not there yet.
	b := newApplyBroker(t)
	_, err := runApply(t, b, "name: q\nconfig:\n  retentionSinkHold:\n  retentionSinkHoldMaxSeconds:\n")
	wantCode(t, err, clierr.CodeOK)
	wantWrites(t, b, "configure q")
}

// Every problem at once: a job should not need one run per queue to find them.
func TestApplyRefusalNamesEveryQueue(t *testing.T) {
	on := map[string]any{"encryptionEnabled": true}
	b := newApplyBroker(t, listedQueue(t, "a", on, nil), listedQueue(t, "b", on, nil))
	stdout, err := runApply(t, b, "name: a\n---\nname: b\n", "-o", "json")
	wantCode(t, err, clierr.CodeUser)
	for _, want := range []string{`Queue "a"`, `Queue "b"`} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal does not name %s: %v", want, err)
		}
	}
	if got := decodeApply(t, stdout); len(got.Refused) != 2 {
		t.Errorf("-o json names %v", got.Refused)
	}
	wantWrites(t, b)
}

// A retention window without the switch that makes it work is stored and
// deletes nothing. The file alone shows it, so it is refused before the broker
// is asked anything.
func TestApplyRefusesARetentionThatDoesNothing(t *testing.T) {
	for _, tc := range []struct {
		config  string
		refused bool
	}{
		{"retentionSeconds: 40", true},
		{"completedRetentionSeconds: 40", true},
		{"retentionSeconds: 0", false},
		{"retentionSeconds: 40\n  retentionEnabled: true", false},
		{"retentionSeconds: 40\n  retentionEnabled: false", false},
		// The one retention rule that needs no switch.
		{"maxWaitTimeSeconds: 40", false},
	} {
		b := newApplyBroker(t)
		_, err := runApply(t, b, "name: other\n---\nname: q\nconfig:\n  "+tc.config+"\n")
		if !tc.refused {
			if err != nil {
				t.Errorf("%q was refused: %v", tc.config, err)
			}
			continue
		}
		wantCode(t, err, clierr.CodeUser)
		if !strings.Contains(err.Error(), "retentionEnabled: true") {
			t.Errorf("%q: the refusal does not name the way out: %v", tc.config, err)
		}
		if b.requests != 0 {
			t.Errorf("%q reached the broker: %d requests", tc.config, b.requests)
		}
	}
}

// The refusal that comes before the broker is asked prints the same document as
// the others: a job that reads `refused` must not get an empty output.
func TestApplyJSONCarriesARefusedRetention(t *testing.T) {
	b := newApplyBroker(t)
	stdout, err := runApply(t, b, "name: q\nconfig:\n  retentionSeconds: 40\n", "-o", "json")
	wantCode(t, err, clierr.CodeUser)
	if got := decodeApply(t, stdout); len(got.Refused) != 1 || got.Changed {
		t.Errorf("-o json reads %+v", got)
	}
	if b.requests != 0 {
		t.Errorf("the broker received %d requests", b.requests)
	}
}

// A path that is not in the document is a mistake of the command line, and is
// found before the writes.
func TestApplyChecksTheJSONPathBeforeItWrites(t *testing.T) {
	for _, extra := range [][]string{nil, {"--dry-run"}} {
		b := newApplyBroker(t)
		_, err := runApply(t, b, "name: q\n", append(extra, "-o", "jsonpath=.documents[1].status")...)
		wantCode(t, err, clierr.CodeUser)
		wantWrites(t, b)
	}
	b := newApplyBroker(t)
	stdout, err := runApply(t, b, "name: q\n", "-o", "jsonpath=.documents[0].status")
	wantCode(t, err, clierr.CodeOK)
	if stdout != "applied\n" {
		t.Errorf("printed %q", stdout)
	}
}

// Whatever is wrong with a later document, the first one must not have been
// written by the time the command finds out.
func TestApplyWritesNothingUnlessEveryDocumentIsGood(t *testing.T) {
	const good = "kind: Queue\nname: orders\nconfig:\n  leaseTime: 60\n---\n"
	for name, second := range map[string]string{
		"misspelled option":     "kind: Queue\nname: b\nconfig:\n  leasTime: 60\n",
		"broken YAML":           "kind: Queue\nname: [b\n",
		"no name":               "kind: Queue\nconfig:\n  leaseTime: 60\n",
		"bad name":              "kind: Queue\nname: a/b\n",
		"unknown kind":          "kind: Topic\nname: b\n",
		"described twice":       "kind: Queue\nname: orders\nconfig:\n  leaseTime: 90\n",
		"source with no name":   "kind: Queue\nname: b\nconfig:\n  from: ''\n",
		"reads itself":          "kind: Queue\nname: b\nconfig:\n  from: [orders, b]\n",
		"group without a queue": "kind: ConsumerGroup\nname: g\nseek-to: end\n",
		"unreadable seek":       "kind: ConsumerGroup\nname: g\nqueue: orders\nseek-to: whenever\n",
	} {
		for _, extra := range [][]string{nil, {"--dry-run"}} {
			b := newApplyBroker(t)
			_, err := runApply(t, b, good+second, extra...)
			if got := clierr.CodeOf(err); got != clierr.CodeUser {
				t.Errorf("%s %v: exit code %d, want %d (%v)", name, extra, got, clierr.CodeUser, err)
			}
			if b.requests != 0 {
				t.Errorf("%s %v: the broker received %d requests, writes %v", name, extra, b.requests, b.writes)
			}
		}
	}

	// A mistyped -o is found as early.
	b := newApplyBroker(t)
	_, err := runApply(t, b, "name: orders\n", "-o", "jsn")
	wantCode(t, err, clierr.CodeUser)
	if b.requests != 0 {
		t.Errorf("a mistyped -o reached the broker: %d requests", b.requests)
	}
}

// A document that is only a comment, or a trailing separator, is not one
// somebody forgot to name.
func TestApplyIgnoresAnEmptyDocument(t *testing.T) {
	b := newApplyBroker(t)
	_, err := runApply(t, b, "# the queues of billing\n---\nname: orders\n---\n")
	wantCode(t, err, clierr.CodeOK)
	wantWrites(t, b, "configure orders")

	_, err = runApply(t, b, "---\n")
	wantCode(t, err, clierr.CodeEmpty)
}

// Without the queues as they are there is no diff and no refusal, so there is
// no write either.
func TestApplyWritesNothingWhenTheQueuesCannotBeRead(t *testing.T) {
	for _, listing := range []string{
		`{"success":true}`, `not json`,
		// Two sub-clusters, and the one that has the queue gave no answer.
		`{"queues":[],"incomplete":true}`,
	} {
		for _, args := range [][]string{nil, {"--dry-run"}} {
			b := newApplyBroker(t)
			b.listing = listing
			_, err := runApply(t, b, "name: orders\n", args...)
			wantCode(t, err, clierr.CodeServer)
			wantWrites(t, b)
		}
	}
	// Every sub-cluster answered.
	b := newApplyBroker(t)
	b.listing = `{"queues":[],"incomplete":false}`
	if _, err := runApply(t, b, "name: orders\n"); err != nil {
		t.Fatal(err)
	}
	wantWrites(t, b, "configure orders")
}

// No call configures two queues in one commit, so a refusal in the middle
// leaves the first documents written. The command stops there and says which is
// which.
func TestApplyStopsAtTheFirstFailureAndSaysWhereItStands(t *testing.T) {
	const src = `name: a
---
name: b
---
name: c
---
kind: ConsumerGroup
name: g
queue: a
seek-to: end
`
	b := newApplyBroker(t)
	b.refuse = "b"
	stdout, err := runApply(t, b, src, "-o", "json")
	wantCode(t, err, clierr.CodeServer)
	wantWrites(t, b, "configure a", "configure b")
	for _, want := range []string{
		"no such luck",
		"\n  applied: Queue \"a\"\n",
		"\n  failed: Queue \"b\"\n",
		"\n  not applied: Queue \"c\", ConsumerGroup \"g\"\n",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the error does not say %q:\n%v", want, err)
		}
	}
	got := decodeApply(t, stdout)
	for i, want := range []string{"applied", "failed", "not applied", "not applied"} {
		if got.Documents[i].Status != want {
			t.Errorf("document %d has status %q, want %q", i, got.Documents[i].Status, want)
		}
	}
}

// A cancelled job (SIGTERM cancels the command's context) stops where it is and
// reports it, instead of writing the rest of the file after it was told to stop.
func TestApplyStopsWhenItIsCancelled(t *testing.T) {
	b := newApplyBroker(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	b.onWrite = cancel
	err := applyTwoQueues(ctx, t, b)
	if !strings.Contains(err.Error(), "not applied: Queue \"b\"") {
		t.Errorf("the error does not say where it stopped:\n%v", err)
	}
}

// cancelledOnceWritten is a context whose cancellation arrives after the answer
// to the first write: no request in flight sees it, only who asks between two.
type cancelledOnceWritten struct {
	context.Context
	written *atomic.Bool
}

func (c cancelledOnceWritten) Err() error {
	if c.written.Load() {
		return context.Canceled
	}
	return nil
}

// Cancelled between two documents, the second was never sent: calling it failed,
// and maybe written, would send somebody to look for a change that is not there.
func TestApplyReportsACancelBetweenTwoDocuments(t *testing.T) {
	b := newApplyBroker(t)
	written := &atomic.Bool{}
	b.onWrite = func() { written.Store(true) }
	err := applyTwoQueues(cancelledOnceWritten{context.Background(), written}, t, b)
	if !strings.Contains(err.Error(), "\n  applied: Queue \"a\"\n  not applied: Queue \"b\"\n") {
		t.Errorf("the error does not say where it stopped:\n%v", err)
	}
}

// applyTwoQueues applies the queues a and b under ctx, which has to stop it after a.
func applyTwoQueues(ctx context.Context, t *testing.T, b *applyBroker) error {
	t.Helper()
	// runCLI brings a context of its own; this one has to be ours.
	clearCommandContexts(rootCmd)
	t.Cleanup(func() { applyFile = ""; resetConflationFlags(); rootCmd.SetArgs(nil) })
	path := filepath.Join(t.TempDir(), "manifest.yaml")
	if err := os.WriteFile(path, []byte("name: a\n---\nname: b\n"), 0o600); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	rootCmd.SetArgs([]string{"apply", "-f", path, "-q", "--server", b.srv.URL,
		"--config", filepath.Join(t.TempDir(), "config.yaml")})
	err := rootCmd.ExecuteContext(ctx)
	wantCode(t, err, clierr.CodeServer)
	wantWrites(t, b, "configure a")
	return err
}

// Only a refusal proves that nothing was written. After a 500 or a lost
// connection the broker may have committed the queue, and the report says so.
func TestApplySaysWhenAFailedWriteMayHaveLanded(t *testing.T) {
	plan := []plannedDoc{{applyDoc: applyDoc{Kind: kindQueue, Name: "b"}, status: statusFailed}}
	for _, tc := range []struct {
		err  error
		open bool
	}{
		{&queen.HTTPError{StatusCode: 400}, false},
		{&queen.HTTPError{StatusCode: 500}, true},
		{errors.New("connection reset by peer"), true},
	} {
		got := stoppedAt(plan, fmt.Errorf("queue b: %w", tc.err))
		if strings.Contains(got.Error(), "may have been written") != tc.open {
			t.Errorf("%v reads:\n%v", tc.err, got)
		}
	}
}

// A seek needs a queue that is on the broker or earlier in the file. A group with
// no seek-to does nothing, and asks nothing.
func TestApplySeeksAQueueThatExists(t *testing.T) {
	const seek = "{kind: ConsumerGroup, name: g, queue: orders, seek-to: end}\n"
	const sent = "seek /api/v1/consumer-groups/g/queues/orders/seek"
	b := newApplyBroker(t, listedQueue(t, "orders", nil, nil))
	_, err := runApply(t, b, seek)
	wantCode(t, err, clierr.CodeOK)
	wantWrites(t, b, sent)

	b = newApplyBroker(t)
	_, err = runApply(t, b, "name: orders\n---\n"+seek)
	wantCode(t, err, clierr.CodeOK)
	wantWrites(t, b, "configure orders", sent)

	b = newApplyBroker(t)
	_, err = runApply(t, b, "{kind: ConsumerGroup, name: g, queue: orders}\n")
	wantCode(t, err, clierr.CodeEmpty)
	if b.requests != 0 {
		t.Errorf("the broker received %d requests", b.requests)
	}
}

// Only a queue that never held a message can start reading. One that already
// reads holds the links it was given, and goes on.
func TestApplyRefusesToTurnAQueueWithMessagesIntoAReader(t *testing.T) {
	holds := map[string]any{"messages": map[string]any{"total": 1}}
	reads := map[string]any{"messages": map[string]any{"total": 1}, "route": map[string]any{
		"from": []any{map[string]any{"queue": "orders", "where": ""}}, "partitionBy": "same"}}
	orders := listedQueue(t, "orders", nil, holds)
	const src = "name: first\n---\nname: paid\nconfig:\n  from: orders\n"
	for _, extra := range [][]string{nil, {"--dry-run"}} {
		b := newApplyBroker(t, orders, listedQueue(t, "paid", nil, holds))
		_, err := runApply(t, b, src, extra...)
		wantCode(t, err, clierr.CodeUser)
		wantWrites(t, b)
		if !strings.Contains(err.Error(), `Queue "paid": it holds messages`) {
			t.Errorf("%v: the refusal does not say why: %v", extra, err)
		}
	}
	b := newApplyBroker(t, orders, listedQueue(t, "paid", nil, reads))
	_, err := runApply(t, b, src)
	wantCode(t, err, clierr.CodeOK)
	wantWrites(t, b, "configure first", "configure paid")
}

// An option a manifest may write and the diff does not know would change
// without a word. A field added to the SDK's QueueConfig lands here first.
func TestTheDiffKnowsEveryManifestKey(t *testing.T) {
	known := map[string]bool{"from": true, "where": true, "partitionBy": true, "start": true} // compareRoute
	for _, o := range queueOptions {
		known[o.key] = true
	}
	for key := range queueConfigKeys() {
		if !known[key] {
			t.Errorf("%s has no line in queueOptions: add it with the broker's default", key)
		}
	}
}

// A reading queue keeps what its sources keep, and the broker refuses those
// options beside `from`: what it holds there is not something the manifest left
// out. Its conditions come back in the broker's own spelling.
func TestApplyComparesAReadingQueue(t *testing.T) {
	row := listedQueue(t, "paid", map[string]any{"retentionEnabled": true, "retentionSeconds": 86400, "dedupWindowSeconds": 60},
		map[string]any{"route": map[string]any{
			"from": []any{
				map[string]any{"queue": "orders", "where": "data.kind in ('paid', 'it''s') and data.total > 100"},
				map[string]any{"queue": "refunds", "where": "headers.type exists"},
			},
			"partitionBy": "data.customerId"}})
	orders, refunds := listedQueue(t, "orders", nil, nil), listedQueue(t, "refunds", nil, nil)
	const head = "name: paid\nconfig:\n  partitionBy: data.customerId\n  from:\n"
	for _, from := range []string{
		"    - queue: orders\n      where: \"data.kind in ('paid', 'it''s') and data.total > 100\"\n" +
			"    - {queue: refunds, where: headers.type exists}\n",
		"    - queue: orders\n      where:\n        - [data.kind, in, [paid, \"it's\"]]\n        - {field: data.total, op: '>', value: 100}\n" +
			"    - refunds\n  where: headers.type exists\n",
	} {
		b := newApplyBroker(t, row, orders, refunds)
		stdout, err := runApply(t, b, head+from, "--dry-run")
		if clierr.CodeOf(err) != clierr.CodeEmpty {
			t.Errorf("the same reading queue reads as a change (%v):\n%s", err, stdout)
		}
	}

	b := newApplyBroker(t, row, orders, refunds)
	stdout, err := runApply(t, b, "name: paid\nconfig:\n  from: orders\n  start: all\n", "--dry-run")
	wantCode(t, err, clierr.CodeOK)
	want := `Queue "paid": changes
  from: "orders where data.kind in ('paid', 'it''s') and data.total > 100, refunds where headers.type exists" -> "orders"
  partitionBy: "data.customerId" -> "same" (not in the manifest: the default)
[dry-run] nothing was sent
`
	if stdout != want {
		t.Errorf("printed\n%s\nwant\n%s", stdout, want)
	}
}

// readingQueue is a row of the listing: a queue that reads `orders`, whole or
// by the given condition.
func readingQueue(t *testing.T, name, where string) string {
	t.Helper()
	return listedQueue(t, name, nil, map[string]any{"route": map[string]any{
		"from": []any{map[string]any{"queue": "orders", "where": where}}, "partitionBy": "same"}})
}

// `start: all` reads the history of the sources a file adds. For one the queue
// reads already it is left out of the diff, so that the line can stay in the
// file, and out of the request: older brokers (2.12.3, 3.0.0-smartness.2) read
// the history of every source again at each replacement that has it, and the
// messages outside the dedup window were delivered twice.
func TestApplyOrdersTheHistoryOfASourceOnce(t *testing.T) {
	refunds := listedQueue(t, "refunds", nil, nil)
	for name, c := range map[string]struct {
		paid, from, line string
		sent             bool
	}{
		"a new queue":                 {"", "orders", "all", true},
		"a queue that read nothing":   {listedQueue(t, "paid", nil, nil), "orders", "all", true},
		"a source that is added":      {readingQueue(t, "paid", ""), "[refunds, orders]", "all", true},
		"the sources it has":          {readingQueue(t, "paid", ""), "orders", "all", false},
		"another condition":           {readingQueue(t, "paid", ""), "[{queue: orders, where: data.total > 1}]", "all", false},
		"a source added without all":  {readingQueue(t, "paid", ""), "[orders, refunds]", "now", false},
		"the sources it has, and now": {readingQueue(t, "paid", ""), "orders", "now", false},
	} {
		queues := []string{listedQueue(t, "orders", nil, nil), refunds}
		if c.paid != "" {
			queues = append(queues, c.paid)
		}
		src := "name: paid\nconfig:\n  from: " + c.from + "\n  start: " + c.line + "\n"
		b := newApplyBroker(t, queues...)
		stdout, err := runApply(t, b, src, "--dry-run")
		if c.from == "orders" && !c.sent {
			wantCode(t, err, clierr.CodeEmpty)
		} else {
			wantCode(t, err, clierr.CodeOK)
		}
		if strings.Contains(stdout, "\n  start: \"all\"\n") != c.sent {
			t.Errorf("%s: printed\n%s", name, stdout)
		}
		_, err = runApply(t, b, src)
		wantCode(t, err, clierr.CodeOK)
		wantWrites(t, b, "configure paid")
		if start := b.options[0]["start"]; (start == "all") != c.sent || (c.line == "now") != (start == "now") {
			t.Errorf("%s: start is sent as %v", name, start)
		}
		if b.options[0]["from"] == nil {
			t.Errorf("%s: from is not sent", name)
		}
	}
}

// A source that was deleted and made again is another queue, and none of its
// messages come to the reader until a configure names it. The listing says so
// with `linked: false`, so the same file is a change again.
func TestApplyLinksASourceThatWasMadeAgain(t *testing.T) {
	source := func(name string, linked bool) map[string]any {
		s := map[string]any{"queue": name, "where": ""}
		if !linked {
			s["linked"] = false
		}
		return s
	}
	reader := func(sources ...any) string {
		return listedQueue(t, "paid", nil, map[string]any{"route": map[string]any{"from": sources, "partitionBy": "data.id"}})
	}
	for name, c := range map[string]struct{ row, start, want string }{
		"one of two": {reader(source("orders", true), source("refunds", false)), "all",
			"  from: \"orders\" -> \"orders, refunds\"\n  start: \"all\"\n"},
		"one of two, from now on": {reader(source("orders", true), source("refunds", false)), "now",
			"  from: \"orders\" -> \"orders, refunds\"\n"},
		"both": {reader(source("orders", false), source("refunds", false)), "all",
			"  from: \"orders, refunds\"\n  start: \"all\"\n"},
		"none": {reader(source("orders", true), source("refunds", true)), "all", ""},
	} {
		src := "name: paid\nconfig:\n  from: [orders, refunds]\n  partitionBy: data.id\n  start: " + c.start + "\n"
		b := newApplyBroker(t, listedQueue(t, "orders", nil, nil), listedQueue(t, "refunds", nil, nil), c.row)
		stdout, err := runApply(t, b, src, "--dry-run")
		if c.want == "" {
			wantCode(t, err, clierr.CodeEmpty)
		} else {
			wantCode(t, err, clierr.CodeOK)
			if want := "Queue \"paid\": changes\n" + c.want + "[dry-run] nothing was sent\n"; stdout != want {
				t.Errorf("%s: printed\n%s\nwant\n%s", name, stdout, want)
			}
		}
		_, err = runApply(t, b, src)
		wantCode(t, err, clierr.CodeOK)
		wantWrites(t, b, "configure paid")
		if start := b.options[0]["start"]; (start == "all") != strings.Contains(c.want, "start") {
			t.Errorf("%s: start is sent as %v", name, start)
		}
	}
}

// `where`, `partitionBy` and `start` belong to a reading queue: the broker
// refuses them when `from` is not there, even as null. The diff has no source to
// compare them with, so such a file must not get as far as the diff.
func TestApplyRefusesAReadingOptionWithoutFrom(t *testing.T) {
	for _, line := range []string{"where: data.total > 100", "partitionBy: data.customerId", "start: all", "where: null"} {
		for _, extra := range [][]string{nil, {"--dry-run"}} {
			b := newApplyBroker(t, listedQueue(t, "q", nil, nil))
			_, err := runApply(t, b, "name: q\nconfig:\n  "+line+"\n", extra...)
			if clierr.CodeOf(err) != clierr.CodeUser || !strings.Contains(err.Error(), "from") {
				t.Errorf("%q %v: %v", line, extra, err)
			}
			wantWrites(t, b)
		}
	}
	// Beside an explicit null the broker takes them, and they do nothing.
	b := newApplyBroker(t, listedQueue(t, "q", nil, nil))
	_, err := runApply(t, b, "name: q\nconfig:\n  from: null\n  where: data.total > 100\n")
	wantCode(t, err, clierr.CodeOK)
	wantWrites(t, b, "configure q")
}

// What the broker would refuse once the documents before it are written, and
// the file and the listing already show.
func TestApplyRefusesWhatTheBrokerWouldRefuseHalfway(t *testing.T) {
	const first = "name: orders\n---\n"
	for name, second := range map[string]string{
		"an option the sources decide": "name: b\nconfig:\n  from: orders\n  maxSize: 10\n",
		"the same option as null":      "name: b\nconfig:\n  from: orders\n  encryptionEnabled: null\n",
		"no source":                    "name: b\nconfig:\n  from: []\n",
		"a source nobody has":          "name: b\nconfig:\n  from: [orders, nowhere]\n",
		"a source later in the file":   "name: b\nconfig:\n  from: later\n---\nname: later\n",
		"a source named twice":         "name: b\nconfig:\n  from: [orders, {queue: orders, where: data.total > 100}]\n",
		"a seek on no queue":           "kind: ConsumerGroup\nname: g\nqueue: nowhere\nseek-to: end\n",
		"a number over 32 bits":        "name: b\nconfig:\n  leaseTime: 2147483648\n",
	} {
		for _, extra := range [][]string{nil, {"--dry-run"}} {
			b := newApplyBroker(t)
			_, err := runApply(t, b, first+second, extra...)
			if got := clierr.CodeOf(err); got != clierr.CodeUser {
				t.Errorf("%s %v: exit code %d, want %d (%v)", name, extra, got, clierr.CodeUser, err)
			}
			if len(b.writes) != 0 {
				t.Errorf("%s %v: the broker received %v", name, extra, b.writes)
			}
		}
	}
	// Every option of the broker's READER_KEEPS (phase2.rs), refused before it is asked.
	for _, k := range []string{"retentionEnabled", "retentionSeconds", "completedRetentionSeconds", "maxWaitTimeSeconds",
		"dedupWindowSeconds", "encryptionEnabled", "maxSize", "retentionSinkHold", "retentionSinkHoldMaxSeconds"} {
		b := newApplyBroker(t)
		_, err := runApply(t, b, first+"name: b\nconfig:\n  from: orders\n  "+k+": null\n")
		if clierr.CodeOf(err) != clierr.CodeUser || b.requests != 0 {
			t.Errorf("%s beside from: %v, %d requests", k, err, b.requests)
		}
	}
	// One source from the file, one from the broker, and the largest number.
	b := newApplyBroker(t, listedQueue(t, "refunds", nil, nil))
	_, err := runApply(t, b, first+"name: b\nconfig:\n  from: [orders, refunds]\n  leaseTime: 2147483647\n")
	wantCode(t, err, clierr.CodeOK)
	wantWrites(t, b, "configure orders", "configure b")
}

// A queue that never held a message may become a reading queue. What it had set
// for the options its sources decide is gone then, and only the diff can say so.
// It is not refused: the broker takes none of them beside `from`, so there is no
// line to write.
func TestApplyShowsWhatAQueueLosesWhenItStartsReading(t *testing.T) {
	b := newApplyBroker(t, listedQueue(t, "orders", nil, nil), listedQueue(t, "paid", map[string]any{
		"encryptionEnabled": true, "retentionEnabled": true, "retentionSeconds": 86400, "retentionSinkHold": "lake"}, nil))
	const src = "name: paid\nconfig:\n  from: orders\n"
	stdout, err := runApply(t, b, src, "--dry-run")
	wantCode(t, err, clierr.CodeOK)
	want := `Queue "paid": changes
  encryptionEnabled: true -> left to its sources
  retentionEnabled: true -> left to its sources
  retentionSeconds: 86400 -> left to its sources
  retentionSinkHold: "lake" -> left to its sources
  from: "orders"
[dry-run] nothing was sent
`
	if stdout != want {
		t.Errorf("printed\n%s\nwant\n%s", stdout, want)
	}
	stdout, err = runApply(t, b, src, "-o", "json")
	wantCode(t, err, clierr.CodeOK)
	if c := decodeApply(t, stdout).Documents[0].Changes[0]; c.Current != true || c.New != nil || c.InManifest {
		t.Errorf("-o json reads %+v", c)
	}
}

// A queue that was given `from` by a merge keeps the sink hold it had: the broker
// copies the other settings from the sources and not this one. The replacement
// drops it, so the dry run has to say so, once.
func TestApplyShowsTheSinkHoldAReadingQueueStillHas(t *testing.T) {
	row := listedQueue(t, "paid", map[string]any{
		"retentionSinkHold": "lake", "retentionSinkHoldMaxSeconds": 2592000, "retentionEnabled": true, "maxWaitTimeSeconds": 60},
		map[string]any{"route": map[string]any{"from": []any{map[string]any{"queue": "orders", "where": ""}}, "partitionBy": "same"}})
	b := newApplyBroker(t, listedQueue(t, "orders", nil, nil), row)
	stdout, err := runApply(t, b, "name: paid\nconfig:\n  from: orders\n", "--dry-run")
	wantCode(t, err, clierr.CodeOK)
	want := `Queue "paid": changes
  retentionSinkHold: "lake" -> left to its sources
  retentionSinkHoldMaxSeconds: 2592000 -> left to its sources
[dry-run] nothing was sent
`
	if stdout != want {
		t.Errorf("printed\n%s\nwant\n%s", stdout, want)
	}
}

// The broker reads the history for ten seconds, answers, and goes on at the next
// configure. At a replacement older brokers (2.12.3, 3.0.0-smartness.2) lose the
// place it got to: without `start: all` they refuse it, with it the reading
// starts over. The
// listing shows the reading and not the broker's version, so it is refused for
// every broker, before it can cost a half applied file.
func TestApplyRefusesAQueueStillReadingItsHistory(t *testing.T) {
	row := listedQueue(t, "paid", nil, map[string]any{"route": map[string]any{
		"from": []any{map[string]any{"queue": "orders", "where": ""}}, "partitionBy": "same", "catchingUp": true}})
	for _, config := range []string{"from: orders", "from: orders\n  start: all"} {
		for _, extra := range [][]string{nil, {"--dry-run"}} {
			b := newApplyBroker(t, listedQueue(t, "orders", nil, nil), row)
			_, err := runApply(t, b, "name: first\n---\nname: paid\nconfig:\n  "+config+"\n", extra...)
			wantCode(t, err, clierr.CodeUser)
			wantWrites(t, b)
			for _, want := range []string{"queenctl queue configure paid -o json", ". Then apply again"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("%q: the refusal does not say %q: %v", config, want, err)
				}
			}
			if strings.Contains(err.Error(), "start: all") {
				t.Errorf("%q: the refusal asks for another file: %v", config, err)
			}
		}
	}
	// One that stops reading has no history to finish.
	b := newApplyBroker(t, row)
	_, err := runApply(t, b, "name: paid\nconfig:\n  from: null\n")
	wantCode(t, err, clierr.CodeOK)
	wantWrites(t, b, "configure paid")
}

// Until the history is read the queue takes no new message, and `applied` alone
// would hide it.
func TestApplySaysWhenTheHistoryIsNotAllRead(t *testing.T) {
	const src = "name: paid\nconfig:\n  from: orders\n  start: all\n"
	for _, behind := range []bool{true, false} {
		b := newApplyBroker(t, listedQueue(t, "orders", nil, nil))
		b.behind = behind
		stdout, err := runApply(t, b, src)
		wantCode(t, err, clierr.CodeOK)
		if strings.Contains(stdout, "applied Queue \"paid\"\n  note: ") != behind ||
			strings.Contains(stdout, "queenctl queue configure paid -o json") != behind {
			t.Errorf("behind %v printed\n%s", behind, stdout)
		}
		stdout, err = runApply(t, b, src, "-o", "json")
		wantCode(t, err, clierr.CodeOK)
		if d := decodeApply(t, stdout).Documents[0]; d.Status != "applied" || (d.Note != "") != behind {
			t.Errorf("behind %v: -o json reads %+v", behind, d)
		}
	}
}

// `partitionBy: ”` is the broker's `same`.
func TestApplyReadsAnEmptyPartitionByAsTheBrokerDoes(t *testing.T) {
	b := newApplyBroker(t, listedQueue(t, "orders", nil, nil), readingQueue(t, "paid", ""))
	stdout, err := runApply(t, b, "name: paid\nconfig:\n  from: orders\n  partitionBy: ''\n", "--dry-run")
	if clierr.CodeOf(err) != clierr.CodeEmpty {
		t.Errorf("the same queue reads as a change (%v):\n%s", err, stdout)
	}
}

// The broker reads `==` and stores `=`.
func TestApplyReadsADoubleEqualsAsTheBrokerDoes(t *testing.T) {
	b := newApplyBroker(t, listedQueue(t, "orders", nil, nil), readingQueue(t, "paid", "data.kind = 'paid'"))
	stdout, err := runApply(t, b, "name: paid\nconfig:\n  from: orders\n  where: [[data.kind, ==, paid]]\n", "--dry-run")
	if clierr.CodeOf(err) != clierr.CodeEmpty {
		t.Errorf("the same condition reads as a change (%v):\n%s", err, stdout)
	}
}

// Brokers older than 2.0 list their queues without the options. The write still
// goes, as it always did, and the command says that it cannot compare rather
// than that nothing changes.
func TestApplySaysWhenTheBrokerDoesNotReportTheOptions(t *testing.T) {
	const src = "name: orders\nconfig:\n  leaseTime: 60\n"
	b := newApplyBroker(t, `{"name":"orders","namespace":"","task":"","partitions":1}`)
	stdout, err := runApply(t, b, src, "--dry-run")
	wantCode(t, err, clierr.CodeOK)
	if !strings.Contains(stdout, "does not report") || !strings.Contains(stdout, "  leaseTime: 60\n") {
		t.Errorf("printed %q", stdout)
	}
	_, err = runApply(t, b, src)
	wantCode(t, err, clierr.CodeOK)
	wantWrites(t, b, "configure orders")
}

// The other direction: an option a newer broker has and this binary does not
// know. `replace` resets it, and only the broker knows to what, so "nothing to
// change" is not an answer this binary can give.
func TestApplyNamesAnOptionItDoesNotKnow(t *testing.T) {
	b := newApplyBroker(t, listedQueue(t, "orders", map[string]any{"shinyNewOption": 7}, nil))
	stdout, err := runApply(t, b, "name: orders\n", "--dry-run")
	wantCode(t, err, clierr.CodeOK)
	if !strings.Contains(stdout, `Queue "orders": changes`) || !strings.Contains(stdout, "shinyNewOption") || strings.Contains(stdout, "maxQueueSize") {
		t.Errorf("printed %q", stdout)
	}
}
