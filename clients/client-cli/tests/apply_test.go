package tests

import (
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"testing"
)

// `queenctl apply` against a broker that holds the queues: the diff is worked
// out from the broker's own listing and from queenctl's copy of the broker's
// defaults, and only a broker can say whether that copy is right.

func apply(t *testing.T, manifest string, args ...string) (stdout, stderr string, code int) {
	t.Helper()
	return runWith(stdinFromString(manifest), append([]string{"apply", "-f", "-"}, args...)...)
}

func applyOK(t *testing.T, manifest string) string {
	t.Helper()
	stdout, stderr, code := apply(t, manifest)
	if code != 0 {
		t.Fatalf("apply -> exit %d\n--- stdout ---\n%s\n--- stderr ---\n%s", code, stdout, stderr)
	}
	return stdout
}

// A queue that a bare manifest creates is at the broker's defaults, all of
// them. If the dry run after it finds a difference, queueOptions
// (cmd/apply_plan.go) no longer says what the broker does.
func TestApply_KnowsTheBrokersDefaults(t *testing.T) {
	q := uniqueQueue(t, "apply-defaults")
	manifest := "name: " + q + "\n"
	applyOK(t, manifest)
	stdout, stderr, code := apply(t, manifest, "--dry-run")
	if code != 4 {
		t.Fatalf("a bare manifest does not converge (exit %d):\n%s%s", code, stdout, stderr)
	}
	if strings.Contains(stdout, "note:") {
		t.Errorf("the broker has an option queenctl does not know:\n%s", stdout)
	}
}

// The same from the other end: every option off its default, then all of them
// left out at once. A dry run changes nothing, and what it announces is what
// the apply after it does.
func TestApply_DryRunAnnouncesWhatApplyDoes(t *testing.T) {
	q := uniqueQueue(t, "apply-diff")
	full := fmt.Sprintf(`name: %s
namespace: billing
task: ingest
config:
  leaseTime: 61
  retryLimit: 5
  retryDelay: 2500
  deadLetterQueue: false
  dlqAfterMaxRetries: false
  delayedProcessing: 1
  windowBuffer: 2
  minPopWaitTime: 50
  priority: 7
  maxSize: 5000
  ttl: 7200
  dedupWindowSeconds: 600
  encryptionEnabled: true
  retentionEnabled: true
  retentionSeconds: 86400
  completedRetentionSeconds: 3600
  maxWaitTimeSeconds: 604800
  retentionSinkHold: lake
  retentionSinkHoldMaxSeconds: 86400
`, q)
	applyOK(t, full)
	if stdout, _, code := apply(t, full, "--dry-run"); code != 4 {
		t.Fatalf("the full manifest does not converge (exit %d):\n%s", code, stdout)
	}

	// The two that need a word are given one; the other 19 are left out.
	bare := fmt.Sprintf("name: %s\nconfig:\n  encryptionEnabled: false\n  retentionSinkHold: ''\n", q)
	plan, stderr, code := apply(t, bare, "--dry-run")
	if code != 0 {
		t.Fatalf("dry run -> exit %d: %s", code, stderr)
	}
	if n := strings.Count(plan, "(not in the manifest: the default)"); n != 19 {
		t.Errorf("the dry run lists %d omitted options, want 19:\n%s", n, plan)
	}
	if stdout, _, code := apply(t, full, "--dry-run"); code != 4 {
		t.Fatalf("the dry run changed the queue (exit %d):\n%s", code, stdout)
	}
	applyOK(t, bare)
	if stdout, _, code := apply(t, "name: "+q+"\n", "--dry-run"); code != 4 {
		t.Fatalf("the queue is not at the defaults the dry run announced (exit %d):\n%s", code, stdout)
	}
}

func TestApply_RefusesToTurnEncryptionOffBySilence(t *testing.T) {
	q := uniqueQueue(t, "apply-encrypted")
	other := uniqueQueue(t, "apply-other")
	runOK(t, "queue", "configure", q, "--encrypt")

	manifest := fmt.Sprintf("name: %s\n---\nname: %s\nconfig:\n  leaseTime: 60\n", other, q)
	_, stderr, code := apply(t, manifest)
	if code != 1 || !strings.Contains(stderr, "encryptionEnabled") {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	if v, _ := nestedMap(queueDetail(t, q), "options")["encryptionEnabled"].(bool); !v {
		t.Errorf("the queue is no longer encrypted")
	}
	if _, _, code := run("queue", "describe", other); code == 0 {
		t.Errorf("the document before the refused one was applied")
	}

	if _, stderr, code := apply(t, manifest+"  encryptionEnabled:\n"); code != 1 || !strings.Contains(stderr, "blank") {
		t.Errorf("a blank encryptionEnabled -> exit %d: %s", code, stderr)
	}

	applyOK(t, manifest+"  encryptionEnabled: false\n")
}

func TestApply_RefusesToShortenTheSinkHoldBySilence(t *testing.T) {
	q := uniqueQueue(t, "apply-hold")
	manifest := fmt.Sprintf("name: %s\nconfig:\n  retentionSinkHold: lake\n", q)
	const month = "  retentionSinkHoldMaxSeconds: 2592000\n"
	applyOK(t, manifest+month)

	_, stderr, code := apply(t, manifest)
	if code != 1 || !strings.Contains(stderr, "retentionSinkHoldMaxSeconds") {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	if stdout, _, code := apply(t, manifest+month, "--dry-run"); code != 4 {
		t.Errorf("the refused manifest changed the queue (exit %d):\n%s", code, stdout)
	}
	if _, stderr, code := apply(t, fmt.Sprintf("name: %s\nconfig:\n  retentionSinkHold:\n", q)+month); code != 1 || !strings.Contains(stderr, "blank") {
		t.Errorf("a blank retentionSinkHold -> exit %d: %s", code, stderr)
	}
	applyOK(t, manifest+"  retentionSinkHoldMaxSeconds: 604800\n")
}

// What the broker's listing shows is refused before the first document is
// written, and not when the turn of the bad one comes.
func TestApply_RefusesWhatWouldStopHalfway(t *testing.T) {
	first, src, full := uniqueQueue(t, "apply-first"), uniqueQueue(t, "apply-src"), uniqueQueue(t, "apply-full")
	applyOK(t, fmt.Sprintf("name: %s\n---\nname: %s\n", src, full))
	pushOne(t, full, "", map[string]any{"n": 1})
	for want, second := range map[string]string{
		"holds messages": fmt.Sprintf("name: %s\nconfig:\n  from: %s\n", full, src),
		"needs queue":    "kind: ConsumerGroup\nname: g\nqueue: " + first + "-missing\nseek-to: end\n",
	} {
		_, stderr, code := apply(t, "name: "+first+"\n---\n"+second)
		if code != 1 || !strings.Contains(stderr, want) {
			t.Errorf("%s -> exit %d: %s", want, code, stderr)
		}
	}
	if _, _, code := run("queue", "describe", first); code == 0 {
		t.Errorf("the document before the refused one was applied")
	}
}

// The conditions come back in the broker's spelling, and a manifest in that
// spelling is a manifest that changes nothing.
func TestApply_ReadingQueueConverges(t *testing.T) {
	src := uniqueQueue(t, "apply-src")
	rd := uniqueQueue(t, "apply-reader")
	head := fmt.Sprintf("name: %s\nconfig:\n  retentionEnabled: true\n  retentionSeconds: 86400\n---\nname: %s\nconfig:\n  partitionBy: data.customerId\n", src, rd)
	text := head + fmt.Sprintf("  from: %s\n  where: \"data.kind in ('paid', 'refunded') and data.total > 100\"\n", src)
	applyOK(t, text)
	list := head + fmt.Sprintf("  from:\n    - queue: %s\n      where: [[data.kind, in, [paid, refunded]], [data.total, '>', 100]]\n", src)
	for _, manifest := range []string{text, list} {
		if stdout, stderr, code := apply(t, manifest, "--dry-run"); code != 4 {
			t.Errorf("the reading queue does not converge (exit %d):\n%s%s", code, stdout, stderr)
		}
	}

	double := head + fmt.Sprintf("  from: %s\n  where: [[data.kind, ==, paid]]\n", src)
	applyOK(t, double)
	if stdout, stderr, code := apply(t, double, "--dry-run"); code != 4 {
		t.Errorf("a condition with == does not converge (exit %d):\n%s%s", code, stdout, stderr)
	}

	_, stderr, code := apply(t, "name: "+rd+"\nconfig:\n  leaseTime: 60\n")
	if code != 1 || !strings.Contains(stderr, "from") {
		t.Fatalf("exit %d: %s", code, stderr)
	}
}

// An ordinary queue that never held a message may become a reading queue. The
// dry run names what it had set and its sources decide from then on, and after
// the apply there is nothing left to say.
func TestApply_QueueStartsReading(t *testing.T) {
	src := uniqueQueue(t, "apply-src")
	q := uniqueQueue(t, "apply-turned")
	applyOK(t, fmt.Sprintf("name: %s\n---\nname: %s\nconfig:\n  encryptionEnabled: true\n  maxSize: 100\n", src, q))

	manifest := fmt.Sprintf("name: %s\nconfig:\n  from: %s\n", q, src)
	plan, stderr, code := apply(t, manifest, "--dry-run")
	if code != 0 {
		t.Fatalf("dry run -> exit %d: %s", code, stderr)
	}
	for _, want := range []string{"  encryptionEnabled: true -> left to its sources\n", "  maxSize: 100 -> left to its sources\n"} {
		if !strings.Contains(plan, want) {
			t.Errorf("the dry run does not say %q:\n%s", want, plan)
		}
	}
	applyOK(t, manifest)
	if stdout, _, code := apply(t, manifest, "--dry-run"); code != 4 {
		t.Errorf("the reading queue does not converge (exit %d):\n%s", code, stdout)
	}
}

// `start: all` can stay in a file that is applied again: the history of a source
// is read once, when the file adds it. One that was deleted and made again is
// another queue, and is read again. The queues have no dedup window, so what is
// read twice is delivered twice.
func TestApply_TheHistoryOfASourceIsReadOnce(t *testing.T) {
	src, more, rd := uniqueQueue(t, "apply-src"), uniqueQueue(t, "apply-more"), uniqueQueue(t, "apply-reader")
	sources := fmt.Sprintf("name: %s\nconfig:\n  dedupWindowSeconds: 0\n---\nname: %s\nconfig:\n  dedupWindowSeconds: 0\n", src, more)
	applyOK(t, sources)
	pushOne(t, src, "", map[string]any{"text": "first"})
	pushOne(t, more, "", map[string]any{"text": "added"})

	// read applies the reader with these sources twice. The first time it is a
	// change and brings the messages of `want`, the second time neither.
	read := func(from string, want ...any) {
		t.Helper()
		manifest := fmt.Sprintf("name: %s\nconfig:\n  start: all\n  from: %s\n", rd, from)
		plan, stderr, code := apply(t, manifest, "--dry-run")
		if code != 0 || !strings.Contains(plan, "  start: \"all\"\n") {
			t.Errorf("a source to read is no change (exit %d):\n%s%s", code, plan, stderr)
		}
		for _, want := range [][]any{want, nil} {
			applyOK(t, manifest)
			var got []any
			for _, m := range popN(t, rd, 10, "--commit-on-delivery", "--timeout", "2s") {
				got = append(got, m.Data["text"])
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("from %s: the reader holds %v, want %v", from, got, want)
			}
			if plan, stderr, code := apply(t, manifest, "--dry-run"); code != 4 {
				t.Errorf("the reading queue does not converge (exit %d):\n%s%s", code, plan, stderr)
			}
		}
	}
	read(src, "first")
	both := "[" + src + ", " + more + "]"
	read(both, "added")

	// Only `force` deletes a queue that another one reads, and queenctl has no
	// flag for it.
	gone, err := http.NewRequest(http.MethodDelete, serverURL+"/api/v1/resources/queues/"+src+"?force=true", nil)
	if err != nil {
		t.Fatal(err)
	}
	answer, err := http.DefaultClient.Do(gone)
	if err != nil {
		t.Fatal(err)
	}
	answer.Body.Close()
	if answer.StatusCode != http.StatusOK {
		t.Fatalf("delete %s with force: %s", src, answer.Status)
	}
	applyOK(t, sources)
	pushOne(t, src, "", map[string]any{"text": "again"})
	read(both, "again")
}
