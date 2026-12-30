package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"

	clierr "github.com/smartpricing/queen/clients/client-cli/v2/internal/errors"
	"github.com/smartpricing/queen/clients/client-cli/v2/internal/output"
	queen "github.com/smartpricing/queen/clients/client-go/v2"
	"github.com/smartpricing/queen/clients/client-go/v2/feed"
)

// What `apply` would do to the queues as they are, worked out before the first
// write: the diff it prints and the omissions it refuses.

// queueOptions is every option a queue has, in the order the diff prints them,
// with the value `mode: replace` gives one the manifest leaves out.
//
// No route answers those defaults, so they are copied here from the broker's
// configured_defaults (server/src/rsm/facade/real/phase2.rs), as the console
// copies them (app/src/composables/useQueueConfig.js). Every document is sent
// whatever the diff says, so a copy that falls behind makes the diff wrong and
// not the queue. tests/apply_test.go holds them against a running broker.
var queueOptions = []struct {
	key string
	def any
}{
	{"namespace", ""},
	{"task", ""},
	{"leaseTime", 300},
	{"retryLimit", 3},
	{"retryDelay", 1000},
	{"deadLetterQueue", true},
	{"dlqAfterMaxRetries", true},
	{"delayedProcessing", 0},
	{"windowBuffer", 0},
	{"minPopWaitTime", 0},
	{"priority", 0},
	{"maxSize", 0},
	{"ttl", 3600},
	{"dedupWindowSeconds", 3600},
	{"encryptionEnabled", false},
	{"retentionEnabled", false},
	{"retentionSeconds", 0},
	{"completedRetentionSeconds", 0},
	{"maxWaitTimeSeconds", 0},
	{"retentionSinkHold", ""},
	{"retentionSinkHoldMaxSeconds", 604800},
}

// sourceKeeps are the options a reading queue takes from its sources. The
// broker refuses them beside `from`, so what such a queue holds there is its
// sources' business and not something its manifest left out. The sink hold is the
// exception: the broker copies it from no source, so a queue that had one before
// it was given `from` by a merge still has it, until a replacement.
var sourceKeeps = map[string]bool{
	"retentionEnabled": true, "retentionSeconds": true, "completedRetentionSeconds": true,
	"maxWaitTimeSeconds": true, "dedupWindowSeconds": true, "encryptionEnabled": true,
	"maxSize": true, "retentionSinkHold": true, "retentionSinkHoldMaxSeconds": true,
}

// weakenings are the omissions `apply` refuses: a protection of the queue's
// messages that is on and goes off, or gets shorter, because the manifest does
// not mention it, where applying the right manifest afterwards does not undo the
// damage. off is the value that says it on purpose.
//
// The other options are left to the diff. Labels, lease, retries and delays come
// back with the next apply. So does retention, which errs towards keeping
// messages when it goes off. Dead-lettering defaults to on, and a dedup window
// goes back to an hour and not to none.
var weakenings = []struct{ key, off, harm string }{
	{"encryptionEnabled", "false", "messages pushed from then on are stored in clear"},
	{"retentionSinkHold", `""`, "retention stops waiting for the S3 sink and can delete messages it has not copied"},
	{"retentionSinkHoldMaxSeconds", "604800", "retention waits for the S3 sink no longer than 7 days and can then delete messages it has not copied"},
	{"from", "null", "the queue stops reading its sources, and one that holds messages cannot become a reading queue again"},
}

// What a planned document does.
const (
	actionCreate = "create"
	actionChange = "change"
	actionNone   = "none"
	actionSeek   = "seek"
	actionSkip   = "skip"
)

// Where a document stands once the writes have started.
const (
	statusApplied    = "applied"
	statusFailed     = "failed"
	statusNotApplied = "not applied"
)

// plannedDoc is one document of the manifest with what it does to the broker.
type plannedDoc struct {
	applyDoc
	action  string
	changes []optionChange
	// problems are what the broker would refuse once the documents before this one
	// are written, as far as its listing shows it.
	problems []string
	// holds: the queue waits for the S3 sink, and the manifest does not write
	// that it stops.
	holds bool
	// readsHistory: the manifest says `start: all` and names a source that the
	// queue does not read yet.
	readsHistory bool
	note         string
	status       string
}

// optionChange is one option that ends up with another value. A nil current is
// a value the queue does not have (it is new) or the broker does not report; a
// nil next is a `from` that goes away.
type optionChange struct {
	key           string
	current, next any
	// omitted: the manifest does not write this option, so it goes back to its
	// default. These are the lines nobody finds by reading the file.
	omitted bool
	// bySources: the queue becomes a reading queue, and its sources decide this
	// option from then on. next is nil.
	bySources bool
}

// optionText is a value on a line of the diff. Strings are quoted, so that an
// empty label can be seen.
func optionText(v any) string {
	switch v := v.(type) {
	case nil:
		return "none"
	case string:
		return `"` + v + `"`
	}
	return fmt.Sprint(v)
}

func (c optionChange) String() string {
	s := c.key + ": "
	if c.current != nil {
		s += optionText(c.current) + " -> "
	}
	if c.bySources {
		return s + "left to its sources"
	}
	s += optionText(c.next)
	if c.omitted {
		s += " (not in the manifest: the default)"
	}
	return s
}

// planApply compares every document with the queues, read once and only when a
// document does something.
func planApply(ctx context.Context, a *queen.Admin, docs []applyDoc) ([]plannedDoc, error) {
	var rows map[string]map[string]any
	earlier := map[string]bool{} // the queues the documents so far describe
	plan := make([]plannedDoc, len(docs))
	for i, doc := range docs {
		p := &plan[i]
		*p = plannedDoc{applyDoc: doc, action: actionSkip}
		if doc.Kind == kindConsumerGroup && doc.SeekTo == "" {
			continue
		}
		if rows == nil {
			var err error
			if rows, err = queuesByName(ctx, a); err != nil {
				return nil, err
			}
		}
		needs := []string{doc.Queue}
		if doc.Kind == kindConsumerGroup {
			p.action = actionSeek
		} else {
			p.compare(rows[doc.Name])
			needs = nil
			for _, s := range doc.sources() {
				needs = append(needs, s.Queue)
			}
			earlier[doc.Name] = true
		}
		for _, name := range needs {
			if rows[name] == nil && !earlier[name] {
				p.problems = append(p.problems, fmt.Sprintf("it needs queue %q, which the broker does not have and no document before this one describes", name))
			}
		}
	}
	return plan, nil
}

// queuesByName is the queue listing keyed by name: one request whatever the
// manifest holds, every queue read at the same moment, and none of the partition
// rows that GET /api/v1/resources/queues/:queue carries (up to 100,000). Only the
// message counts can be older: past QUEEN_DASH_EXACT_PARTITIONS partitions the
// broker answers those of its last walk.
func queuesByName(ctx context.Context, a *queen.Admin) (map[string]map[string]any, error) {
	data, err := a.ListQueues(ctx, queen.ListQueuesParams{})
	if err != nil {
		return nil, clierr.Server(fmt.Errorf("nothing was applied: read the queues: %w", err))
	}
	list := output.AsArray(data, "queues")
	if list == nil {
		// Taking this for "no queues" would call every queue new, and a new
		// queue has nothing to weaken.
		return nil, clierr.Server(errors.New("nothing was applied: the broker's queue listing has no queues array"))
	}
	if output.AsMap(data)["incomplete"] == true {
		// So would a listing without the queues of a sub-cluster that gave no
		// answer, and their options would go back to the defaults unseen.
		return nil, clierr.Server(errors.New("nothing was applied: a sub-cluster did not answer, so the queue listing lacks its queues. Try again"))
	}
	rows := make(map[string]map[string]any, len(list))
	for _, r := range list {
		row := output.AsMap(r)
		if name, _ := row["name"].(string); name != "" {
			rows[name] = row
		}
	}
	return rows, nil
}

// written is every option the document writes, its labels included. The broker
// takes an empty label for one that is not there, and so does the write.
func (d applyDoc) written() map[string]any {
	out := map[string]any{}
	if d.Config != nil {
		for k, v := range d.Config.opts {
			out[k] = v
		}
	}
	for k, v := range map[string]string{"namespace": d.Namespace, "task": d.Task} {
		if v != "" {
			out[k] = v
		}
	}
	return out
}

// sources is the `from` the document writes, nil when it has none.
func (d applyDoc) sources() queen.ReadSources {
	if d.Config == nil {
		return nil
	}
	from, _ := d.Config.opts["from"].(queen.ReadSources)
	return from
}

// readingMistake is what the broker refuses about `from` and the options around
// it whatever queues it has. It looks at the keys, so a null counts as written.
func (d applyDoc) readingMistake() string {
	opts := d.Config.opts
	from, written := opts["from"]
	if !written {
		for _, k := range []string{"where", "partitionBy", "start"} {
			if _, ok := opts[k]; ok {
				return k + " belongs to a reading queue: name its sources with from"
			}
		}
		return ""
	}
	if from == nil {
		return ""
	}
	if len(d.sources()) == 0 {
		return "from: name at least one source, or write from: null for an ordinary queue"
	}
	seen := map[string]bool{d.Name: true}
	for _, s := range d.sources() {
		if seen[s.Queue] {
			return fmt.Sprintf("from: a source is another queue, named once: %q", s.Queue)
		}
		seen[s.Queue] = true
	}
	for _, o := range queueOptions {
		if _, ok := opts[o.key]; ok && sourceKeeps[o.key] {
			return "a reading queue keeps what its sources keep: set " + o.key + " on them and not beside from"
		}
	}
	return ""
}

// compare fills in what the document changes on a queue; row is its row of the
// listing, nil when the queue does not exist.
func (p *plannedDoc) compare(row map[string]any) {
	written := p.written()
	options := output.AsMap(row["options"])
	route := output.AsMap(row["route"])
	alreadyReads := len(output.AsArray(route, "from")) > 0
	held, _ := output.AsMap(row["messages"])["total"].(float64)
	switch {
	case written["from"] == nil:
	case route["catchingUp"] == true:
		// Older brokers (2.12.3, 3.0.0-smartness.2) lose the place the reading got
		// to at a replacement: they refuse one without `start: all`, and start over
		// at one with it. Nothing they answer tells them from the later ones.
		p.problems = append(p.problems, p.stillReading()+". Then apply again")
	case !alreadyReads && held > 0:
		p.problems = append(p.problems, "it holds messages, and a reading queue starts empty: use another name")
	}
	hold := options["retentionSinkHold"]
	p.holds = hold != nil && hold != "" && written["retentionSinkHold"] != ""
	for _, o := range queueOptions {
		next, inManifest := written[o.key]
		// decodeManifest has refused a manifest that writes one beside `from`.
		bySources := written["from"] != nil && sourceKeeps[o.key]
		if bySources && alreadyReads && !strings.HasPrefix(o.key, "retentionSinkHold") {
			continue
		}
		if next == nil { // left out, or an explicit null: both are the default
			next = o.def
		}
		current := options[o.key]
		if o.key == "namespace" || o.key == "task" {
			current = row[o.key] // the labels are beside the options
		}
		if f, ok := current.(float64); ok {
			current = int(f)
		}
		if current == nil && !inManifest || reflect.DeepEqual(current, next) {
			continue
		}
		if bySources {
			next = nil
		}
		p.changes = append(p.changes, optionChange{o.key, current, next, !inManifest, bySources})
	}
	p.compareRoute(row, written)

	switch {
	case row == nil:
		p.action = actionCreate
	case options == nil:
		// Brokers before 2.0. "No changes" would be a guess.
		p.action = actionChange
		p.note = "this broker does not report the options of a queue: what goes back to its default is not listed, and no omission is refused"
	default:
		p.action = actionNone
		p.note = unknownOptions(options)
		if len(p.changes) > 0 || p.note != "" {
			p.action = actionChange
		}
	}
}

// compareRoute adds what makes a reading queue: `from`, with the conditions of
// each source, and `partitionBy`. `start: all` is not a state the queue keeps
// but an order: read the history of the sources this call adds. It shows when
// there is one, and is left out of the request when there is none, because older
// brokers (2.12.3, 3.0.0-smartness.2) read the history of every source again at
// each replacement that has it.
//
// A source that was deleted and made again is listed with `linked: false`: its
// messages do not come here until a configure names it, and then it is one that
// this call adds.
func (p *plannedDoc) compareRoute(row, written map[string]any) {
	var current, next, currentBy any
	route := output.AsMap(row["route"])
	var currentSources []any
	reads := map[any]bool{}
	for _, s := range output.AsArray(route, "from") {
		currentBy = route["partitionBy"]
		if s := output.AsMap(s); s["linked"] != false {
			currentSources = append(currentSources, s)
			reads[s["queue"]] = true
		}
	}
	if len(currentSources) > 0 {
		current = sourcesText(currentSources)
	}
	var nextSources []any
	for _, s := range p.sources() {
		if written["start"] == "all" && !reads[s.Queue] {
			p.readsHistory = true
		}
		if s.Where == nil {
			s.Where = written["where"]
		}
		nextSources = append(nextSources, map[string]any{"queue": s.Queue, "where": s.Where})
	}
	if nextSources != nil {
		next = sourcesText(nextSources)
	}

	_, inManifest := written["from"]
	if current != next {
		p.changes = append(p.changes, optionChange{key: "from", current: current, next: next, omitted: !inManifest})
	}
	if next == nil {
		return
	}
	nextBy, inManifest := written["partitionBy"]
	if nextBy == nil || nextBy == "" {
		nextBy = "same"
	}
	if currentBy != nextBy && (inManifest || currentBy != nil) {
		p.changes = append(p.changes, optionChange{key: "partitionBy", current: currentBy, next: nextBy, omitted: !inManifest})
	}
	if p.readsHistory {
		p.changes = append(p.changes, optionChange{key: "start", next: "all"})
	}
}

// sourcesText is a reading queue's sources on one line, each with its
// conditions the way the broker writes them back, so that the two can be
// compared.
func sourcesText(sources []any) string {
	out := make([]string, len(sources))
	for i, s := range sources {
		m := output.AsMap(s)
		out[i] = fmt.Sprint(m["queue"])
		if where := whereText(m["where"]); where != "" {
			out[i] += " where " + where
		}
	}
	return strings.Join(out, ", ")
}

// whereText is a `where` in the one-string form the broker answers (to_text in
// server/src/rsm/route/cond.rs). A manifest that already uses that form is taken
// as written: reading the language is the broker's work, so the same condition
// in another spelling (`data.total>100`) shows as a change.
func whereText(where any) string {
	if s, ok := where.(string); ok {
		return strings.TrimSpace(s)
	}
	conds, err := feed.NormalizeWhere(where)
	if err != nil {
		// Not a condition. The broker says why when it refuses it.
		return fmt.Sprint(where)
	}
	var value func(v any) string
	value = func(v any) string {
		switch v := v.(type) {
		case string:
			return "'" + strings.ReplaceAll(v, "'", "''") + "'"
		case []any:
			items := make([]string, len(v))
			for i, item := range v {
				items[i] = value(item)
			}
			return "(" + strings.Join(items, ", ") + ")"
		}
		b, _ := json.Marshal(v)
		return string(b)
	}
	out := make([]string, len(conds))
	for i, c := range conds {
		if c.Op == "==" {
			c.Op = "=" // the broker reads both and writes this one
		}
		out[i] = c.Field + " " + c.Op
		if c.Op != "exists" {
			out[i] += " " + value(c.Value)
		}
	}
	return strings.Join(out, " and ")
}

// unknownOptions names what a newer broker reports and this binary has no
// default for. A replacement resets it, so it cannot go unsaid.
func unknownOptions(options map[string]any) string {
	known := map[string]bool{"maxQueueSize": true} // maxSize under its old name
	for _, o := range queueOptions {
		known[o.key] = true
	}
	var names []string
	for k := range options {
		if !known[k] {
			names = append(names, k)
		}
	}
	if len(names) == 0 {
		return ""
	}
	sort.Strings(names)
	return "this queenctl does not know " + strings.Join(names, ", ") + ", which goes back to its default: use a newer queenctl"
}

// refusals is why the document is refused, one line for each problem and each
// protection it drops by not mentioning it.
func (p *plannedDoc) refusals() []string {
	var out []string
	for _, problem := range p.problems {
		out = append(out, p.label()+": "+problem)
	}
	for _, c := range p.changes {
		silence := p.silence(c)
		for _, w := range weakenings {
			if silence != "" && c.key == w.key {
				out = append(out, fmt.Sprintf(
					"%s: %s is %s and the manifest leaves it %s: %s. Write it with its value to keep it, or %s: %s if you mean it",
					p.label(), c.key, optionText(c.current), silence, w.harm, c.key, w.off))
			}
		}
	}
	return out
}

// stillReading is what to do about a queue that the broker has not filled with
// the history of its sources yet: it reads for ten seconds at each configure.
func (d applyDoc) stillReading() string {
	return fmt.Sprintf("it is still reading the history of its sources, and takes no new message until that is done: "+
		"run 'queenctl queue configure %s -o json' until it answers \"catchingUp\": false", d.Name)
}

// silence is how the manifest fails to say that it weakens an option, "" when it
// says so or weakens nothing.
func (p *plannedDoc) silence(c optionChange) string {
	if c.bySources || c.current == nil {
		return ""
	}
	if c.key == "retentionSinkHoldMaxSeconds" {
		current, _ := c.current.(int)
		next, _ := c.next.(int)
		if !p.holds || current <= next {
			return ""
		}
	}
	switch {
	case c.omitted:
		return "out"
	case c.key != "from" && p.written()[c.key] == nil:
		// A null, which is also what an empty variable leaves in a template. For
		// `from` it is the only way to say that the queue stops reading.
		return "blank"
	}
	return ""
}

// idleRetention is the other kind of refusal, which the file alone shows: a
// retention window without the switch that makes it work. The broker stores it
// and deletes nothing, while `queue configure --retention` turns both on, so the
// silence is a mistake far more often than a choice.
func idleRetention(doc applyDoc) []string {
	if doc.Config == nil {
		return nil
	}
	if _, written := doc.Config.opts["retentionEnabled"]; written {
		return nil
	}
	var out []string
	for _, k := range []string{"retentionSeconds", "completedRetentionSeconds"} {
		if n, _ := doc.Config.opts[k].(int); n > 0 {
			out = append(out, fmt.Sprintf(
				"%s: %s: %d deletes nothing unless retention is on. Write retentionEnabled: true to turn it on, or retentionEnabled: false to only store the value",
				doc.label(), k, n))
		}
	}
	return out
}

// refused is the exit of a manifest that parses and must not be applied.
func refused(problems []string) error {
	return clierr.Userf("nothing was applied, the manifest is refused:\n  %s", strings.Join(problems, "\n  "))
}

func (d applyDoc) label() string { return fmt.Sprintf("%s %q", d.Kind, d.Name) }

func (p *plannedDoc) String() string {
	var sb strings.Builder
	switch p.action {
	case actionCreate:
		fmt.Fprintf(&sb, "%s: new\n", p.label())
	case actionChange:
		fmt.Fprintf(&sb, "%s: changes\n", p.label())
	case actionNone:
		fmt.Fprintf(&sb, "%s: no changes\n", p.label())
	case actionSeek:
		fmt.Fprintf(&sb, "%s: seeks %q to %s\n", p.label(), p.Queue, p.SeekTo)
	case actionSkip:
		fmt.Fprintf(&sb, "[skip] %s has nothing to apply (no seek-to)\n", p.label())
	}
	for _, c := range p.changes {
		fmt.Fprintf(&sb, "  %s\n", c)
	}
	if p.note != "" {
		fmt.Fprintf(&sb, "  note: %s\n", p.note)
	}
	return sb.String()
}

// changesAnything tells a plan with something to do from a converged one. A
// seek always counts: it moves the group each time it is sent.
func changesAnything(plan []plannedDoc) bool {
	for _, p := range plan {
		if p.action != actionNone && p.action != actionSkip {
			return true
		}
	}
	return false
}

// applyReport is the plan, and how far it got, as -o json|yaml|ndjson prints it.
func applyReport(plan []plannedDoc, problems []string) map[string]any {
	docs := make([]any, len(plan))
	for i, p := range plan {
		doc := map[string]any{"kind": p.Kind, "name": p.Name, "action": p.action}
		if p.action == actionSeek {
			doc["queue"], doc["seekTo"] = p.Queue, p.SeekTo
		}
		if len(p.changes) > 0 {
			changes := make([]any, len(p.changes))
			for j, c := range p.changes {
				changes[j] = map[string]any{"option": c.key, "current": c.current, "new": c.next, "inManifest": !c.omitted}
			}
			doc["changes"] = changes
		}
		if p.note != "" {
			doc["note"] = p.note
		}
		if p.status != "" {
			doc["status"] = p.status
		}
		docs[i] = doc
	}
	out := map[string]any{"dryRun": applyDryRun, "changed": changesAnything(plan), "documents": docs}
	if len(problems) > 0 {
		out["refused"] = problems
	}
	return out
}

// stoppedAt is the error of a manifest that is half applied. The broker commits
// one queue at a time and nothing here can take a written one back, so the least
// the command owes is which documents are in and which are not.
func stoppedAt(plan []plannedDoc, err error) error {
	by := map[string][]string{}
	for _, p := range plan {
		by[p.status] = append(by[p.status], p.label())
	}
	var sb strings.Builder
	for _, status := range []string{statusApplied, statusFailed, statusNotApplied} {
		if len(by[status]) == 0 {
			continue
		}
		fmt.Fprintf(&sb, "\n  %s: %s", status, strings.Join(by[status], ", "))
		var he *queen.HTTPError
		if status == statusFailed && !(errors.As(err, &he) && he.StatusCode < 500) {
			sb.WriteString(" (it may have been written: the broker did not refuse it, --dry-run shows what it holds)")
		}
	}
	return clierr.Server(fmt.Errorf("%w%s\nWhat is applied stays applied: fix the cause and apply the same file again", err, sb.String()))
}
