package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"strings"

	clierr "github.com/smartpricing/queen/clients/client-cli/v3/internal/errors"
	"github.com/smartpricing/queen/clients/client-cli/v3/internal/output"
	"github.com/smartpricing/queen/clients/client-cli/v3/internal/sdk"
	queen "github.com/smartpricing/queen/clients/client-go/v3"
	"github.com/spf13/cobra"
	"gopkg.in/yaml.v3"
)

var (
	applyFile   string
	applyDryRun bool
)

// applyDoc is the on-disk shape consumed by 'queenctl apply -f'. Multiple
// docs can live in one YAML stream separated by '---'. Inspired by kubectl
// manifests, but flat (no apiVersion / kind dance).
type applyDoc struct {
	// Kind is "Queue" (default) or "ConsumerGroup".
	Kind string `yaml:"kind"`

	// Common
	Name string `yaml:"name"`

	// Queue-specific
	Namespace string       `yaml:"namespace,omitempty"`
	Task      string       `yaml:"task,omitempty"`
	Config    *configBlock `yaml:"config,omitempty"`

	// ConsumerGroup-specific
	Queue string `yaml:"queue,omitempty"`
	// SeekTo accepts the same forms as 'queenctl replay --to': RFC3339,
	// "5m ago", "now", "beginning".
	SeekTo string `yaml:"seek-to,omitempty"`
	// seek is SeekTo as the broker takes it, filled in by decodeManifest.
	seek queen.SeekConsumerGroupOptions
}

// The kinds a document may have, as they are printed. decodeManifest maps the
// other spellings to these.
const (
	kindQueue         = "Queue"
	kindConsumerGroup = "ConsumerGroup"
)

// configBlock is a manifest's `config:` mapping, held as the exact set of keys
// the document wrote and the exact value it wrote for each.
//
// WHY NOT queen.QueueConfig, WHICH IS WHAT THIS USED TO BE. That struct's
// fields are plain ints and bools, so a decoded `deadLetterQueue: false` is
// indistinguishable from a key the manifest never mentioned, and the SDK's
// option builder omits every zero on its way to the wire. Under `mode:
// replace` — which is what this command sends — an omitted key is not "leave
// it alone", it is "put it back to the default". So the two lines a manifest
// author most obviously means as configuration,
//
//	deadLetterQueue: false
//	leaseTime: 0
//
// landed on the broker's defaults instead: dead-lettering stayed ON, the lease
// went back to 300s, and `apply` printed `applied`. Reading the YAML mapping
// key by key is what makes a manifest mean what it says: PRESENT is decided by
// the document, not by whether the value happens to be a Go zero.
type configBlock struct {
	// opts is the wire bag: one entry per key the document carried, holding the
	// literal value it carried. nil for an explicit YAML null, which is the
	// broker's own "restore this option's default".
	opts map[string]interface{}
	// keys is the same key set in document order, so what goes on the wire (and
	// what a test reads) does not depend on Go's map iteration.
	keys []string
}

// queueConfigKeys is the option vocabulary a `config:` block may use: every
// yaml-tagged field of queen.QueueConfig, mapped to the type its value must
// decode as, and the few options that struct leaves to Option() on purpose
// (ttl, minPopWaitTime and the S3 sink's hold). `replace` resets those like any
// other, so a manifest has to be able to keep them.
//
// Derived by reflection rather than written out here, so the CLI cannot drift
// from the SDK: a field added to QueueConfig is accepted by manifests the day
// it lands, with its declared type checking the value, and a field renamed
// there renames the manifest key with it instead of leaving this list quietly
// accepting a spelling nothing binds.
func queueConfigKeys() map[string]reflect.Type {
	t := reflect.TypeOf(queen.QueueConfig{})
	out := make(map[string]reflect.Type, t.NumField())
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		name := f.Name
		if tag := f.Tag.Get("yaml"); tag != "" {
			if n, _, _ := strings.Cut(tag, ","); n != "" {
				name = n
			}
		}
		if name == "-" {
			continue
		}
		out[name] = f.Type
	}
	for _, o := range queueOptions {
		if _, ok := out[o.key]; !ok && o.key != "namespace" && o.key != "task" {
			out[o.key] = reflect.TypeOf(o.def)
		}
	}
	return out
}

// UnmarshalYAML binds the `config:` mapping one key at a time.
//
// It does by hand what yaml's own KnownFields(true) does for the rest of the
// document — an unknown key is an error, in the decoder's own wording — because
// the struct it would otherwise decode into cannot report which keys were
// there. Each value is decoded into its field's real type, so `leaseTime: "60"`
// is still a type error rather than a string on the wire.
func (c *configBlock) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind != yaml.MappingNode {
		return fmt.Errorf("line %d: config must be a mapping of option names to values", node.Line)
	}
	fields := queueConfigKeys()
	c.opts = make(map[string]interface{}, len(node.Content)/2)
	for i := 0; i+1 < len(node.Content); i += 2 {
		keyNode, valNode := node.Content[i], node.Content[i+1]
		var key string
		if err := keyNode.Decode(&key); err != nil {
			return fmt.Errorf("line %d: config keys must be option names: %w", keyNode.Line, err)
		}
		typ, known := fields[key]
		if !known {
			// The wording yaml.v3 uses for the same mistake one level up, so a
			// misspelling inside `config:` reads like a misspelling anywhere
			// else in the document.
			return fmt.Errorf("line %d: field %s not found in type queen.QueueConfig", keyNode.Line, key)
		}
		if _, dup := c.opts[key]; dup {
			// Two spellings of one option, where the second silently wins, is
			// the same class of quiet damage as an unknown key.
			return fmt.Errorf("line %d: config key %q is set twice", keyNode.Line, key)
		}
		c.keys = append(c.keys, key)
		if valNode.Kind == yaml.AliasNode {
			valNode = valNode.Alias // or an alias to a null would read as a zero
		}
		if valNode.Tag == "!!null" {
			// An explicit null is the broker's "restore this option's default",
			// and it is the one value a typed field cannot carry: decoded into
			// an int it would arrive as a literal 0.
			c.opts[key] = nil
			continue
		}
		v := reflect.New(typ)
		if err := valNode.Decode(v.Interface()); err != nil {
			return fmt.Errorf("line %d: config %s: %w", valNode.Line, key, err)
		}
		c.opts[key] = v.Elem().Interface()
		if n, ok := c.opts[key].(int); ok && int(int32(n)) != n {
			return fmt.Errorf("line %d: config %s: %d does not fit the broker's 32 bits", valNode.Line, key, n)
		}
	}
	return nil
}

// decodeManifest reads every document of the stream and checks all that can be
// checked without a broker. The first mistake fails the file: a manifest is
// applied whole or not started.
func decodeManifest(body []byte) ([]applyDoc, error) {
	dec := yaml.NewDecoder(bytes.NewReader(body))
	// A key this CLI cannot bind is an ERROR, not a shrug. The manifest is
	// the whole configuration of the queue it names (we send mode: replace
	// below), so a misspelled or unknown option is not "ignored": it is
	// silently reset to its default, reported as `applied`, and read off the
	// queue days later. Fail on the file instead, where the typo is.
	dec.KnownFields(true)
	var docs []applyDoc
	seen := map[string]bool{}
	for n := 1; ; n++ {
		var doc applyDoc
		if err := dec.Decode(&doc); err != nil {
			if errors.Is(err, io.EOF) {
				return docs, nil
			}
			return nil, clierr.Userf("parse: %v (the config keys are spelled the "+
				"way the API spells them: leaseTime, retryLimit, maxSize, …)", err)
		}
		if doc == (applyDoc{}) {
			// A comment, or what follows the last '---'.
			continue
		}
		if doc.Name == "" {
			return nil, clierr.Userf("document %d has no name", n)
		}
		switch doc.Kind {
		case "", "Queue", "queue":
			doc.Kind = kindQueue
			name, err := queen.ValidateQueueName(doc.Name)
			if err != nil {
				return nil, clierr.Userf("%s: %v", doc.label(), err)
			}
			doc.Name = name
			if seen[name] {
				// Each document is the whole queue, so the second would undo
				// the first.
				return nil, clierr.Userf("%s is described by two documents", doc.label())
			}
			seen[name] = true
			if doc.Config != nil {
				// The SDK checks a reading queue's sources as it encodes them,
				// which would be in the middle of the writes.
				if _, err := json.Marshal(doc.Config.opts); err != nil {
					return nil, clierr.Userf("%s: %v", doc.label(), err)
				}
				if mistake := doc.readingMistake(); mistake != "" {
					return nil, clierr.Userf("%s: %s", doc.label(), mistake)
				}
			}
		case "ConsumerGroup", "consumerGroup", "cg":
			doc.Kind = kindConsumerGroup
			if doc.Queue == "" {
				return nil, clierr.Userf("ConsumerGroup %q: 'queue' field is required", doc.Name)
			}
			if doc.SeekTo != "" {
				seek, err := parseSeekTo(doc.SeekTo)
				if err != nil {
					return nil, clierr.User(fmt.Errorf("ConsumerGroup %q: seek-to: %w", doc.Name, err))
				}
				doc.seek = seek
			}
		default:
			return nil, clierr.Userf("unsupported kind %q", doc.Kind)
		}
		docs = append(docs, doc)
	}
}

var applyCmd = &cobra.Command{
	Use:   "apply -f <file>",
	Short: "Apply queue / consumer-group manifests declaratively",
	Long: `Apply YAML or JSON manifests describing queues and consumer
groups. Operations are idempotent and tolerant of pre-existing resources.

A manifest is the WHOLE configuration of the queue it describes: a queue option
the document does not mention goes back to its default, even if a previous apply
or a 'queenctl queue configure' had set it. That is the declarative contract,
and it is the difference from 'queenctl queue configure --flag', which merges
into what the queue already has and touches only the flags you typed.

A key you write is a key that is sent, with the value you wrote: 'leaseTime: 0'
sets the lease to zero, and 'deadLetterQueue: false' is sent as false rather than
reading as an unset field and landing on the default. Only the keys the document
leaves out go back to their defaults. (Dead-lettering stops with both
'deadLetterQueue: false' and 'dlqAfterMaxRetries: false': either one keeps it on.)
The one exception is 'start: all': it orders the history of the sources a file
adds, and is not sent when the file adds none.

Multiple documents may be separated by '---'. Read from stdin with -f -.

  cat <<EOF | queenctl apply -f -
  kind: Queue
  name: orders
  namespace: billing
  task: ingest
  config:
    leaseTime: 60
    retryLimit: 5
    maxSize: 100000
    deadLetterQueue: false
    dlqAfterMaxRetries: false
  ---
  kind: ConsumerGroup
  name: analyzer
  queue: orders
  seek-to: beginning
  EOF

Before it writes, apply reads every document and every queue, and prints what
changes: each option with its current and its new value, and which ones change
only because the manifest leaves them out. --dry-run stops there. It exits 0 when
applying would change something and 4 when it would not. A ConsumerGroup document
always counts as a change, because a seek moves the group every time. 'start: all'
counts when the file names a source that the queue does not read yet: its history
is read once, and the line can stay in the file.

It refuses a manifest, exit 1 and nothing written, that turns off a protection
only by not mentioning it: encryptionEnabled, retentionSinkHold, a
retentionSinkHoldMaxSeconds over the default, or the 'from' of a reading queue. A
blank or a null counts as not mentioned, except for 'from'. It also refuses
retentionSeconds or completedRetentionSeconds without retentionEnabled, which
would delete nothing. Write the option to say what you mean: 'encryptionEnabled:
false' is accepted. A 'from' or a 'seek-to' needs queues that exist or come earlier
in the file. A queue starts to read others only when it holds no message, and is
not replaced while it is still reading their history.

The documents are NOT applied atomically. The broker commits one queue at a time,
so a failure in the middle (exit 2) leaves the documents before it applied: apply
stops there and lists which ones are applied and which are not. Fix the cause and
apply the same file again. A seek fails like that on a queue that never had a
message, so on a new broker the ConsumerGroup document above stops the apply.`,
	RunE: func(cmd *cobra.Command, args []string) error {
		if applyFile == "" {
			return clierr.Userf("--file is required")
		}
		// Before anything else: a mistyped -o must not fail after the writes.
		format, _, err := output.ParseFormat(gf.output)
		if err != nil {
			return clierr.User(err)
		}
		// Text unless -o asks for a document, in a pipe too: `applied Queue "x"`
		// is what this command has always printed there.
		asText := format == "" || format == output.FormatTable || format == output.FormatWide

		var src io.Reader
		if applyFile == "-" {
			src = os.Stdin
		} else {
			f, err := os.Open(applyFile)
			if err != nil {
				return clierr.Userf("open %s: %v", applyFile, err)
			}
			defer f.Close()
			src = f
		}
		body, err := io.ReadAll(src)
		if err != nil {
			return clierr.Userf("read: %v", err)
		}
		docs, err := decodeManifest(body)
		if err != nil {
			return err
		}

		var plan []plannedDoc
		var problems []string
		// report prints the -o document; the text is printed as it happens.
		report := func(w io.Writer) error {
			if asText {
				return nil
			}
			r, err := rendererFor(output.View{}, w)
			if err != nil {
				return err
			}
			return r.Render(applyReport(plan, problems))
		}
		// done prints it once, on whichever way out.
		done := func(result error) error {
			if err := report(stdout()); result == nil {
				return err
			}
			return result
		}
		for _, doc := range docs {
			problems = append(problems, idleRetention(doc)...)
		}
		if len(problems) > 0 {
			return done(refused(problems))
		}

		c, cleanup, err := newClient()
		if err != nil {
			return err
		}
		defer cleanup()
		// The command's context, so that a cancelled CI job stops between two
		// documents and reports where, instead of running to the end.
		ctx := cmd.Context()

		plan, err = planApply(ctx, c.A, docs)
		if err != nil {
			return err
		}
		for i := range plan {
			problems = append(problems, plan[i].refusals()...)
			if asText && !quiet() {
				fmt.Fprint(stdout(), plan[i].String())
			}
		}
		if len(problems) > 0 {
			return done(refused(problems))
		}
		// A jsonpath that is not in the document fails here, before the writes.
		if err := report(io.Discard); err != nil {
			return clierr.Userf("nothing was applied: -o: %v", err)
		}
		if applyDryRun {
			if asText && !quiet() {
				fmt.Fprintln(stdout(), "[dry-run] nothing was sent")
			}
			if !changesAnything(plan) {
				return done(clierr.Empty("nothing to change"))
			}
			return done(nil)
		}

		applied := 0
		for i := range plan {
			if plan[i].action != actionSkip {
				plan[i].status = statusNotApplied
			}
		}
		for i := range plan {
			doc := &plan[i]
			if doc.action == actionSkip {
				continue
			}
			if err := ctx.Err(); err != nil {
				// Cancelled between two documents: this one was never sent.
				return done(stoppedAt(plan, err))
			}
			catchingUp, err := applyOne(ctx, c, doc)
			if err != nil {
				doc.status = statusFailed
				return done(stoppedAt(plan, err))
			}
			doc.status = statusApplied
			if asText && !quiet() {
				fmt.Fprintf(stdout(), "applied %s %q\n", doc.Kind, doc.Name)
			}
			if catchingUp {
				doc.note = doc.stillReading()
				if asText && !quiet() {
					fmt.Fprintf(stdout(), "  note: %s\n", doc.note)
				}
			}
			applied++
		}
		if applied == 0 {
			return done(clierr.Empty("no documents applied"))
		}
		return done(nil)
	},
}

// applyOne writes one document. catchingUp: it is a reading queue, and the broker
// answered before it had read all the history of its sources.
func applyOne(ctx context.Context, c *sdk.Client, doc *plannedDoc) (catchingUp bool, err error) {
	if doc.Kind == kindConsumerGroup {
		if _, err := c.A.SeekConsumerGroup(ctx, doc.Name, doc.Queue, doc.seek); err != nil {
			return false, fmt.Errorf("seek %s/%s: %w", doc.Name, doc.Queue, err)
		}
		return false, nil
	}
	qb := c.Q.Queue(doc.Name)
	if doc.Namespace != "" {
		qb = qb.Namespace(doc.Namespace)
	}
	if doc.Task != "" {
		qb = qb.Task(doc.Task)
	}
	// Replace, not merge: the document in front of us is the
	// desired state of this queue in full, so an option it does not
	// carry must go back to its default rather than survive from
	// whatever the queue happened to have. Applying the same file
	// twice, or after someone nudged an option by hand, has to
	// converge on the file — that is the only property that makes a
	// manifest worth keeping in git.
	op := qb.Create().Replace(true)
	// Option() per key, never Config(): the SDK's QueueConfig bag
	// drops every zero and every false on its way to the wire, and
	// under `replace` a dropped key is an option RESET. Option
	// sends what it is given, so the manifest's `false` and its `0`
	// arrive as a literal false and a literal zero, and the keys
	// the manifest leaves out are the only ones that go back to
	// their defaults.
	if doc.Config != nil {
		for _, k := range doc.Config.keys {
			if k == "start" && doc.Config.opts[k] == "all" && !doc.readsHistory {
				continue // no source to read the history of (compareRoute)
			}
			op = op.Option(k, doc.Config.opts[k])
		}
	}
	answer, err := op.Execute(ctx)
	if err != nil {
		return false, fmt.Errorf("queue %s: %w", doc.Name, err)
	}
	return answer["catchingUp"] == true, nil
}

func init() {
	applyCmd.Flags().StringVarP(&applyFile, "file", "f", "", "manifest path or '-' for stdin")
	applyCmd.Flags().BoolVar(&applyDryRun, "dry-run", false, "print what would change and send nothing (exit 4 when nothing would)")
	rootCmd.AddCommand(applyCmd)
}
