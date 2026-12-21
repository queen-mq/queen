package cmd

import (
	"context"
	"fmt"

	clierr "github.com/smartpricing/queen/clients/client-cli/v2/internal/errors"
	"github.com/smartpricing/queen/clients/client-cli/v2/internal/output"
	queen "github.com/smartpricing/queen/clients/client-go/v2"
	"github.com/spf13/cobra"
)

var (
	queueListNamespace string
	queueListTask      string
	queueListLimit     int
	queueListOffset    int

	queueCfgNamespace                 string
	queueCfgTask                      string
	queueCfgLeaseTime                 int
	queueCfgRetryLimit                int
	queueCfgPriority                  int
	queueCfgDelayedProcessing         int
	queueCfgWindowBuffer              int
	queueCfgMaxSize                   int
	queueCfgRetentionSeconds          int
	queueCfgCompletedRetentionSeconds int
	queueCfgEncryption                bool
	queueCfgDLQ                       bool

	queueDeleteYes bool
)

var queueCmd = &cobra.Command{
	Use:     "queue",
	Aliases: []string{"queues", "q"},
	Short:   "Inspect, configure, and delete queues",
}

var queueListCmd = &cobra.Command{
	Use:     "list",
	Aliases: []string{"ls"},
	Short:   "List queues",
	RunE: func(cmd *cobra.Command, args []string) error {
		c, cleanup, err := newClient()
		if err != nil {
			return err
		}
		defer cleanup()
		// No query: GET /api/v1/resources/queues answers every queue of the
		// tenant whatever it says, so the four flags are applied below.
		data, err := c.A.ListQueues(context.Background(), queen.ListQueuesParams{})
		if err != nil {
			return clierr.Server(err)
		}
		// A row carries its partition count and its labels at the top level
		// and its configuration under `options`. JSON prints the rows as they
		// came.
		view := output.View{
			Columns: []output.Column{
				{Header: "NAME", Path: "name"},
				{Header: "NAMESPACE"},
				{Header: "TASK"},
				{Header: "PARTITIONS", Path: "partitions", Format: output.HumanInt},
				{Header: "PRIORITY", Path: "options.priority"},
				{Header: "LEASE", Path: "options.leaseTime"},
				{Header: "RETRY", Path: "options.retryLimit", Wide: true},
				{Header: "MAXSIZE", Path: "options.maxSize", Format: output.HumanInt, Wide: true},
				{Header: "ENCRYPTED", Path: "options.encryptionEnabled", Format: output.Flag, Wide: true},
			},
			RowsFrom: func(d any) []any {
				rows := output.AsArray(d, "queues")
				if rows == nil {
					rows = output.AsArray(d, "data")
				}
				return queuePage(rows, queueListNamespace, queueListTask, queueListLimit, queueListOffset)
			},
		}
		r, err := rendererFor(view, stdout())
		if err != nil {
			return err
		}
		return r.Render(data)
	},
}

// queuePage is what `queue list` keeps of the listing's rows: the queues that
// carry the --namespace and --task labels, then the --offset and --limit page
// of those, in the listing's order (newest queue first).
func queuePage(rows []any, namespace, task string, limit, offset int) []any {
	out := make([]any, 0, len(rows))
	for _, r := range rows {
		m := output.AsMap(r)
		if m == nil {
			continue
		}
		if ns, _ := m["namespace"].(string); namespace != "" && ns != namespace {
			continue
		}
		if t, _ := m["task"].(string); task != "" && t != task {
			continue
		}
		out = append(out, r)
	}
	if offset > 0 {
		out = out[min(offset, len(out)):]
	}
	if limit > 0 && limit < len(out) {
		out = out[:limit]
	}
	return out
}

var queueDescribeCmd = &cobra.Command{
	Use:     "describe <queue>",
	Aliases: []string{"get", "show"},
	Short:   "Print full queue detail",
	Args:    cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		c, cleanup, err := newClient()
		if err != nil {
			return err
		}
		defer cleanup()
		data, err := c.A.GetQueue(context.Background(), args[0])
		if err != nil {
			return clierr.Server(err)
		}
		// /api/v1/resources/queues/:queue replies 200 + {"error":"Queue not
		// found"} for a missing queue. Map that to a real error so callers
		// (and tests) can rely on the exit code.
		if errMsg, ok := data["error"].(string); ok && errMsg != "" {
			return clierr.Server(fmt.Errorf("%s", errMsg))
		}
		r, err := rendererFor(output.View{}, stdout())
		if err != nil {
			return err
		}
		if r.Format == output.FormatTable {
			r.Format = output.FormatYAML
		}
		return r.Render(data)
	},
}

var queueConfigureCmd = &cobra.Command{
	Use:     "configure <queue>",
	Aliases: []string{"create"},
	Short:   "Create or reconfigure a queue (POST /api/v1/configure)",
	Long: `Idempotent, and a MERGE: only the flags you actually type are sent, and
every other option keeps the value the queue already has. Use 'queenctl apply -f'
when the whole configuration should come from a document instead — a manifest
resets what it does not mention.

  queenctl queue configure orders --lease-time 60     # the lease, nothing else
  queenctl queue configure orders --dlq=false         # stop dead-lettering
  queenctl queue configure orders --dlq               # start again

With -o {json|yaml} the full server response is rendered (including the
'options' echo block useful for asserting the broker accepted the config
in tests). Against a broker older than 1.6.0 every call still REPLACES, so a
partial configure there resets the options it omits.`,
	Args: cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		c, cleanup, err := newClient()
		if err != nil {
			return err
		}
		defer cleanup()
		qb := c.Q.Queue(args[0])
		if queueCfgNamespace != "" {
			qb = qb.Namespace(queueCfgNamespace)
		}
		if queueCfgTask != "" {
			qb = qb.Task(queueCfgTask)
		}
		cfg := queen.QueueConfig{
			LeaseTime:                 queueCfgLeaseTime,
			RetryLimit:                queueCfgRetryLimit,
			Priority:                  queueCfgPriority,
			DelayedProcessing:         queueCfgDelayedProcessing,
			WindowBuffer:              queueCfgWindowBuffer,
			MaxSize:                   queueCfgMaxSize,
			RetentionSeconds:          queueCfgRetentionSeconds,
			CompletedRetentionSeconds: queueCfgCompletedRetentionSeconds,
			// The retention service only sweeps queues with retentionEnabled set,
			// so a retention/completed-retention window implies enabling retention.
			RetentionEnabled: queueCfgRetentionSeconds > 0 || queueCfgCompletedRetentionSeconds > 0,
		}
		op := qb.Config(cfg).Create()
		// ONLY THE FLAGS THAT WERE TYPED. /configure merges since 1.6.0, so an
		// option this command does not send keeps the value the queue has — which
		// is the whole point of the flag-driven shortcut ("nudge the lease, touch
		// nothing else"). --dlq defaults to TRUE, so populating it unconditionally
		// meant `queenctl queue configure orders --lease-time 60` silently
		// re-enabled dead-lettering on a queue somebody had deliberately set to
		// drop. Option() rather than the struct because a false is a zero value:
		// the SDK omits it, and --dlq=false has to reach the wire as a literal
		// false or the flag can turn the policy on and never off.
		if cmd.Flags().Changed("dlq") {
			op = op.Option("deadLetterQueue", queueCfgDLQ).
				Option("dlqAfterMaxRetries", queueCfgDLQ)
		}
		if cmd.Flags().Changed("encrypt") {
			op = op.Option("encryptionEnabled", queueCfgEncryption)
		}
		resp, err := op.Execute(context.Background())
		if err != nil {
			return clierr.Server(err)
		}
		// When the user asks for structured output, render the full
		// configure response so tests / scripts can inspect the echoed
		// options block. Default behavior prints a one-liner.
		if cmd.Flags().Changed("output") || gf.output != "" {
			r, err := rendererFor(output.View{}, stdout())
			if err != nil {
				return err
			}
			if r.Format == output.FormatTable {
				r.Format = output.FormatJSON
			}
			return r.Render(resp)
		}
		if !quiet() {
			fmt.Fprintf(stdout(), "configured %q\n", args[0])
		}
		return nil
	},
}

var queueDeleteCmd = &cobra.Command{
	Use:     "delete <queue>",
	Aliases: []string{"rm"},
	Short:   "Delete a queue and all its messages",
	Args:    cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		if !queueDeleteYes {
			return clierr.Userf("refusing to delete %q without --yes", args[0])
		}
		c, cleanup, err := newClient()
		if err != nil {
			return err
		}
		defer cleanup()
		if _, err := c.Q.Queue(args[0]).Delete().Execute(context.Background()); err != nil {
			return clierr.Server(err)
		}
		if !quiet() {
			fmt.Fprintf(stdout(), "deleted %q\n", args[0])
		}
		return nil
	},
}

var queueDepthGroup string

var queueDepthCmd = &cobra.Command{
	Use:   "depth <queue>",
	Short: "Per-partition backlog (watermark arithmetic, no segments)",
	Long: `The cheap sibling of 'queue describe': one pending count per partition
via offset arithmetic only — no segment scans, no timestamps. Without
--group the number is queue-level pending under the same worst-cursor
precedence the dashboard publishes; with --group it is that group's own
backlog. Requires broker >= 1.0.4.

The table view prints the total and the pending-partition count; use
-o json for the full per-partition array.

For a conflating consumer group (broker >= 1.1.0) 'pending' is LOG depth —
positions still to retire — and 'effective' is WORK depth, one handler run
per partition that owes something. A conflating group at pending 4,000,000
and effective 12 is healthy; the same two numbers without conflation are an
incident.`,
	Args: cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		c, cleanup, err := newClient()
		if err != nil {
			return err
		}
		defer cleanup()
		data, err := c.A.GetQueueDepth(context.Background(), args[0], queueDepthGroup)
		if err != nil {
			return clierr.Server(err)
		}
		r, err := rendererFor(output.View{}, stdout())
		if err != nil {
			return err
		}
		if r.Format == output.FormatTable {
			// A queue can hold a hundred thousand partitions; the table view
			// is the summary, the full array stays behind -o json.
			return r.Render(depthTableRow(data))
		}
		return r.Render(data)
	},
}

// depthTableRow condenses GET /api/v1/resources/queues/:q/depth into the
// summary the table view shows (PLAN_CONFLATION §5.3).
//
// Two of the four numbers come from the broker since 1.1.0:
//
//   - partitionsPending replaces the count queenctl used to derive by walking
//     the partitions array. The broker folds it into an aggregate it was already
//     running (§2.5), and the server's answer is the right one even when the
//     array a client holds is not the whole queue.
//   - effective (the broker's effectivePending) is what a conflating group actually
//     has left to DO. The broker sends it for every group, but it is surfaced
//     only for a conflating one: elsewhere it equals pending by construction,
//     and a duplicated number in a four-line summary only invites the question
//     of which of the two is the real one.
//
// Every field degrades: against a 1.0.x broker neither key is sent, the local
// count is used, and the output is what it always was minus the rename.
func depthTableRow(data map[string]any) map[string]any {
	parts, _ := data["partitions"].([]any)

	row := map[string]any{
		"queue":      data["queue"],
		"group":      data["group"],
		"pending":    data["pending"],
		"partitions": len(parts),
	}

	if v, ok := data["partitionsPending"]; ok && v != nil {
		row["partitionsPending"] = v
	} else {
		nonEmpty := 0
		for _, p := range parts {
			if m, ok := p.(map[string]any); ok {
				if n, ok := m["pending"].(float64); ok && n > 0 {
					nonEmpty++
				}
			}
		}
		row["partitionsPending"] = nonEmpty
	}

	conflating, _ := data["conflation"].(bool)
	if conflating {
		row["conflation"] = true
	}
	if v, ok := data["effectivePending"]; ok && v != nil && conflating {
		row["effective"] = v
	}
	return row
}

var queueStatsCmd = &cobra.Command{
	Use:   "stats",
	Short: "Aggregate queue statistics by namespace/task",
	RunE: func(cmd *cobra.Command, args []string) error {
		c, cleanup, err := newClient()
		if err != nil {
			return err
		}
		defer cleanup()
		data, err := c.A.GetQueueStats(context.Background(), queueListNamespace, queueListTask)
		if err != nil {
			return clierr.Server(err)
		}
		r, err := rendererFor(output.View{}, stdout())
		if err != nil {
			return err
		}
		if r.Format == output.FormatTable {
			r.Format = output.FormatYAML
		}
		return r.Render(data)
	},
}

func init() {
	queueListCmd.Flags().StringVar(&queueListNamespace, "namespace", "", "filter by namespace")
	queueListCmd.Flags().StringVar(&queueListTask, "task", "", "filter by task")
	queueListCmd.Flags().IntVar(&queueListLimit, "limit", 0, "max queues returned")
	queueListCmd.Flags().IntVar(&queueListOffset, "offset", 0, "pagination offset")

	queueConfigureCmd.Flags().StringVar(&queueCfgNamespace, "namespace", "", "queue namespace")
	queueConfigureCmd.Flags().StringVar(&queueCfgTask, "task", "", "queue task")
	queueConfigureCmd.Flags().IntVar(&queueCfgLeaseTime, "lease-time", 0, "lease seconds")
	queueConfigureCmd.Flags().IntVar(&queueCfgRetryLimit, "retry-limit", 0, "retries before DLQ")
	queueConfigureCmd.Flags().IntVar(&queueCfgPriority, "priority", 0, "queue priority")
	queueConfigureCmd.Flags().IntVar(&queueCfgDelayedProcessing, "delayed-processing", 0, "delayed-processing seconds")
	queueConfigureCmd.Flags().IntVar(&queueCfgWindowBuffer, "window-buffer", 0, "window buffer seconds")
	queueConfigureCmd.Flags().IntVar(&queueCfgMaxSize, "max-size", 0, "queue capacity (0 = unlimited)")
	queueConfigureCmd.Flags().IntVar(&queueCfgRetentionSeconds, "retention", 0, "pending retention seconds")
	queueConfigureCmd.Flags().IntVar(&queueCfgCompletedRetentionSeconds, "completed-retention", 0, "completed retention seconds")
	queueConfigureCmd.Flags().BoolVar(&queueCfgEncryption, "encrypt", false, "enable payload encryption")
	queueConfigureCmd.Flags().BoolVar(&queueCfgDLQ, "dlq", true, "dead-letter messages that exhaust --retry-limit (use --dlq=false to drop them instead)")

	queueDeleteCmd.Flags().BoolVar(&queueDeleteYes, "yes", false, "confirm destructive operation")

	queueStatsCmd.Flags().StringVar(&queueListNamespace, "namespace", "", "filter by namespace")
	queueStatsCmd.Flags().StringVar(&queueListTask, "task", "", "filter by task")

	queueDepthCmd.Flags().StringVar(&queueDepthGroup, "group", "", "consumer group (default: queue-level worst cursor)")

	queueCmd.AddCommand(queueListCmd, queueDescribeCmd, queueConfigureCmd,
		queueDeleteCmd, queueStatsCmd, queueDepthCmd)
	rootCmd.AddCommand(queueCmd)
}
