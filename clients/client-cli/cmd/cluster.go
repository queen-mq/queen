package cmd

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"math"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/dustin/go-humanize"
	clierr "github.com/smartpricing/queen/clients/client-cli/v3/internal/errors"
	"github.com/smartpricing/queen/clients/client-cli/v3/internal/output"
	"github.com/smartpricing/queen/clients/client-cli/v3/internal/sdk"
	"github.com/spf13/cobra"
)

const clusterBlockedAlt = "cluster routes are operator-only; run against a broker directly with an operator or admin credential"

// movePollInterval is the polling period for --wait on move operations.
// Package-level var so tests can tighten it without waiting wall-clock seconds.
var movePollInterval = time.Second

// stdinIsTTY is a hook so tests can exercise both non-TTY refusal and TTY
// confirmation flows on destructive cluster operations.
var stdinIsTTY = func() bool { return output.IsTTY(os.Stdin) }

var (
	clusterMovesRunning bool

	clusterMoveTo           int
	clusterMoveTenant       string
	clusterMoveSkipConsumed bool
	clusterMoveWait         bool

	clusterTakeBackAcceptLoss bool
	clusterTakeBackWait       bool

	clusterMoveHomeTo           string
	clusterMoveHomeTenant       string
	clusterMoveHomeSkipConsumed bool
	clusterMoveHomeWait         bool

	clusterLinkPromoteYes bool
)

var clusterCmd = &cobra.Command{
	Use:   "cluster",
	Short: "Inspect and manage sub-clusters, moves, tenant homes, advice, and standby links",
	Long: `Operator commands for Queen clusters made of sub-clusters (catalog API
/api/v1/cluster/...) and cluster standby links (/api/v1/system/link).

Reads can be sent to any node; writes go to the catalog leader or the owning
sub-cluster. On a cluster without a catalog (cluster version < 10), catalog
routes return 404 no_catalog.`,
}

// ---------------------------------------------------------------------------
// status / sub-clusters / retire
// ---------------------------------------------------------------------------

var clusterStatusCmd = &cobra.Command{
	Use:     "status",
	Aliases: []string{"overview", "get"},
	Short:   "Show cluster overview, catalog leader, totals, and sub-cluster summary",
	Args:    cobra.NoArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		c, cleanup, err := newClient()
		if err != nil {
			return err
		}
		defer cleanup()

		var data map[string]any
		if err := c.GetJSON(cmd.Context(), "/api/v1/cluster", &data); err != nil {
			return apiErr(err, "GET /api/v1/cluster", clusterBlockedAlt)
		}
		return renderCluster(data, subClustersView(), func(w io.Writer) {
			writeClusterOverviewHeader(w, data)
		})
	},
}

var clusterSubClustersCmd = &cobra.Command{
	Use:     "sub-clusters",
	Aliases: []string{"subs", "sc"},
	Short:   "List sub-clusters and their load",
	Args:    cobra.NoArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		c, cleanup, err := newClient()
		if err != nil {
			return err
		}
		defer cleanup()

		var data map[string]any
		if err := c.GetJSON(cmd.Context(), "/api/v1/cluster/sub-clusters", &data); err != nil {
			return apiErr(err, "GET /api/v1/cluster/sub-clusters", clusterBlockedAlt)
		}
		return renderCluster(data, subClustersView(), nil)
	},
}

var clusterRetireCmd = &cobra.Command{
	Use:   "retire <sub-cluster>",
	Short: "Retire an empty sub-cluster so it receives no new placements",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		sc, err := parseSubClusterArg(args[0])
		if err != nil {
			return err
		}
		c, cleanup, err := newClient()
		if err != nil {
			return err
		}
		defer cleanup()

		path := fmt.Sprintf("/api/v1/cluster/sub-clusters/%d/retire", sc)
		var data map[string]any
		if err := c.PostJSON(cmd.Context(), path, nil, &data); err != nil {
			return apiErr(err, "POST "+path, clusterBlockedAlt)
		}
		return renderAction(data, func(w io.Writer) {
			state, _ := data["state"].(string)
			if state == "" {
				state = "retired"
			}
			fmt.Fprintf(w, "sub-cluster %d: %s\n", sc, state)
		})
	},
}

// ---------------------------------------------------------------------------
// moves / move / move-status / move-cancel / move-undo / move-take-back
// ---------------------------------------------------------------------------

var clusterMovesCmd = &cobra.Command{
	Use:   "moves",
	Short: "List running and recent namespace moves",
	Args:  cobra.NoArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		c, cleanup, err := newClient()
		if err != nil {
			return err
		}
		defer cleanup()

		state := "all"
		if clusterMovesRunning {
			state = "running"
		}
		path := "/api/v1/cluster/moves?state=" + state
		var data map[string]any
		if err := c.GetJSON(cmd.Context(), path, &data); err != nil {
			return apiErr(err, "GET /api/v1/cluster/moves", clusterBlockedAlt)
		}
		return renderCluster(data, movesView(false), nil)
	},
}

var clusterMoveCmd = &cobra.Command{
	Use:   "move <namespace>",
	Short: "Move a namespace to another sub-cluster",
	Long: `Start moving a namespace from its current sub-cluster to --to.

  queenctl cluster move billing --to 1
  queenctl cluster move billing --to 1 --tenant acme --skip-consumed --wait

With --wait, polls GET /api/v1/cluster/moves/<id> every second until the move
reaches keeping, cleaning, done, calledOff, or failed.`,
	Args: cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		if !cmd.Flags().Changed("to") || clusterMoveTo < 0 {
			return clierr.Userf("--to is required and must be a non-negative sub-cluster number")
		}
		c, cleanup, err := newClient()
		if err != nil {
			return err
		}
		defer cleanup()

		tenant := c.Tenant
		if cmd.Flags().Changed("tenant") {
			tenant = clusterMoveTenant
		}
		body := map[string]any{
			"tenant":     tenant,
			"namespaces": []string{args[0]},
			"to":         clusterMoveTo,
		}
		if clusterMoveSkipConsumed {
			body["skipConsumed"] = true
		}

		var resp map[string]any
		if err := c.PostJSON(cmd.Context(), "/api/v1/cluster/moves", body, &resp); err != nil {
			return apiErr(err, "POST /api/v1/cluster/moves", clusterBlockedAlt)
		}
		id := extractMoveID(resp)
		if clusterMoveWait && id != "" {
			return waitAndRenderMove(cmd.Context(), c, id)
		}
		return renderAction(resp, func(w io.Writer) {
			fmt.Fprintf(w, "started move %s (namespace=%q to=sub-cluster %d)\n", id, args[0], clusterMoveTo)
		})
	},
}

var clusterMoveStatusCmd = &cobra.Command{
	Use:   "move-status <id>",
	Short: "Show the status of a namespace move",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		c, cleanup, err := newClient()
		if err != nil {
			return err
		}
		defer cleanup()

		path := "/api/v1/cluster/moves/" + url.PathEscape(args[0])
		var data map[string]any
		if err := c.GetJSON(cmd.Context(), path, &data); err != nil {
			return apiErr(err, "GET "+path, clusterBlockedAlt)
		}
		return renderCluster(data, movesView(true), nil)
	},
}

var clusterMoveCancelCmd = &cobra.Command{
	Use:   "move-cancel <id>",
	Short: "Cancel a running move before it reaches givenAway",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		c, cleanup, err := newClient()
		if err != nil {
			return err
		}
		defer cleanup()

		path := "/api/v1/cluster/moves/" + url.PathEscape(args[0]) + "/cancel"
		var data map[string]any
		if err := c.PostJSON(cmd.Context(), path, nil, &data); err != nil {
			return apiErr(err, "POST "+path, clusterBlockedAlt)
		}
		return renderAction(data, func(w io.Writer) {
			step, _ := data["step"].(string)
			if step != "" {
				fmt.Fprintf(w, "cancelled move %s (step=%s)\n", args[0], step)
			} else {
				fmt.Fprintf(w, "cancelled move %s\n", args[0])
			}
		})
	},
}

var clusterMoveUndoCmd = &cobra.Command{
	Use:   "move-undo <id>",
	Short: "Undo a completed move while its old copy is still kept",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		c, cleanup, err := newClient()
		if err != nil {
			return err
		}
		defer cleanup()

		path := "/api/v1/cluster/moves/" + url.PathEscape(args[0]) + "/undo"
		var data map[string]any
		if err := c.PostJSON(cmd.Context(), path, nil, &data); err != nil {
			return apiErr(err, "POST "+path, clusterBlockedAlt)
		}
		return renderAction(data, func(w io.Writer) {
			if newID := extractMoveID(data); newID != "" {
				fmt.Fprintf(w, "started undo move %s (reversing %s)\n", newID, args[0])
			} else {
				fmt.Fprintf(w, "started undo for move %s\n", args[0])
			}
		})
	},
}

var clusterMoveTakeBackCmd = &cobra.Command{
	Use:   "move-take-back <id>",
	Short: "Serve a namespace from its old copy when the sub-cluster it moved to is lost for good",
	Long: `Take a namespace back whose new sub-cluster is gone, machines or disks.

The sub-cluster the namespace came from serves it again, from the copy it kept.
What was written since the move gave the namespace away is lost: messages, acks,
KV values, locks and timers. While the new sub-cluster still answers, use
move-undo: it loses nothing.

Switch off the machines of the lost sub-cluster first, and leave them off until
the command is done. A node of it that still runs, but does not reach the rest
of the cluster, goes on serving the clients that reach it.

  queenctl cluster move-take-back m-01JFAB3K9Q
  queenctl cluster move-take-back m-01JFAB3K9Q --accept-loss --wait

Without --accept-loss nothing is changed: the broker answers what would be lost,
and since when. One call takes one move back. When a tenant's home was moved to
the lost sub-cluster too, take the home's move back first.`,
	Args: cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		c, cleanup, err := newClient()
		if err != nil {
			return err
		}
		defer cleanup()

		path := "/api/v1/cluster/moves/" + url.PathEscape(args[0]) + "/take-back"
		body := map[string]any{"acceptLoss": clusterTakeBackAcceptLoss}
		var data map[string]any
		if err := c.PostJSON(cmd.Context(), path, body, &data); err != nil {
			return apiErr(err, "POST "+path, clusterBlockedAlt)
		}
		if clusterTakeBackWait {
			move, err := waitForTakeBack(cmd.Context(), c, args[0])
			if err != nil {
				return err
			}
			return renderAction(move, func(w io.Writer) {
				fmt.Fprintf(w, "move %s is taken back: sub-cluster %s serves the namespace again\n", args[0], formatAnyInt(move["from"]))
			})
		}
		return renderAction(data, func(w io.Writer) {
			if text, _ := data["text"].(string); text != "" {
				fmt.Fprintf(w, "move %s: %s\n", args[0], text)
			} else {
				fmt.Fprintf(w, "taking back move %s\n", args[0])
			}
		})
	},
}

// ---------------------------------------------------------------------------
// homes / move-home / default-home
// ---------------------------------------------------------------------------

var clusterHomesCmd = &cobra.Command{
	Use:   "homes",
	Short: "List the default home sub-cluster and tenant home mappings",
	Args:  cobra.NoArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		c, cleanup, err := newClient()
		if err != nil {
			return err
		}
		defer cleanup()

		var data map[string]any
		if err := c.GetJSON(cmd.Context(), "/api/v1/cluster/homes", &data); err != nil {
			return apiErr(err, "GET /api/v1/cluster/homes", clusterBlockedAlt)
		}
		view := output.View{
			Columns: []output.Column{
				{Header: "TENANT", Path: "tenant"},
				{Header: "SUB-CLUSTER", Path: "subCluster"},
				{Header: "VERSION", Path: "version", Wide: true},
				{Header: "MOVE", Path: "move", Wide: true},
			},
			RowsFrom: homesRows,
		}
		return renderCluster(data, view, func(w io.Writer) {
			def := formatAnyInt(data["defaultHome"])
			fmt.Fprintf(w, "Default home: sub-cluster %s\n\n", def)
		})
	},
}

var clusterMoveHomeCmd = &cobra.Command{
	Use:   "move-home",
	Short: "Move a tenant's home sub-cluster to a target sub-cluster or auto",
	Long: `Move a tenant's home (default namespace and catalog) to --to (<sub-cluster> or "auto").

  queenctl cluster move-home --to 2 --tenant acme
  queenctl cluster move-home --to auto --skip-consumed --wait`,
	Args: cobra.NoArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		if !cmd.Flags().Changed("to") || strings.TrimSpace(clusterMoveHomeTo) == "" {
			return clierr.Userf("--to is required (sub-cluster number or \"auto\")")
		}
		target, err := parseSubClusterOrAuto(clusterMoveHomeTo)
		if err != nil {
			return err
		}
		c, cleanup, err := newClient()
		if err != nil {
			return err
		}
		defer cleanup()

		tenant := c.Tenant
		if cmd.Flags().Changed("tenant") {
			tenant = clusterMoveHomeTenant
		}
		body := map[string]any{
			"tenant": tenant,
			"to":     target,
		}
		if clusterMoveHomeSkipConsumed {
			body["skipConsumed"] = true
		}

		var resp map[string]any
		if err := c.PostJSON(cmd.Context(), "/api/v1/cluster/homes/move", body, &resp); err != nil {
			return apiErr(err, "POST /api/v1/cluster/homes/move", clusterBlockedAlt)
		}
		id := extractMoveID(resp)
		if clusterMoveHomeWait && id != "" {
			return waitAndRenderMove(cmd.Context(), c, id)
		}
		return renderAction(resp, func(w io.Writer) {
			label := tenant
			if label == "" {
				label = "(default)"
			}
			if id != "" {
				fmt.Fprintf(w, "started home move %s (tenant=%s to=%v)\n", id, label, target)
			} else {
				fmt.Fprintf(w, "tenant %s home is at sub-cluster %v\n", label, target)
			}
		})
	},
}

var clusterDefaultHomeCmd = &cobra.Command{
	Use:   "default-home <sub-cluster>",
	Short: "Set the home of tenants without one of their own back to sub-cluster 0 (no other number is taken: use move-home)",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		sc, err := parseSubClusterArg(args[0])
		if err != nil {
			return err
		}
		c, cleanup, err := newClient()
		if err != nil {
			return err
		}
		defer cleanup()

		body := map[string]any{"subCluster": sc}
		var resp map[string]any
		if err := c.PutJSON(cmd.Context(), "/api/v1/cluster/homes/default", body, &resp); err != nil {
			return apiErr(err, "PUT /api/v1/cluster/homes/default", clusterBlockedAlt)
		}
		return renderAction(resp, func(w io.Writer) {
			fmt.Fprintf(w, "default home set to sub-cluster %d\n", sc)
		})
	},
}

// ---------------------------------------------------------------------------
// advice / advice-start / advice-dismiss
// ---------------------------------------------------------------------------

var clusterAdviceCmd = &cobra.Command{
	Use:   "advice",
	Short: "List cluster placement and resize advice",
	Args:  cobra.NoArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		c, cleanup, err := newClient()
		if err != nil {
			return err
		}
		defer cleanup()

		var data map[string]any
		if err := c.GetJSON(cmd.Context(), "/api/v1/cluster/advice", &data); err != nil {
			return apiErr(err, "GET /api/v1/cluster/advice", clusterBlockedAlt)
		}
		view := output.View{
			Columns: []output.Column{
				{Header: "ID", Path: "id"},
				{Header: "KIND", Path: "kind"},
				{Header: "STATE", Path: "state"},
				{Header: "WHAT", Path: "what"},
				{Header: "WHY", Path: "why"},
				{Header: "AFTER", Path: "after"},
				{Header: "STARTED MOVE", Path: "startedMove", Wide: true},
				{Header: "CREATED", Path: "createdAt", Wide: true},
				{Header: "ENDED", Path: "endedAt", Wide: true},
			},
			RowsFrom: func(d any) []any {
				return output.AsArray(d, "advice")
			},
		}
		return renderCluster(data, view, nil)
	},
}

var clusterAdviceStartCmd = &cobra.Command{
	Use:   "advice-start <id>",
	Short: "Start the move recommended by a waiting piece of advice",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		c, cleanup, err := newClient()
		if err != nil {
			return err
		}
		defer cleanup()

		path := "/api/v1/cluster/advice/" + url.PathEscape(args[0]) + "/start"
		var resp map[string]any
		if err := c.PostJSON(cmd.Context(), path, nil, &resp); err != nil {
			return apiErr(err, "POST "+path, clusterBlockedAlt)
		}
		return renderAction(resp, func(w io.Writer) {
			if id := extractMoveID(resp); id != "" {
				fmt.Fprintf(w, "started move %s from advice %s\n", id, args[0])
			} else {
				fmt.Fprintf(w, "started advice %s\n", args[0])
			}
		})
	},
}

var clusterAdviceDismissCmd = &cobra.Command{
	Use:   "advice-dismiss <id>",
	Short: "Dismiss a waiting piece of advice",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		c, cleanup, err := newClient()
		if err != nil {
			return err
		}
		defer cleanup()

		path := "/api/v1/cluster/advice/" + url.PathEscape(args[0]) + "/dismiss"
		var resp map[string]any
		if err := c.PostJSON(cmd.Context(), path, nil, &resp); err != nil {
			return apiErr(err, "POST "+path, clusterBlockedAlt)
		}
		return renderAction(resp, func(w io.Writer) {
			fmt.Fprintf(w, "dismissed advice %s\n", args[0])
		})
	},
}

// ---------------------------------------------------------------------------
// link / link-promote
// ---------------------------------------------------------------------------

var clusterLinkCmd = &cobra.Command{
	Use:   "link",
	Short: "Show standby replication link status across the cluster",
	Args:  cobra.NoArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		c, cleanup, err := newClient()
		if err != nil {
			return err
		}
		defer cleanup()

		var data map[string]any
		if err := c.GetJSON(cmd.Context(), "/api/v1/system/link", &data); err != nil {
			return apiErr(err, "GET /api/v1/system/link", clusterBlockedAlt)
		}
		view := output.View{
			Columns: []output.Column{
				{Header: "GROUP", Path: "group"},
				{Header: "ROLE", Path: "role"},
				{Header: "LEADER", Path: "leader", Format: output.Flag},
				{Header: "STATE", Path: "state"},
				{Header: "SOURCE", Path: "source"},
				{Header: "APPLIED", Path: "applied", Format: output.HumanInt},
				{Header: "LAG", Path: "lag"},
				{Header: "STANDBYS", Path: "standbys"},
				{Header: "ID", Path: "id", Wide: true},
				{Header: "NAME", Path: "name", Wide: true},
				{Header: "HOLDING", Path: "holding", Format: output.Flag, Wide: true},
				{Header: "ERROR", Path: "error", Wide: true},
				{Header: "STATUS", Path: "status", Wide: true},
			},
			RowsFrom: linkRows,
		}
		return renderCluster(data, view, func(w io.Writer) {
			role, _ := data["role"].(string)
			if role == "" {
				role = "-"
			}
			fmt.Fprintf(w, "Cluster role: %s\n\n", role)
		})
	},
}

var clusterLinkPromoteCmd = &cobra.Command{
	Use:   "link-promote",
	Short: "Promote a standby cluster (and all its sub-clusters) to primary",
	Long: `Promote this standby cluster to an active primary cluster (POST /api/v1/system/link/promote).

Promoting while the source cluster is still accepting writes creates two active
clusters (split-brain). Stop writes on the source first.

Requires --yes in non-interactive mode, or interactive confirmation on a TTY.`,
	Args: cobra.NoArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		if !clusterLinkPromoteYes {
			if !stdinIsTTY() {
				return clierr.Userf("refusing to promote standby without --yes: promoting while the source still accepts writes creates two active clusters (stop the source first)")
			}
			fmt.Fprint(os.Stderr, "Promote this standby cluster to primary? Stop the source first to avoid split-brain. Type 'promote' or 'yes' to confirm: ")
			line, err := bufio.NewReader(os.Stdin).ReadString('\n')
			if err != nil && len(line) == 0 {
				return clierr.Userf("promotion aborted: %v", err)
			}
			ans := strings.ToLower(strings.TrimSpace(line))
			if ans != "yes" && ans != "y" && ans != "promote" {
				return clierr.Userf("promotion aborted")
			}
		}

		c, cleanup, err := newClient()
		if err != nil {
			return err
		}
		defer cleanup()

		var resp map[string]any
		if err := c.PostJSON(cmd.Context(), "/api/v1/system/link/promote", nil, &resp); err != nil {
			return apiErr(err, "POST /api/v1/system/link/promote", clusterBlockedAlt)
		}
		return renderAction(resp, func(w io.Writer) {
			role, _ := resp["role"].(string)
			if role == "" {
				role = "promoted"
			}
			fmt.Fprintf(w, "promoted cluster link (role=%s)\n", role)
		})
	},
}

// ---------------------------------------------------------------------------
// Views, formatting, and shared helpers
// ---------------------------------------------------------------------------

func subClustersView() output.View {
	return output.View{
		Columns: []output.Column{
			{Header: "ID", Path: "id"},
			{Header: "STATE", Path: "state"},
			{Header: "LEADER", Path: "leader"},
			{Header: "NODES", Path: "nodes", Format: formatNodeCount},
			{Header: "NAMESPACES", Path: "namespaces", Format: output.HumanInt},
			{Header: "QUEUES", Path: "queues", Format: output.HumanInt},
			{Header: "PUSH/S", Path: "pushPerSecond", Format: formatRate},
			{Header: "POP/S", Path: "popPerSecond", Format: formatRate},
			{Header: "BUSIEST CPU", Path: "busiestNode", Format: formatBusiestCPU},
			{Header: "HOT", Path: "hot", Format: output.Flag},
			{Header: "TERM", Path: "term", Wide: true},
			{Header: "LAG", Path: "lagEntriesMax", Format: output.HumanInt, Wide: true},
			{Header: "VERSION", Path: "clusterVersion", Wide: true},
			{Header: "HOMES", Path: "tenantsAtHome", Format: output.HumanInt, Wide: true},
			{Header: "STORED", Path: "storedBytes", Format: formatBytesNullable, Wide: true},
			{Header: "ACK/S", Path: "ackPerSecond", Format: formatRate, Wide: true},
			{Header: "DLQ", Path: "deadLetters", Format: output.HumanInt, Wide: true},
			{Header: "CROSS", Path: "crossSteps", Format: output.Flag, Wide: true},
			{Header: "MOVES", Path: "movesRunning", Format: output.HumanInt, Wide: true},
			{Header: "NODE LIST", Path: "nodes", Format: formatStringList, Wide: true},
		},
		RowsFrom: func(d any) []any {
			return output.AsArray(d, "subClusters")
		},
	}
}

func movesView(single bool) output.View {
	v := output.View{
		Columns: []output.Column{
			{Header: "ID", Path: "id"},
			{Header: "TENANT", Path: "tenant"},
			{Header: "NAMESPACES", Path: "namespaces", Format: formatNamespaceList},
			{Header: "FROM", Path: "from"},
			{Header: "TO", Path: "to"},
			{Header: "STEP", Path: "step"},
			{Header: "BYTES", Path: "messages", Format: formatMoveBytes},
			{Header: "PAUSED", Path: "pausedMs", Format: formatMillis},
			{Header: "ERROR", Path: "error", Format: formatMoveError},
			{Header: "STARTED BY", Path: "startedBy", Wide: true},
			{Header: "STARTED", Path: "startedAt", Wide: true},
			{Header: "EST PAUSE", Path: "estimatedPauseMs", Format: formatMillis, Wide: true},
			{Header: "KEEP UNTIL", Path: "keepUntil", Wide: true},
			{Header: "CAN CANCEL", Path: "canCancel", Format: output.Flag, Wide: true},
			{Header: "CAN UNDO", Path: "canUndo", Format: output.Flag, Wide: true},
			{Header: "CAN TAKE BACK", Path: "canTakeBack", Format: output.Flag, Wide: true},
			{Header: "TARGET SILENT SINCE", Path: "waitsForTargetSince", Wide: true},
			{Header: "TAKEN BACK", Path: "takeBack.doneAt", Wide: true},
			{Header: "SKIP CONSUMED", Path: "skipConsumed", Format: output.Flag, Wide: true},
		},
	}
	if !single {
		v.RowsFrom = func(d any) []any {
			return output.AsArray(d, "moves")
		}
	}
	return v
}

func writeClusterOverviewHeader(w io.Writer, data map[string]any) {
	cat := output.AsMap(data["catalog"])
	totals := output.AsMap(data["totals"])

	catVer := formatAnyInt(data["catalogVersion"])
	leader := "-"
	if s, _ := cat["leader"].(string); s != "" {
		leader = s
	}
	maj := "-"
	if b, ok := cat["hasMajority"].(bool); ok {
		maj = strconv.FormatBool(b)
	}
	fmt.Fprintf(w, "Catalog: version=%s  leader=%s  majority=%s\n", catVer, leader, maj)
	if totals != nil {
		fmt.Fprintf(w, "Totals:  nodes=%s/%s up  sub-clusters=%s  namespaces=%s  moves-running=%s  advice-waiting=%s\n",
			formatAnyInt(totals["nodesUp"]),
			formatAnyInt(totals["nodes"]),
			formatAnyInt(totals["subClusters"]),
			formatAnyInt(totals["namespaces"]),
			formatAnyInt(totals["movesRunning"]),
			formatAnyInt(totals["adviceWaiting"]),
		)
	}
	fmt.Fprintln(w)
}

func homesRows(d any) []any {
	m := output.AsMap(d)
	if m == nil {
		return nil
	}
	raw := m["homes"]
	if raw == nil {
		raw = m["tenants"]
	}
	var rows []any
	switch x := raw.(type) {
	case []any:
		for _, item := range x {
			im := output.AsMap(item)
			if im == nil {
				continue
			}
			tenant, _ := im["tenant"].(string)
			if tenant == "" {
				tenant = "(default)"
			}
			rows = append(rows, map[string]any{
				"tenant":     tenant,
				"subCluster": output.FirstNonNil(im, "subCluster", "home", "group"),
				"version":    output.FirstNonNil(im, "version", "placementVersion"),
				"move":       im["move"],
			})
		}
	case map[string]any:
		for tenant, val := range x {
			label := tenant
			if label == "" {
				label = "(default)"
			}
			row := map[string]any{"tenant": label}
			if vm := output.AsMap(val); vm != nil {
				row["subCluster"] = output.FirstNonNil(vm, "subCluster", "home", "group")
				row["version"] = output.FirstNonNil(vm, "version", "placementVersion")
				row["move"] = vm["move"]
			} else {
				row["subCluster"] = val
			}
			rows = append(rows, row)
		}
	}
	sort.Slice(rows, func(i, j int) bool {
		a, _ := rows[i].(map[string]any)["tenant"].(string)
		b, _ := rows[j].(map[string]any)["tenant"].(string)
		return a < b
	})
	return rows
}

func linkRows(d any) []any {
	m := output.AsMap(d)
	if m == nil {
		return nil
	}
	parts := output.AsArray(m, "groups")
	if parts == nil {
		parts = output.AsArray(m, "subClusters")
	}
	if parts == nil {
		return []any{linkPartRow(m, true)}
	}
	rows := make([]any, 0, len(parts))
	for _, p := range parts {
		if pm := output.AsMap(p); pm != nil {
			rows = append(rows, linkPartRow(pm, false))
		}
	}
	return rows
}

func linkPartRow(m map[string]any, single bool) map[string]any {
	group := output.FirstNonNil(m, "subCluster", "group")
	if group == nil && single {
		group = "-"
	}
	follower := output.AsMap(m["follower"])
	pos := output.AsMap(m["position"])

	source := ""
	if follower != nil {
		source, _ = follower["source"].(string)
	}
	if source == "" {
		source, _ = m["source"].(string)
	}
	if source == "" {
		if cfg := output.AsArray(m, "configuredSource"); len(cfg) > 0 {
			source = formatStringList(cfg)
		}
	}

	state := "-"
	if follower != nil {
		if s, _ := follower["state"].(string); s != "" {
			state = s
		}
	}

	lag := "-"
	if follower != nil {
		lagEntries, hasEntries := asFloat(follower["lagEntries"])
		lagMs, hasMs := asFloat(follower["lagMs"])
		switch {
		case hasEntries && hasMs:
			lag = fmt.Sprintf("%s entries / %s", humanize.Comma(int64(lagEntries)), formatMillis(lagMs))
		case hasEntries:
			lag = fmt.Sprintf("%s entries", humanize.Comma(int64(lagEntries)))
		case hasMs:
			lag = formatMillis(lagMs)
		}
	}

	standbys := "-"
	if readers := output.AsArray(m, "readers"); len(readers) > 0 {
		parts := make([]string, 0, len(readers))
		for _, r := range readers {
			rm := output.AsMap(r)
			if rm == nil {
				continue
			}
			name, _ := rm["name"].(string)
			if name == "" {
				name = "standby"
			}
			if after, ok := asFloat(rm["after"]); ok {
				parts = append(parts, fmt.Sprintf("%s@%d", name, int64(after)))
			} else {
				parts = append(parts, name)
			}
		}
		if len(parts) > 0 {
			standbys = strings.Join(parts, ",")
		}
	}

	errText := ""
	if follower != nil {
		errText, _ = follower["error"].(string)
	}
	if errText == "" {
		errText, _ = m["error"].(string)
	}

	var applied any
	if pos != nil {
		applied = pos["index"]
	}

	return map[string]any{
		"group":    group,
		"role":     m["role"],
		"leader":   m["leader"],
		"state":    state,
		"source":   source,
		"applied":  applied,
		"lag":      lag,
		"standbys": standbys,
		"id":       m["id"],
		"name":     m["name"],
		"holding":  m["holding"],
		"error":    errText,
		"status":   m["status"],
	}
}

// renderCluster renders table/wide using view (plus optional headerFn), NDJSON
// using view.RowsFrom, and preserves the full unmodified broker payload for
// json, yaml, jsonpath, and raw outputs.
func renderCluster(data any, view output.View, headerFn func(io.Writer)) error {
	r, err := rendererFor(view, stdout())
	if err != nil {
		return err
	}
	switch r.Format {
	case "", output.FormatTable, output.FormatWide:
		if headerFn != nil && !r.NoHeaders {
			headerFn(r.Out)
		}
		return r.Render(data)
	case output.FormatNDJSON:
		return r.Render(data)
	default:
		r.View = output.View{}
		return r.Render(data)
	}
}

// renderAction renders the result of a mutating command: a human summary line
// in table mode (TTY default or explicit -o table), YAML in wide mode, and the
// full broker JSON/YAML/jsonpath document in structured modes (including pipes).
func renderAction(data any, summaryFn func(io.Writer)) error {
	if quiet() {
		return nil
	}
	r, err := rendererFor(output.View{}, stdout())
	if err != nil {
		return err
	}
	switch r.Format {
	case "", output.FormatTable:
		if summaryFn != nil {
			summaryFn(r.Out)
			return nil
		}
		r.Format = output.FormatYAML
		return r.Render(data)
	case output.FormatWide:
		r.Format = output.FormatYAML
		return r.Render(data)
	default:
		return r.Render(data)
	}
}

func waitAndRenderMove(ctx context.Context, c *sdk.Client, moveID string) error {
	move, err := waitForMove(ctx, c, moveID)
	if err != nil {
		return err
	}
	step, _ := move["step"].(string)
	if renderErr := renderAction(move, func(w io.Writer) {
		paused := formatMillis(move["pausedMs"])
		errStr := formatMoveError(move["error"])
		if errStr != "-" {
			fmt.Fprintf(w, "move %s: %s (%s)\n", moveID, step, errStr)
		} else if paused != "-" {
			fmt.Fprintf(w, "move %s: %s (paused %s)\n", moveID, step, paused)
		} else {
			fmt.Fprintf(w, "move %s: %s\n", moveID, step)
		}
	}); renderErr != nil {
		return renderErr
	}
	if step == "failed" || step == "calledOff" {
		errStr := formatMoveError(move["error"])
		if errStr != "-" {
			return clierr.Server(fmt.Errorf("move %s ended in %s: %s", moveID, step, errStr))
		}
		return clierr.Server(fmt.Errorf("move %s ended in %s", moveID, step))
	}
	return nil
}

func waitForMove(ctx context.Context, c *sdk.Client, moveID string) (map[string]any, error) {
	path := "/api/v1/cluster/moves/" + url.PathEscape(moveID)
	surface := "GET " + path
	var lastStep string
	for {
		var move map[string]any
		if err := c.GetJSON(ctx, path, &move); err != nil {
			return nil, apiErr(err, surface, clusterBlockedAlt)
		}
		step, _ := move["step"].(string)
		if step != "" && step != lastStep && !quiet() {
			fmt.Fprintf(os.Stderr, "move %s: %s\n", moveID, step)
			lastStep = step
		}
		if isTerminalMoveStep(step) {
			return move, nil
		}
		timer := time.NewTimer(movePollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, clierr.Userf("wait interrupted while move %s was in step %q: %v", moveID, step, ctx.Err())
		case <-timer.C:
		}
	}
}

// waitForTakeBack polls the move until the sub-cluster it came from serves the
// namespace again. The cluster goes on by itself when the wait ends early.
func waitForTakeBack(ctx context.Context, c *sdk.Client, moveID string) (map[string]any, error) {
	path := "/api/v1/cluster/moves/" + url.PathEscape(moveID)
	for {
		var move map[string]any
		if err := c.GetJSON(ctx, path, &move); err != nil {
			return nil, apiErr(err, "GET "+path, clusterBlockedAlt)
		}
		if done, _ := output.AsMap(move["takeBack"])["doneAt"].(string); done != "" {
			return move, nil
		}
		timer := time.NewTimer(movePollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, clierr.Userf("wait interrupted, move %s is still being taken back: %v", moveID, ctx.Err())
		case <-timer.C:
		}
	}
}

func isTerminalMoveStep(step string) bool {
	switch step {
	case "keeping", "cleaning", "done", "calledOff", "failed":
		return true
	default:
		return false
	}
}

func extractMoveID(resp map[string]any) string {
	if resp == nil {
		return ""
	}
	if s, _ := resp["id"].(string); s != "" {
		return s
	}
	if s, _ := resp["move"].(string); s != "" {
		return s
	}
	return ""
}

func parseSubClusterArg(raw string) (int, error) {
	n, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || n < 0 {
		return 0, clierr.Userf("invalid sub-cluster %q: expected a non-negative integer", raw)
	}
	return n, nil
}

func parseSubClusterOrAuto(raw string) (any, error) {
	s := strings.TrimSpace(raw)
	if s == "auto" {
		return "auto", nil
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < 0 {
		return nil, clierr.Userf("invalid sub-cluster %q: expected a non-negative integer or \"auto\"", raw)
	}
	return n, nil
}

func asFloat(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case int:
		return float64(x), true
	case int64:
		return float64(x), true
	default:
		return 0, false
	}
}

func formatAnyInt(v any) string {
	if f, ok := asFloat(v); ok {
		return strconv.FormatInt(int64(f), 10)
	}
	return "-"
}

func formatRate(v any) string {
	f, ok := asFloat(v)
	if !ok {
		return "-"
	}
	rounded := math.Round(f*10) / 10
	return strconv.FormatFloat(rounded, 'f', -1, 64) + "/s"
}

func formatNodeCount(v any) string {
	if arr, ok := v.([]any); ok {
		return strconv.Itoa(len(arr))
	}
	if f, ok := asFloat(v); ok {
		return strconv.FormatInt(int64(f), 10)
	}
	return "-"
}

func formatStringList(v any) string {
	arr, ok := v.([]any)
	if !ok || len(arr) == 0 {
		return "-"
	}
	out := make([]string, 0, len(arr))
	for _, x := range arr {
		if s, ok := x.(string); ok {
			out = append(out, s)
		} else if x != nil {
			out = append(out, fmt.Sprintf("%v", x))
		}
	}
	if len(out) == 0 {
		return "-"
	}
	return strings.Join(out, ",")
}

func formatNamespaceList(v any) string {
	arr, ok := v.([]any)
	if !ok || len(arr) == 0 {
		return "-"
	}
	out := make([]string, 0, len(arr))
	for _, x := range arr {
		s, ok := x.(string)
		if !ok {
			continue
		}
		if s == "" {
			out = append(out, "(default)")
		} else {
			out = append(out, s)
		}
	}
	if len(out) == 0 {
		return "-"
	}
	return strings.Join(out, ",")
}

func formatBusiestCPU(v any) string {
	m := output.AsMap(v)
	if m == nil {
		return "-"
	}
	used, hasUsed := asFloat(m["usedCores"])
	if !hasUsed {
		return "-"
	}
	usedStr := strconv.FormatFloat(math.Round(used*10)/10, 'f', -1, 64)
	base := usedStr
	if cores, hasCores := asFloat(m["cores"]); hasCores {
		coresStr := strconv.FormatFloat(math.Round(cores*10)/10, 'f', -1, 64)
		base = usedStr + "/" + coresStr
	}
	if name, _ := m["name"].(string); name != "" {
		return fmt.Sprintf("%s (%s)", base, name)
	}
	return base
}

func formatBytesNullable(v any) string {
	f, ok := asFloat(v)
	if !ok || f < 0 {
		return "-"
	}
	return humanize.Bytes(uint64(f))
}

func formatMoveBytes(v any) string {
	m := output.AsMap(v)
	if m == nil {
		return "-"
	}
	copied, hasCopied := asFloat(m["bytesCopied"])
	total, hasTotal := asFloat(m["bytesTotal"])
	switch {
	case hasCopied && hasTotal && total > 0:
		return fmt.Sprintf("%s/%s", humanize.Bytes(uint64(copied)), humanize.Bytes(uint64(total)))
	case hasCopied:
		return humanize.Bytes(uint64(copied))
	default:
		return "-"
	}
}

func formatMillis(v any) string {
	f, ok := asFloat(v)
	if !ok {
		return "-"
	}
	return fmt.Sprintf("%dms", int64(math.Round(f)))
}

func formatMoveError(v any) string {
	if v == nil {
		return "-"
	}
	if s, ok := v.(string); ok {
		if s == "" {
			return "-"
		}
		return s
	}
	if m := output.AsMap(v); m != nil {
		code, _ := m["code"].(string)
		msg, _ := m["message"].(string)
		if msg == "" {
			msg, _ = m["error"].(string)
		}
		switch {
		case code != "" && msg != "":
			return code + ": " + msg
		case code != "":
			return code
		case msg != "":
			return msg
		}
	}
	return "-"
}

func init() {
	clusterMovesCmd.Flags().BoolVar(&clusterMovesRunning, "running", false, "show only running moves")

	clusterMoveCmd.Flags().IntVar(&clusterMoveTo, "to", -1, "target sub-cluster number (required)")
	clusterMoveCmd.Flags().StringVar(&clusterMoveTenant, "tenant", "", "tenant id (defaults to --tenant / $QUEEN_TENANT or default tenant)")
	clusterMoveCmd.Flags().BoolVar(&clusterMoveSkipConsumed, "skip-consumed", false, "skip copying already-consumed messages")
	clusterMoveCmd.Flags().BoolVar(&clusterMoveWait, "wait", false, "wait until the move reaches a terminal step")

	clusterMoveTakeBackCmd.Flags().BoolVar(&clusterTakeBackAcceptLoss, "accept-loss", false, "accept that what was written since the move is lost")
	clusterMoveTakeBackCmd.Flags().BoolVar(&clusterTakeBackWait, "wait", false, "wait until the old sub-cluster serves the namespace again")

	clusterMoveHomeCmd.Flags().StringVar(&clusterMoveHomeTo, "to", "", "target sub-cluster number or \"auto\" (required)")
	clusterMoveHomeCmd.Flags().StringVar(&clusterMoveHomeTenant, "tenant", "", "tenant id (defaults to --tenant / $QUEEN_TENANT or default tenant)")
	clusterMoveHomeCmd.Flags().BoolVar(&clusterMoveHomeSkipConsumed, "skip-consumed", false, "skip copying already-consumed messages")
	clusterMoveHomeCmd.Flags().BoolVar(&clusterMoveHomeWait, "wait", false, "wait until the move reaches a terminal step")

	clusterLinkPromoteCmd.Flags().BoolVar(&clusterLinkPromoteYes, "yes", false, "confirm standby promotion (stop the source cluster first)")

	clusterCmd.AddCommand(
		clusterStatusCmd,
		clusterSubClustersCmd,
		clusterRetireCmd,
		clusterMovesCmd,
		clusterMoveCmd,
		clusterMoveStatusCmd,
		clusterMoveCancelCmd,
		clusterMoveUndoCmd,
		clusterMoveTakeBackCmd,
		clusterHomesCmd,
		clusterMoveHomeCmd,
		clusterDefaultHomeCmd,
		clusterAdviceCmd,
		clusterAdviceStartCmd,
		clusterAdviceDismissCmd,
		clusterLinkCmd,
		clusterLinkPromoteCmd,
	)
	rootCmd.AddCommand(clusterCmd)
}
