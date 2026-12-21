package cmd

import (
	"context"
	"fmt"
	"io"
	"net/url"
	"sort"
	"strings"

	clierr "github.com/smartpricing/queen/clients/client-cli/v2/internal/errors"
	"github.com/smartpricing/queen/clients/client-cli/v2/internal/output"
	"github.com/spf13/cobra"
)

var (
	nsPlaceSkipConsumed bool
	nsPlaceWait         bool

	nsAliasesKV    []string
	nsAliasesLocks []string
)

var namespaceCmd = &cobra.Command{
	Use:     "namespace",
	Aliases: []string{"namespaces", "ns"},
	Short:   "Inspect and place queue namespaces, aliases, and routing maps",
}

var namespaceListCmd = &cobra.Command{
	Use:     "list",
	Aliases: []string{"ls"},
	Short:   "List all namespaces with their queues",
	RunE: func(cmd *cobra.Command, args []string) error {
		c, cleanup, err := newClient()
		if err != nil {
			return err
		}
		defer cleanup()
		data, err := c.A.GetNamespaces(context.Background())
		if err != nil {
			return clierr.Server(err)
		}
		view := output.View{
			Columns: []output.Column{
				{Header: "NAMESPACE", Path: "name"},
				{Header: "QUEUES", Path: "queueCount", Format: output.HumanInt},
				{Header: "TASKS", Path: "taskCount", Wide: true},
			},
			RowsFrom: func(d any) []any {
				if rows := output.AsArray(d, "namespaces"); rows != nil {
					return rows
				}
				if rows := output.AsArray(d, "data"); rows != nil {
					return rows
				}
				return nil
			},
		}
		r, err := rendererFor(view, stdout())
		if err != nil {
			return err
		}
		return r.Render(data)
	},
}

var namespaceGetCmd = &cobra.Command{
	Use:     "get <namespace>",
	Aliases: []string{"describe", "show"},
	Short:   "Show placement, version, declaration status, and aliases for one namespace",
	Args:    cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		c, cleanup, err := newClient()
		if err != nil {
			return err
		}
		defer cleanup()

		path := "/api/v1/namespaces/" + url.PathEscape(args[0])
		var data map[string]any
		if err := c.GetJSON(cmd.Context(), path, &data); err != nil {
			return apiErr(err, "GET "+path, "")
		}
		view := output.View{
			Columns: []output.Column{
				{Header: "NAMESPACE", Path: "namespace"},
				{Header: "SUB-CLUSTER", Path: "subCluster"},
				{Header: "VERSION", Path: "placementVersion"},
				{Header: "DECLARED", Path: "declared", Format: output.Flag},
				{Header: "KV ALIASES", Path: "kvAliases"},
				{Header: "LOCK ALIASES", Path: "lockAliases"},
			},
			RowsFrom: func(d any) []any {
				m := output.AsMap(d)
				if m == nil {
					return nil
				}
				aliases := output.AsMap(m["aliases"])
				return []any{map[string]any{
					"namespace":        m["namespace"],
					"subCluster":       output.FirstNonNil(m, "subCluster", "group"),
					"placementVersion": m["placementVersion"],
					"declared":         m["declared"],
					"kvAliases":        formatStringList(aliases["kv"]),
					"lockAliases":      formatStringList(aliases["locks"]),
				}}
			},
		}
		return renderCluster(data, view, nil)
	},
}

var namespacePlaceCmd = &cobra.Command{
	Use:   "place <namespace> <sub-cluster|auto>",
	Short: "Place or move a namespace onto a target sub-cluster (or \"auto\")",
	Long: `Place a namespace on a target sub-cluster (PUT /api/v1/namespaces/<ns>).

Pass a non-negative sub-cluster number or "auto" (picks the active sub-cluster
with the most room). Returns 200 if the namespace already lives there, or 202
with the started move id. Use --wait to wait for a started move to finish.`,
	Args: cobra.ExactArgs(2),
	RunE: func(cmd *cobra.Command, args []string) error {
		ns := args[0]
		target, err := parseSubClusterOrAuto(args[1])
		if err != nil {
			return err
		}
		c, cleanup, err := newClient()
		if err != nil {
			return err
		}
		defer cleanup()

		body := map[string]any{"subCluster": target}
		if nsPlaceSkipConsumed {
			body["skipConsumed"] = true
		}
		path := "/api/v1/namespaces/" + url.PathEscape(ns)
		var resp map[string]any
		if err := c.PutJSON(cmd.Context(), path, body, &resp); err != nil {
			return apiErr(err, "PUT "+path, "")
		}
		if moveID := extractMoveID(resp); moveID != "" && nsPlaceWait {
			return waitAndRenderMove(cmd.Context(), c, moveID)
		}
		return renderAction(resp, func(w io.Writer) {
			sc := output.FirstNonNil(resp, "subCluster", "group")
			if sc == nil {
				sc = target
			}
			if moveID := extractMoveID(resp); moveID != "" {
				fmt.Fprintf(w, "started move %s: namespace %q -> sub-cluster %v\n", moveID, ns, sc)
			} else {
				fmt.Fprintf(w, "namespace %q placed in sub-cluster %v\n", ns, sc)
			}
		})
	},
}

var namespaceAliasesCmd = &cobra.Command{
	Use:   "aliases <namespace>",
	Short: "Bind KV namespaces and lock names as aliases of a namespace",
	Long: `Declare KV namespaces (--kv) and/or lock names (--locks) that belong to
<namespace> so they route with it and move alongside it (PUT /api/v1/namespaces/<ns>/aliases).

  queenctl namespace aliases billing --kv billing-state,billing-cache --locks invoice-run`,
	Args: cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		kv := cleanStringSlice(nsAliasesKV)
		locks := cleanStringSlice(nsAliasesLocks)
		if len(kv) == 0 && len(locks) == 0 {
			return clierr.Userf("specify at least one alias with --kv or --locks")
		}
		c, cleanup, err := newClient()
		if err != nil {
			return err
		}
		defer cleanup()

		body := map[string]any{
			"kv":    kv,
			"locks": locks,
		}
		path := "/api/v1/namespaces/" + url.PathEscape(args[0]) + "/aliases"
		var resp map[string]any
		if err := c.PutJSON(cmd.Context(), path, body, &resp); err != nil {
			return apiErr(err, "PUT "+path, "")
		}
		return renderAction(resp, func(w io.Writer) {
			fmt.Fprintf(w, "updated aliases for namespace %q (kv=%d locks=%d)\n", args[0], len(kv), len(locks))
		})
	},
}

var namespaceRoutesCmd = &cobra.Command{
	Use:   "routes",
	Short: "Show the tenant namespace routing map (GET /api/v1/namespaces)",
	Args:  cobra.NoArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		c, cleanup, err := newClient()
		if err != nil {
			return err
		}
		defer cleanup()

		var data map[string]any
		if err := c.GetJSON(cmd.Context(), "/api/v1/namespaces", &data); err != nil {
			return apiErr(err, "GET /api/v1/namespaces", "")
		}
		view := output.View{
			Columns: []output.Column{
				{Header: "GROUP", Path: "group"},
				{Header: "LEADER", Path: "leader"},
				{Header: "NODES", Path: "nodes"},
				{Header: "NAMESPACES", Path: "namespaces"},
				{Header: "QUEUES", Path: "queues"},
			},
			RowsFrom: namespaceRoutesRows,
		}
		return renderCluster(data, view, func(w io.Writer) {
			ver, _ := data["version"].(string)
			if ver == "" {
				ver = "-"
			}
			groups := output.AsMap(data["groups"])
			def := formatAnyInt(groups["default"])
			nsCount := len(output.AsArray(data, "namespaces"))
			qCount := len(output.AsArray(data, "queues"))
			fmt.Fprintf(w, "Version: %s  Default group: %s  Placed namespaces: %d  Mapped queues: %d\n\n",
				ver, def, nsCount, qCount)
		})
	},
}

func namespaceRoutesRows(d any) []any {
	m := output.AsMap(d)
	if m == nil {
		return nil
	}
	nsByGroup := map[int][]string{}
	groupOfNS := map[string]int{}
	for _, item := range output.AsArray(m, "namespaces") {
		im := output.AsMap(item)
		if im == nil {
			continue
		}
		name, _ := im["namespace"].(string)
		if g, ok := asFloat(output.FirstNonNil(im, "subCluster", "group")); ok && name != "" {
			gi := int(g)
			nsByGroup[gi] = append(nsByGroup[gi], name)
			groupOfNS[name] = gi
		}
	}
	queuesByGroup := map[int][]string{}
	for _, item := range output.AsArray(m, "queues") {
		im := output.AsMap(item)
		if im == nil {
			continue
		}
		q, _ := im["queue"].(string)
		ns, _ := im["namespace"].(string)
		if q == "" {
			continue
		}
		if g, ok := groupOfNS[ns]; ok {
			queuesByGroup[g] = append(queuesByGroup[g], q)
		}
	}
	for g := range nsByGroup {
		sort.Strings(nsByGroup[g])
	}
	for g := range queuesByGroup {
		sort.Strings(queuesByGroup[g])
	}

	routes := output.AsArray(m, "routes")
	rows := make([]any, 0, len(routes))
	for _, item := range routes {
		rm := output.AsMap(item)
		if rm == nil {
			continue
		}
		gVal := output.FirstNonNil(rm, "subCluster", "group")
		var gi int
		hasG := false
		if f, ok := asFloat(gVal); ok {
			gi = int(f)
			hasG = true
		}
		nodeParts := []string{}
		for _, n := range output.AsArray(rm, "nodes") {
			nm := output.AsMap(n)
			if nm == nil {
				continue
			}
			addr, _ := nm["address"].(string)
			id := formatAnyInt(nm["id"])
			if addr != "" && id != "-" {
				nodeParts = append(nodeParts, id+"@"+addr)
			} else if addr != "" {
				nodeParts = append(nodeParts, addr)
			} else if id != "-" {
				nodeParts = append(nodeParts, id)
			}
		}
		nodesStr := "-"
		if len(nodeParts) > 0 {
			nodesStr = strings.Join(nodeParts, ",")
		}
		nsStr := "-"
		qStr := "-"
		if hasG {
			if len(nsByGroup[gi]) > 0 {
				nsStr = strings.Join(nsByGroup[gi], ",")
			}
			if len(queuesByGroup[gi]) > 0 {
				qStr = strings.Join(queuesByGroup[gi], ",")
			}
		}
		rows = append(rows, map[string]any{
			"group":      gVal,
			"leader":     rm["leader"],
			"nodes":      nodesStr,
			"namespaces": nsStr,
			"queues":     qStr,
		})
	}
	return rows
}

func cleanStringSlice(in []string) []string {
	out := make([]string, 0, len(in))
	for _, s := range in {
		s = strings.TrimSpace(s)
		if s != "" {
			out = append(out, s)
		}
	}
	return out
}

var taskCmd = &cobra.Command{
	Use:     "task",
	Aliases: []string{"tasks"},
	Short:   "Inspect queue tasks",
}

var taskListCmd = &cobra.Command{
	Use:     "list",
	Aliases: []string{"ls"},
	Short:   "List all tasks with their queues",
	RunE: func(cmd *cobra.Command, args []string) error {
		c, cleanup, err := newClient()
		if err != nil {
			return err
		}
		defer cleanup()
		data, err := c.A.GetTasks(context.Background())
		if err != nil {
			return clierr.Server(err)
		}
		view := output.View{
			Columns: []output.Column{
				{Header: "TASK", Path: "name"},
				{Header: "QUEUES", Path: "queueCount", Format: output.HumanInt},
				{Header: "NAMESPACES", Path: "namespaceCount", Wide: true},
			},
			RowsFrom: func(d any) []any {
				if rows := output.AsArray(d, "tasks"); rows != nil {
					return rows
				}
				if rows := output.AsArray(d, "data"); rows != nil {
					return rows
				}
				return nil
			},
		}
		r, err := rendererFor(view, stdout())
		if err != nil {
			return err
		}
		return r.Render(data)
	},
}

func init() {
	namespacePlaceCmd.Flags().BoolVar(&nsPlaceSkipConsumed, "skip-consumed", false, "skip copying already-consumed messages if placement starts a move")
	namespacePlaceCmd.Flags().BoolVar(&nsPlaceWait, "wait", false, "wait until any move started by placement reaches a terminal step")

	namespaceAliasesCmd.Flags().StringSliceVar(&nsAliasesKV, "kv", nil, "comma-separated KV namespaces to bind to this namespace")
	namespaceAliasesCmd.Flags().StringSliceVar(&nsAliasesLocks, "locks", nil, "comma-separated lock names to bind to this namespace")

	namespaceCmd.AddCommand(
		namespaceListCmd,
		namespaceGetCmd,
		namespacePlaceCmd,
		namespaceAliasesCmd,
		namespaceRoutesCmd,
	)
	taskCmd.AddCommand(taskListCmd)
	rootCmd.AddCommand(namespaceCmd, taskCmd)
}
