package cmd

import (
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	clierr "github.com/smartpricing/queen/clients/client-cli/v2/internal/errors"
	"github.com/smartpricing/queen/clients/client-cli/v2/internal/output"
	"github.com/spf13/cobra"
)

var (
	lockGetNamespace string

	lockAcqTTL       string
	lockAcqNamespace string
	lockAcqOwner     string
	lockAcqLimit     int

	lockRenewToken     uint64
	lockRenewTTL       string
	lockRenewNamespace string
	lockRenewSlot      uint32
	lockRenewOwner     string

	lockRelToken     uint64
	lockRelNamespace string
	lockRelSlot      uint32
)

var lockCmd = &cobra.Command{
	Use:     "lock",
	Aliases: []string{"locks"},
	Short:   "Acquire, renew, release, and inspect distributed locks and semaphores",
	Long: `Operate on Queen distributed locks and semaphores via POST /api/v1/locks.

Pass --namespace to scope the lock to a namespace (its permits live in KV
namespace queen-locks.<namespace> and move with that namespace). Omit
--namespace for the default namespace (queen-locks).

For acquire, renew, and release, a 200 response with a negative verdict
(acquired=false, renewed=false, released=false) prints the verdict and exits
with code 4 (empty/no-op) so shell scripts can branch cleanly.`,
}

var lockGetCmd = &cobra.Command{
	Use:   "get <name>",
	Short: "Inspect live permit holders of a lock or semaphore",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		op := map[string]any{
			"op":   "get",
			"name": args[0],
		}
		if lockGetNamespace != "" {
			op["namespace"] = lockGetNamespace
		}
		res, err := executeLockOp(cmd, op)
		if err != nil {
			return err
		}
		view := output.View{
			Columns: []output.Column{
				{Header: "SLOT", Path: "slot"},
				{Header: "OWNER", Path: "owner"},
				{Header: "TOKEN", Path: "token"},
				{Header: "SINCE", Path: "since"},
				{Header: "EXPIRES", Path: "expiresAt"},
				{Header: "RENEWED", Path: "renewedAt", Wide: true},
			},
			RowsFrom: func(d any) []any {
				return output.AsArray(d, "holders")
			},
		}
		return renderCluster(res, view, func(w io.Writer) {
			held, _ := res["held"].(bool)
			if lockGetNamespace != "" {
				fmt.Fprintf(w, "Lock: %s  Namespace: %s  Held: %t\n\n", args[0], lockGetNamespace, held)
			} else {
				fmt.Fprintf(w, "Lock: %s  Held: %t\n\n", args[0], held)
			}
		})
	},
}

var lockAcquireCmd = &cobra.Command{
	Use:   "acquire <name>",
	Short: "Acquire a lock (or one semaphore permit with --limit)",
	Long: `Acquire a permit on <name> for --ttl (e.g. 30s, 2m, 1h, or integer seconds).

  queenctl lock acquire invoice-run --ttl 30s --owner worker-1
  queenctl lock acquire invoice-run --ttl 60s --namespace billing --limit 4`,
	Args: cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		ttlSecs, err := parseTTLSeconds(lockAcqTTL)
		if err != nil {
			return err
		}
		op := map[string]any{
			"op":         "acquire",
			"name":       args[0],
			"ttlSeconds": ttlSecs,
		}
		if lockAcqNamespace != "" {
			op["namespace"] = lockAcqNamespace
		}
		if lockAcqOwner != "" {
			op["owner"] = lockAcqOwner
		}
		if cmd.Flags().Changed("limit") {
			if lockAcqLimit < 1 || lockAcqLimit > 1024 {
				return clierr.Userf("--limit must be an integer between 1 and 1024")
			}
			op["limit"] = lockAcqLimit
		}
		res, err := executeLockOp(cmd, op)
		if err != nil {
			return err
		}
		acquired, _ := res["acquired"].(bool)
		if err := renderAction(res, func(w io.Writer) {
			if acquired {
				extra := ""
				if already, _ := res["already"].(bool); already {
					extra = " already=true"
				}
				fmt.Fprintf(w, "acquired lock %q slot=%s token=%s%s\n",
					args[0], formatAnyInt(res["slot"]), formatAnyInt(res["token"]), extra)
			} else {
				reason, _ := res["reason"].(string)
				if reason == "" {
					reason = "held"
				}
				fmt.Fprintf(w, "lock %q not acquired (reason=%s)\n", args[0], reason)
			}
		}); err != nil {
			return err
		}
		if !acquired {
			return clierr.Empty("lock not acquired")
		}
		return nil
	},
}

var lockRenewCmd = &cobra.Command{
	Use:   "renew <name>",
	Short: "Renew an active lock permit",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		if !cmd.Flags().Changed("token") || lockRenewToken == 0 {
			return clierr.Userf("--token is required and must be a positive integer")
		}
		ttlSecs, err := parseTTLSeconds(lockRenewTTL)
		if err != nil {
			return err
		}
		op := map[string]any{
			"op":         "renew",
			"name":       args[0],
			"token":      lockRenewToken,
			"ttlSeconds": ttlSecs,
		}
		if lockRenewNamespace != "" {
			op["namespace"] = lockRenewNamespace
		}
		if cmd.Flags().Changed("slot") || lockRenewSlot > 0 {
			op["slot"] = lockRenewSlot
		}
		if lockRenewOwner != "" {
			op["owner"] = lockRenewOwner
		}
		res, err := executeLockOp(cmd, op)
		if err != nil {
			return err
		}
		renewed, _ := res["renewed"].(bool)
		if err := renderAction(res, func(w io.Writer) {
			if renewed {
				fmt.Fprintf(w, "renewed lock %q slot=%s token=%s\n",
					args[0], formatAnyInt(res["slot"]), formatAnyInt(res["token"]))
			} else {
				reason, _ := res["reason"].(string)
				if reason == "" {
					reason = "lost"
				}
				fmt.Fprintf(w, "lock %q not renewed (reason=%s)\n", args[0], reason)
			}
		}); err != nil {
			return err
		}
		if !renewed {
			return clierr.Empty("lock not renewed")
		}
		return nil
	},
}

var lockReleaseCmd = &cobra.Command{
	Use:   "release <name>",
	Short: "Release a held lock permit",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		if !cmd.Flags().Changed("token") || lockRelToken == 0 {
			return clierr.Userf("--token is required and must be a positive integer")
		}
		op := map[string]any{
			"op":    "release",
			"name":  args[0],
			"token": lockRelToken,
		}
		if lockRelNamespace != "" {
			op["namespace"] = lockRelNamespace
		}
		if cmd.Flags().Changed("slot") || lockRelSlot > 0 {
			op["slot"] = lockRelSlot
		}
		res, err := executeLockOp(cmd, op)
		if err != nil {
			return err
		}
		released, _ := res["released"].(bool)
		if err := renderAction(res, func(w io.Writer) {
			if released {
				fmt.Fprintf(w, "released lock %q slot=%s\n", args[0], formatAnyInt(res["slot"]))
			} else {
				reason, _ := res["reason"].(string)
				if reason == "" {
					reason = "lost"
				}
				fmt.Fprintf(w, "lock %q not released (reason=%s)\n", args[0], reason)
			}
		}); err != nil {
			return err
		}
		if !released {
			return clierr.Empty("lock not released")
		}
		return nil
	},
}

func executeLockOp(cmd *cobra.Command, op map[string]any) (map[string]any, error) {
	c, cleanup, err := newClient()
	if err != nil {
		return nil, err
	}
	defer cleanup()

	body := map[string]any{"operations": []any{op}}
	var resp map[string]any
	if err := c.PostJSON(cmd.Context(), "/api/v1/locks", body, &resp); err != nil {
		return nil, apiErr(err, "POST /api/v1/locks", "")
	}
	results := output.AsArray(resp, "results")
	if len(results) > 0 {
		if first := output.AsMap(results[0]); first != nil {
			return first, nil
		}
	}
	return resp, nil
}

// parseTTLSeconds converts a --ttl flag value (either a Go duration such as
// "30s", "5m", "1h", "1d", or a bare integer number of seconds such as "30")
// into whole positive seconds required by POST /api/v1/locks.
func parseTTLSeconds(raw string) (int64, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, clierr.Userf("--ttl is required (e.g. 30s, 5m, or integer seconds)")
	}
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		if n <= 0 {
			return 0, clierr.Userf("--ttl must be greater than 0 (got %q)", raw)
		}
		return n, nil
	}
	var d time.Duration
	var err error
	if strings.HasSuffix(s, "d") {
		if days, derr := strconv.ParseInt(strings.TrimSuffix(s, "d"), 10, 64); derr == nil {
			d = time.Duration(days) * 24 * time.Hour
		} else {
			err = derr
		}
	} else {
		d, err = time.ParseDuration(s)
	}
	if err != nil {
		return 0, clierr.Userf("invalid --ttl %q: expected a duration like 30s, 2m, 1h, or integer seconds", raw)
	}
	if d < time.Second || d%time.Second != 0 {
		return 0, clierr.Userf("--ttl %q must be a positive whole number of seconds (>= 1s)", raw)
	}
	return int64(d / time.Second), nil
}

func init() {
	lockGetCmd.Flags().StringVar(&lockGetNamespace, "namespace", "", "namespace the lock belongs to (omitted for default)")

	lockAcquireCmd.Flags().StringVar(&lockAcqTTL, "ttl", "", "lock lease duration (e.g. 30s, 5m, or integer seconds; required)")
	lockAcquireCmd.Flags().StringVar(&lockAcqNamespace, "namespace", "", "namespace the lock belongs to (omitted for default)")
	lockAcquireCmd.Flags().StringVar(&lockAcqOwner, "owner", "", "holder identity for idempotent retries")
	lockAcquireCmd.Flags().IntVar(&lockAcqLimit, "limit", 1, "semaphore permit limit (1 = exclusive lock, max 1024)")

	lockRenewCmd.Flags().Uint64Var(&lockRenewToken, "token", 0, "fencing token returned by acquire/renew (required)")
	lockRenewCmd.Flags().StringVar(&lockRenewTTL, "ttl", "", "new lease duration (e.g. 30s, 5m, or integer seconds; required)")
	lockRenewCmd.Flags().StringVar(&lockRenewNamespace, "namespace", "", "namespace the lock belongs to (omitted for default)")
	lockRenewCmd.Flags().Uint32Var(&lockRenewSlot, "slot", 0, "semaphore slot number (default 0)")
	lockRenewCmd.Flags().StringVar(&lockRenewOwner, "owner", "", "holder identity for idempotent retry recovery")

	lockReleaseCmd.Flags().Uint64Var(&lockRelToken, "token", 0, "fencing token returned by acquire/renew (required)")
	lockReleaseCmd.Flags().StringVar(&lockRelNamespace, "namespace", "", "namespace the lock belongs to (omitted for default)")
	lockReleaseCmd.Flags().Uint32Var(&lockRelSlot, "slot", 0, "semaphore slot number (default 0)")

	lockCmd.AddCommand(lockGetCmd, lockAcquireCmd, lockRenewCmd, lockReleaseCmd)
	rootCmd.AddCommand(lockCmd)
}
