package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

func main() {
	var (
		queenBin   = flag.String("queen-bin", defaultQueenBin(), "path to the compiled queen server binary")
		workloads  = flag.String("workloads", "all", "comma-separated workloads: all,kv-cas,locks,cross-kv,cross-ack-push-kv")
		routing    = flag.String("routing", "both", "client routing strategy: round-robin, namespace, or both")
		duration   = flag.Duration("duration", 10*time.Second, "chaos duration per workload")
		faults     = flag.Bool("faults", true, "enable live nemesis (SIGKILL, SIGSTOP/SIGCONT, SIGTERM handoffs)")
		netFaults  = flag.Bool("net-faults", false, "enable Linux iptables/tc netem Raft-port partitions & delay (requires root on Linux)")
		cacheBytes = flag.Int64("cache-bytes", 1048576, "QUEEN_STORE_CACHE_BYTES per node (default 1 MiB to exercise Phase 5 eviction)")
		dedupIndex = flag.String("dedup-index", "segment", "QUEEN_RAFT_DEDUP_INDEX mode: segment or txns")
		binaryTxn  = flag.Bool("binary-txn", true, "use QTB1 binary+zstd transaction bodies in chaos clients")
		vizDir     = flag.String("viz-dir", "", "directory to write Porcupine HTML timelines even on pass (failures always save HTML)")
		keepDir    = flag.Bool("keep-dir", false, "preserve temporary cluster directory and node logs after exit")
		seed       = flag.Int64("seed", 0, "PRNG seed for reproducible chaos schedules (0 = current unix time)")
	)
	flag.Parse()

	if *seed == 0 {
		*seed = time.Now().UnixNano()
	}

	selectedWorkloads, err := parseWorkloads(*workloads)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(2)
	}
	selectedRoutings, err := parseRouting(*routing)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	fmt.Printf("Queen Layer-3 Chaos & Porcupine Linearizability Suite\n")
	fmt.Printf("  binary:      %s\n", *queenBin)
	fmt.Printf("  workloads:   %s\n", strings.Join(selectedWorkloads, ", "))
	fmt.Printf("  routing:     %s\n", strings.Join(selectedRoutings, ", "))
	fmt.Printf("  duration:    %s per workload\n", *duration)
	fmt.Printf("  faults:      %v (net-faults: %v)\n", *faults, *netFaults)
	fmt.Printf("  cache-bytes: %d (dedup-index: %s, binary-txn: %v)\n", *cacheBytes, *dedupIndex, *binaryTxn)
	fmt.Printf("  seed:        %d\n", *seed)

	cl, err := StartCluster(ctx, ClusterConfig{
		QueenBin:   *queenBin,
		KeepDir:    *keepDir,
		CacheBytes: *cacheBytes,
		DedupIndex: *dedupIndex,
		BinaryTxn:  *binaryTxn,
		NetFaults:  *netFaults,
		Seed:       *seed,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "FAIL: cluster startup failed: %v\n", err)
		os.Exit(1)
	}

	anyFailed := false
	defer func() {
		cl.Close(anyFailed)
		if anyFailed || *keepDir {
			fmt.Printf("\nCluster logs & artifacts preserved at: %s\n", cl.WorkDir())
		}
	}()

	fmt.Printf("  cluster:     4 nodes, 2 groups (0=1,2,3; 1=2,3,4; billing->group 1) ready in %s\n\n", cl.WorkDir())

	failDir := ensureFailDir(cl.WorkDir())
	var reports []WorkloadReport
	runIdx := 0

	for _, rMode := range selectedRoutings {
		for _, wl := range selectedWorkloads {
			if ctx.Err() != nil {
				anyFailed = true
				break
			}
			runIdx++
			opts := WorkloadOptions{
				Routing:  rMode,
				Duration: *duration,
				Faults:   *faults,
				Seed:     *seed + int64(runIdx)*10007,
				RunID:    fmt.Sprintf("r%d", runIdx),
				VizDir:   *vizDir,
				FailDir:  failDir,
			}

			fmt.Printf("==> [%s | routing=%s] running for %s...\n", wl, rMode, *duration)
			var rep WorkloadReport
			switch wl {
			case "kv-cas":
				rep = RunKVCas(ctx, cl, opts)
			case "locks":
				rep = RunLocks(ctx, cl, opts)
			case "cross-kv":
				rep = RunCrossKV(ctx, cl, opts)
			case "cross-ack-push-kv":
				rep = RunCrossAckPushKV(ctx, cl, opts)
			}
			reports = append(reports, rep)
			if !rep.Passed {
				anyFailed = true
				fmt.Printf("    FAIL (%s): %v\n", rep.Elapsed.Round(time.Millisecond), rep.Err)
			} else {
				fmt.Printf("    PASS (%s): %s | ops=%d unknown=%d | %s\n",
					rep.Elapsed.Round(time.Millisecond), rep.Detail, rep.TotalOps, rep.UnknownOps, rep.Faults)
			}
			for _, p := range rep.VizPaths {
				fmt.Printf("    viz:  %s\n", p)
			}
		}
	}

	fmt.Printf("\n=== Summary ===\n")
	fmt.Printf("%-20s %-12s %-6s %7s %7s %7s  %s\n",
		"WORKLOAD", "ROUTING", "STATUS", "TIME", "OPS", "FAULTS", "DETAILS")
	passed := 0
	for _, r := range reports {
		status := "PASS"
		detail := r.Detail
		if !r.Passed {
			status = "FAIL"
			detail = fmt.Sprintf("%v", r.Err)
		} else {
			passed++
		}
		fmt.Printf("%-20s %-12s %-6s %7s %7d %7d  %s\n",
			r.Name, r.Routing, status, r.Elapsed.Round(time.Millisecond), r.TotalOps, r.Faults.Total(), detail)
	}
	fmt.Printf("\nResult: %d/%d passed (seed=%d)\n", passed, len(reports), *seed)
	if anyFailed || passed != len(reports) {
		os.Exit(1)
	}
}

func defaultQueenBin() string {
	candidates := []string{
		"../../../server/target/debug/queen",
		"../../../server/target/release/queen",
		"server/target/debug/queen",
		"server/target/release/queen",
	}
	for _, c := range candidates {
		if abs, err := filepath.Abs(c); err == nil {
			if _, serr := os.Stat(abs); serr == nil {
				return abs
			}
		}
	}
	abs, _ := filepath.Abs(candidates[0])
	return abs
}

func parseWorkloads(spec string) ([]string, error) {
	all := []string{"kv-cas", "locks", "cross-kv", "cross-ack-push-kv"}
	if strings.TrimSpace(spec) == "" || spec == "all" {
		return all, nil
	}
	valid := map[string]bool{
		"kv-cas":            true,
		"locks":             true,
		"cross-kv":          true,
		"cross-ack-push-kv": true,
	}
	parts := strings.Split(spec, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		if !valid[p] {
			return nil, fmt.Errorf("unknown workload %q (expected all, kv-cas, locks, cross-kv, cross-ack-push-kv)", p)
		}
		out = append(out, p)
	}
	if len(out) == 0 {
		return all, nil
	}
	return out, nil
}

func parseRouting(spec string) ([]string, error) {
	switch strings.TrimSpace(spec) {
	case "both":
		return []string{"round-robin", "namespace"}, nil
	case "round-robin", "namespace":
		return []string{strings.TrimSpace(spec)}, nil
	default:
		return nil, fmt.Errorf("unknown -routing %q (expected round-robin, namespace, or both)", spec)
	}
}
