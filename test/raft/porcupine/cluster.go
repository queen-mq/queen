package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	queen "github.com/smartpricing/queen/clients/client-go/v2"
)

// ClusterConfig configures the 4-node, 2-group Queen binary harness.
type ClusterConfig struct {
	QueenBin   string
	WorkDir    string
	KeepDir    bool
	CacheBytes int64
	DedupIndex string // "txns" or "segment"
	BinaryTxn  bool   // enable BinaryPush + PushCompression (QTB1) on chaos clients
	NetFaults  bool
	Seed       int64
}

type nodeProc struct {
	id       uint64
	httpPort int
	raftPort int
	dir      string
	logPath  string

	mu      sync.Mutex
	cmd     *exec.Cmd
	logFile *os.File
	done    chan struct{}
	stopped bool // true while SIGSTOP'd
	running bool
}

// FaultStats summarizes the faults injected during one workload run.
type FaultStats struct {
	Kills    int
	Pauses   int
	Handoffs int
	NetDrops int
	NetDelay int
}

func (f FaultStats) Total() int {
	return f.Kills + f.Pauses + f.Handoffs + f.NetDrops + f.NetDelay
}

func (f FaultStats) String() string {
	return fmt.Sprintf("kills=%d pauses=%d handoffs=%d netDrops=%d netDelay=%d",
		f.Kills, f.Pauses, f.Handoffs, f.NetDrops, f.NetDelay)
}

// Cluster owns a live 4-node, 2-group Queen cluster:
//   - Group 0 (default): nodes 1, 2, 3
//   - Group 1 (billing): nodes 2, 3, 4
//
// Killing or pausing node 2 or 3 hits BOTH groups at once while preserving a
// 2-of-3 quorum in each group.
type Cluster struct {
	cfg        ClusterConfig
	workDir    string
	ownedDir   bool
	peersSpec  string
	nodes      [4]*nodeProc
	netFaults  *NetFaultController
	httpClient *http.Client
	admin      *queen.Queen
	rrCounter  atomic.Uint64
}

func StartCluster(ctx context.Context, cfg ClusterConfig) (*Cluster, error) {
	if _, err := os.Stat(cfg.QueenBin); err != nil {
		return nil, fmt.Errorf("queen binary not found at %s: %w", cfg.QueenBin, err)
	}
	workDir := cfg.WorkDir
	ownedDir := false
	if workDir == "" {
		var err error
		workDir, err = os.MkdirTemp("", "queen-porcupine-*")
		if err != nil {
			return nil, fmt.Errorf("create temp workdir: %w", err)
		}
		ownedDir = true
	} else {
		if err := os.MkdirAll(workDir, 0o755); err != nil {
			return nil, fmt.Errorf("mkdir workdir: %w", err)
		}
	}

	nf, err := NewNetFaultController(cfg.NetFaults)
	if err != nil {
		if ownedDir && !cfg.KeepDir {
			_ = os.RemoveAll(workDir)
		}
		return nil, err
	}

	ports, err := allocFreePorts(8)
	if err != nil {
		nf.Cleanup()
		if ownedDir && !cfg.KeepDir {
			_ = os.RemoveAll(workDir)
		}
		return nil, err
	}

	c := &Cluster{
		cfg:       cfg,
		workDir:   workDir,
		ownedDir:  ownedDir,
		netFaults: nf,
		httpClient: &http.Client{
			Timeout: 4 * time.Second,
		},
	}

	peerParts := make([]string, 4)
	for i := 0; i < 4; i++ {
		id := uint64(i + 1)
		httpPort := ports[i*2]
		raftPort := ports[i*2+1]
		nodeDir := filepath.Join(workDir, fmt.Sprintf("node%d", id))
		if err := os.MkdirAll(nodeDir, 0o755); err != nil {
			c.Close(false)
			return nil, err
		}
		c.nodes[i] = &nodeProc{
			id:       id,
			httpPort: httpPort,
			raftPort: raftPort,
			dir:      nodeDir,
			logPath:  filepath.Join(workDir, fmt.Sprintf("node%d.log", id)),
		}
		peerParts[i] = fmt.Sprintf("%d=127.0.0.1:%d/127.0.0.1:%d", id, raftPort, httpPort)
	}
	c.peersSpec = strings.Join(peerParts, ",")

	// Start all 4 nodes in parallel (sequential boot deadlocks bootstrap probes).
	for i := 0; i < 4; i++ {
		if err := c.startNode(c.nodes[i]); err != nil {
			c.Close(true)
			return nil, fmt.Errorf("start node %d: %w", i+1, err)
		}
	}

	admin, err := c.newClient("round-robin", 2)
	if err != nil {
		c.Close(true)
		return nil, fmt.Errorf("create admin client: %w", err)
	}
	c.admin = admin

	bootCtx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	if err := c.waitReady(bootCtx); err != nil {
		c.Close(true)
		return nil, fmt.Errorf("cluster failed to become ready (logs in %s): %w", c.workDir, err)
	}

	if err := c.ensureBillingNamespace(bootCtx); err != nil {
		c.Close(true)
		return nil, fmt.Errorf("place billing namespace in group 1: %w", err)
	}

	return c, nil
}

func (c *Cluster) WorkDir() string { return c.workDir }

func (c *Cluster) HTTPURLs() []string {
	urls := make([]string, 4)
	for i, n := range c.nodes {
		urls[i] = fmt.Sprintf("http://127.0.0.1:%d", n.httpPort)
	}
	return urls
}

func (c *Cluster) Group1URLs() []string {
	// Group 1 voters are nodes 2, 3, 4 (indices 1, 2, 3).
	return []string{
		fmt.Sprintf("http://127.0.0.1:%d", c.nodes[1].httpPort),
		fmt.Sprintf("http://127.0.0.1:%d", c.nodes[2].httpPort),
		fmt.Sprintf("http://127.0.0.1:%d", c.nodes[3].httpPort),
	}
}

// NewClient returns a single-attempt chaos client (RetryAttempts: -1) so every
// HTTP call maps 1-to-1 to one Porcupine operation: silent retries of
// non-idempotent writes (CAS, PutIfAbsent, LockRelease, LockRenew) after a
// commit-then-disconnect would otherwise mask the committed first attempt.
func (c *Cluster) NewClient(routing string) (*queen.Queen, error) {
	return c.newClient(routing, -1)
}

func (c *Cluster) newClient(routing string, retryAttempts int) (*queen.Queen, error) {
	cfg := queen.ClientConfig{
		URLs:                   c.HTTPURLs(),
		LoadBalancingStrategy:  "round-robin",
		EnableFailover:         true,
		TimeoutMillis:          3500,
		RetryAttempts:          retryAttempts,
		RetryDelayMillis:       120,
		HealthRetryAfterMillis: 800,
		MaxIdleConnsPerHost:    32,
		BinaryPush:             c.cfg.BinaryTxn,
		PushCompression:        c.cfg.BinaryTxn,
	}
	if routing == "namespace" {
		cfg.LoadBalancingStrategy = "namespace"
		cfg.NamespaceRouting = &queen.NamespaceRoutingConfig{
			RefreshMillis:       1000,
			MinRefreshGapMillis: 200,
			SuspectMillis:       800,
			Members:             true,
			Followers:           true,
			Sticky:              true,
		}
	}
	return queen.New(cfg)
}

func (c *Cluster) startNode(n *nodeProc) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.running {
		return nil
	}
	f, err := os.OpenFile(n.logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	_, _ = fmt.Fprintf(f, "\n=== start node %d at %s ===\n", n.id, time.Now().Format(time.RFC3339Nano))

	dedupIndex := c.cfg.DedupIndex
	if dedupIndex == "" {
		dedupIndex = "txns"
	}
	cmd := exec.Command(c.cfg.QueenBin)
	cmd.Stdout = f
	cmd.Stderr = f
	cmd.Env = append(os.Environ(),
		"HOST=127.0.0.1",
		fmt.Sprintf("PORT=%d", n.httpPort),
		fmt.Sprintf("QUEEN_RAFT_DIR=%s", n.dir),
		fmt.Sprintf("QUEEN_RAFT_NODE_ID=%d", n.id),
		fmt.Sprintf("QUEEN_RAFT_PEERS=%s", c.peersSpec),
		fmt.Sprintf("QUEEN_RAFT_LISTEN=127.0.0.1:%d", n.raftPort),
		"QUEEN_RAFT_TOKEN=porcupine-chaos-secret",
		"QUEEN_RAFT_GROUPS=1",
		"QUEEN_NAMESPACE_GROUPS=1",
		"QUEEN_GROUP_MEMBERS=0=1,2,3;1=2,3,4",
		"QUEEN_RAFT_GROUP_PORTS=0",
		"QUEEN_STORE_CACHE=1",
		fmt.Sprintf("QUEEN_STORE_CACHE_BYTES=%d", c.cfg.CacheBytes),
		fmt.Sprintf("QUEEN_RAFT_DEDUP_INDEX=%s", dedupIndex),
		"QUEEN_RAFT_MAP_BYTES=268435456",
		// Keep host-volume fullness out of local chaos tests (matches server/src/embedded/route_tests.rs).
		"QUEEN_RAFT_DISK_HIGH_PCT=100",
		"QUEEN_RAFT_DISK_LOW_PCT=100",
		"QUEEN_RAFT_DISK_CRITICAL_PCT=100",
		"QUEEN_RAFT_MEMBER_HOLD_DISK_PCT=100",
		// Keep cross-step prepare deadlines short (4s + 5s STEP_GRACE = 9s) so
		// orphaned steps from killed routers are actively resolved inside each test.
		"QUEEN_STMT_TIMEOUT_MS=4000",
		"QUEEN_PG_CONNECTORS=false",
		"QUEEN_KAFKA_EMBEDDED=false",
		"QUEEN_S3_EMBEDDED=false",
		"RUST_LOG=warn",
	)
	if err := cmd.Start(); err != nil {
		_ = f.Close()
		return err
	}
	done := make(chan struct{})
	n.cmd = cmd
	n.logFile = f
	n.done = done
	n.running = true
	n.stopped = false

	go func() {
		_ = cmd.Wait()
		n.mu.Lock()
		if n.cmd == cmd {
			n.running = false
			n.stopped = false
			if n.logFile != nil {
				_ = n.logFile.Close()
				n.logFile = nil
			}
		}
		n.mu.Unlock()
		close(done)
	}()
	return nil
}

func (c *Cluster) killNode(n *nodeProc, sig syscall.Signal) {
	n.mu.Lock()
	cmd := n.cmd
	done := n.done
	running := n.running
	stopped := n.stopped
	n.mu.Unlock()
	if !running || cmd == nil || cmd.Process == nil {
		return
	}
	if stopped {
		_ = cmd.Process.Signal(syscall.SIGCONT)
	}
	_ = cmd.Process.Signal(sig)
	select {
	case <-done:
		return
	case <-time.After(3 * time.Second):
		_ = cmd.Process.Signal(syscall.SIGKILL)
		<-done
	}
}

func (c *Cluster) pauseNode(n *nodeProc) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.running || n.stopped || n.cmd == nil || n.cmd.Process == nil {
		return false
	}
	if err := n.cmd.Process.Signal(syscall.SIGSTOP); err != nil {
		return false
	}
	n.stopped = true
	return true
}

func (c *Cluster) resumeNode(n *nodeProc) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.running || !n.stopped || n.cmd == nil || n.cmd.Process == nil {
		return
	}
	_ = n.cmd.Process.Signal(syscall.SIGCONT)
	n.stopped = false
}

func (c *Cluster) waitReady(ctx context.Context) error {
	deadline, hasDeadline := ctx.Deadline()
	if !hasDeadline {
		deadline = time.Now().Add(30 * time.Second)
	}
	var lastErr error
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		allHealthy := true
		for _, n := range c.nodes {
			if err := c.checkHealth(ctx, n.httpPort); err != nil {
				lastErr = fmt.Errorf("node %d /health: %w", n.id, err)
				allHealthy = false
				break
			}
		}
		if allHealthy {
			routes, err := c.admin.Admin().Routes(ctx)
			if err == nil && routes != nil {
				g0, ok0 := routes.Groups[0]
				g1, ok1 := routes.Groups[1]
				if ok0 && ok1 && g0.HasLeader && g1.HasLeader {
					return nil
				}
				lastErr = fmt.Errorf("waiting for group leaders (g0=%v/%v g1=%v/%v)", ok0, g0.HasLeader, ok1, g1.HasLeader)
			} else if err != nil {
				lastErr = fmt.Errorf("routes: %w", err)
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%v (last: %v)", ctx.Err(), lastErr)
		case <-time.After(200 * time.Millisecond):
		}
	}
	return fmt.Errorf("timeout waiting for cluster ready: %v", lastErr)
}

func (c *Cluster) checkHealth(ctx context.Context, port int) error {
	reqCtx, cancel := context.WithTimeout(ctx, 1200*time.Millisecond)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, fmt.Sprintf("http://127.0.0.1:%d/health", port), nil)
	if err != nil {
		return err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("status %d", resp.StatusCode)
	}
	return nil
}

func (c *Cluster) ensureBillingNamespace(ctx context.Context) error {
	for attempt := 0; attempt < 20; attempt++ {
		routes, err := c.admin.Admin().Routes(ctx)
		if err == nil && routes != nil {
			if g, ok := routes.Namespaces["billing"]; ok && g == 1 {
				return nil
			}
		}
		_, err = c.admin.Admin().PlaceNamespace(ctx, "billing", 1)
		if err == nil {
			// Verify propagation in Routes().
			for wait := 0; wait < 20; wait++ {
				routes, rerr := c.admin.Admin().Routes(ctx)
				if rerr == nil && routes != nil && routes.Namespaces["billing"] == 1 {
					return nil
				}
				time.Sleep(150 * time.Millisecond)
			}
			return nil
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(250 * time.Millisecond):
		}
	}
	return fmt.Errorf("could not place billing namespace after retries")
}

// HealAndWaitReady brings every node back up, clears any pauses/net-faults, and
// waits until all 4 nodes are healthy and both Raft groups have leaders.
func (c *Cluster) HealAndWaitReady(ctx context.Context) error {
	_ = c.netFaults.Heal()
	for _, n := range c.nodes {
		c.resumeNode(n)
		if err := c.startNode(n); err != nil {
			return fmt.Errorf("restart node %d: %w", n.id, err)
		}
	}
	return c.waitReady(ctx)
}

// StartNemesis injects faults until ctx is cancelled, always healing and
// restarting any faulted node before closing the returned stats channel.
func (c *Cluster) StartNemesis(ctx context.Context, seed int64) <-chan FaultStats {
	ch := make(chan FaultStats, 1)
	go func() {
		defer close(ch)
		rng := rand.New(rand.NewSource(seed))
		var stats FaultStats

		// Short warm-up so workers get initial traffic flowing before first hit.
		if !sleepCtx(ctx, 900*time.Millisecond) {
			ch <- stats
			return
		}

		for ctx.Err() == nil {
			target := c.pickNemesisTarget(ctx, rng)

			// Choose fault type: SIGKILL, SIGSTOP/SIGCONT, SIGTERM handoff, or Linux net-fault.
			choices := 3
			if c.netFaults.Enabled() {
				choices = 5
			}
			kind := rng.Intn(choices)

			switch kind {
			case 0: // SIGKILL + restart
				c.killNode(target, syscall.SIGKILL)
				stats.Kills++
				down := time.Duration(900+rng.Intn(700)) * time.Millisecond
				sleepCtx(ctx, down)
				_ = c.startNode(target)

			case 1: // SIGSTOP (VM/GC freeze) + SIGCONT
				if c.pauseNode(target) {
					stats.Pauses++
					freeze := time.Duration(1100+rng.Intn(900)) * time.Millisecond
					sleepCtx(ctx, freeze)
					c.resumeNode(target)
				}

			case 2: // Graceful SIGTERM handoff + restart
				c.killNode(target, syscall.SIGTERM)
				stats.Handoffs++
				down := time.Duration(600+rng.Intn(400)) * time.Millisecond
				sleepCtx(ctx, down)
				_ = c.startNode(target)

			case 3: // Linux iptables Raft-port isolation (stale-leader partition)
				if err := c.netFaults.IsolateRaftPort(target.raftPort); err == nil {
					stats.NetDrops++
					partDur := time.Duration(1400+rng.Intn(800)) * time.Millisecond
					sleepCtx(ctx, partDur)
					_ = c.netFaults.Heal()
				}

			case 4: // Linux tc netem loopback latency/loss
				if err := c.netFaults.InjectDelay(35, 15, 2); err == nil {
					stats.NetDelay++
					delayDur := time.Duration(1400+rng.Intn(700)) * time.Millisecond
					sleepCtx(ctx, delayDur)
					_ = c.netFaults.Heal()
				}
			}

			// Wait briefly for the recovered node to rejoin before hitting another
			// member so we never take down 2 voters of a 3-voter group simultaneously.
			if !sleepCtx(ctx, time.Duration(1200+rng.Intn(900))*time.Millisecond) {
				break
			}
		}

		// Always leave every node running and un-isolated on exit.
		_ = c.netFaults.Heal()
		for _, n := range c.nodes {
			c.resumeNode(n)
			_ = c.startNode(n)
		}
		ch <- stats
	}()
	return ch
}

// pickNemesisTarget biases 65% toward active Group 0 or Group 1 leaders so
// every run exercises genuine Raft failovers and mid-2PC leader kills.
func (c *Cluster) pickNemesisTarget(ctx context.Context, rng *rand.Rand) *nodeProc {
	if rng.Intn(100) < 65 {
		rCtx, cancel := context.WithTimeout(ctx, 800*time.Millisecond)
		routes, err := c.admin.Admin().Routes(rCtx)
		cancel()
		if err == nil && routes != nil {
			var leaders []*nodeProc
			for _, g := range []int{0, 1} {
				if gr, ok := routes.Groups[g]; ok && gr.HasLeader && gr.Leader >= 1 && gr.Leader <= 4 {
					leaders = append(leaders, c.nodes[gr.Leader-1])
				}
			}
			if len(leaders) > 0 {
				return leaders[rng.Intn(len(leaders))]
			}
		}
	}
	return c.nodes[rng.Intn(len(c.nodes))]
}

// Close kills all child processes, cleans up Linux net-fault rules, and removes
// the temporary workDir unless keepOnFail or KeepDir is set.
func (c *Cluster) Close(keepOnFail bool) {
	if c.netFaults != nil {
		c.netFaults.Cleanup()
	}
	for _, n := range c.nodes {
		if n != nil {
			c.killNode(n, syscall.SIGKILL)
		}
	}
	if c.admin != nil {
		_ = c.admin.Close(context.Background())
	}
	if c.ownedDir && !c.cfg.KeepDir && !keepOnFail {
		_ = os.RemoveAll(c.workDir)
	}
}

// billingLockOp mirrors queen.LockOp plus the server-supported `namespace` field
// (not yet exposed on client-go's LockOp struct) so we test locks on Group 1 too.
type billingLockOp struct {
	Op         string `json:"op"`
	Name       string `json:"name"`
	Namespace  string `json:"namespace,omitempty"`
	TTLSeconds int64  `json:"ttlSeconds,omitempty"`
	Owner      string `json:"owner,omitempty"`
	Token      int64  `json:"token,omitempty"`
}

// SendBillingLock sends a single HTTP attempt targeting the `billing` namespace
// (Group 1) via POST /api/v1/locks. No hidden retries: every attempt is recorded
// as its own Porcupine operation.
func (c *Cluster) SendBillingLock(ctx context.Context, routing string, op billingLockOp) (queen.LockResult, int, error) {
	op.Namespace = "billing"
	payload, err := json.Marshal(map[string]interface{}{
		"operations": []billingLockOp{op},
	})
	if err != nil {
		return queen.LockResult{}, 0, err
	}
	urls := c.HTTPURLs()
	if routing == "namespace" {
		urls = c.Group1URLs()
	}
	u := urls[int(c.rrCounter.Add(1))%len(urls)] + "/api/v1/locks"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(payload))
	if err != nil {
		return queen.LockResult{}, 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return queen.LockResult{}, 0, err
	}
	body, rerr := io.ReadAll(resp.Body)
	resp.Body.Close()
	if rerr != nil {
		return queen.LockResult{}, resp.StatusCode, rerr
	}
	if resp.StatusCode == http.StatusOK {
		var parsed struct {
			Results []queen.LockResult `json:"results"`
		}
		if err := json.Unmarshal(body, &parsed); err != nil {
			return queen.LockResult{}, resp.StatusCode, fmt.Errorf("decode locks response: %w", err)
		}
		if len(parsed.Results) != 1 {
			return queen.LockResult{}, resp.StatusCode, fmt.Errorf("expected 1 lock result, got %d", len(parsed.Results))
		}
		return parsed.Results[0], resp.StatusCode, nil
	}
	return queen.LockResult{}, resp.StatusCode, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
}

func allocFreePorts(n int) ([]int, error) {
	listeners := make([]net.Listener, 0, n)
	ports := make([]int, 0, n)
	defer func() {
		for _, l := range listeners {
			_ = l.Close()
		}
	}()
	for i := 0; i < n; i++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return nil, fmt.Errorf("alloc port %d: %w", i, err)
		}
		listeners = append(listeners, l)
		ports = append(ports, l.Addr().(*net.TCPAddr).Port)
	}
	return ports, nil
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
