//go:build linux

package main

import (
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
)

// NetFaultController injects real TCP packet drops (via a dedicated iptables
// chain) and optional loopback latency/loss (via tc netem) on Linux.
//
// All rules live in a private chain (`QUEEN_PORC_<pid>`) hooked into INPUT and
// OUTPUT on `lo`, so Cleanup() atomically flushes, unlinks, and removes every
// rule even if the process is interrupted.
type NetFaultController struct {
	mu          sync.Mutex
	enabled     bool
	chain       string
	hasTC       bool
	tcInstalled bool
	cleaned     bool
}

func NewNetFaultController(enabled bool) (*NetFaultController, error) {
	if !enabled {
		return &NetFaultController{}, nil
	}
	if os.Geteuid() != 0 {
		return nil, fmt.Errorf("-net-faults requires root (CAP_NET_ADMIN) for iptables/tc on Linux")
	}
	if _, err := exec.LookPath("iptables"); err != nil {
		return nil, fmt.Errorf("-net-faults requires iptables in PATH: %w", err)
	}
	_, tcErr := exec.LookPath("tc")

	c := &NetFaultController{
		enabled: true,
		chain:   fmt.Sprintf("QUEEN_PORC_%d", os.Getpid()),
		hasTC:   tcErr == nil,
	}
	// Create private chain and hook it into loopback INPUT and OUTPUT.
	if err := runCmd("iptables", "-N", c.chain); err != nil {
		return nil, fmt.Errorf("create iptables chain %s: %w", c.chain, err)
	}
	if err := runCmd("iptables", "-I", "INPUT", "1", "-i", "lo", "-j", c.chain); err != nil {
		_ = runCmd("iptables", "-X", c.chain)
		return nil, fmt.Errorf("hook iptables INPUT: %w", err)
	}
	if err := runCmd("iptables", "-I", "OUTPUT", "1", "-o", "lo", "-j", c.chain); err != nil {
		_ = runCmd("iptables", "-D", "INPUT", "-i", "lo", "-j", c.chain)
		_ = runCmd("iptables", "-X", c.chain)
		return nil, fmt.Errorf("hook iptables OUTPUT: %w", err)
	}
	return c, nil
}

func (c *NetFaultController) Enabled() bool {
	return c != nil && c.enabled
}

// IsolateRaftPort blocks all TCP traffic to and from a node's Raft port while
// leaving its HTTP port reachable. That creates a real stale-leader partition
// where clients can still hit the isolated ex-leader over HTTP.
func (c *NetFaultController) IsolateRaftPort(raftPort int) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.enabled || c.cleaned {
		return nil
	}
	p := strconv.Itoa(raftPort)
	if err := runCmd("iptables", "-A", c.chain, "-p", "tcp", "--dport", p, "-j", "DROP"); err != nil {
		return err
	}
	if err := runCmd("iptables", "-A", c.chain, "-p", "tcp", "--sport", p, "-j", "DROP"); err != nil {
		return err
	}
	return nil
}

// InjectDelay adds modest loopback latency and jitter via tc netem.
func (c *NetFaultController) InjectDelay(delayMs, jitterMs, lossPct int) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.enabled || c.cleaned || !c.hasTC {
		return nil
	}
	args := []string{
		"qdisc", "replace", "dev", "lo", "root", "netem",
		"delay", fmt.Sprintf("%dms", delayMs), fmt.Sprintf("%dms", jitterMs),
	}
	if lossPct > 0 {
		args = append(args, "loss", fmt.Sprintf("%d%%", lossPct))
	}
	if err := runCmd("tc", args...); err != nil {
		return err
	}
	c.tcInstalled = true
	return nil
}

// Heal removes all active packet drops and any tc netem qdisc we installed.
func (c *NetFaultController) Heal() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.enabled || c.cleaned {
		return nil
	}
	var firstErr error
	if err := runCmd("iptables", "-F", c.chain); err != nil && firstErr == nil {
		firstErr = err
	}
	if c.tcInstalled {
		if err := runCmd("tc", "qdisc", "del", "dev", "lo", "root"); err != nil && firstErr == nil {
			firstErr = err
		}
		c.tcInstalled = false
	}
	return firstErr
}

// Cleanup heals active faults and deletes our private iptables chain.
func (c *NetFaultController) Cleanup() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.enabled || c.cleaned {
		return
	}
	c.cleaned = true
	_ = runCmd("iptables", "-F", c.chain)
	_ = runCmd("iptables", "-D", "INPUT", "-i", "lo", "-j", c.chain)
	_ = runCmd("iptables", "-D", "OUTPUT", "-o", "lo", "-j", c.chain)
	_ = runCmd("iptables", "-X", c.chain)
	if c.tcInstalled {
		_ = runCmd("tc", "qdisc", "del", "dev", "lo", "root")
		c.tcInstalled = false
	}
}

func runCmd(name string, args ...string) error {
	out, err := exec.Command(name, args...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("%s %s: %w (%s)", name, strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return nil
}
