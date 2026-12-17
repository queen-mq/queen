//go:build !linux

package main

import (
	"fmt"
	"runtime"
)

// NetFaultController is a no-op stub on non-Linux hosts (macOS, etc.).
// Process-level faults (SIGKILL, SIGSTOP/SIGCONT, SIGTERM handoffs) still run
// natively on every Unix platform.
type NetFaultController struct{}

func NewNetFaultController(enabled bool) (*NetFaultController, error) {
	if enabled {
		return nil, fmt.Errorf("-net-faults uses Linux iptables/tc netem and is unsupported on %s", runtime.GOOS)
	}
	return &NetFaultController{}, nil
}

func (c *NetFaultController) Enabled() bool                      { return false }
func (c *NetFaultController) IsolateRaftPort(raftPort int) error { return nil }
func (c *NetFaultController) InjectDelay(delayMs, jitterMs, lossPct int) error {
	return nil
}
func (c *NetFaultController) Heal() error { return nil }
func (c *NetFaultController) Cleanup()    {}
