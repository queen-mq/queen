package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"mqload/internal/core"

	queen "github.com/smartpricing/queen/clients/client-go/v2"
)

type admin struct {
	cli *qhttp
	qf  *queenFlags
	cfg *core.Config
	run *core.Run
	txn bool
}

// queues: every topic (plain) or <topic>-in, <topic>-out and the timer queue (-txn).
func (a *admin) queues() []string {
	if a.txn {
		qs := []string{core.InTopic(a.cfg), core.OutTopic(a.cfg)}
		if a.qf.timerQueue != "" {
			qs = append(qs, a.qf.timerQueue)
		}
		return qs
	}
	return a.cfg.TopicNames()
}

// setup: the broker answers /health with a known leader; -place puts namespaces in their raft groups; with -create
// the queues are configured (into a namespace: -namespace, else their name's prefix); with -route the routing map is
// read; with -warm every partition gets one message without "ts" (creating it, as the 09-30 grid's prefill did)
// which is then drained.
func (a *admin) setup(ctx context.Context) error {
	t := time.Now()
	if err := a.waitHealthy(ctx, 120*time.Second); err != nil {
		return err
	}
	for _, p := range a.qf.placements {
		if err := a.place(ctx, p, 60*time.Second); err != nil {
			return err
		}
	}
	if a.cfg.Create && a.qf.configure {
		for _, q := range a.queues() {
			if err := a.configure(ctx, q); err != nil {
				return err
			}
		}
	}
	if a.cli.router != nil {
		a.routes(ctx)
	}
	if a.cfg.Warm {
		if err := a.warm(ctx); err != nil {
			return err
		}
	}
	a.run.SetInfo("setup_s", time.Since(t).Seconds())
	return nil
}

func (a *admin) waitHealthy(ctx context.Context, max time.Duration) error {
	dl := time.Now().Add(max)
	for {
		cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		_, rb, err := a.cli.do(cctx, "GET", "/health", nil)
		cancel()
		if err == nil {
			var h struct {
				Status string `json:"status"`
				Raft   struct {
					Role   string `json:"role"`
					Leader bool   `json:"leader"`
				} `json:"raft"`
				Version string `json:"version"`
			}
			if json.Unmarshal(rb, &h) == nil && h.Status == "healthy" {
				fmt.Printf("  [queen] %s healthy: version %s, this node %s\n", a.cli.base, h.Version, h.Raft.Role)
				a.run.SetInfo("queen_version", h.Version)
				return nil
			}
		}
		if time.Now().After(dl) || ctx.Err() != nil {
			return fmt.Errorf("broker %s not healthy within %v: %v %s", a.cli.base, max, err, rb)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// place puts namespace p.ns in raft group p.group (PUT /api/v1/namespaces/<ns>). A placement is written once: one
// that is already there is left alone (read first: once a queue is configured into the namespace, the broker refuses
// even the same placement again, 409 namespace_has_data), another group is fatal, and so is data of the namespace
// the default group holds already (409 namespace_has_data). A cluster still electing (no answer, 5xx) is asked
// again, for up to max.
func (a *admin) place(ctx context.Context, p placement, max time.Duration) error {
	body := fmt.Sprintf(`{"group":%d}`, p.group)
	dl := time.Now().Add(max)
	for {
		cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		_, cur, gerr := a.cli.do(cctx, "GET", "/api/v1/namespaces/"+p.ns, nil)
		cancel()
		var placed struct {
			Group    int  `json:"group"`
			Declared bool `json:"declared"`
		}
		if gerr == nil && json.Unmarshal(cur, &placed) == nil && placed.Declared {
			if placed.Group != p.group {
				return fmt.Errorf("place %s in group %d: it is placed in group %d", p.ns, p.group, placed.Group)
			}
			fmt.Printf("  [place] namespace %s is in raft group %d already\n", p.ns, p.group)
			a.run.SetInfo("place_"+p.ns, p.group)
			return nil
		}
		cctx, cancel = context.WithTimeout(ctx, 10*time.Second)
		code, rb, err := a.cli.do(cctx, "PUT", "/api/v1/namespaces/"+p.ns, []byte(body))
		cancel()
		if err == nil {
			fmt.Printf("  [place] namespace %s in raft group %d: %s\n", p.ns, p.group, strings.TrimSpace(string(rb)))
			a.run.SetInfo("place_"+p.ns, p.group)
			return nil
		}
		if code >= 400 && code < 500 {
			return fmt.Errorf("place %s in group %d: %v", p.ns, p.group, err)
		}
		if time.Now().After(dl) || ctx.Err() != nil {
			return fmt.Errorf("place %s in group %d: no answer within %v: %v", p.ns, p.group, max, err)
		}
		time.Sleep(time.Second)
	}
}

// routes reads the routing map (-route) now, with what setup just placed and configured, prints it, and starts the
// router's own reads. A map that cannot be read is a warning: every request goes to -urls' node, as without -route.
func (a *admin) routes(ctx context.Context) {
	r := a.cli.router
	var err error
	for try := 0; try < 10; try++ {
		cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		err = r.Refresh(cctx)
		cancel()
		if err == nil || ctx.Err() != nil {
			break
		}
		time.Sleep(time.Second)
	}
	r.Start()
	m := r.Map()
	if m == nil {
		fmt.Printf("  WARN [route] no routing map (%v): every request goes to %s\n", err, a.cli.base)
		return
	}
	fmt.Printf("  [route] map %s: default group %d, namespaces %v, queues %v\n", m.Version, m.DefaultGroup, m.Namespaces, m.Queues)
	for g := 0; g < len(m.Groups); g++ {
		route, ok := m.Groups[g]
		if !ok {
			continue
		}
		leader := "none"
		if route.HasLeader {
			leader = fmt.Sprint(route.Leader)
		}
		var nodes []string
		for _, n := range route.Nodes {
			nodes = append(nodes, fmt.Sprintf("%d=%s", n.ID, n.Address))
		}
		fmt.Printf("  [route] group %d: leader %s, nodes %s\n", g, leader, strings.Join(nodes, " "))
	}
	for _, q := range a.queues() {
		base, g, placed := r.Route(queen.RouteHint{Queue: q})
		if !placed {
			base = a.cli.base + " (not placed: -urls' node)"
		}
		fmt.Printf("  [route] %s -> group %d at %s\n", q, g, base)
	}
	a.run.SetInfo("route_version", m.Version)
}

// namespaceOf is the namespace queue q is configured into: -namespace, else its name up to the first '.' ("orders.eu-3"
// in "orders"), else none. Since 2026-12-17 this configure is the ONLY thing that puts a queue in a namespace: a queue a
// push makes (-configure=false) is in the tenant's default group whatever its name.
func (q *queenFlags) namespaceOf(queue string) string {
	if q.namespace != "" {
		return q.namespace
	}
	if i := strings.IndexByte(queue, '.'); i > 0 {
		return queue[:i]
	}
	return ""
}

func (a *admin) configure(ctx context.Context, q string) error {
	ns := a.qf.namespaceOf(q)
	body := fmt.Sprintf(`{"queue":%q,"namespace":%q,"options":{"leaseTime":%d,"retentionEnabled":true,"completedRetentionSeconds":%d,"retentionSeconds":0,"dedupWindowSeconds":%d,"retryLimit":%d}}`,
		q, ns, a.qf.leaseTime, a.qf.complRet, a.qf.dedup, a.qf.retryLimit)
	cctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	_, rb, err := a.cli.do(cctx, "POST", "/api/v1/configure", []byte(body))
	if err != nil {
		return fmt.Errorf("configure %s: %v", q, err)
	}
	var r struct {
		Options map[string]any `json:"options"`
	}
	_ = json.Unmarshal(rb, &r)
	fmt.Printf("  [configure] %s: namespace=%q leaseTime=%v completedRetentionSeconds=%v dedupWindowSeconds=%v retryLimit=%v retentionSeconds=%v\n",
		q, ns, r.Options["leaseTime"], r.Options["completedRetentionSeconds"], r.Options["dedupWindowSeconds"], r.Options["retryLimit"], r.Options["retentionSeconds"])
	a.run.SetInfo("configure_"+q, r.Options)
	return nil
}

// warm pushes one message without "ts" into every partition of every queue (1000 per request), then drains them
// (queue mode, autoAck) so the load meets partitions that exist and are empty.
func (a *admin) warm(ctx context.Context) error {
	P := a.cfg.Partitions
	val := a.run.Pool.Warm()
	t := time.Now()
	for _, q := range a.queues() {
		var next atomic.Int64
		var firstErr atomic.Value
		var wg sync.WaitGroup
		for w := 0; w < a.qf.warmConc; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					lo := int(next.Add(1000) - 1000)
					if lo >= P || ctx.Err() != nil {
						return
					}
					hi := min(lo+1000, P)
					b := make([]byte, 0, (hi-lo)*(len(val)+64)+16)
					b = append(b, `{"items":[`...)
					for p := lo; p < hi; p++ {
						if p > lo {
							b = append(b, ',')
						}
						b = append(b, `{"queue":"`...)
						b = append(b, q...)
						b = append(b, `","partition":"p`...)
						b = append(b, a.qf.partPrefix...)
						b = fmt.Appendf(b, "%d", p)
						b = append(b, `","payload":`...)
						b = append(b, val...)
						b = append(b, '}')
					}
					b = append(b, `]}`...)
					cctx, cancel := context.WithTimeout(ctx, 120*time.Second)
					_, _, err := a.cli.doRoute(cctx, queen.RouteHint{Queue: q}, "POST", "/api/v1/push", b)
					cancel()
					if err != nil {
						firstErr.CompareAndSwap(nil, err.Error())
						return
					}
				}
			}()
		}
		wg.Wait()
		if e := firstErr.Load(); e != nil {
			return fmt.Errorf("warm push %s: %v", q, e)
		}
	}
	pushS := time.Since(t).Seconds()
	td := time.Now()
	for _, q := range a.queues() {
		got, err := a.drain(ctx, q, int64(P))
		if err != nil {
			return err
		}
		fmt.Printf("  [warm] %s: %d partitions written and drained (%d messages)\n", q, P, got)
	}
	fmt.Printf("  [warm] one message (no \"ts\") into each of %d partitions of %s in %.1fs; drained in %.1fs\n",
		P, strings.Join(a.queues(), ", "), pushS, time.Since(td).Seconds())
	a.run.SetInfo("warm_push_s", pushS)
	a.run.SetInfo("warm_drain_s", time.Since(td).Seconds())
	return nil
}

// drain pops q (queue mode, autoAck) until want messages came out, or nothing came for -warm-drain-idle (10 s).
func (a *admin) drain(ctx context.Context, q string, want int64) (int64, error) {
	var got atomic.Int64
	var last atomic.Int64
	last.Store(time.Now().UnixNano())
	dctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	for w := 0; w < a.qf.warmConc; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for dctx.Err() == nil && got.Load() < want {
				cctx, c2 := context.WithTimeout(dctx, 30*time.Second)
				ms, err := a.cli.pop(cctx, popReq{queue: q, batch: 1000, width: 10, wait: false, autoAck: true})
				c2()
				if err != nil || len(ms) == 0 {
					time.Sleep(50 * time.Millisecond)
					continue
				}
				got.Add(int64(len(ms)))
				last.Store(time.Now().UnixNano())
			}
		}()
	}
	for got.Load() < want && ctx.Err() == nil && time.Since(time.Unix(0, last.Load())) < a.qf.warmIdle {
		time.Sleep(50 * time.Millisecond)
	}
	cancel()
	wg.Wait()
	if got.Load() < want {
		return got.Load(), fmt.Errorf("warm drain %s: %d of %d messages came out (nothing for %s)", q, got.Load(), want, a.qf.warmIdle)
	}
	return got.Load(), nil
}
