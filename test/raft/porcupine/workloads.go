package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anishathalye/porcupine"
	queen "github.com/smartpricing/queen/clients/client-go/v2"
)

// WorkloadOptions controls one chaos workload execution.
type WorkloadOptions struct {
	Routing  string // "round-robin" or "namespace"
	Duration time.Duration
	Faults   bool
	Seed     int64
	RunID    string
	VizDir   string // non-empty writes HTML timelines even on pass; failures always write to FailDir
	FailDir  string
}

// WorkloadReport summarizes the outcome of a single workload run.
type WorkloadReport struct {
	Name       string
	Routing    string
	Passed     bool
	Elapsed    time.Duration
	TotalOps   int
	UnknownOps int
	Faults     FaultStats
	VizPaths   []string
	Detail     string
	Err        error
}

// ---------------------------------------------------------------------------
// Workload 1: KV Compare-And-Set Linearizability across Group 0 & Group 1
// ---------------------------------------------------------------------------

func RunKVCas(ctx context.Context, cl *Cluster, opts WorkloadOptions) WorkloadReport {
	start := time.Now()
	rep := WorkloadReport{Name: "kv-cas", Routing: opts.Routing}

	q, err := cl.NewClient(opts.Routing)
	if err != nil {
		rep.Err = err
		return rep
	}
	defer q.Close(context.Background())

	type kvKey struct {
		ns  string
		key string
		id  string
	}
	keys := []kvKey{
		{ns: "core", key: opts.RunID + "-k0"},
		{ns: "core", key: opts.RunID + "-k1"},
		{ns: "core", key: opts.RunID + "-k2"},
		{ns: "billing", key: opts.RunID + "-k0"},
		{ns: "billing", key: opts.RunID + "-k1"},
		{ns: "billing", key: opts.RunID + "-k2"},
	}
	for i := range keys {
		keys[i].id = keys[i].ns + "/" + keys[i].key
	}

	t0 := time.Now()
	nowNs := func() int64 { return time.Since(t0).Nanoseconds() }

	var (
		mu         sync.Mutex
		rawOps     []porcupine.Operation
		nextVal    atomic.Int64
		unknownOps atomic.Int64
		fatalErrMu sync.Mutex
		fatalErr   error
	)
	recordOp := func(op porcupine.Operation) {
		mu.Lock()
		rawOps = append(rawOps, op)
		mu.Unlock()
	}
	setFatal := func(err error) {
		fatalErrMu.Lock()
		if fatalErr == nil {
			fatalErr = err
		}
		fatalErrMu.Unlock()
	}

	runCtx, cancelRun := context.WithTimeout(ctx, opts.Duration)
	defer cancelRun()

	var nemDone <-chan FaultStats
	if opts.Faults {
		nemDone = cl.StartNemesis(runCtx, opts.Seed+101)
	}

	const numWorkers = 6
	var wg sync.WaitGroup
	for wid := 0; wid < numWorkers; wid++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(opts.Seed + int64(wid)*7919 + 1))
			lastVer := make([]int64, len(keys))

			for runCtx.Err() == nil {
				ki := rng.Intn(len(keys))
				k := keys[ki]
				opCtx, cancelOp := context.WithTimeout(ctx, 4*time.Second)

				roll := rng.Intn(100)
				if roll < 35 {
					call := nowNs()
					entry, err := q.KV().Get(opCtx, k.ns, k.key)
					ret := nowNs()
					cancelOp()
					if err != nil {
						if isFatalClientErr(err) {
							setFatal(fmt.Errorf("kv get %s: %w", k.id, err))
							return
						}
						unknownOps.Add(1)
						recordOp(porcupine.Operation{
							ClientId: wid,
							Input:    KVInput{Key: k.id, Kind: KVOpGet},
							Call:     call,
							Output:   KVOutput{Unknown: true},
							Return:   ret,
						})
						continue
					}
					var val int64
					if entry.Found {
						val = decodeInt64(entry.Value)
						lastVer[ki] = entry.Version
					} else {
						lastVer[ki] = 0
					}
					recordOp(porcupine.Operation{
						ClientId: wid,
						Input:    KVInput{Key: k.id, Kind: KVOpGet},
						Call:     call,
						Output:   KVOutput{Found: entry.Found, Value: val, Version: entry.Version},
						Return:   ret,
					})
				} else if lastVer[ki] == 0 || roll < 50 {
					val := nextVal.Add(1)
					call := nowNs()
					w, err := q.KV().Put(opCtx, k.ns, k.key, val, queen.TTLSeconds(3600),
						queen.KVWriteOptions{Expect: queen.Expect(0)})
					ret := nowNs()
					cancelOp()
					if err != nil {
						if isFatalClientErr(err) {
							setFatal(fmt.Errorf("kv putIfAbsent %s: %w", k.id, err))
							return
						}
						unknownOps.Add(1)
						recordOp(porcupine.Operation{
							ClientId: wid,
							Input:    KVInput{Key: k.id, Kind: KVOpPutIfAbsent, Expect: 0, Value: val},
							Call:     call,
							Output:   KVOutput{Unknown: true},
							Return:   ret,
						})
						continue
					}
					obsVal := decodeInt64(w.Value)
					if w.Version > 0 {
						lastVer[ki] = w.Version
					}
					recordOp(porcupine.Operation{
						ClientId: wid,
						Input:    KVInput{Key: k.id, Kind: KVOpPutIfAbsent, Expect: 0, Value: val},
						Call:     call,
						Output:   KVOutput{Applied: w.Applied, Value: obsVal, Version: w.Version},
						Return:   ret,
					})
				} else {
					val := nextVal.Add(1)
					exp := lastVer[ki]
					call := nowNs()
					w, err := q.KV().Put(opCtx, k.ns, k.key, val, queen.TTLSeconds(3600),
						queen.KVWriteOptions{Expect: queen.Expect(exp)})
					ret := nowNs()
					cancelOp()
					if err != nil {
						if isFatalClientErr(err) {
							setFatal(fmt.Errorf("kv cas %s: %w", k.id, err))
							return
						}
						unknownOps.Add(1)
						recordOp(porcupine.Operation{
							ClientId: wid,
							Input:    KVInput{Key: k.id, Kind: KVOpCAS, Expect: exp, Value: val},
							Call:     call,
							Output:   KVOutput{Unknown: true},
							Return:   ret,
						})
						continue
					}
					obsVal := decodeInt64(w.Value)
					if w.Version > 0 {
						lastVer[ki] = w.Version
					}
					recordOp(porcupine.Operation{
						ClientId: wid,
						Input:    KVInput{Key: k.id, Kind: KVOpCAS, Expect: exp, Value: val},
						Call:     call,
						Output:   KVOutput{Applied: w.Applied, Value: obsVal, Version: w.Version},
						Return:   ret,
					})
				}
			}
		}(wid)
	}

	wg.Wait()
	if nemDone != nil {
		rep.Faults = <-nemDone
	}

	healCtx, cancelHeal := context.WithTimeout(ctx, 25*time.Second)
	defer cancelHeal()
	if err := cl.HealAndWaitReady(healCtx); err != nil {
		rep.Err = fmt.Errorf("heal after kv-cas: %w", err)
		rep.Elapsed = time.Since(start)
		return rep
	}
	if fatalErr != nil {
		rep.Err = fatalErr
		rep.Elapsed = time.Since(start)
		return rep
	}

	// Final quiescent Gets on every key so any timed-out commit is observed.
	for _, k := range keys {
		entry, call, ret, err := retryKVGet(healCtx, q, k.ns, k.key, nowNs)
		if err != nil {
			rep.Err = fmt.Errorf("final kv get %s: %w", k.id, err)
			rep.Elapsed = time.Since(start)
			return rep
		}
		var val int64
		if entry.Found {
			val = decodeInt64(entry.Value)
		}
		recordOp(porcupine.Operation{
			ClientId: numWorkers,
			Input:    KVInput{Key: k.id, Kind: KVOpGet},
			Call:     call,
			Output:   KVOutput{Found: entry.Found, Value: val, Version: entry.Version},
			Return:   ret,
		})
	}

	reconciled := ReconcileKVHistory(rawOps)
	rep.TotalOps = len(rawOps)
	rep.UnknownOps = int(unknownOps.Load())
	rep.Elapsed = time.Since(start)

	if len(reconciled) <= len(keys) {
		rep.Err = fmt.Errorf("too few completed KV ops (%d)", len(reconciled))
		return rep
	}

	model := KVCasModel()
	res, info := porcupine.CheckOperationsVerbose(model, reconciled, 15*time.Second)
	if res != porcupine.Ok || opts.VizDir != "" {
		dir := opts.VizDir
		if dir == "" {
			dir = opts.FailDir
		}
		name := fmt.Sprintf("kv-cas_%s_%s", opts.Routing, opts.RunID)
		if p, verr := WriteVisualization(model, info, dir, name); verr == nil {
			rep.VizPaths = append(rep.VizPaths, p)
		}
	}
	if res != porcupine.Ok {
		rep.Err = fmt.Errorf("Porcupine KV-CAS check returned %v (reconciled=%d ops)", res, len(reconciled))
		return rep
	}
	rep.Passed = true
	rep.Detail = fmt.Sprintf("linearizable (%d reconciled ops across 2 groups)", len(reconciled))
	return rep
}

// ---------------------------------------------------------------------------
// Workload 2: Exclusive Locks & Fencing Token Linearizability (Group 0 & 1)
// ---------------------------------------------------------------------------

func RunLocks(ctx context.Context, cl *Cluster, opts WorkloadOptions) WorkloadReport {
	start := time.Now()
	rep := WorkloadReport{Name: "locks", Routing: opts.Routing}

	q, err := cl.NewClient(opts.Routing)
	if err != nil {
		rep.Err = err
		return rep
	}
	defer q.Close(context.Background())

	type lockTarget struct {
		ns      string
		name    string
		id      string
		billing bool
	}
	locks := []lockTarget{
		{ns: "default", name: opts.RunID + "-l0"},
		{ns: "default", name: opts.RunID + "-l1"},
		{ns: "billing", name: opts.RunID + "-l0", billing: true},
		{ns: "billing", name: opts.RunID + "-l1", billing: true},
	}
	for i := range locks {
		locks[i].id = locks[i].ns + "/" + locks[i].name
	}

	// TTL is 60s (> workload duration) so leases never spontaneously expire
	// during the run; any second holder is a real mutual-exclusion bug.
	const lockTTL = 60 * time.Second
	const lockTTLSec = int64(60)

	t0 := time.Now()
	nowNs := func() int64 { return time.Since(t0).Nanoseconds() }

	var (
		mu         sync.Mutex
		rawOps     []porcupine.Operation
		unknownOps atomic.Int64
		ownerSeq   atomic.Int64
		fatalErrMu sync.Mutex
		fatalErr   error
	)
	recordOp := func(op porcupine.Operation) {
		mu.Lock()
		rawOps = append(rawOps, op)
		mu.Unlock()
	}
	setFatal := func(err error) {
		fatalErrMu.Lock()
		if fatalErr == nil {
			fatalErr = err
		}
		fatalErrMu.Unlock()
	}

	sendLock := func(opCtx context.Context, lt lockTarget, op billingLockOp) (queen.LockResult, error) {
		if lt.billing {
			res, status, err := cl.SendBillingLock(opCtx, opts.Routing, op)
			if err != nil && status >= 400 && status < 500 && status != 429 {
				return res, &fatalClientError{err: err}
			}
			return res, err
		}
		var sdkOp queen.LockOp
		switch op.Op {
		case "acquire":
			sdkOp = queen.LockAcquireOp(op.Name, lockTTL).WithOwner(op.Owner)
		case "renew":
			sdkOp = queen.LockRenewOp(op.Name, op.Token, lockTTL).WithOwner(op.Owner)
		case "release":
			sdkOp = queen.LockReleaseOp(op.Name, op.Token)
		case "get":
			sdkOp = queen.LockGetOp(op.Name)
		}
		res, err := q.Locks().Send(opCtx, sdkOp)
		if err != nil && isFatalClientErr(err) {
			return res, &fatalClientError{err: err}
		}
		return res, err
	}

	runCtx, cancelRun := context.WithTimeout(ctx, opts.Duration)
	defer cancelRun()

	var nemDone <-chan FaultStats
	if opts.Faults {
		nemDone = cl.StartNemesis(runCtx, opts.Seed+202)
	}

	const numWorkers = 6
	var wg sync.WaitGroup
	for wid := 0; wid < numWorkers; wid++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(opts.Seed + int64(wid)*6151 + 2))

			for runCtx.Err() == nil {
				lt := locks[rng.Intn(len(locks))]
				if rng.Intn(100) < 25 {
					opCtx, cancelOp := context.WithTimeout(ctx, 4*time.Second)
					call := nowNs()
					res, err := sendLock(opCtx, lt, billingLockOp{Op: "get", Name: lt.name})
					ret := nowNs()
					cancelOp()
					if err != nil {
						if isFatalClientErr(err) {
							setFatal(fmt.Errorf("lock get %s: %w", lt.id, err))
							return
						}
						unknownOps.Add(1)
						recordOp(porcupine.Operation{
							ClientId: wid,
							Input:    LockInput{Lock: lt.id, Kind: LockOpGet},
							Call:     call,
							Output:   LockOutput{Unknown: true},
							Return:   ret,
						})
						continue
					}
					owner, tok := lockGetHolder(res)
					recordOp(porcupine.Operation{
						ClientId: wid,
						Input:    LockInput{Lock: lt.id, Kind: LockOpGet},
						Call:     call,
						Output:   LockOutput{OK: res.Held, Owner: owner, Token: tok},
						Return:   ret,
					})
					continue
				}

				// Acquire -> optional Renew -> Release cycle.
				owner := fmt.Sprintf("w%d-%d", wid, ownerSeq.Add(1))
				var tok int64
				acquired := false

				for attempt := 0; attempt < 2 && !acquired; attempt++ {
					opCtx, cancelOp := context.WithTimeout(ctx, 4*time.Second)
					call := nowNs()
					res, err := sendLock(opCtx, lt, billingLockOp{
						Op:         "acquire",
						Name:       lt.name,
						Owner:      owner,
						TTLSeconds: lockTTLSec,
					})
					ret := nowNs()
					cancelOp()
					if err != nil {
						if isFatalClientErr(err) {
							setFatal(fmt.Errorf("lock acquire %s: %w", lt.id, err))
							return
						}
						unknownOps.Add(1)
						recordOp(porcupine.Operation{
							ClientId: wid,
							Input:    LockInput{Lock: lt.id, Kind: LockOpAcquire, Owner: owner},
							Call:     call,
							Output:   LockOutput{Unknown: true},
							Return:   ret,
						})
						if runCtx.Err() != nil {
							break
						}
						time.Sleep(150 * time.Millisecond)
						continue // idempotent retry with same owner!
					}
					recordOp(porcupine.Operation{
						ClientId: wid,
						Input:    LockInput{Lock: lt.id, Kind: LockOpAcquire, Owner: owner},
						Call:     call,
						Output:   LockOutput{OK: res.Acquired, Already: res.Already, Token: res.Token},
						Return:   ret,
					})
					if res.Acquired {
						acquired = true
						tok = res.Token
					}
					break
				}
				if !acquired {
					continue
				}

				// Hold briefly, optionally renew once.
				time.Sleep(time.Duration(5+rng.Intn(20)) * time.Millisecond)
				if rng.Intn(100) < 55 {
					opCtx, cancelOp := context.WithTimeout(ctx, 4*time.Second)
					call := nowNs()
					res, err := sendLock(opCtx, lt, billingLockOp{
						Op:         "renew",
						Name:       lt.name,
						Owner:      owner,
						Token:      tok,
						TTLSeconds: lockTTLSec,
					})
					ret := nowNs()
					cancelOp()
					if err != nil {
						if isFatalClientErr(err) {
							setFatal(fmt.Errorf("lock renew %s: %w", lt.id, err))
							return
						}
						unknownOps.Add(1)
						recordOp(porcupine.Operation{
							ClientId: wid,
							Input:    LockInput{Lock: lt.id, Kind: LockOpRenew, Owner: owner, Token: tok},
							Call:     call,
							Output:   LockOutput{Unknown: true},
							Return:   ret,
						})
						// Probe current token via Get so we release the actual current token.
						gCtx, cancelG := context.WithTimeout(ctx, 4*time.Second)
						gCall := nowNs()
						gRes, gErr := sendLock(gCtx, lt, billingLockOp{Op: "get", Name: lt.name})
						gRet := nowNs()
						cancelG()
						if gErr == nil {
							gOwner, gTok := lockGetHolder(gRes)
							recordOp(porcupine.Operation{
								ClientId: wid,
								Input:    LockInput{Lock: lt.id, Kind: LockOpGet},
								Call:     gCall,
								Output:   LockOutput{OK: gRes.Held, Owner: gOwner, Token: gTok},
								Return:   gRet,
							})
							if gRes.Held && gOwner == owner && gTok > tok {
								tok = gTok
							}
						}
					} else {
						recordOp(porcupine.Operation{
							ClientId: wid,
							Input:    LockInput{Lock: lt.id, Kind: LockOpRenew, Owner: owner, Token: tok},
							Call:     call,
							Output:   LockOutput{OK: res.Renewed, Token: res.Token},
							Return:   ret,
						})
						if res.Renewed && res.Token > 0 {
							tok = res.Token
						}
					}
				}

				// Release (retry once on transport error so locks don't stay stuck for 60s).
				for attempt := 0; attempt < 2; attempt++ {
					opCtx, cancelOp := context.WithTimeout(ctx, 4*time.Second)
					call := nowNs()
					res, err := sendLock(opCtx, lt, billingLockOp{
						Op:    "release",
						Name:  lt.name,
						Token: tok,
					})
					ret := nowNs()
					cancelOp()
					if err != nil {
						if isFatalClientErr(err) {
							setFatal(fmt.Errorf("lock release %s: %w", lt.id, err))
							return
						}
						unknownOps.Add(1)
						recordOp(porcupine.Operation{
							ClientId: wid,
							Input:    LockInput{Lock: lt.id, Kind: LockOpRelease, Token: tok},
							Call:     call,
							Output:   LockOutput{Unknown: true},
							Return:   ret,
						})
						time.Sleep(150 * time.Millisecond)
						continue
					}
					recordOp(porcupine.Operation{
						ClientId: wid,
						Input:    LockInput{Lock: lt.id, Kind: LockOpRelease, Token: tok},
						Call:     call,
						Output:   LockOutput{OK: res.Released},
						Return:   ret,
					})
					break
				}
			}
		}(wid)
	}

	wg.Wait()
	if nemDone != nil {
		rep.Faults = <-nemDone
	}

	healCtx, cancelHeal := context.WithTimeout(ctx, 25*time.Second)
	defer cancelHeal()
	if err := cl.HealAndWaitReady(healCtx); err != nil {
		rep.Err = fmt.Errorf("heal after locks: %w", err)
		rep.Elapsed = time.Since(start)
		return rep
	}
	if fatalErr != nil {
		rep.Err = fatalErr
		rep.Elapsed = time.Since(start)
		return rep
	}

	// Final quiescent Get on every lock.
	for _, lt := range locks {
		var res queen.LockResult
		var call, ret int64
		var gerr error
		for attempt := 0; attempt < 15; attempt++ {
			opCtx, cancelOp := context.WithTimeout(healCtx, 3*time.Second)
			call = nowNs()
			res, gerr = sendLock(opCtx, lt, billingLockOp{Op: "get", Name: lt.name})
			ret = nowNs()
			cancelOp()
			if gerr == nil {
				break
			}
			time.Sleep(200 * time.Millisecond)
		}
		if gerr != nil {
			rep.Err = fmt.Errorf("final lock get %s: %w", lt.id, gerr)
			rep.Elapsed = time.Since(start)
			return rep
		}
		owner, tok := lockGetHolder(res)
		recordOp(porcupine.Operation{
			ClientId: numWorkers,
			Input:    LockInput{Lock: lt.id, Kind: LockOpGet},
			Call:     call,
			Output:   LockOutput{OK: res.Held, Owner: owner, Token: tok},
			Return:   ret,
		})
	}

	reconciled := ReconcileLockHistory(rawOps)
	rep.TotalOps = len(rawOps)
	rep.UnknownOps = int(unknownOps.Load())
	rep.Elapsed = time.Since(start)

	if len(reconciled) <= len(locks) {
		rep.Err = fmt.Errorf("too few completed lock ops (%d)", len(reconciled))
		return rep
	}

	model := LockModel()
	res, info := porcupine.CheckOperationsVerbose(model, reconciled, 15*time.Second)
	if res != porcupine.Ok || opts.VizDir != "" {
		dir := opts.VizDir
		if dir == "" {
			dir = opts.FailDir
		}
		name := fmt.Sprintf("locks_%s_%s", opts.Routing, opts.RunID)
		if p, verr := WriteVisualization(model, info, dir, name); verr == nil {
			rep.VizPaths = append(rep.VizPaths, p)
		}
	}
	if res != porcupine.Ok {
		rep.Err = fmt.Errorf("Porcupine Locks check returned %v (reconciled=%d ops)", res, len(reconciled))
		return rep
	}
	rep.Passed = true
	rep.Detail = fmt.Sprintf("linearizable (%d reconciled ops across default & billing)", len(reconciled))
	return rep
}

func lockGetHolder(res queen.LockResult) (string, int64) {
	if !res.Held {
		return "", 0
	}
	if len(res.Holders) > 0 {
		return res.Holders[0].Owner, res.Holders[0].Token
	}
	return res.Owner, res.Token
}

// ---------------------------------------------------------------------------
// Workload 3: 2-Group Cross-Namespace Atomic KV Transfers (Porcupine + Sum)
// ---------------------------------------------------------------------------

func RunCrossKV(ctx context.Context, cl *Cluster, opts WorkloadOptions) WorkloadReport {
	start := time.Now()
	rep := WorkloadReport{Name: "cross-kv", Routing: opts.Routing}

	q, err := cl.NewClient(opts.Routing)
	if err != nil {
		rep.Err = err
		return rep
	}
	defer q.Close(context.Background())

	type acctDef struct {
		ns  string
		key string
	}
	accts := [CrossAccounts]acctDef{
		{ns: "core", key: opts.RunID + "-a0"},
		{ns: "core", key: opts.RunID + "-a1"},
		{ns: "billing", key: opts.RunID + "-b0"},
		{ns: "billing", key: opts.RunID + "-b1"},
	}

	const initialPerAcct = int64(100)
	const expectedTotal = initialPerAcct * CrossAccounts

	// Initialize all 4 accounts to 100.
	initCtx, cancelInit := context.WithTimeout(ctx, 15*time.Second)
	defer cancelInit()
	for _, a := range accts {
		var werr error
		for attempt := 0; attempt < 10; attempt++ {
			_, werr = q.KV().Put(initCtx, a.ns, a.key, initialPerAcct, queen.TTLSeconds(3600))
			if werr == nil {
				break
			}
			time.Sleep(200 * time.Millisecond)
		}
		if werr != nil {
			rep.Err = fmt.Errorf("init %s/%s: %w", a.ns, a.key, werr)
			rep.Elapsed = time.Since(start)
			return rep
		}
	}

	// Run short windows (~3.5s each, 4 workers, capped at ~80 ops/window) so
	// Porcupine's multi-key solver stays fast (milliseconds) and every window
	// checks quiescent balance conservation + resolver settlement.
	numWindows := int(opts.Duration / (3500 * time.Millisecond))
	if numWindows < 2 {
		numWindows = 2
	}
	if numWindows > 5 {
		numWindows = 5
	}
	winDur := opts.Duration / time.Duration(numWindows)
	if winDur < 2*time.Second {
		winDur = 2 * time.Second
	}

	totalCommitted := 0
	for w := 0; w < numWindows; w++ {
		if ctx.Err() != nil {
			rep.Err = ctx.Err()
			rep.Elapsed = time.Since(start)
			return rep
		}

		// Read quiescent start state for this window.
		var initBal, initVer [CrossAccounts]int64
		readCtx, cancelRead := context.WithTimeout(ctx, 15*time.Second)
		for i, a := range accts {
			e, _, _, gerr := retryKVGet(readCtx, q, a.ns, a.key, func() int64 { return 0 })
			if gerr != nil || !e.Found {
				cancelRead()
				rep.Err = fmt.Errorf("window %d init read %s/%s: found=%v err=%v", w, a.ns, a.key, e.Found, gerr)
				rep.Elapsed = time.Since(start)
				return rep
			}
			initBal[i] = decodeInt64(e.Value)
			initVer[i] = e.Version
		}
		cancelRead()

		if sum4(initBal) != expectedTotal {
			rep.Err = fmt.Errorf("window %d pre-check conservation violation: balances=%v sum=%d want=%d",
				w, initBal, sum4(initBal), expectedTotal)
			rep.Elapsed = time.Since(start)
			return rep
		}

		t0 := time.Now()
		nowNs := func() int64 { return time.Since(t0).Nanoseconds() }

		var (
			mu         sync.Mutex
			winOps     []porcupine.Operation
			winUnknown atomic.Int64
			winCount   atomic.Int64
			winCommits atomic.Int64
			fatalErrMu sync.Mutex
			fatalErr   error
		)
		recordOp := func(op porcupine.Operation) {
			mu.Lock()
			winOps = append(winOps, op)
			mu.Unlock()
		}
		setFatal := func(err error) {
			fatalErrMu.Lock()
			if fatalErr == nil {
				fatalErr = err
			}
			fatalErrMu.Unlock()
		}

		winCtx, cancelWin := context.WithTimeout(ctx, winDur)
		var nemDone <-chan FaultStats
		if opts.Faults {
			nemDone = cl.StartNemesis(winCtx, opts.Seed+303+int64(w)*31)
		}

		const numWorkers = 4
		const maxOpsPerWindow = 90
		// The window's ops are spread over the whole window: unpaced, the 90
		// ops of a window took under a second on a laptop, before the
		// nemesis (started with the window) had faulted anything (CI replay
		// 2026-12-18: kills=0 pauses=0 in every cross-kv run). The history
		// stays at most 90 ops a window, so the solver stays fast.
		pace := winDur * numWorkers / maxOpsPerWindow
		var wg sync.WaitGroup
		for wid := 0; wid < numWorkers; wid++ {
			wg.Add(1)
			go func(wid int) {
				defer wg.Done()
				rng := rand.New(rand.NewSource(opts.Seed + int64(w)*9973 + int64(wid)*3571 + 3))

				for winCtx.Err() == nil && winCount.Load() < maxOpsPerWindow {
					sleepCtx(winCtx, time.Duration(rng.Int63n(int64(2*pace)+1)))
					if winCtx.Err() != nil {
						break
					}
					if rng.Intn(100) < 35 {
						// Single-group reader probing for torn 2PC reads.
						ai := rng.Intn(CrossAccounts)
						a := accts[ai]
						opCtx, cancelOp := context.WithTimeout(ctx, 4*time.Second)
						call := nowNs()
						e, err := q.KV().Get(opCtx, a.ns, a.key)
						ret := nowNs()
						cancelOp()
						if err != nil {
							if isFatalClientErr(err) {
								setFatal(fmt.Errorf("cross-kv get %s/%s: %w", a.ns, a.key, err))
								return
							}
							winUnknown.Add(1)
							recordOp(porcupine.Operation{
								ClientId: wid,
								Input:    CrossInput{Kind: CrossOpGet, Src: ai},
								Call:     call,
								Output:   CrossOutput{Unknown: true},
								Return:   ret,
							})
							continue
						}
						winCount.Add(1)
						recordOp(porcupine.Operation{
							ClientId: wid,
							Input:    CrossInput{Kind: CrossOpGet, Src: ai},
							Call:     call,
							Output:   CrossOutput{Balance: decodeInt64(e.Value), Version: e.Version},
							Return:   ret,
						})
						continue
					}

					// Cross-group atomic transfer: always Group 0 (0,1) <-> Group 1 (2,3).
					g0 := rng.Intn(2)
					g1 := 2 + rng.Intn(2)
					src, dst := g0, g1
					if rng.Intn(2) == 1 {
						src, dst = g1, g0
					}

					// Read both endpoints (also recorded as linearizable Gets!).
					srcCtx, cancelSrc := context.WithTimeout(ctx, 3*time.Second)
					sCall := nowNs()
					srcE, errS := q.KV().Get(srcCtx, accts[src].ns, accts[src].key)
					sRet := nowNs()
					cancelSrc()
					if errS != nil || !srcE.Found {
						if errS != nil && isFatalClientErr(errS) {
							setFatal(fmt.Errorf("cross-kv read src: %w", errS))
							return
						}
						continue
					}
					srcBal := decodeInt64(srcE.Value)
					recordOp(porcupine.Operation{
						ClientId: wid,
						Input:    CrossInput{Kind: CrossOpGet, Src: src},
						Call:     sCall,
						Output:   CrossOutput{Balance: srcBal, Version: srcE.Version},
						Return:   sRet,
					})

					dstCtx, cancelDst := context.WithTimeout(ctx, 3*time.Second)
					dCall := nowNs()
					dstE, errD := q.KV().Get(dstCtx, accts[dst].ns, accts[dst].key)
					dRet := nowNs()
					cancelDst()
					if errD != nil || !dstE.Found {
						if errD != nil && isFatalClientErr(errD) {
							setFatal(fmt.Errorf("cross-kv read dst: %w", errD))
							return
						}
						continue
					}
					dstBal := decodeInt64(dstE.Value)
					recordOp(porcupine.Operation{
						ClientId: wid,
						Input:    CrossInput{Kind: CrossOpGet, Src: dst},
						Call:     dCall,
						Output:   CrossOutput{Balance: dstBal, Version: dstE.Version},
						Return:   dRet,
					})

					delta := int64(1 + rng.Intn(10))
					txCtx, cancelTx := context.WithTimeout(ctx, 5*time.Second)
					call := nowNs()
					resp, err := q.Transaction().KV(
						queen.KVPutOp(accts[src].ns, accts[src].key, srcBal-delta, queen.TTLSeconds(3600),
							queen.KVWriteOptions{Expect: queen.Expect(srcE.Version), Required: true}),
						queen.KVPutOp(accts[dst].ns, accts[dst].key, dstBal+delta, queen.TTLSeconds(3600),
							queen.KVWriteOptions{Expect: queen.Expect(dstE.Version), Required: true}),
					).Commit(txCtx)
					ret := nowNs()
					cancelTx()
					winCount.Add(1)

					in := CrossInput{
						Kind:      CrossOpTransfer,
						Src:       src,
						Dst:       dst,
						Delta:     delta,
						ExpectSrc: srcE.Version,
						ExpectDst: dstE.Version,
					}

					if err == nil && resp != nil && resp.Success {
						newSrcVer, newDstVer := extractTransferVersions(resp, accts[src].key, accts[dst].key)
						if newSrcVer > 0 && newDstVer > 0 {
							winCommits.Add(1)
							recordOp(porcupine.Operation{
								ClientId: wid,
								Input:    in,
								Call:     call,
								Output: CrossOutput{
									Committed: true,
									NewSrcVer: newSrcVer,
									NewDstVer: newDstVer,
								},
								Return: ret,
							})
						} else {
							// Committed, but one group's CrossFinish returned pending:true
							// (resolver will finish it); reconcile via subsequent Gets.
							winUnknown.Add(1)
							recordOp(porcupine.Operation{
								ClientId: wid,
								Input:    in,
								Call:     call,
								Output:   CrossOutput{Unknown: true},
								Return:   ret,
							})
						}
					} else if resp != nil && !resp.Success && isDefiniteAbortReason(resp.Reason) {
						recordOp(porcupine.Operation{
							ClientId: wid,
							Input:    in,
							Call:     call,
							Output:   CrossOutput{Committed: false},
							Return:   ret,
						})
					} else {
						if err != nil && isFatalClientErr(err) && (resp == nil || !isDefiniteAbortReason(resp.Reason)) {
							setFatal(fmt.Errorf("cross-kv transfer: %w", err))
							return
						}
						winUnknown.Add(1)
						recordOp(porcupine.Operation{
							ClientId: wid,
							Input:    in,
							Call:     call,
							Output:   CrossOutput{Unknown: true},
							Return:   ret,
						})
					}
				}
			}(wid)
		}
		wg.Wait()
		cancelWin()
		if nemDone != nil {
			fs := <-nemDone
			rep.Faults.Kills += fs.Kills
			rep.Faults.Pauses += fs.Pauses
			rep.Faults.Handoffs += fs.Handoffs
			rep.Faults.NetDrops += fs.NetDrops
			rep.Faults.NetDelay += fs.NetDelay
		}

		healCtx, cancelHeal := context.WithTimeout(ctx, 35*time.Second)
		if err := cl.HealAndWaitReady(healCtx); err != nil {
			cancelHeal()
			rep.Err = fmt.Errorf("window %d heal: %w", w, err)
			rep.Elapsed = time.Since(start)
			return rep
		}
		if fatalErr != nil {
			cancelHeal()
			rep.Err = fatalErr
			rep.Elapsed = time.Since(start)
			return rep
		}

		// Settle: poll final quiescent Gets on all 4 accounts (waits for resolver
		// to clear any held keys from interrupted 2PC steps).
		var finalBal [CrossAccounts]int64
		for i, a := range accts {
			e, call, ret, gerr := retryKVGet(healCtx, q, a.ns, a.key, nowNs)
			if gerr != nil || !e.Found {
				cancelHeal()
				rep.Err = fmt.Errorf("window %d final get %s/%s: found=%v err=%v", w, a.ns, a.key, e.Found, gerr)
				rep.Elapsed = time.Since(start)
				return rep
			}
			bal := decodeInt64(e.Value)
			finalBal[i] = bal
			recordOp(porcupine.Operation{
				ClientId: numWorkers,
				Input:    CrossInput{Kind: CrossOpGet, Src: i},
				Call:     call,
				Output:   CrossOutput{Balance: bal, Version: e.Version},
				Return:   ret,
			})
		}
		cancelHeal()

		rep.TotalOps += len(winOps)
		rep.UnknownOps += int(winUnknown.Load())
		totalCommitted += int(winCommits.Load())

		if sum4(finalBal) != expectedTotal {
			rep.Err = fmt.Errorf("window %d CONSERVATION VIOLATION: balances=%v sum=%d want=%d",
				w, finalBal, sum4(finalBal), expectedTotal)
			rep.Elapsed = time.Since(start)
			return rep
		}

		reconciled := ReconcileCrossHistory(winOps, initBal, initVer)
		model := CrossKVTransferModel(initBal, initVer)
		res, info := porcupine.CheckOperationsVerbose(model, reconciled, 15*time.Second)
		if res != porcupine.Ok || opts.VizDir != "" {
			dir := opts.VizDir
			if dir == "" {
				dir = opts.FailDir
			}
			name := fmt.Sprintf("cross-kv_w%d_%s_%s", w, opts.Routing, opts.RunID)
			if p, verr := WriteVisualization(model, info, dir, name); verr == nil {
				rep.VizPaths = append(rep.VizPaths, p)
			}
		}
		if res != porcupine.Ok {
			rep.Err = fmt.Errorf("window %d Porcupine Cross-KV check returned %v (reconciled=%d ops)",
				w, res, len(reconciled))
			rep.Elapsed = time.Since(start)
			return rep
		}
	}

	// Verify zero leaked queen-cross p/* and h/* rows on Group 0 AND perform a
	// canary CAS write on both groups to prove zero leaked h/* holds on Group 1.
	settleCtx, cancelSettle := context.WithTimeout(ctx, 25*time.Second)
	defer cancelSettle()
	if err := waitCrossRowsClear(settleCtx, q); err != nil {
		rep.Err = fmt.Errorf("cross-kv leftover queen-cross rows: %w", err)
		rep.Elapsed = time.Since(start)
		return rep
	}
	for _, idx := range []int{0, 2} {
		a := accts[idx]
		e, _, _, err := retryKVGet(settleCtx, q, a.ns, a.key, func() int64 { return 0 })
		if err != nil {
			rep.Err = fmt.Errorf("canary get %s/%s: %w", a.ns, a.key, err)
			rep.Elapsed = time.Since(start)
			return rep
		}
		w, err := q.KV().Put(settleCtx, a.ns, a.key, decodeInt64(e.Value), queen.TTLSeconds(3600),
			queen.KVWriteOptions{Expect: queen.Expect(e.Version)})
		if err != nil || !w.Applied {
			rep.Err = fmt.Errorf("canary CAS on %s/%s blocked/failed (possible leaked hold): applied=%v err=%v",
				a.ns, a.key, w.Applied, err)
			rep.Elapsed = time.Since(start)
			return rep
		}
	}

	rep.Passed = true
	rep.Elapsed = time.Since(start)
	rep.Detail = fmt.Sprintf("linearizable + sum==%d across %d windows (%d explicit 2PC commits, 0 leaked holds)",
		expectedTotal, numWindows, totalCommitted)
	return rep
}

func extractTransferVersions(resp *queen.TransactionResponse, srcKey, dstKey string) (int64, int64) {
	var srcVer, dstVer int64
	for _, r := range resp.KV {
		if r.Key == srcKey && r.Version > 0 {
			srcVer = r.Version
		} else if r.Key == dstKey && r.Version > 0 {
			dstVer = r.Version
		}
	}
	// Fallback by index if key wasn't echoed.
	if (srcVer == 0 || dstVer == 0) && len(resp.KV) >= 2 {
		if srcVer == 0 {
			srcVer = resp.KV[0].Version
		}
		if dstVer == 0 {
			dstVer = resp.KV[1].Version
		}
	}
	return srcVer, dstVer
}

func sum4(b [CrossAccounts]int64) int64 {
	return b[0] + b[1] + b[2] + b[3]
}

// ---------------------------------------------------------------------------
// Workload 4: High-Concurrency 2-Group Ack (Group 1) -> Push + KV (Group 0)
// ---------------------------------------------------------------------------

func RunCrossAckPushKV(ctx context.Context, cl *Cluster, opts WorkloadOptions) WorkloadReport {
	start := time.Now()
	rep := WorkloadReport{Name: "cross-ack-push-kv", Routing: opts.Routing}

	q, err := cl.NewClient(opts.Routing)
	if err != nil {
		rep.Err = err
		return rep
	}
	defer q.Close(context.Background())

	qIn := "chaos-in-" + opts.RunID
	qOut := "chaos-out-" + opts.RunID
	ledgerPrefix := "ledger-" + opts.RunID + "/"
	partitions := []string{"p0", "p1", "p2", "p3"}

	totalMsgs := 80
	if opts.Duration > 15*time.Second {
		totalMsgs = 120
	}

	setupCtx, cancelSetup := context.WithTimeout(ctx, 20*time.Second)
	defer cancelSetup()

	// Create qIn in billing (Group 1) with a short 2s lease so killed/paused
	// workers trigger genuine redelivery races against 2PC commits.
	if _, err := cl.admin.Queue(qIn).Namespace("billing").Config(queen.QueueConfig{
		LeaseTime:        2,
		RetryLimit:       100,
		RetryDelayMillis: 100,
	}).Create().Execute(setupCtx); err != nil {
		rep.Err = fmt.Errorf("create %s in billing: %w", qIn, err)
		rep.Elapsed = time.Since(start)
		return rep
	}
	if _, err := cl.admin.Queue(qOut).Config(queen.QueueConfig{
		LeaseTime: 30,
	}).Create().Execute(setupCtx); err != nil {
		rep.Err = fmt.Errorf("create %s in default: %w", qOut, err)
		rep.Elapsed = time.Since(start)
		return rep
	}

	// Push N messages evenly across 4 partitions so up to 4 cross-group 2PC
	// ack+push+KV steps run in parallel.
	byPart := make([][]queen.PushItem, len(partitions))
	for i := 0; i < totalMsgs; i++ {
		pi := i % len(partitions)
		byPart[pi] = append(byPart[pi], queen.PushItem{
			Partition:     partitions[pi],
			Payload:       map[string]interface{}{"seq": i},
			TransactionID: fmt.Sprintf("in-%s-%04d", opts.RunID, i),
		})
	}
	for pi, part := range partitions {
		if len(byPart[pi]) == 0 {
			continue
		}
		if _, err := cl.admin.Queue(qIn).Partition(part).Push(byPart[pi]).Execute(setupCtx); err != nil {
			rep.Err = fmt.Errorf("seed push %s/%s: %w", qIn, part, err)
			rep.Elapsed = time.Since(start)
			return rep
		}
	}

	var (
		mu             sync.Mutex
		committedSeqs  = make(map[int]bool)
		redeliveryErrs []string
		opsCount       atomic.Int64
		unknownOps     atomic.Int64
		commitsCount   atomic.Int64
	)

	runCtx, cancelRun := context.WithTimeout(ctx, opts.Duration)
	defer cancelRun()

	var nemDone <-chan FaultStats
	if opts.Faults {
		nemDone = cl.StartNemesis(runCtx, opts.Seed+404)
	}

	const numWorkers = 6
	var wg sync.WaitGroup
	for wid := 0; wid < numWorkers; wid++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			for runCtx.Err() == nil {
				popCtx, cancelPop := context.WithTimeout(ctx, 3*time.Second)
				msgs, err := q.Queue(qIn).Batch(1).Partitions(1).Wait(false).Pop(popCtx)
				cancelPop()
				if err != nil {
					unknownOps.Add(1)
					time.Sleep(100 * time.Millisecond)
					continue
				}
				if len(msgs) == 0 {
					// Check if all messages are explicitly committed; otherwise sleep briefly
					// waiting for 2s leases on faulted workers to expire.
					mu.Lock()
					done := len(committedSeqs) >= totalMsgs
					mu.Unlock()
					if done {
						time.Sleep(80 * time.Millisecond)
					} else {
						time.Sleep(120 * time.Millisecond)
					}
					continue
				}

				for _, m := range msgs {
					seq, ok := extractSeq(m.Data)
					if !ok {
						mu.Lock()
						redeliveryErrs = append(redeliveryErrs, fmt.Sprintf("corrupt payload in %s: %v", qIn, m.Data))
						mu.Unlock()
						continue
					}
					mu.Lock()
					alreadyCommitted := committedSeqs[seq]
					mu.Unlock()
					if alreadyCommitted {
						mu.Lock()
						redeliveryErrs = append(redeliveryErrs,
							fmt.Sprintf("REDELIVERED COMMITTED ACK: seq=%d partition=%s txnId=%s", seq, m.Partition, m.TransactionID))
						mu.Unlock()
					}

					part := m.Partition
					if part == "" {
						part = partitions[seq%len(partitions)]
					}
					txCtx, cancelTx := context.WithTimeout(ctx, 5*time.Second)
					resp, err := q.Transaction().
						Ack(m, "completed", queen.AckOptions{}).
						Queue(qOut).Partition(part).Push(queen.PushItem{
						Payload:       map[string]interface{}{"seq": seq},
						TransactionID: fmt.Sprintf("out-%s-%04d", opts.RunID, seq),
					}).
						KV(queen.KVPutOp("core", fmt.Sprintf("%sm-%04d", ledgerPrefix, seq), seq,
							queen.TTLSeconds(3600), queen.KVWriteOptions{Expect: queen.Expect(0), Required: true})).
						Commit(txCtx)
					cancelTx()
					opsCount.Add(1)

					if err == nil && resp != nil && resp.Success {
						commitsCount.Add(1)
						mu.Lock()
						committedSeqs[seq] = true
						mu.Unlock()
					} else if resp == nil || !isDefiniteAbortReason(resp.Reason) {
						unknownOps.Add(1)
					}
				}
			}
		}(wid)
	}

	wg.Wait()
	if nemDone != nil {
		rep.Faults = <-nemDone
	}

	rep.TotalOps = int(opsCount.Load())
	rep.UnknownOps = int(unknownOps.Load())

	healCtx, cancelHeal := context.WithTimeout(ctx, 30*time.Second)
	defer cancelHeal()
	if err := cl.HealAndWaitReady(healCtx); err != nil {
		rep.Err = fmt.Errorf("heal after cross-ack-push-kv: %w", err)
		rep.Elapsed = time.Since(start)
		return rep
	}

	// Wait for resolver to finish any pending cross-group steps AND for 2s leases
	// on qIn to expire so draining qIn sees every truly unacked message.
	if err := waitCrossRowsClear(healCtx, q); err != nil {
		rep.Err = fmt.Errorf("leftover queen-cross rows after cross-ack-push-kv: %w", err)
		rep.Elapsed = time.Since(start)
		return rep
	}
	time.Sleep(2600 * time.Millisecond)

	// Drain qOut (Group 0) with CommitOnDelivery(true).
	outSeqs, outDups, err := drainQueueSeqs(healCtx, q, qOut)
	if err != nil {
		rep.Err = fmt.Errorf("drain %s: %w", qOut, err)
		rep.Elapsed = time.Since(start)
		return rep
	}

	// List all KV ledger rows in core (Group 0).
	kvSeqs, err := listLedgerSeqs(healCtx, q, "core", ledgerPrefix)
	if err != nil {
		rep.Err = fmt.Errorf("list KV ledger %s: %w", ledgerPrefix, err)
		rep.Elapsed = time.Since(start)
		return rep
	}

	// Drain remaining unacked messages from qIn (Group 1) with CommitOnDelivery(true).
	remSeqs, remDups, err := drainQueueSeqs(healCtx, q, qIn)
	if err != nil {
		rep.Err = fmt.Errorf("drain remaining %s: %w", qIn, err)
		rep.Elapsed = time.Since(start)
		return rep
	}

	// Check all 6 invariants!
	var violations []string
	if len(redeliveryErrs) > 0 {
		violations = append(violations, fmt.Sprintf("redelivered committed acks (%d): %s", len(redeliveryErrs), redeliveryErrs[0]))
	}
	if len(outDups) > 0 {
		violations = append(violations, fmt.Sprintf("duplicate seqs in %s: %v", qOut, outDups))
	}
	if len(remDups) > 0 {
		violations = append(violations, fmt.Sprintf("duplicate seqs in %s: %v", qIn, remDups))
	}
	// outSeqs == kvSeqs
	for s := range outSeqs {
		if !kvSeqs[s] {
			violations = append(violations, fmt.Sprintf("TORN COMMIT: seq %d in %s but missing from KV ledger", s, qOut))
		}
	}
	for s := range kvSeqs {
		if !outSeqs[s] {
			violations = append(violations, fmt.Sprintf("TORN COMMIT: seq %d in KV ledger but missing from %s", s, qOut))
		}
	}
	// Every explicitly committed ack must be in outSeqs.
	for s := range committedSeqs {
		if !outSeqs[s] {
			violations = append(violations, fmt.Sprintf("LOST COMMIT: seq %d explicitly committed but missing from %s", s, qOut))
		}
	}
	// outSeqs ∩ remSeqs == ∅ and outSeqs ∪ remSeqs == {0..N-1}.
	for i := 0; i < totalMsgs; i++ {
		inOut := outSeqs[i]
		inRem := remSeqs[i]
		if inOut && inRem {
			violations = append(violations, fmt.Sprintf("DOUBLE STATE: seq %d in BOTH %s and remaining %s", i, qOut, qIn))
		}
		if !inOut && !inRem {
			violations = append(violations, fmt.Sprintf("LOST MESSAGE: seq %d in NEITHER %s nor remaining %s", i, qOut, qIn))
		}
	}
	if len(outSeqs) == 0 {
		violations = append(violations, "0 cross-group ack+push+KV transactions committed")
	}

	// Canary push/pop/ack on every partition of qIn (Group 1) to verify ZERO
	// leaked `a/<pid>/<group>` cursor pins on Group 1!
	for _, part := range partitions {
		if err := canaryPushPopAck(healCtx, q, qIn, part, opts.RunID); err != nil {
			violations = append(violations, fmt.Sprintf("canary on %s/%s failed (possible leaked cursor pin): %v", qIn, part, err))
		}
	}

	rep.Elapsed = time.Since(start)
	if len(violations) > 0 {
		if len(violations) > 5 {
			violations = append(violations[:5], fmt.Sprintf("... (%d total violations)", len(violations)))
		}
		rep.Err = fmt.Errorf("invariants violated: %s", strings.Join(violations, "; "))
		return rep
	}

	rep.Passed = true
	rep.Detail = fmt.Sprintf("committed=%d remaining=%d total=%d (1:1:1 ack/push/kv, 0 dupes, 0 leaked pins)",
		len(outSeqs), len(remSeqs), totalMsgs)
	return rep
}

func drainQueueSeqs(ctx context.Context, q *queen.Queen, queueName string) (map[int]bool, []int, error) {
	seen := make(map[int]bool)
	var dups []int
	emptyStreak := 0
	for emptyStreak < 3 {
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		popCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
		msgs, err := q.Queue(queueName).Batch(50).Partitions(8).CommitOnDelivery(true).Wait(false).Pop(popCtx)
		cancel()
		if err != nil {
			time.Sleep(200 * time.Millisecond)
			continue
		}
		if len(msgs) == 0 {
			emptyStreak++
			time.Sleep(150 * time.Millisecond)
			continue
		}
		emptyStreak = 0
		for _, m := range msgs {
			seq, ok := extractSeq(m.Data)
			if !ok {
				return nil, nil, fmt.Errorf("unparseable message payload in %s: %v", queueName, m.Data)
			}
			if seen[seq] {
				dups = append(dups, seq)
			}
			seen[seq] = true
		}
	}
	sort.Ints(dups)
	return seen, dups, nil
}

func listLedgerSeqs(ctx context.Context, q *queen.Queen, ns, prefix string) (map[int]bool, error) {
	seqs := make(map[int]bool)
	after := ""
	for {
		var page queen.KVPage
		var err error
		for attempt := 0; attempt < 10; attempt++ {
			opCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
			page, err = q.KV().GetPrefix(opCtx, ns, prefix, queen.KVPrefixOptions{After: after, Limit: 200})
			cancel()
			if err == nil {
				break
			}
			time.Sleep(200 * time.Millisecond)
		}
		if err != nil {
			return nil, err
		}
		for _, row := range page.Rows {
			seqs[int(decodeInt64(row.Value))] = true
		}
		if !page.Truncated || page.NextAfter == "" {
			break
		}
		after = page.NextAfter
	}
	return seqs, nil
}

func canaryPushPopAck(ctx context.Context, q *queen.Queen, queueName, part, runID string) error {
	tid := fmt.Sprintf("canary-%s-%s", runID, part)
	if _, err := q.Queue(queueName).Partition(part).Push([]queen.PushItem{{
		Partition:     part,
		Payload:       map[string]interface{}{"canary": part},
		TransactionID: tid,
	}}).Execute(ctx); err != nil {
		return fmt.Errorf("push: %w", err)
	}
	var msg *queen.Message
	for attempt := 0; attempt < 15; attempt++ {
		msgs, err := q.Queue(queueName).Partition(part).Batch(1).Wait(false).Pop(ctx)
		if err == nil && len(msgs) > 0 {
			msg = msgs[0]
			break
		}
		time.Sleep(150 * time.Millisecond)
	}
	if msg == nil {
		return fmt.Errorf("pop returned empty (partition cursor may still be pinned)")
	}
	if _, err := q.Ack(ctx, msg, true, queen.AckOptions{}); err != nil {
		return fmt.Errorf("ack: %w", err)
	}
	return nil
}

func waitCrossRowsClear(ctx context.Context, q *queen.Queen) error {
	deadline, has := ctx.Deadline()
	if !has {
		deadline = time.Now().Add(12 * time.Second)
	}
	var leftover []string
	for time.Now().Before(deadline) {
		leftover = nil
		ok := true
		for _, pfx := range []string{"p/", "h/"} {
			opCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			page, err := q.KV().GetPrefix(opCtx, "queen-cross", pfx, queen.KVPrefixOptions{Limit: 50})
			cancel()
			if err != nil {
				ok = false
				break
			}
			for _, row := range page.Rows {
				leftover = append(leftover, row.Key)
			}
		}
		if ok && len(leftover) == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("leftover rows: %v", leftover)
		case <-time.After(300 * time.Millisecond):
		}
	}
	return fmt.Errorf("timed out waiting for queen-cross p/* and h/* to drain; remaining: %v", leftover)
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

type fatalClientError struct{ err error }

func (e *fatalClientError) Error() string { return e.err.Error() }
func (e *fatalClientError) Unwrap() error { return e.err }

func isFatalClientErr(err error) bool {
	if err == nil {
		return false
	}
	var fe *fatalClientError
	if errors.As(err, &fe) {
		return true
	}
	var se *queen.SurfaceError
	if errors.As(err, &se) {
		// 400/401/403/404/413/422 are bugs in our request, not chaos timeouts!
		// 409 (conflict / cross_held) and 429 and 5xx are transient under chaos.
		return se.StatusCode >= 400 && se.StatusCode < 500 &&
			se.StatusCode != 409 && se.StatusCode != 429 && se.StatusCode != 408
	}
	return false
}

func isDefiniteAbortReason(reason string) bool {
	switch reason {
	case queen.ReasonKVPrecondition,
		"cross_vote_no",
		"cross_vote_busy",
		"cross_aborted",
		"cross_held",
		"lease_invalid",
		"lease_expired",
		"lease_mismatch",
		"cursor_pinned",
		"precondition_failed":
		return true
	default:
		return false
	}
}

func retryKVGet(ctx context.Context, q *queen.Queen, ns, key string, nowNs func() int64) (queen.KVEntry, int64, int64, error) {
	var lastErr error
	for attempt := 0; attempt < 80; attempt++ {
		if ctx.Err() != nil {
			return queen.KVEntry{}, 0, 0, fmt.Errorf("%w (last: %v)", ctx.Err(), lastErr)
		}
		opCtx, cancel := context.WithTimeout(ctx, 2500*time.Millisecond)
		call := nowNs()
		e, err := q.KV().Get(opCtx, ns, key)
		ret := nowNs()
		cancel()
		if err == nil {
			return e, call, ret, nil
		}
		lastErr = err
		time.Sleep(250 * time.Millisecond)
	}
	return queen.KVEntry{}, 0, 0, lastErr
}

func decodeInt64(raw json.RawMessage) int64 {
	if len(raw) == 0 {
		return 0
	}
	var v int64
	if err := json.Unmarshal(raw, &v); err == nil {
		return v
	}
	var f float64
	if err := json.Unmarshal(raw, &f); err == nil {
		return int64(f)
	}
	return 0
}

func extractSeq(data interface{}) (int, bool) {
	m, ok := data.(map[string]interface{})
	if !ok {
		return 0, false
	}
	raw, exists := m["seq"]
	if !exists {
		return 0, false
	}
	switch v := raw.(type) {
	case float64:
		return int(v), true
	case int:
		return v, true
	case int64:
		return int(v), true
	case json.Number:
		i, err := v.Int64()
		return int(i), err == nil
	default:
		return 0, false
	}
}

func ensureFailDir(workDir string) string {
	return filepath.Join(workDir, "porcupine-viz")
}
