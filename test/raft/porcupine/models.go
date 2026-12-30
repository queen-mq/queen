package main

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"

	"github.com/anishathalye/porcupine"
)

// ---------------------------------------------------------------------------
// Model 1: KV Compare-And-Set Linearizability (partitioned by ns/key)
// ---------------------------------------------------------------------------
//
// Queen's KV versions come from a group-wide monotonic counter (`kv_version_next`),
// so a key's version strictly increases on every write (`newVer > prevVer`)
// rather than incrementing by 1. Every write in our workload uses an explicit
// `expect` version (0 for create, N>0 for CAS update) and writes a unique
// `(clientID, seq)` value, which also lets us unambiguously resolve timed-out
// writes (see ReconcileKVHistory).

type KVOpKind int

const (
	KVOpGet KVOpKind = iota
	KVOpPutIfAbsent
	KVOpCAS
	KVOpPut
	KVOpDelete
)

type KVInput struct {
	Key    string // "<ns>/<key>"
	Kind   KVOpKind
	Expect int64 // used by KVOpPutIfAbsent (0) and KVOpCAS (>0)
	Value  int64 // unique non-zero value for writes
}

type KVOutput struct {
	Found   bool  // KVOpGet
	Applied bool  // writes/deletes
	Value   int64 // KVOpGet (when Found) or failed-CAS advisory value
	Version int64 // observed or newly assigned version
	Unknown bool  // transport error / timeout (resolved before Porcupine check)
}

type kvRegState struct {
	Exists  bool
	Value   int64
	Version int64 // monotonic floor even across deletes
}

func KVCasModel() porcupine.Model {
	return porcupine.Model{
		Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
			byKey := make(map[string][]porcupine.Operation)
			keys := make([]string, 0)
			for _, op := range history {
				in := op.Input.(KVInput)
				if _, ok := byKey[in.Key]; !ok {
					keys = append(keys, in.Key)
				}
				byKey[in.Key] = append(byKey[in.Key], op)
			}
			sort.Strings(keys)
			parts := make([][]porcupine.Operation, 0, len(keys))
			for _, k := range keys {
				parts = append(parts, byKey[k])
			}
			return parts
		},
		Init: func() interface{} {
			return kvRegState{}
		},
		Step: func(state, input, output interface{}) (bool, interface{}) {
			st := state.(kvRegState)
			in := input.(KVInput)
			out := output.(KVOutput)
			switch in.Kind {
			case KVOpGet:
				if !out.Found {
					return !st.Exists, st
				}
				return st.Exists && out.Value == st.Value && out.Version == st.Version, st
			case KVOpPut:
				if !out.Applied || out.Version <= st.Version {
					return false, st
				}
				return true, kvRegState{Exists: true, Value: in.Value, Version: out.Version}
			case KVOpPutIfAbsent:
				if out.Applied {
					if st.Exists || out.Version <= st.Version {
						return false, st
					}
					return true, kvRegState{Exists: true, Value: in.Value, Version: out.Version}
				}
				if !st.Exists {
					return false, st
				}
				return true, st
			case KVOpCAS:
				if out.Applied {
					if !st.Exists || st.Version != in.Expect || out.Version <= st.Version {
						return false, st
					}
					return true, kvRegState{Exists: true, Value: in.Value, Version: out.Version}
				}
				if st.Exists && st.Version == in.Expect {
					return false, st
				}
				return true, st
			case KVOpDelete:
				if out.Applied != st.Exists {
					return false, st
				}
				return true, kvRegState{Exists: false, Value: 0, Version: st.Version}
			default:
				return false, st
			}
		},
		DescribeOperation: func(input, output interface{}) string {
			in := input.(KVInput)
			out := output.(KVOutput)
			switch in.Kind {
			case KVOpGet:
				if !out.Found {
					return fmt.Sprintf("get(%s) -> ∅", in.Key)
				}
				return fmt.Sprintf("get(%s) -> v%d=%d", in.Key, out.Version, out.Value)
			case KVOpPutIfAbsent:
				return fmt.Sprintf("create(%s, %d) -> applied=%v v%d", in.Key, in.Value, out.Applied, out.Version)
			case KVOpCAS:
				return fmt.Sprintf("cas(%s, exp=v%d, %d) -> applied=%v v%d", in.Key, in.Expect, in.Value, out.Applied, out.Version)
			case KVOpPut:
				return fmt.Sprintf("put(%s, %d) -> applied=%v v%d", in.Key, in.Value, out.Applied, out.Version)
			case KVOpDelete:
				return fmt.Sprintf("del(%s) -> applied=%v", in.Key, out.Applied)
			default:
				return "unknown"
			}
		},
		DescribeState: func(state interface{}) string {
			st := state.(kvRegState)
			if !st.Exists {
				return fmt.Sprintf("∅ (floor v%d)", st.Version)
			}
			return fmt.Sprintf("v%d=%d", st.Version, st.Value)
		},
	}
}

// ReconcileKVHistory resolves timed-out / transport-error operations (marked
// `KVOutput.Unknown == true`) for a CAS-only workload where every write carries
// a globally unique `Value`:
//   - Timed-out Gets are dropped (reads don't mutate state).
//   - A timed-out write whose unique `Value` was subsequently observed by any
//     Get or failed CAS (including the final quiescent read) PROVABLY committed:
//     we fill in `{Applied: true, Version: observedVer}` and keep
//     `Return = math.MaxInt64` so Porcupine checks its linearization point.
//   - A timed-out CAS whose unique `Value` was never observed anywhere (even in
//     the final quiescent read) PROVABLY did not commit (since no later CAS can
//     overwrite it without knowing its version) and is dropped.
func ReconcileKVHistory(raw []porcupine.Operation) []porcupine.Operation {
	observed := make(map[string]map[int64]int64) // key -> value -> version
	note := func(key string, val, ver int64) {
		if val == 0 || ver <= 0 {
			return
		}
		m := observed[key]
		if m == nil {
			m = make(map[int64]int64)
			observed[key] = m
		}
		m[val] = ver
	}
	for _, op := range raw {
		in := op.Input.(KVInput)
		out := op.Output.(KVOutput)
		if out.Unknown {
			continue
		}
		if in.Kind == KVOpGet && out.Found {
			note(in.Key, out.Value, out.Version)
		} else if (in.Kind == KVOpCAS || in.Kind == KVOpPutIfAbsent) && !out.Applied && out.Version > 0 {
			note(in.Key, out.Value, out.Version)
		}
	}

	outOps := make([]porcupine.Operation, 0, len(raw))
	for _, op := range raw {
		in := op.Input.(KVInput)
		out := op.Output.(KVOutput)
		if !out.Unknown {
			outOps = append(outOps, op)
			continue
		}
		if in.Kind == KVOpGet {
			continue
		}
		if ver, ok := observed[in.Key][in.Value]; ok {
			op.Output = KVOutput{
				Applied: true,
				Version: ver,
			}
			op.Return = math.MaxInt64
			outOps = append(outOps, op)
		}
	}
	return outOps
}

// ---------------------------------------------------------------------------
// Model 2: Exclusive Locks & Fencing Token Linearizability (partitioned by lock)
// ---------------------------------------------------------------------------

type LockOpKind int

const (
	LockOpAcquire LockOpKind = iota
	LockOpRenew
	LockOpRelease
	LockOpGet
)

type LockInput struct {
	Lock  string // "<ns>/<name>"
	Kind  LockOpKind
	Owner string
	Token int64 // used by Renew and Release
}

type LockOutput struct {
	OK      bool   // Acquired / Renewed / Released / Held (for Get)
	Already bool   // idempotent Acquire retry by current holder
	Owner   string // for Get when Held
	Token   int64  // granted/renewed/observed token
	Unknown bool   // transport error / timeout
}

type lockState struct {
	Held     bool
	Owner    string
	Token    int64
	MaxToken int64
}

func LockModel() porcupine.Model {
	return porcupine.Model{
		Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
			byLock := make(map[string][]porcupine.Operation)
			names := make([]string, 0)
			for _, op := range history {
				in := op.Input.(LockInput)
				if _, ok := byLock[in.Lock]; !ok {
					names = append(names, in.Lock)
				}
				byLock[in.Lock] = append(byLock[in.Lock], op)
			}
			sort.Strings(names)
			parts := make([][]porcupine.Operation, 0, len(names))
			for _, n := range names {
				parts = append(parts, byLock[n])
			}
			return parts
		},
		Init: func() interface{} {
			return lockState{}
		},
		Step: func(state, input, output interface{}) (bool, interface{}) {
			st := state.(lockState)
			in := input.(LockInput)
			out := output.(LockOutput)
			switch in.Kind {
			case LockOpAcquire:
				if out.OK {
					if st.Held {
						// Idempotent retry by the exact same owner.
						if st.Owner == in.Owner && out.Token == st.Token && out.Already {
							return true, st
						}
						return false, st
					}
					if out.Already || out.Token <= st.MaxToken {
						return false, st
					}
					return true, lockState{
						Held:     true,
						Owner:    in.Owner,
						Token:    out.Token,
						MaxToken: out.Token,
					}
				}
				// Refused acquire: lock must be held by someone else.
				return st.Held && st.Owner != in.Owner, st
			case LockOpRenew:
				if out.OK {
					if !st.Held || st.Owner != in.Owner || st.Token != in.Token || out.Token <= st.MaxToken {
						return false, st
					}
					return true, lockState{
						Held:     true,
						Owner:    st.Owner,
						Token:    out.Token,
						MaxToken: out.Token,
					}
				}
				return !st.Held || st.Owner != in.Owner || st.Token != in.Token, st
			case LockOpRelease:
				if out.OK {
					if !st.Held || st.Token != in.Token {
						return false, st
					}
					return true, lockState{
						Held:     false,
						Owner:    "",
						Token:    0,
						MaxToken: st.MaxToken,
					}
				}
				return !st.Held || st.Token != in.Token, st
			case LockOpGet:
				if !out.OK {
					return !st.Held, st
				}
				return st.Held && out.Owner == st.Owner && out.Token == st.Token, st
			default:
				return false, st
			}
		},
		DescribeOperation: func(input, output interface{}) string {
			in := input.(LockInput)
			out := output.(LockOutput)
			switch in.Kind {
			case LockOpAcquire:
				return fmt.Sprintf("acq(%s, %s) -> ok=%v already=%v tok=%d", in.Lock, in.Owner, out.OK, out.Already, out.Token)
			case LockOpRenew:
				return fmt.Sprintf("renew(%s, %s, tok=%d) -> ok=%v tok=%d", in.Lock, in.Owner, in.Token, out.OK, out.Token)
			case LockOpRelease:
				return fmt.Sprintf("rel(%s, tok=%d) -> ok=%v", in.Lock, in.Token, out.OK)
			case LockOpGet:
				if !out.OK {
					return fmt.Sprintf("get(%s) -> free", in.Lock)
				}
				return fmt.Sprintf("get(%s) -> %s tok=%d", in.Lock, out.Owner, out.Token)
			default:
				return "unknown"
			}
		},
		DescribeState: func(state interface{}) string {
			st := state.(lockState)
			if !st.Held {
				return fmt.Sprintf("free (maxTok=%d)", st.MaxToken)
			}
			return fmt.Sprintf("held(%s, tok=%d)", st.Owner, st.Token)
		},
	}
}

// ReconcileLockHistory resolves timed-out Acquire/Renew/Release calls using
// observed tokens and owners across the recorded history (including quiescent
// Get probes at the end of the run).
func ReconcileLockHistory(raw []porcupine.Operation) []porcupine.Operation {
	ownerTokSet := make(map[string]map[string]map[int64]bool) // lock -> owner -> set(tok)
	producedTok := make(map[string]map[int64]bool)            // lock -> tok created by non-unknown Acquire(!Already)/Renew
	releasedTok := make(map[string]map[int64]bool)            // lock -> tok released by non-unknown Release
	renewedFromTok := make(map[string]map[int64]bool)         // lock -> tok superseded by non-unknown Renew

	noteOwnerTok := func(lock, owner string, tok int64) {
		if owner == "" || tok <= 0 {
			return
		}
		if ownerTokSet[lock] == nil {
			ownerTokSet[lock] = make(map[string]map[int64]bool)
		}
		if ownerTokSet[lock][owner] == nil {
			ownerTokSet[lock][owner] = make(map[int64]bool)
		}
		ownerTokSet[lock][owner][tok] = true
	}
	markProduced := func(lock string, tok int64) {
		if tok <= 0 {
			return
		}
		if producedTok[lock] == nil {
			producedTok[lock] = make(map[int64]bool)
		}
		producedTok[lock][tok] = true
	}

	for _, op := range raw {
		in := op.Input.(LockInput)
		out := op.Output.(LockOutput)
		if out.Unknown {
			continue
		}
		switch in.Kind {
		case LockOpGet:
			if out.OK {
				noteOwnerTok(in.Lock, out.Owner, out.Token)
			}
		case LockOpAcquire:
			if out.OK {
				noteOwnerTok(in.Lock, in.Owner, out.Token)
				if !out.Already {
					markProduced(in.Lock, out.Token)
				}
			}
		case LockOpRenew:
			if out.OK {
				noteOwnerTok(in.Lock, in.Owner, out.Token)
				markProduced(in.Lock, out.Token)
				if renewedFromTok[in.Lock] == nil {
					renewedFromTok[in.Lock] = make(map[int64]bool)
				}
				renewedFromTok[in.Lock][in.Token] = true
			}
		case LockOpRelease:
			if out.OK {
				if releasedTok[in.Lock] == nil {
					releasedTok[in.Lock] = make(map[int64]bool)
				}
				releasedTok[in.Lock][in.Token] = true
			}
		}
	}

	sortedOwnerTokens := func(lock, owner string) []int64 {
		m := ownerTokSet[lock][owner]
		if len(m) == 0 {
			return nil
		}
		toks := make([]int64, 0, len(m))
		for t := range m {
			toks = append(toks, t)
		}
		sort.Slice(toks, func(i, j int) bool { return toks[i] < toks[j] })
		return toks
	}

	// Find final Get per lock to tell if a timed-out Release succeeded.
	finalHeldTok := make(map[string]int64)
	finalSeen := make(map[string]int64) // max Return timestamp of a Get
	for _, op := range raw {
		in := op.Input.(LockInput)
		out := op.Output.(LockOutput)
		if out.Unknown || in.Kind != LockOpGet {
			continue
		}
		if op.Return >= finalSeen[in.Lock] {
			finalSeen[in.Lock] = op.Return
			if out.OK {
				finalHeldTok[in.Lock] = out.Token
			} else {
				finalHeldTok[in.Lock] = 0
			}
		}
	}

	// Pass 1: resolve timed-out Acquires and Renews first so renewedFromTok is
	// complete before checking timed-out Releases.
	resolved := make(map[int]porcupine.Operation)
	for idx, op := range raw {
		in := op.Input.(LockInput)
		out := op.Output.(LockOutput)
		if !out.Unknown {
			continue
		}
		switch in.Kind {
		case LockOpAcquire:
			toks := sortedOwnerTokens(in.Lock, in.Owner)
			if len(toks) > 0 && !producedTok[in.Lock][toks[0]] {
				markProduced(in.Lock, toks[0])
				op.Output = LockOutput{OK: true, Token: toks[0]}
				op.Return = math.MaxInt64
				resolved[idx] = op
			}
		case LockOpRenew:
			for _, t := range sortedOwnerTokens(in.Lock, in.Owner) {
				if t > in.Token && !producedTok[in.Lock][t] {
					markProduced(in.Lock, t)
					if renewedFromTok[in.Lock] == nil {
						renewedFromTok[in.Lock] = make(map[int64]bool)
					}
					renewedFromTok[in.Lock][in.Token] = true
					op.Output = LockOutput{OK: true, Token: t}
					op.Return = math.MaxInt64
					resolved[idx] = op
					break
				}
			}
		}
	}

	outOps := make([]porcupine.Operation, 0, len(raw))
	for idx, op := range raw {
		in := op.Input.(LockInput)
		out := op.Output.(LockOutput)
		if !out.Unknown {
			outOps = append(outOps, op)
			continue
		}
		if r, ok := resolved[idx]; ok {
			outOps = append(outOps, r)
			continue
		}
		if in.Kind == LockOpRelease {
			if !releasedTok[in.Lock][in.Token] && !renewedFromTok[in.Lock][in.Token] && finalHeldTok[in.Lock] != in.Token {
				if releasedTok[in.Lock] == nil {
					releasedTok[in.Lock] = make(map[int64]bool)
				}
				releasedTok[in.Lock][in.Token] = true
				op.Output = LockOutput{OK: true}
				op.Return = math.MaxInt64
				outOps = append(outOps, op)
			}
		}
	}
	return outOps
}

// ---------------------------------------------------------------------------
// Model 3: Multi-Group Cross-Namespace Atomic KV Transfers (4 accounts, 2 groups)
// ---------------------------------------------------------------------------

const CrossAccounts = 4

type CrossOpKind int

const (
	CrossOpGet CrossOpKind = iota
	CrossOpTransfer
)

type CrossInput struct {
	Kind      CrossOpKind
	Src       int   // account index 0..3 (or target account for CrossOpGet)
	Dst       int   // destination account index 0..3
	Delta     int64 // positive transfer amount
	ExpectSrc int64 // expected version of Src
	ExpectDst int64 // expected version of Dst
}

type CrossOutput struct {
	// CrossOpGet:
	Balance int64
	Version int64
	// CrossOpTransfer:
	Committed bool
	NewSrcVer int64
	NewDstVer int64
	Unknown   bool
}

type crossState struct {
	Bal [CrossAccounts]int64
	Ver [CrossAccounts]int64
}

func CrossKVTransferModel(initBal, initVer [CrossAccounts]int64) porcupine.Model {
	var total int64
	for _, b := range initBal {
		total += b
	}
	return porcupine.Model{
		Init: func() interface{} {
			return crossState{Bal: initBal, Ver: initVer}
		},
		Step: func(state, input, output interface{}) (bool, interface{}) {
			st := state.(crossState)
			in := input.(CrossInput)
			out := output.(CrossOutput)
			switch in.Kind {
			case CrossOpGet:
				return out.Balance == st.Bal[in.Src] && out.Version == st.Ver[in.Src], st
			case CrossOpTransfer:
				if !out.Committed {
					// In No-Wait 2PC, a step may abort on version mismatch
					// (`kv_precondition`; `cross_vote_no` from an older broker) OR
					// on a concurrent held-key conflict (`cross_vote_busy`).
					// Either way nothing mutates.
					return true, st
				}
				if st.Ver[in.Src] != in.ExpectSrc || st.Ver[in.Dst] != in.ExpectDst {
					return false, st
				}
				if out.NewSrcVer <= st.Ver[in.Src] || out.NewDstVer <= st.Ver[in.Dst] {
					return false, st
				}
				next := st
				next.Bal[in.Src] -= in.Delta
				next.Bal[in.Dst] += in.Delta
				next.Ver[in.Src] = out.NewSrcVer
				next.Ver[in.Dst] = out.NewDstVer
				var sum int64
				for _, b := range next.Bal {
					sum += b
				}
				if sum != total {
					return false, st
				}
				return true, next
			default:
				return false, st
			}
		},
		DescribeOperation: func(input, output interface{}) string {
			in := input.(CrossInput)
			out := output.(CrossOutput)
			if in.Kind == CrossOpGet {
				return fmt.Sprintf("get(a%d) -> bal=%d v%d", in.Src, out.Balance, out.Version)
			}
			if out.Committed {
				return fmt.Sprintf("xfer(a%d[v%d]->a%d[v%d], -%d) -> OK (v%d,v%d)",
					in.Src, in.ExpectSrc, in.Dst, in.ExpectDst, in.Delta, out.NewSrcVer, out.NewDstVer)
			}
			return fmt.Sprintf("xfer(a%d[v%d]->a%d[v%d], -%d) -> ABORT",
				in.Src, in.ExpectSrc, in.Dst, in.ExpectDst, in.Delta)
		},
		DescribeState: func(state interface{}) string {
			st := state.(crossState)
			return fmt.Sprintf("bal=%v ver=%v", st.Bal, st.Ver)
		},
	}
}

// ReconcileCrossHistory drops timed-out Gets and resolves timed-out transfers:
// a timed-out transfer whose expected versions `(ExpectSrc, ExpectDst)` were
// superseded by observed `(nextSrcVer, nextDstVer)` matching `(srcBal-Delta, dstBal+Delta)`
// is resolved as committed (`Return = math.MaxInt64`); otherwise it is omitted
// as aborted (if a transfer actually half-committed, conservation or Porcupine
// on subsequent Gets immediately catches it!).
func ReconcileCrossHistory(raw []porcupine.Operation, initBal, initVer [CrossAccounts]int64) []porcupine.Operation {
	// Collect every observed (ver -> bal) per account from Gets and committed Transfers.
	type verBal struct {
		ver int64
		bal int64
	}
	seen := make([]map[int64]int64, CrossAccounts)
	for i := 0; i < CrossAccounts; i++ {
		seen[i] = map[int64]int64{initVer[i]: initBal[i]}
	}
	usedSrcVer := make([]map[int64]bool, CrossAccounts)
	for i := 0; i < CrossAccounts; i++ {
		usedSrcVer[i] = make(map[int64]bool)
	}
	for _, op := range raw {
		in := op.Input.(CrossInput)
		out := op.Output.(CrossOutput)
		if out.Unknown {
			continue
		}
		if in.Kind == CrossOpGet {
			seen[in.Src][out.Version] = out.Balance
		} else if in.Kind == CrossOpTransfer && out.Committed {
			usedSrcVer[in.Src][in.ExpectSrc] = true
			usedSrcVer[in.Dst][in.ExpectDst] = true
		}
	}

	// Fixed-point propagation: derive balances for versions created by
	// explicitly committed transfers even if no Get landed between them.
	for changed := true; changed; {
		changed = false
		for _, op := range raw {
			in := op.Input.(CrossInput)
			out := op.Output.(CrossOutput)
			if out.Unknown || in.Kind != CrossOpTransfer || !out.Committed {
				continue
			}
			if b, ok := seen[in.Src][in.ExpectSrc]; ok {
				if _, has := seen[in.Src][out.NewSrcVer]; !has {
					seen[in.Src][out.NewSrcVer] = b - in.Delta
					changed = true
				}
			}
			if b, ok := seen[in.Dst][in.ExpectDst]; ok {
				if _, has := seen[in.Dst][out.NewDstVer]; !has {
					seen[in.Dst][out.NewDstVer] = b + in.Delta
					changed = true
				}
			}
		}
	}

	// Sort observed versions per account so we can look up the immediate next
	// version after `ExpectSrc` / `ExpectDst`.
	ordered := make([][]verBal, CrossAccounts)
	for i := 0; i < CrossAccounts; i++ {
		for v, b := range seen[i] {
			ordered[i] = append(ordered[i], verBal{ver: v, bal: b})
		}
		sort.Slice(ordered[i], func(a, b int) bool { return ordered[i][a].ver < ordered[i][b].ver })
	}
	nextAfter := func(acct int, expVer int64) (verBal, verBal, bool) {
		arr := ordered[acct]
		for i := 0; i+1 < len(arr); i++ {
			if arr[i].ver == expVer {
				return arr[i], arr[i+1], true
			}
		}
		return verBal{}, verBal{}, false
	}

	outOps := make([]porcupine.Operation, 0, len(raw))
	for _, op := range raw {
		in := op.Input.(CrossInput)
		out := op.Output.(CrossOutput)
		if !out.Unknown {
			outOps = append(outOps, op)
			continue
		}
		if in.Kind == CrossOpGet {
			continue
		}
		if usedSrcVer[in.Src][in.ExpectSrc] || usedSrcVer[in.Dst][in.ExpectDst] {
			continue
		}
		curS, nxtS, okS := nextAfter(in.Src, in.ExpectSrc)
		curD, nxtD, okD := nextAfter(in.Dst, in.ExpectDst)
		if okS && okD && nxtS.bal == curS.bal-in.Delta && nxtD.bal == curD.bal+in.Delta {
			usedSrcVer[in.Src][in.ExpectSrc] = true
			usedSrcVer[in.Dst][in.ExpectDst] = true
			op.Output = CrossOutput{
				Committed: true,
				NewSrcVer: nxtS.ver,
				NewDstVer: nxtD.ver,
			}
			op.Return = math.MaxInt64
			outOps = append(outOps, op)
		}
	}
	return outOps
}

// WriteVisualization writes a Porcupine HTML timeline to `<dir>/<name>.html`.
func WriteVisualization(model porcupine.Model, info porcupine.LinearizationInfo, dir, name string) (string, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	path := filepath.Join(dir, name+".html")
	f, err := os.Create(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	if err := porcupine.Visualize(model, info, f); err != nil {
		return "", err
	}
	return path, nil
}
