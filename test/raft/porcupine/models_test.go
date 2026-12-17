package main

import (
	"math"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

// Offline mutation self-tests: prove each Porcupine model accepts valid
// concurrent histories (including resolved timeouts) AND rejects injected
// linearizability violations (stale reads, lost CAS updates, double lock
// acquisitions, torn cross-namespace reads).

func TestKVCasModel_AcceptsValidAndReconcilesTimeout(t *testing.T) {
	raw := []porcupine.Operation{
		// Client 1 creates key k1=101 (v1).
		{ClientId: 1, Input: KVInput{Key: "core/k1", Kind: KVOpPutIfAbsent, Expect: 0, Value: 101},
			Output: KVOutput{Applied: true, Version: 1}, Call: 10, Return: 20},
		// Client 2 CASes v1->102, times out (Unknown), actually committed at v3!
		{ClientId: 2, Input: KVInput{Key: "core/k1", Kind: KVOpCAS, Expect: 1, Value: 102},
			Output: KVOutput{Unknown: true}, Call: 25, Return: math.MaxInt64},
		// Client 3 races CAS v1->103 and loses (sees v3=102).
		{ClientId: 3, Input: KVInput{Key: "core/k1", Kind: KVOpCAS, Expect: 1, Value: 103},
			Output: KVOutput{Applied: false, Value: 102, Version: 3}, Call: 30, Return: 40},
		// Client 1 reads v3=102.
		{ClientId: 1, Input: KVInput{Key: "core/k1", Kind: KVOpGet},
			Output: KVOutput{Found: true, Value: 102, Version: 3}, Call: 45, Return: 55},
		// Client 4 sends a CAS that times out and never committed.
		{ClientId: 4, Input: KVInput{Key: "core/k1", Kind: KVOpCAS, Expect: 3, Value: 104},
			Output: KVOutput{Unknown: true}, Call: 56, Return: math.MaxInt64},
		// Final quiescent read still sees v3=102.
		{ClientId: 1, Input: KVInput{Key: "core/k1", Kind: KVOpGet},
			Output: KVOutput{Found: true, Value: 102, Version: 3}, Call: 60, Return: 70},
	}
	ops := ReconcileKVHistory(raw)
	res, _ := porcupine.CheckOperationsVerbose(KVCasModel(), ops, 5*time.Second)
	if res != porcupine.Ok {
		t.Fatalf("expected Ok for valid KV CAS history with reconciled timeout, got %v", res)
	}
}

func TestKVCasModel_RejectsStaleRead(t *testing.T) {
	ops := []porcupine.Operation{
		{ClientId: 1, Input: KVInput{Key: "billing/k1", Kind: KVOpPutIfAbsent, Expect: 0, Value: 10},
			Output: KVOutput{Applied: true, Version: 1}, Call: 10, Return: 20},
		{ClientId: 1, Input: KVInput{Key: "billing/k1", Kind: KVOpCAS, Expect: 1, Value: 20},
			Output: KVOutput{Applied: true, Version: 2}, Call: 25, Return: 35},
		// Stale read starts AFTER v2 returned, yet reads v1!
		{ClientId: 2, Input: KVInput{Key: "billing/k1", Kind: KVOpGet},
			Output: KVOutput{Found: true, Value: 10, Version: 1}, Call: 40, Return: 50},
	}
	res, _ := porcupine.CheckOperationsVerbose(KVCasModel(), ops, 5*time.Second)
	if res != porcupine.Illegal {
		t.Fatalf("expected Illegal for stale read, got %v", res)
	}
}

func TestKVCasModel_RejectsSplitBrainDoubleCASWin(t *testing.T) {
	ops := []porcupine.Operation{
		{ClientId: 1, Input: KVInput{Key: "core/k1", Kind: KVOpPutIfAbsent, Expect: 0, Value: 10},
			Output: KVOutput{Applied: true, Version: 1}, Call: 10, Return: 20},
		// Two concurrent CASes both claim to win expect=1!
		{ClientId: 1, Input: KVInput{Key: "core/k1", Kind: KVOpCAS, Expect: 1, Value: 20},
			Output: KVOutput{Applied: true, Version: 2}, Call: 25, Return: 40},
		{ClientId: 2, Input: KVInput{Key: "core/k1", Kind: KVOpCAS, Expect: 1, Value: 30},
			Output: KVOutput{Applied: true, Version: 3}, Call: 26, Return: 41},
	}
	res, _ := porcupine.CheckOperationsVerbose(KVCasModel(), ops, 5*time.Second)
	if res != porcupine.Illegal {
		t.Fatalf("expected Illegal for double CAS win, got %v", res)
	}
}

func TestLockModel_AcceptsValidAndRejectsDoubleAcquire(t *testing.T) {
	valid := []porcupine.Operation{
		{ClientId: 1, Input: LockInput{Lock: "billing/l0", Kind: LockOpAcquire, Owner: "c1-1"},
			Output: LockOutput{OK: true, Token: 5}, Call: 10, Return: 20},
		{ClientId: 2, Input: LockInput{Lock: "billing/l0", Kind: LockOpAcquire, Owner: "c2-1"},
			Output: LockOutput{OK: false}, Call: 15, Return: 25},
		{ClientId: 1, Input: LockInput{Lock: "billing/l0", Kind: LockOpRenew, Owner: "c1-1", Token: 5},
			Output: LockOutput{OK: true, Token: 9}, Call: 30, Return: 40},
		{ClientId: 1, Input: LockInput{Lock: "billing/l0", Kind: LockOpRelease, Owner: "c1-1", Token: 9},
			Output: LockOutput{OK: true}, Call: 45, Return: 55},
		{ClientId: 2, Input: LockInput{Lock: "billing/l0", Kind: LockOpAcquire, Owner: "c2-2"},
			Output: LockOutput{OK: true, Token: 12}, Call: 60, Return: 70},
	}
	res, _ := porcupine.CheckOperationsVerbose(LockModel(), valid, 5*time.Second)
	if res != porcupine.Ok {
		t.Fatalf("expected Ok for valid lock history, got %v", res)
	}

	// Mutation: client 2 acquires while client 1 still holds tok=5 (before release).
	broken := []porcupine.Operation{
		{ClientId: 1, Input: LockInput{Lock: "billing/l0", Kind: LockOpAcquire, Owner: "c1-1"},
			Output: LockOutput{OK: true, Token: 5}, Call: 10, Return: 20},
		{ClientId: 2, Input: LockInput{Lock: "billing/l0", Kind: LockOpAcquire, Owner: "c2-1"},
			Output: LockOutput{OK: true, Token: 6}, Call: 25, Return: 35},
		{ClientId: 1, Input: LockInput{Lock: "billing/l0", Kind: LockOpRelease, Owner: "c1-1", Token: 5},
			Output: LockOutput{OK: true}, Call: 40, Return: 50},
	}
	res, _ = porcupine.CheckOperationsVerbose(LockModel(), broken, 5*time.Second)
	if res != porcupine.Illegal {
		t.Fatalf("expected Illegal for overlapping lock acquisition, got %v", res)
	}
}

func TestCrossKVTransferModel_AcceptsValidAndRejectsTornRead(t *testing.T) {
	initBal := [CrossAccounts]int64{100, 100, 100, 100}
	initVer := [CrossAccounts]int64{1, 2, 1, 2}
	model := CrossKVTransferModel(initBal, initVer)

	valid := []porcupine.Operation{
		{ClientId: 1, Input: CrossInput{Kind: CrossOpTransfer, Src: 0, Dst: 2, Delta: 25, ExpectSrc: 1, ExpectDst: 1},
			Output: CrossOutput{Committed: true, NewSrcVer: 5, NewDstVer: 6}, Call: 10, Return: 30},
		// Reader reads a0 after commit (75), then a2 (125).
		{ClientId: 2, Input: CrossInput{Kind: CrossOpGet, Src: 0},
			Output: CrossOutput{Balance: 75, Version: 5}, Call: 20, Return: 35},
		{ClientId: 2, Input: CrossInput{Kind: CrossOpGet, Src: 2},
			Output: CrossOutput{Balance: 125, Version: 6}, Call: 36, Return: 45},
	}
	res, _ := porcupine.CheckOperationsVerbose(model, valid, 5*time.Second)
	if res != porcupine.Ok {
		t.Fatalf("expected Ok for valid cross-group transfer, got %v", res)
	}

	// Mutation (torn finish window!): reader sees NEW a0=75 (after transfer
	// finished group 0), then AFTER that read finishes, reads OLD a2=100!
	torn := []porcupine.Operation{
		{ClientId: 1, Input: CrossInput{Kind: CrossOpTransfer, Src: 0, Dst: 2, Delta: 25, ExpectSrc: 1, ExpectDst: 1},
			Output: CrossOutput{Committed: true, NewSrcVer: 5, NewDstVer: 6}, Call: 10, Return: 50},
		{ClientId: 2, Input: CrossInput{Kind: CrossOpGet, Src: 0},
			Output: CrossOutput{Balance: 75, Version: 5}, Call: 15, Return: 25},
		{ClientId: 2, Input: CrossInput{Kind: CrossOpGet, Src: 2},
			Output: CrossOutput{Balance: 100, Version: 1}, Call: 26, Return: 35},
	}
	res, _ = porcupine.CheckOperationsVerbose(model, torn, 5*time.Second)
	if res != porcupine.Illegal {
		t.Fatalf("expected Illegal for torn cross-group read, got %v", res)
	}
}

func TestReconcileLockHistory_TimedOutAcquireRenewRelease(t *testing.T) {
	raw := []porcupine.Operation{
		// Timed-out acquire that actually committed at token 4.
		{ClientId: 1, Input: LockInput{Lock: "billing/l0", Kind: LockOpAcquire, Owner: "w1-1"},
			Output: LockOutput{Unknown: true}, Call: 0, Return: 10},
		// Idempotent retry sees Already: true, Token: 4.
		{ClientId: 1, Input: LockInput{Lock: "billing/l0", Kind: LockOpAcquire, Owner: "w1-1"},
			Output: LockOutput{OK: true, Already: true, Token: 4}, Call: 11, Return: 20},
		// Timed-out renew that actually moved token 4 -> 9.
		{ClientId: 1, Input: LockInput{Lock: "billing/l0", Kind: LockOpRenew, Owner: "w1-1", Token: 4},
			Output: LockOutput{Unknown: true}, Call: 21, Return: 30},
		// Probe Get discovers token 9 for w1-1.
		{ClientId: 1, Input: LockInput{Lock: "billing/l0", Kind: LockOpGet},
			Output: LockOutput{OK: true, Owner: "w1-1", Token: 9}, Call: 31, Return: 40},
		// Timed-out release of token 9 that actually succeeded.
		{ClientId: 1, Input: LockInput{Lock: "billing/l0", Kind: LockOpRelease, Token: 9},
			Output: LockOutput{Unknown: true}, Call: 41, Return: 50},
		// Final quiescent Get sees free.
		{ClientId: 2, Input: LockInput{Lock: "billing/l0", Kind: LockOpGet},
			Output: LockOutput{OK: false}, Call: 60, Return: 70},
	}
	reconciled := ReconcileLockHistory(raw)
	res, _ := porcupine.CheckOperationsVerbose(LockModel(), reconciled, 5*time.Second)
	if res != porcupine.Ok {
		t.Fatalf("expected Ok after reconciling timed-out acquire/renew/release, got %v", res)
	}
}

func TestReconcileCrossHistory_BackToBackTimedOutTransfer(t *testing.T) {
	initBal := [CrossAccounts]int64{100, 100, 100, 100}
	initVer := [CrossAccounts]int64{1, 1, 1, 1}

	raw := []porcupine.Operation{
		// Transfer 1 commits explicitly (a0: 100@v1 -> 90@v3, b0: 100@v1 -> 110@v4) with no Get after it.
		{ClientId: 1, Input: CrossInput{Kind: CrossOpTransfer, Src: 0, Dst: 2, Delta: 10, ExpectSrc: 1, ExpectDst: 1},
			Output: CrossOutput{Committed: true, NewSrcVer: 3, NewDstVer: 4}, Call: 0, Return: 10},
		// Transfer 2 builds directly on (v3, v4) and times out (actually commits -> v7, v8).
		{ClientId: 2, Input: CrossInput{Kind: CrossOpTransfer, Src: 0, Dst: 2, Delta: 15, ExpectSrc: 3, ExpectDst: 4},
			Output: CrossOutput{Unknown: true}, Call: 11, Return: 25},
		// Final quiescent Gets observe (75@v7, 125@v8).
		{ClientId: 3, Input: CrossInput{Kind: CrossOpGet, Src: 0},
			Output: CrossOutput{Balance: 75, Version: 7}, Call: 30, Return: 40},
		{ClientId: 3, Input: CrossInput{Kind: CrossOpGet, Src: 2},
			Output: CrossOutput{Balance: 125, Version: 8}, Call: 30, Return: 40},
	}
	reconciled := ReconcileCrossHistory(raw, initBal, initVer)
	res, _ := porcupine.CheckOperationsVerbose(CrossKVTransferModel(initBal, initVer), reconciled, 5*time.Second)
	if res != porcupine.Ok {
		t.Fatalf("expected Ok after reconciling back-to-back timed-out transfer, got %v", res)
	}
}
