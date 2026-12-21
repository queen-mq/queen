package controller

import (
	"testing"

	"github.com/queen-mq/queen/deploy/operator/internal/broker"
)

// withCatalog makes o a cluster made of sub-clusters whose pods hold the
// catalog: its members are nodes `voters`, node `leader` leads it, every
// member live and caught up.
func withCatalog(o *Observed, leader int64, voters ...int64) *Observed {
	o.CatalogMode, o.CatalogFormed = true, true
	c := &broker.Membership{Source: "leader", Leader: i64(leader), Term: 7, PromoteMaxLag: 1000}
	for _, id := range voters {
		c.Voters = append(c.Voters, id)
		c.Members = append(c.Members, broker.Member{NodeID: id, Voter: true, Live: true, Lag: i64(0), Matched: i64(900)})
	}
	o.Catalog = c
	return o
}

func catalogMember(o *Observed, id int64, voter bool, lag int64) {
	c := o.Catalog
	if voter {
		c.Voters = append(c.Voters, id)
	} else {
		c.Learners = append(c.Learners, id)
	}
	c.Members = append(c.Members, broker.Member{NodeID: id, Voter: voter, Live: true, Lag: i64(lag), Matched: i64(900 - lag)})
}

func catalogRemove(o *Observed, id int64) {
	c := o.Catalog
	keep := func(ids []int64) []int64 {
		var out []int64
		for _, v := range ids {
			if v != id {
				out = append(out, v)
			}
		}
		return out
	}
	c.Voters, c.Learners = keep(c.Voters), keep(c.Learners)
	var members []broker.Member
	for _, m := range c.Members {
		if m.NodeID != id {
			members = append(members, m)
		}
	}
	c.Members = members
}

func expectCatalog(t *testing.T, a Action, catalog bool) {
	t.Helper()
	if a.Catalog != catalog {
		t.Fatalf("a change of the catalog: %v, got %+v", catalog, a)
	}
}

func TestACatalogInPlaceNeedsNothing(t *testing.T) {
	expect(t, withCatalog(cluster(3, 3, 2), 1, 1, 2, 3), Done, PhaseReady, "")
}

// A replaced pod's volume holds its copy of the catalog: the node leaves the
// catalog before the cluster, the volume goes, and the empty node joins the
// cluster, then the catalog, before the replacement ends.
func TestAReplacedNodeLeavesTheCatalogFirstAndJoinsItAgain(t *testing.T) {
	o := withCatalog(cluster(3, 3, 3), 1, 1, 2, 3)
	o.ReplacePod, o.ReplaceOrdinal = "queen-1", 1
	expect(t, o, StartReplace, PhaseReplacing, "replacing pod 1")
	o.ReplaceClaimUID = o.Pods[1].ClaimUID

	a := expect(t, o, RemoveMember, PhaseReplacing, "from the catalog")
	expectCatalog(t, a, true)
	if a.NodeIDs[0] != 2 {
		t.Fatalf("%+v", a)
	}
	catalogRemove(o, 2)
	a = expect(t, o, RemoveMember, PhaseReplacing, "node 2 from the membership")
	expectCatalog(t, a, false)
	removeMember(o, 2)
	expect(t, o, WipePod, PhaseReplacing, "volume of pod 1")

	// The new volume: the node joins the cluster, then the catalog.
	o.Pods[1].ClaimUID = "claim-new"
	member(o, 2, true, 0)
	a = expect(t, o, AddLearner, PhaseReplacing, "to the catalog as a learner")
	expectCatalog(t, a, true)
	catalogMember(o, 2, false, 5000)
	expect(t, o, Wait, PhaseReplacing, "catalog learner 2 is catching up")
	catalogRemove(o, 2)
	catalogMember(o, 2, false, 0)
	a = expect(t, o, Promote, PhaseReplacing, "voters of the catalog")
	expectCatalog(t, a, true)
	catalogRemove(o, 2)
	catalogMember(o, 2, true, 0)
	expect(t, o, FinishReplace, PhaseReplacing, "voter again")
}

// The catalog's leader hands its leadership away before it leaves it.
func TestTheCatalogsLeaderHandsItAwayBeforeItLeaves(t *testing.T) {
	o := withCatalog(cluster(3, 3, 3), 2, 1, 2, 3)
	o.ReplacePod, o.ReplaceOrdinal = "queen-1", 1
	o.ReplaceClaimUID = o.Pods[1].ClaimUID
	a := expect(t, o, RestartPod, PhaseReplacing, "leads the catalog")
	if !a.Disruptive || a.Ordinal != 1 {
		t.Fatalf("%+v", a)
	}
}

// A scale-down takes a node out of the catalog before the cluster; a
// scale-up adds the new voters to the catalog once they vote in the cluster.
func TestTheCatalogFollowsAScaleDownAndAScaleUp(t *testing.T) {
	o := withCatalog(cluster(5, 5, 1), 1, 1, 2, 3, 4, 5)
	o.Voters = 3
	a := expect(t, o, RemoveMember, PhaseScaling, "node 5 from the catalog")
	expectCatalog(t, a, true)
	catalogRemove(o, 5)
	a = expect(t, o, RemoveMember, PhaseScaling, "node 5 from the membership")
	expectCatalog(t, a, false)

	up := withCatalog(cluster(5, 5, 1), 1, 1, 2, 3)
	a = expect(t, up, AddLearner, PhaseScaling, "node 4 to the catalog")
	expectCatalog(t, a, true)
	catalogMember(up, 4, false, 0)
	expect(t, up, AddLearner, PhaseScaling, "node 5 to the catalog")
	catalogMember(up, 5, false, 0)
	a = expect(t, up, Promote, PhaseScaling, "nodes 4 and 5")
	expectCatalog(t, a, true)
}

// A catalog whose membership cannot be read: while it never formed (the
// cluster turning into sub-clusters, its pods restarting into the catalog),
// the restarts go on; once it had voters, nothing that stops a pod is done.
func TestACatalogThatCannotBeReadHoldsOnlyOnceItFormed(t *testing.T) {
	o := cluster(3, 3, 3)
	o.CatalogMode = true
	o.Pods[0].Hash = "old"
	expect(t, o, RestartPod, PhaseUpgrading, "restarting pod 0")
	o.CatalogFormed = true
	expect(t, o, Wait, PhaseDegraded, "catalog's membership")
	// No catalog at all (a cluster of one group): nothing changes.
	plain := cluster(3, 3, 3)
	plain.Pods[0].Hash = "old"
	expect(t, plain, RestartPod, PhaseUpgrading, "restarting pod 0")
}

// A pod is not stopped while a catalog voter is behind: the catalog would
// lose its majority. A voter whose pod still runs the old template is the
// cluster's checks' (it may not run the catalog yet).
func TestNoPodStopsWhileACatalogVoterIsBehind(t *testing.T) {
	o := withCatalog(cluster(3, 3, 3), 1, 1, 2, 3)
	o.Pods[0].Hash = "old"
	o.Catalog.Members[1].Lag = i64(5000)
	expect(t, o, Wait, PhaseUpgrading, "behind the catalog's leader")
	o.Catalog.Members[1].Lag = i64(0)
	o.Catalog.Members[2].Live = false
	expect(t, o, Wait, PhaseUpgrading, "catalog's leader has not heard from node 3")
	// Node 3's pod still runs the old template, like pod 0: left to the
	// cluster's own checks, which find it in place.
	o.Pods[2].Hash = "old"
	expect(t, o, RestartPod, PhaseUpgrading, "restarting pod")
}
