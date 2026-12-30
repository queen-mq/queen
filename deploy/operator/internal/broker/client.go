// Package broker is the part of the broker's HTTP API the operator uses: a
// node's health, the raft membership and its changes, and a write that proves
// the cluster commits.
package broker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// Transport sends one request to the broker port of one pod and returns the
// status code and the body. A status the broker answered is not an error.
type Transport interface {
	Do(ctx context.Context, pod, method, path string, body []byte) (int, []byte, error)
}

type Client struct {
	T Transport
	// The raft group the client speaks of, on a cluster made of
	// sub-clusters: a sub-cluster's number ("0" for the cluster's own
	// pods), or "catalog" for the catalog's own group. Every membership
	// read, change and probe then names it (`?group=`), so a node answers
	// for that group alone. Empty on a cluster of one group: the requests
	// are those of a broker that knows no groups.
	Group string
}

// CatalogGroup is the group name of the catalog's own raft group.
const CatalogGroup = "catalog"

// path adds the client's group to a membership or probe path.
func (c *Client) path(p string) string {
	if c.Group == "" {
		return p
	}
	return p + "?group=" + c.Group
}

// Health is what one node says about itself (GET /health).
type Health struct {
	// 200: the node answered "healthy".
	Healthy bool   `json:"-"`
	Status  string `json:"status"`
	Version string `json:"version"`
	Raft    struct {
		Role    string `json:"role"`
		Leader  bool   `json:"leader"`
		Term    int64  `json:"term"`
		Applied int64  `json:"applied"`
		Commit  int64  `json:"commit"`
		Lag     int64  `json:"lag"`
		// How long ago the leader this node follows heard from a majority.
		// Absent before the broker reported it.
		QuorumAckMs *int64 `json:"quorumAckMs"`
		// `{"failure": ...}` on a node of one group; on a node of several
		// (a cluster made of sub-clusters) one `{"group", "apply"}` per group
		// it runs.
		Apply json.RawMessage `json:"apply"`
	} `json:"raft"`
}

// ApplyFailed says whether apply stopped on this node (a poisoned entry, a
// full or damaged disk), in any group it runs: nothing the operator may
// repair.
func (h *Health) ApplyFailed() bool {
	type apply struct {
		Failure json.RawMessage `json:"failure"`
	}
	failed := func(a apply) bool {
		f := bytes.TrimSpace(a.Failure)
		return len(f) > 0 && !bytes.Equal(f, []byte("null"))
	}
	raw := bytes.TrimSpace(h.Raft.Apply)
	switch {
	case len(raw) == 0 || bytes.Equal(raw, []byte("null")):
		return false
	case raw[0] == '[':
		var groups []struct {
			Apply apply `json:"apply"`
		}
		if json.Unmarshal(raw, &groups) != nil {
			// A shape this operator does not know: not taken for healthy.
			return true
		}
		for _, g := range groups {
			if failed(g.Apply) {
				return true
			}
		}
		return false
	default:
		var a apply
		if json.Unmarshal(raw, &a) != nil {
			return true
		}
		return failed(a)
	}
}

type Member struct {
	NodeID    int64  `json:"nodeId"`
	Voter     bool   `json:"voter"`
	Raft      string `json:"raft"`
	HTTP      string `json:"http"`
	Matched   *int64 `json:"matched"`
	Lag       *int64 `json:"lag"`
	LastAckMs *int64 `json:"lastAckMs"`
	Live      bool   `json:"live"`
}

// Membership is the raft membership as one node reports it
// (GET /api/v1/system/raft/membership).
type Membership struct {
	NodeID int64 `json:"nodeId"`
	// "leader": the leader's own view. "follower": this node's membership
	// with the figures of the last view the leader sent it.
	Source         string    `json:"source"`
	ViewAgeMs      *int64    `json:"viewAgeMs"`
	Leader         *int64    `json:"leader"`
	Term           int64     `json:"term"`
	Voters         []int64   `json:"voters"`
	Learners       []int64   `json:"learners"`
	Joint          [][]int64 `json:"joint"`
	ChangeInFlight bool      `json:"changeInFlight"`
	LastLogIndex   int64     `json:"lastLogIndex"`
	CommittedIndex int64     `json:"committedIndex"`
	PromoteMaxLag  int64     `json:"promoteMaxLag"`
	Members        []Member  `json:"members"`
}

func (m *Membership) Member(id int64) *Member {
	for i := range m.Members {
		if m.Members[i].NodeID == id {
			return &m.Members[i]
		}
	}
	return nil
}

func (m *Membership) IsVoter(id int64) bool   { return contains(m.Voters, id) }
func (m *Membership) IsLearner(id int64) bool { return contains(m.Learners, id) }
func (m *Membership) IsMember(id int64) bool  { return m.IsVoter(id) || m.IsLearner(id) }

func contains(ids []int64, id int64) bool {
	for _, v := range ids {
		if v == id {
			return true
		}
	}
	return false
}

// Refused is a membership change the leader refused, with its stable code:
// in_flight, no_quorum, last_voter, learner_behind, address_mismatch,
// membership_changed, leader_changed, not_a_learner, timeout,
// leader_unreachable, ...
type Refused struct {
	Status int
	Code   string
	Reason string
}

func (r *Refused) Error() string {
	return fmt.Sprintf("membership change refused (%d %s): %s", r.Status, r.Code, r.Reason)
}

// RefusedCode is the code of a refused change, or "" for any other error.
func RefusedCode(err error) string {
	var r *Refused
	if errors.As(err, &r) {
		return r.Code
	}
	return ""
}

func (c *Client) Health(ctx context.Context, pod string) (*Health, error) {
	status, body, err := c.T.Do(ctx, pod, "GET", "/health", nil)
	if err != nil {
		return nil, err
	}
	var h Health
	if err := json.Unmarshal(body, &h); err != nil {
		return nil, fmt.Errorf("%s /health answered %d with a body that is not health: %w", pod, status, err)
	}
	h.Healthy = status == 200
	return &h, nil
}

func (c *Client) Membership(ctx context.Context, pod string) (*Membership, error) {
	status, body, err := c.T.Do(ctx, pod, "GET", c.path("/api/v1/system/raft/membership"), nil)
	if err != nil {
		return nil, err
	}
	return membershipAnswer(status, body, c.Group, true)
}

// AddLearner adds node id, reachable at the two addresses, as a learner. The
// change is idempotent on the broker.
func (c *Client) AddLearner(ctx context.Context, via string, id int64, raftAddr, httpAddr string) (*Membership, error) {
	body, _ := json.Marshal(map[string]any{"id": id, "raft": raftAddr, "http": httpAddr})
	return c.change(ctx, via, "POST", c.path("/api/v1/system/raft/membership/learners"), body)
}

// Promote makes learners voters, in one change.
func (c *Client) Promote(ctx context.Context, via string, ids []int64) (*Membership, error) {
	body, _ := json.Marshal(map[string]any{"ids": ids})
	return c.change(ctx, via, "POST", c.path("/api/v1/system/raft/membership/promote"), body)
}

// Remove drops a voter or a learner from the membership.
func (c *Client) Remove(ctx context.Context, via string, id int64) (*Membership, error) {
	return c.change(ctx, via, "DELETE", c.path(fmt.Sprintf("/api/v1/system/raft/membership/members/%d", id)), nil)
}

func (c *Client) change(ctx context.Context, via, method, path string, body []byte) (*Membership, error) {
	status, out, err := c.T.Do(ctx, via, method, path, body)
	if err != nil {
		return nil, err
	}
	return membershipAnswer(status, out, c.Group, false)
}

// membershipAnswer reads a membership answer: a node of one group's, or, from
// a node of several groups that did not take `?group=`, the entry of `group`
// in its list of every group's (`{"groups": [{"group", "status", "body"}]}`).
// A read of the catalog's must say it is the catalog's (`read`); a change
// sent with `?group=catalog` reaches the catalog or is refused, and its
// answer is the change's.
func membershipAnswer(status int, body []byte, group string, read bool) (*Membership, error) {
	var a struct {
		OK         *bool       `json:"ok"`
		Code       string      `json:"code"`
		Error      string      `json:"error"`
		Membership *Membership `json:"membership"`
		// Set by the catalog's own answer: a node that knows no catalog
		// answers `?group=catalog` with its one group's membership.
		Catalog bool `json:"catalog"`
		Groups  []struct {
			Group  json.Number     `json:"group"`
			Status int             `json:"status"`
			Body   json.RawMessage `json:"body"`
		} `json:"groups"`
	}
	if err := json.Unmarshal(body, &a); err != nil {
		return nil, fmt.Errorf("the membership route answered %d with a body that is not JSON: %s", status, clip(body))
	}
	if a.Membership == nil && len(a.Groups) > 0 {
		for _, g := range a.Groups {
			// A client of no group asks for the node's own first group:
			// the cluster's own pods are group 0's.
			if g.Group.String() == group || (group == "" && g.Group.String() == "0") {
				return membershipAnswer(g.Status, g.Body, "", read)
			}
		}
		return nil, &Refused{Status: status, Code: "no_such_group",
			Reason: fmt.Sprintf("the node answered for its groups, and group %q is not one of them", group)}
	}
	if read && group == CatalogGroup && status == 200 && a.Membership != nil && !a.Catalog {
		return nil, &Refused{Status: status, Code: "not_the_catalog",
			Reason: "the node answered with a membership that is not the catalog's: it runs no catalog"}
	}
	if status != 200 || (a.OK != nil && !*a.OK) || a.Membership == nil {
		code, reason := a.Code, a.Error
		if code == "" {
			code = fmt.Sprintf("http_%d", status)
			// The broker's refusal of a token is the one that has no code.
			if status == 401 || status == 403 {
				reason += " (the operator sends the token in its own QUEEN_ADMIN_TOKEN: it must be one of the broker's admin role)"
			}
		}
		return nil, &Refused{Status: status, Code: code, Reason: reason}
	}
	return a.Membership, nil
}

// Probe writes one small key through pod and reports whether the write
// committed within the deadline of ctx. It is the only test that proves a
// cluster commits: a node can answer /health and hold a membership while
// nothing it takes ever commits.
//
// On a cluster made of sub-clusters a KV write goes wherever the catalog
// places its namespace, so it would prove only that one sub-cluster commits:
// there the probe is the broker's own, one write committed through the
// client's group on the pod it is sent to (PUT /api/v1/system/raft/probe).
func (c *Client) Probe(ctx context.Context, pod string) error {
	if c.Group != "" {
		status, out, err := c.T.Do(ctx, pod, "PUT", c.path("/api/v1/system/raft/probe"), nil)
		if err != nil {
			return err
		}
		// A release before the route: a pod of sub-cluster 0 still runs one
		// while the cluster turns into sub-clusters with an upgrade, and its
		// KV write lands in sub-cluster 0, the home of the probe's namespace.
		if !(status == 404 && c.Group == "0") {
			var a struct {
				Applied bool `json:"applied"`
			}
			if status != 200 || json.Unmarshal(out, &a) != nil || !a.Applied {
				return fmt.Errorf("the write probe of group %s through %s answered %d: %s", c.Group, pod, status, clip(out))
			}
			return nil
		}
	}
	body, _ := json.Marshal(map[string]any{
		"value":      time.Now().UTC().Format(time.RFC3339),
		"ttlSeconds": 600,
	})
	status, out, err := c.T.Do(ctx, pod, "PUT", "/api/v1/kv/queen-operator/probe", body)
	if err != nil {
		return err
	}
	var a struct {
		Applied bool `json:"applied"`
	}
	if status != 200 || json.Unmarshal(out, &a) != nil || !a.Applied {
		return fmt.Errorf("the write probe through %s answered %d: %s", pod, status, clip(out))
	}
	return nil
}

func clip(b []byte) string {
	const max = 200
	if len(b) > max {
		return string(b[:max]) + "..."
	}
	return string(b)
}
