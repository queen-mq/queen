package controller

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	queenv1 "github.com/queen-mq/queen/deploy/operator/api/v1alpha1"
)

// identityEnv are the settings that say where a node keeps its data, which
// node it is, how it replicates and how its data is laid out. A running
// cluster is taken over only when its pods and the QueenCluster agree on each
// of them: a node restarted with another value would start on another
// directory, under another id or with another engine, and one that starts on
// a new directory (a replacement, a new voter) would lay out its queue logs
// unlike the others (QUEEN_QLOG_SHARDS: an existing directory keeps its own).
var identityEnv = []string{
	"QUEEN_RAFT_DIR",
	"QUEEN_RAFT_NODE_ID",
	"QUEEN_RAFT_PEERS",
	"QUEEN_RAFT_REPLICATOR",
	"QUEEN_RAFT_GROUPS",
	// Namespaces (PLAN_NAMESPACES.md): the groups after the tenant groups,
	// and which nodes run each group. A node restarted with another value
	// would open other groups, or none of a group it holds.
	"QUEEN_NAMESPACE_GROUPS",
	"QUEEN_GROUP_MEMBERS",
	// A cluster made of sub-clusters (PLAN_GROUPS_AND_MOVES.md): the node's
	// sub-cluster, for life. Restarted with another, it would open another
	// group.
	"QUEEN_SUB_CLUSTER",
	"QUEEN_QLOG_SHARDS",
	"PORT",
}

// What the broker takes for each of them when it is not set (config.rs,
// replicator/node.rs, raft/cluster.rs, facade/groups.rs, qlog/set.rs).
// QUEEN_RAFT_PEERS has none: a node without it has no peers.
var identityDefaults = map[string]string{
	"QUEEN_RAFT_DIR":         "/var/lib/queen/raft",
	"QUEEN_RAFT_NODE_ID":     "1",
	"QUEEN_RAFT_REPLICATOR":  "local",
	"QUEEN_RAFT_GROUPS":      "1",
	"QUEEN_NAMESPACE_GROUPS": "0",
	"QUEEN_GROUP_MEMBERS":    "",
	"QUEEN_SUB_CLUSTER":      "",
	"QUEEN_QLOG_SHARDS":      "0",
	"PORT":                   "6632",
}

// identity is a setting as the broker reads it: its default when unset, the
// replicator's two names for raft as one, a number as a number.
func identity(name, value string, set bool) (string, bool) {
	if !set {
		value, set = identityDefaults[name]
		if !set {
			return "", false
		}
	}
	value = strings.TrimSpace(value)
	switch name {
	case "QUEEN_RAFT_REPLICATOR":
		value = strings.ToLower(value)
		switch value {
		case "", "local":
			value = "local"
		case "raft":
			value = "openraft"
		}
	case "QUEEN_RAFT_GROUPS", "QUEEN_NAMESPACE_GROUPS", "QUEEN_QLOG_SHARDS", "PORT":
		if n, err := strconv.ParseUint(value, 10, 64); err == nil {
			value = strconv.FormatUint(n, 10)
		}
	case "QUEEN_GROUP_MEMBERS":
		value = canonicalGroupMembers(value)
	}
	return value, true
}

// canonicalGroupMembers writes QUEEN_GROUP_MEMBERS as the broker reads it
// (facade/groups.rs, parse_group_members): its groups in number order, each
// group's nodes in id order, no spaces. A value it cannot read is kept as
// written, and compared as such.
func canonicalGroupMembers(raw string) string {
	type group struct {
		n     uint64
		nodes []uint64
	}
	var groups []group
	for _, part := range strings.Split(raw, ";") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		g, ids, ok := strings.Cut(part, "=")
		if !ok {
			return raw
		}
		n, err := strconv.ParseUint(strings.TrimSpace(g), 10, 64)
		if err != nil {
			return raw
		}
		var nodes []uint64
		for _, id := range strings.Split(ids, ",") {
			id = strings.TrimSpace(id)
			if id == "" {
				continue
			}
			v, err := strconv.ParseUint(id, 10, 64)
			if err != nil {
				return raw
			}
			nodes = append(nodes, v)
		}
		sort.Slice(nodes, func(i, j int) bool { return nodes[i] < nodes[j] })
		groups = append(groups, group{n, nodes})
	}
	sort.Slice(groups, func(i, j int) bool { return groups[i].n < groups[j].n })
	parts := make([]string, 0, len(groups))
	for _, g := range groups {
		ids := make([]string, len(g.nodes))
		for i, v := range g.nodes {
			ids[i] = strconv.FormatUint(v, 10)
		}
		parts = append(parts, strconv.FormatUint(g.n, 10)+"="+strings.Join(ids, ","))
	}
	return strings.Join(parts, ";")
}

// selectorBlocked says why the operator's pod template cannot go into this
// StatefulSet: its selector, which never changes, asks for a label the
// template would not carry. "" when every label it selects by is there.
func selectorBlocked(qc *queenv1.QueenCluster, sts *appsv1.StatefulSet, labels map[string]string) string {
	sel := sts.Spec.Selector
	if sel == nil {
		return fmt.Sprintf("StatefulSet %s has no selector", sts.Name)
	}
	if len(sel.MatchExpressions) > 0 {
		return fmt.Sprintf("StatefulSet %s selects its pods with expressions: the operator can only take over one that selects by labels", sts.Name)
	}
	reserved := selectorLabels(qc)
	var add, never []string
	for _, k := range sortedKeys(sel.MatchLabels) {
		v := sel.MatchLabels[k]
		if labels[k] == v {
			continue
		}
		if own, ok := reserved[k]; ok {
			never = append(never, fmt.Sprintf("%s=%s (the operator sets %s)", k, v, own))
		} else {
			add = append(add, fmt.Sprintf("%s: %q", k, v))
		}
	}
	if len(never) > 0 {
		return fmt.Sprintf("StatefulSet %s selects its pods by %s: it cannot be taken over",
			sts.Name, strings.Join(never, ", "))
	}
	if len(add) > 0 {
		return fmt.Sprintf("StatefulSet %s selects its pods by labels the QueenCluster's pods would not carry: add %s to spec.podLabels",
			sts.Name, strings.Join(add, ", "))
	}
	return ""
}

// takeoverBlocked says why a StatefulSet that the QueenCluster does not
// control yet cannot be taken over now, or "" when it can. `pods` are the
// pods its selector finds.
//
// Taking over changes nothing but who runs the cluster: the operator writes
// its own pod template, and later restarts the pods into it one at a time.
// So the template must find the same data and the same node in each pod, and
// every pod must carry the operator's labels before its Services are made to
// select by them: until then nothing is touched, Services included.
func takeoverBlocked(qc *queenv1.QueenCluster, sts *appsv1.StatefulSet, pods []corev1.Pod) string {
	if owner := metav1.GetControllerOf(sts); owner != nil {
		return fmt.Sprintf("StatefulSet %s is controlled by %s %s: the operator does not take it from another controller",
			sts.Name, owner.Kind, owner.Name)
	}
	replicas := 1
	if sts.Spec.Replicas != nil {
		replicas = int(*sts.Spec.Replicas)
	}
	want := podTemplate(qc, replicas)
	if why := selectorBlocked(qc, sts, want.Labels); why != "" {
		return why
	}

	var problems []string
	if sts.Spec.ServiceName != headlessName(qc) {
		problems = append(problems, fmt.Sprintf("its pods are named under the Service %s, the QueenCluster's under %s",
			sts.Spec.ServiceName, headlessName(qc)))
	}
	if n := len(sts.Spec.VolumeClaimTemplates); n != 1 || sts.Spec.VolumeClaimTemplates[0].Name != dataVolume {
		problems = append(problems, fmt.Sprintf("its pods need one volume claim template named %q", dataVolume))
	}
	if len(sts.Spec.Template.Spec.Containers) == 0 {
		problems = append(problems, "its pod template has no container")
	} else {
		have := &sts.Spec.Template.Spec.Containers[0]
		wantC := &want.Spec.Containers[0]
		if m := mountPath(have, dataVolume); m != dataDir {
			problems = append(problems, fmt.Sprintf("its pods mount their volume at %q, the QueenCluster's at %q", m, dataDir))
		}
		for _, name := range identityEnv {
			hv, hset := envValue(have, name)
			wv, wset := envValue(wantC, name)
			h, hok := identity(name, hv, hset)
			w, wok := identity(name, wv, wset)
			if h == w && hok == wok {
				continue
			}
			problems = append(problems, envProblem(name, h, hok, hset, w, wok))
		}
	}
	if len(problems) > 0 {
		return fmt.Sprintf("StatefulSet %s cannot be taken over as the QueenCluster is: %s", sts.Name, strings.Join(problems, "; "))
	}

	var unlabeled []string
	for i := range pods {
		p := &pods[i]
		if !metav1.IsControlledBy(p, sts) {
			continue
		}
		for k, v := range selectorLabels(qc) {
			if p.Labels[k] != v {
				unlabeled = append(unlabeled, p.Name)
				break
			}
		}
	}
	if len(unlabeled) > 0 {
		sort.Strings(unlabeled)
		return fmt.Sprintf("the pods of StatefulSet %s do not carry the operator's labels, and its Services would select no pod: "+
			"kubectl -n %s label pod %s app.kubernetes.io/name=queen app.kubernetes.io/instance=%s --overwrite",
			sts.Name, qc.Namespace, strings.Join(unlabeled, " "), qc.Name)
	}
	return ""
}

// envValue is what a container's variable is set to, as Kubernetes reads a
// list that names it twice: the last one wins. A variable set from a
// reference reads as unset.
func envValue(c *corev1.Container, name string) (string, bool) {
	value, ok := "", false
	for _, e := range c.Env {
		if e.Name == name {
			value, ok = e.Value, e.ValueFrom == nil
		}
	}
	return value, ok
}

// envProblem says how a setting differs and what to change. `explicit` says
// whether the pods set it themselves, rather than take the broker's default.
func envProblem(name, have string, hok, explicit bool, want string, wok bool) string {
	show := func(v string, ok bool) string {
		if !ok {
			return "unset"
		}
		return fmt.Sprintf("%q", v)
	}
	p := fmt.Sprintf("%s is %s in its pods and would be %s", name, show(have, hok), show(want, wok))
	switch name {
	case "QUEEN_RAFT_DIR":
		// dataSubdir cannot change on an existing object; this one controls
		// nothing yet, so it can go.
		const again = ": it cannot change on a QueenCluster, and this one controls nothing yet"
		switch {
		case strings.HasPrefix(have, dataDir+"/") && !strings.Contains(strings.TrimPrefix(have, dataDir+"/"), "/"):
			return p + fmt.Sprintf(": delete the QueenCluster and create it again with spec.storage.dataSubdir %q", strings.TrimPrefix(have, dataDir+"/")) + again
		case have == dataDir:
			return p + ": delete the QueenCluster and create it again without spec.storage.dataSubdir" + again
		}
		return p + ": the operator keeps the data at the volume's top or in one directory of it"
	case "QUEEN_RAFT_PEERS", "PORT":
		return p + ": spec.port, spec.raftPort and spec.clusterDomain must be the cluster's"
	case "QUEEN_RAFT_REPLICATOR", "QUEEN_RAFT_NODE_ID":
		return p + ": the operator runs raft clusters whose node ids come from the pods' ordinals"
	}
	if explicit {
		return p + fmt.Sprintf(": set it to %q in spec.env", have)
	}
	return p + ": remove it from spec.env"
}

func mountPath(c *corev1.Container, volume string) string {
	for _, m := range c.VolumeMounts {
		if m.Name == volume {
			return m.MountPath
		}
	}
	return ""
}

func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
