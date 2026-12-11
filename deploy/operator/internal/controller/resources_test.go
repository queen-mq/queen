package controller

import (
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	queenv1 "github.com/queen-mq/queen/deploy/operator/api/v1alpha1"
)

func TestTheNodesDataIsWhereDataSubdirSays(t *testing.T) {
	qc := &queenv1.QueenCluster{ObjectMeta: metav1.ObjectMeta{Name: "queen", Namespace: "queen"},
		Spec: queenv1.QueenClusterSpec{Version: "2.12.1", SecretName: "queen", Proxy: queenv1.ProxySpec{Enabled: true}}}
	setDefaults(qc)

	env := func() (string, string) {
		c := &podTemplate(qc, 3).Spec.Containers[0]
		dir, _ := envValue(c, "QUEEN_RAFT_DIR")
		spool, _ := envValue(c, "QUEEN_PROXY_SPOOL_DIR")
		return dir, spool
	}
	dir, spool := env()
	if dir != "/var/lib/queen/raft" || spool != "/var/lib/queen/raft/proxy-spool" {
		t.Fatalf("without dataSubdir: QUEEN_RAFT_DIR %q, spool %q", dir, spool)
	}
	before := podTemplate(qc, 3).Annotations[hashAnnotation]

	qc.Spec.Storage.DataSubdir = "gen2"
	dir, spool = env()
	if dir != "/var/lib/queen/raft/gen2" {
		t.Fatalf("with dataSubdir gen2: QUEEN_RAFT_DIR %q", dir)
	}
	// The proxy's spool stays at the volume's top, where a chart keeps it.
	if spool != "/var/lib/queen/raft/proxy-spool" {
		t.Fatalf("with dataSubdir gen2: spool %q", spool)
	}
	if podTemplate(qc, 3).Annotations[hashAnnotation] == before {
		t.Fatalf("a pod on the old directory must count as running an old template")
	}
}

func TestThePodsKeepWhatTheyMountAtTheVolumesTop(t *testing.T) {
	qc := &queenv1.QueenCluster{ObjectMeta: metav1.ObjectMeta{Name: "queen", Namespace: "queen"},
		Spec: queenv1.QueenClusterSpec{Version: "2.12.1", SecretName: "queen", Storage: queenv1.StorageSpec{DataSubdir: "gen2"}}}
	setDefaults(qc)
	c := podTemplate(qc, 3).Spec.Containers[0]
	if m := mountPath(&c, dataVolume); m != dataDir {
		t.Fatalf("the volume is mounted at %q", m)
	}
	var data *corev1.VolumeMount
	for i := range c.VolumeMounts {
		if c.VolumeMounts[i].Name == dataVolume {
			data = &c.VolumeMounts[i]
		}
	}
	if data == nil || data.SubPath != "" {
		t.Fatalf("the whole volume is mounted, the subdirectory chosen by QUEEN_RAFT_DIR: %+v", data)
	}
}

func TestTheContainerIsNamedAsTheSpecSays(t *testing.T) {
	qc := &queenv1.QueenCluster{ObjectMeta: metav1.ObjectMeta{Name: "queen", Namespace: "queen"},
		Spec: queenv1.QueenClusterSpec{Version: "2.12.2", SecretName: "queen"}}
	setDefaults(qc)
	tmpl := podTemplate(qc, 3)
	if n := tmpl.Spec.Containers[0].Name; n != "queen" {
		t.Fatalf("without containerName the container is %q", n)
	}
	before := tmpl.Annotations[hashAnnotation]

	qc.Spec.ContainerName = "queen-mq-v2"
	tmpl = podTemplate(qc, 3)
	if n := tmpl.Spec.Containers[0].Name; n != "queen-mq-v2" {
		t.Fatalf("with containerName queen-mq-v2 the container is %q", n)
	}
	if tmpl.Annotations[hashAnnotation] == before {
		t.Fatalf("a pod with the old container name must count as running an old template")
	}
}

// Kubernetes applies a StatefulSet's claim policy to every scale-down, a
// `kubectl scale` to zero included: the StatefulSet must keep every claim.
func TestTheStatefulSetKeepsEveryClaim(t *testing.T) {
	qc := &queenv1.QueenCluster{ObjectMeta: metav1.ObjectMeta{Name: "queen", Namespace: "queen"},
		Spec: queenv1.QueenClusterSpec{Version: "2.12.2", SecretName: "queen"}}
	setDefaults(qc)
	p := statefulSet(qc, 3).Spec.PersistentVolumeClaimRetentionPolicy
	if p == nil || p.WhenScaled != appsv1.RetainPersistentVolumeClaimRetentionPolicyType || p.WhenDeleted != appsv1.RetainPersistentVolumeClaimRetentionPolicyType {
		t.Fatalf("want Retain when scaled and when deleted, got %+v", p)
	}
}

func TestAClaimNamesItsPod(t *testing.T) {
	qc := &queenv1.QueenCluster{ObjectMeta: metav1.ObjectMeta{Name: "queen-mq-v2", Namespace: "queen"}}
	for name, want := range map[string]int{"data-queen-mq-v2-0": 0, "data-queen-mq-v2-4": 4, "data-queen-mq-v2-12": 12} {
		if n, ok := claimOrdinal(qc, name); !ok || n != want {
			t.Fatalf("%s: got %d %v", name, n, ok)
		}
	}
	for _, name := range []string{"data-queen-mq-v2-04", "data-queen-mq-v2-x", "data-queen-mq-v2-", "data-queen-mq-v3-1", "wal-queen-mq-v2-1", "data-queen-mq-v2-1-a"} {
		if _, ok := claimOrdinal(qc, name); ok {
			t.Fatalf("%s is not a claim of the cluster's pods", name)
		}
	}
}

// A StatefulSet scaled to zero by hand still gets a peer list that names the
// voters: a pod brought back from an empty list starts without a Raft
// network and never finds the others.
func TestThePeerListNamesTheVotersWhateverThePodCount(t *testing.T) {
	qc := &queenv1.QueenCluster{ObjectMeta: metav1.ObjectMeta{Name: "b", Namespace: "fix"},
		Spec: queenv1.QueenClusterSpec{Version: "2.12.2", SecretName: "queen", Replicas: 3}}
	setDefaults(qc)
	count := func(pods int) int {
		v, _ := envValue(&podTemplate(qc, pods).Spec.Containers[0], "QUEEN_RAFT_PEERS")
		if v == "" {
			return 0
		}
		return len(strings.Split(v, ","))
	}
	for pods, want := range map[int]int{0: 3, 1: 3, 3: 3, 4: 4, 5: 5} {
		if got := count(pods); got != want {
			t.Fatalf("with %d pods the peer list names %d nodes, want %d", pods, got, want)
		}
	}
}
