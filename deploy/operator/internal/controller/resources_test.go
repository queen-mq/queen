package controller

import (
	"testing"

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
