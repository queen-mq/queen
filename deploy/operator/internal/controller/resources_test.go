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

func TestASubClusterIsTheClustersTemplateUnderItsOwnNameAndNumber(t *testing.T) {
	qc := &queenv1.QueenCluster{ObjectMeta: metav1.ObjectMeta{Name: "queen", Namespace: "queen"},
		Spec: queenv1.QueenClusterSpec{Version: "2.13.0", SecretName: "queen", Proxy: queenv1.ProxySpec{Enabled: true}}}
	setDefaults(qc)
	// Without sub-clusters the cluster's pods are what they were.
	before := podTemplate(qc, 3)
	if _, ok := envValue(&before.Spec.Containers[0], "QUEEN_SUB_CLUSTER"); ok {
		t.Fatalf("no sub-cluster env without sub-clusters")
	}

	qc.Spec.SubClusters = []queenv1.SubClusterSpec{{Number: 2, Replicas: 1}}
	main := &podTemplate(qc, 3).Spec.Containers[0]
	if v, _ := envValue(main, "QUEEN_SUB_CLUSTER"); v != "0" {
		t.Fatalf("the cluster's own pods are sub-cluster 0, got %q", v)
	}
	mainPeers, _ := envValue(main, "QUEEN_RAFT_PEERS")
	if v, _ := envValue(main, "QUEEN_CATALOG_PEERS"); v != mainPeers {
		t.Fatalf("the catalog is the cluster's own pods: %q, not %q", v, mainPeers)
	}

	sts := subStatefulSet(qc, qc.Spec.SubClusters[0], 1)
	if sts.Name != "queen-sc2" || *sts.Spec.Replicas != 1 {
		t.Fatalf("StatefulSet %s with %d pods", sts.Name, *sts.Spec.Replicas)
	}
	if sts.Spec.ServiceName != "queen-sc2-headless" {
		t.Fatalf("its peer Service: %s", sts.Spec.ServiceName)
	}
	if sts.Spec.UpdateStrategy.Type != appsv1.OnDeleteStatefulSetStrategyType {
		t.Fatalf("the operator rolls a sub-cluster as it rolls the cluster: OnDelete, got %s", sts.Spec.UpdateStrategy.Type)
	}
	if sts.Labels[clusterLabel] != "queen" || sts.Labels[subClusterLabel] != "2" {
		t.Fatalf("labels %v", sts.Labels)
	}
	if sts.Spec.Selector.MatchLabels["app.kubernetes.io/instance"] != "queen-sc2" {
		t.Fatalf("a selector of its own: %v", sts.Spec.Selector.MatchLabels)
	}
	c := &sts.Spec.Template.Spec.Containers[0]
	if v, _ := envValue(c, "QUEEN_SUB_CLUSTER"); v != "2" {
		t.Fatalf("QUEEN_SUB_CLUSTER %q", v)
	}
	if v, _ := envValue(c, "QUEEN_CATALOG_PEERS"); v != mainPeers {
		t.Fatalf("QUEEN_CATALOG_PEERS %q, not the cluster's pods %q", v, mainPeers)
	}
	peers, _ := envValue(c, "QUEEN_RAFT_PEERS")
	if !strings.HasPrefix(peers, "1=queen-sc2-0.queen-sc2-headless.") || strings.Contains(peers, ",") {
		t.Fatalf("its own one pod as its peers: %q", peers)
	}
	// No proxy in a sub-cluster (sub-cluster 0 runs the proxy).
	if _, ok := envValue(c, "QUEEN_PROXY_EMBEDDED"); ok {
		t.Fatalf("no proxy in a sub-cluster")
	}
	// Kafka runs on every sub-cluster when enabled on the cluster, advertising
	// the sub-cluster's own headless DNS name.
	qcKafka := qc.DeepCopy()
	qcKafka.Spec.Kafka.Enabled = true
	qcKafka.Spec.Kafka.Port = 9092
	stsK := subStatefulSet(qcKafka, qcKafka.Spec.SubClusters[0], 1)
	cK := &stsK.Spec.Template.Spec.Containers[0]
	if v, _ := envValue(cK, "QUEEN_KAFKA_EMBEDDED"); v != "true" {
		t.Fatalf("expected QUEEN_KAFKA_EMBEDDED=true on sub-cluster, got %q", v)
	}
	if v, _ := envValue(cK, "QUEEN_KAFKA_ADVERTISED_ADDR"); !strings.Contains(v, "queen-sc2-headless.") {
		t.Fatalf("expected sub-cluster headless DNS in QUEEN_KAFKA_ADVERTISED_ADDR, got %q", v)
	}
	svcK := subHeadlessService(qcKafka, qcKafka.Spec.SubClusters[0])
	hasKafkaPort := false
	for _, p := range svcK.Spec.Ports {
		if p.Name == "kafka" && p.Port == 9092 {
			hasKafkaPort = true
		}
	}
	if !hasKafkaPort {
		t.Fatalf("expected kafka port 9092 on sub-cluster headless service, got %v", svcK.Spec.Ports)
	}
	svc := subHeadlessService(qc, qc.Spec.SubClusters[0])
	if svc.Name != "queen-sc2-headless" || svc.Spec.Selector["app.kubernetes.io/instance"] != "queen-sc2" {
		t.Fatalf("service %s selects %v", svc.Name, svc.Spec.Selector)
	}
}

// On the machine's network the host name is the machine's, and the broker
// takes its node id from HOSTNAME: without the pod's name there it does not
// start. The peers are cluster names: without the cluster's DNS it never
// finds them.
func TestAPodOnTheMachinesNetworkKeepsItsNameAndTheClustersDNS(t *testing.T) {
	qc := &queenv1.QueenCluster{ObjectMeta: metav1.ObjectMeta{Name: "queen", Namespace: "queen"},
		Spec: queenv1.QueenClusterSpec{Version: "2.13.0", SecretName: "queen",
			SubClusters: []queenv1.SubClusterSpec{{Number: 1, Replicas: 3}}}}
	setDefaults(qc)
	hostname := func(tmpl corev1.PodTemplateSpec) string {
		path := ""
		for _, e := range tmpl.Spec.Containers[0].Env {
			if e.Name == "HOSTNAME" && e.ValueFrom != nil && e.ValueFrom.FieldRef != nil {
				path = e.ValueFrom.FieldRef.FieldPath
			}
		}
		return path
	}
	templates := func() map[string]corev1.PodTemplateSpec {
		return map[string]corev1.PodTemplateSpec{
			"the cluster":   podTemplate(qc, 3),
			"a sub-cluster": subStatefulSet(qc, qc.Spec.SubClusters[0], 3).Spec.Template,
		}
	}

	// Unset, the template is what it was before the setting existed: anything
	// more in it restarts the pods of every running cluster.
	before := templates()
	for what, tmpl := range before {
		if tmpl.Spec.HostNetwork || tmpl.Spec.DNSPolicy != "" || hostname(tmpl) != "" {
			t.Fatalf("%s, without hostNetwork: %v, DNS %q, HOSTNAME from %q", what, tmpl.Spec.HostNetwork, tmpl.Spec.DNSPolicy, hostname(tmpl))
		}
	}

	qc.Spec.HostNetwork = true
	for what, tmpl := range templates() {
		if !tmpl.Spec.HostNetwork {
			t.Fatalf("%s is not on the machine's network", what)
		}
		if tmpl.Spec.DNSPolicy != corev1.DNSClusterFirstWithHostNet {
			t.Fatalf("%s: DNS policy %q", what, tmpl.Spec.DNSPolicy)
		}
		if p := hostname(tmpl); p != "metadata.name" {
			t.Fatalf("%s: HOSTNAME from %q", what, p)
		}
		if tmpl.Annotations[hashAnnotation] == before[what].Annotations[hashAnnotation] {
			t.Fatalf("%s: a pod on the pod network must count as running an old template", what)
		}
	}
}
