package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	queenv1 "github.com/queen-mq/queen/deploy/operator/api/v1alpha1"
	"github.com/queen-mq/queen/deploy/operator/internal/broker"
)

// A cluster a Helm chart made, as the private charts that run Queen do: the
// pods selected by `run`, the container named after the release, the data in
// a directory of the volume, the log in four shards.
const (
	chartName = "queen-mq"
	chartNS   = "queen"
)

func chartPeers(pods int) string {
	parts := make([]string, pods)
	for i := range parts {
		host := fmt.Sprintf("%s-%d.%s-headless.%s.svc.cluster.local", chartName, i, chartName, chartNS)
		parts[i] = fmt.Sprintf("%d=%s:7400/%s:6632", i+1, host, host)
	}
	return strings.Join(parts, ",")
}

func chartStatefulSet() *appsv1.StatefulSet {
	return &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: chartName, Namespace: chartNS, UID: "sts-uid",
			Labels: map[string]string{"run": chartName}},
		Spec: appsv1.StatefulSetSpec{
			Replicas:            ptr.To(int32(3)),
			ServiceName:         chartName + "-headless",
			PodManagementPolicy: appsv1.ParallelPodManagement,
			UpdateStrategy:      appsv1.StatefulSetUpdateStrategy{Type: appsv1.RollingUpdateStatefulSetStrategyType},
			Selector:            &metav1.LabelSelector{MatchLabels: map[string]string{"run": chartName}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"run": chartName, "app.kubernetes.io/name": chartName}},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{
					Name: chartName,
					Env: []corev1.EnvVar{
						{Name: "QUEEN_RAFT_REPLICATOR", Value: "openraft"},
						{Name: "QUEEN_RAFT_DIR", Value: "/var/lib/queen/raft/gen2"},
						{Name: "QUEEN_QLOG_SHARDS", Value: "4"},
						{Name: "QUEEN_RAFT_NODE_ID", Value: "ordinal"},
						{Name: "QUEEN_RAFT_PEERS", Value: chartPeers(3)},
						{Name: "QUEEN_RAFT_TOKEN", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
							LocalObjectReference: corev1.LocalObjectReference{Name: "chart-secret"}, Key: "QUEEN_RAFT_TOKEN"}}},
						{Name: "PORT", Value: "6632"},
						{Name: "LOG_LEVEL", Value: "info"},
					},
					VolumeMounts: []corev1.VolumeMount{{Name: "data", MountPath: "/var/lib/queen/raft"}, {Name: "tmp", MountPath: "/tmp"}},
				}}},
			},
			VolumeClaimTemplates: []corev1.PersistentVolumeClaim{{
				ObjectMeta: metav1.ObjectMeta{Name: "data"},
				Spec: corev1.PersistentVolumeClaimSpec{Resources: corev1.VolumeResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("50Gi")}}},
			}},
		},
	}
}

func chartPods(sts *appsv1.StatefulSet, labeled bool) []corev1.Pod {
	var pods []corev1.Pod
	for i := 0; i < 3; i++ {
		labels := map[string]string{"run": chartName, "app.kubernetes.io/name": chartName}
		if labeled {
			labels["app.kubernetes.io/name"] = "queen"
			labels["app.kubernetes.io/instance"] = chartName
		}
		pods = append(pods, corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: fmt.Sprintf("%s-%d", chartName, i), Namespace: chartNS, Labels: labels,
				OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "StatefulSet",
					Name: sts.Name, UID: sts.UID, Controller: ptr.To(true)}},
			},
			Spec: sts.Spec.Template.Spec,
		})
	}
	return pods
}

// The QueenCluster that takes that chart's cluster over as it is.
func chartQueenCluster() *queenv1.QueenCluster {
	qc := &queenv1.QueenCluster{
		TypeMeta:   metav1.TypeMeta{APIVersion: queenv1.GroupVersion.String(), Kind: "QueenCluster"},
		ObjectMeta: metav1.ObjectMeta{Name: chartName, Namespace: chartNS, UID: "qc-uid", Generation: 1},
		Spec: queenv1.QueenClusterSpec{
			Version:       "2.12.1",
			Replicas:      3,
			SecretName:    "queen-operator",
			Storage:       queenv1.StorageSpec{Size: resource.MustParse("50Gi"), DataSubdir: "gen2"},
			ContainerName: chartName,
			PodLabels:     map[string]string{"run": chartName},
			Env:           []corev1.EnvVar{{Name: "QUEEN_QLOG_SHARDS", Value: "4"}, {Name: "LOG_LEVEL", Value: "info"}},
		},
	}
	setDefaults(qc)
	return qc
}

func expectBlocked(t *testing.T, why string, in ...string) {
	t.Helper()
	if why == "" {
		t.Fatalf("want the takeover blocked, got nothing in the way")
	}
	for _, s := range in {
		if !strings.Contains(why, s) {
			t.Fatalf("want %q in: %s", s, why)
		}
	}
}

func TestAChartClusterIsTakenOverWhenNothingButWhoRunsItChanges(t *testing.T) {
	sts := chartStatefulSet()
	if why := takeoverBlocked(chartQueenCluster(), sts, chartPods(sts, true)); why != "" {
		t.Fatalf("want nothing in the way, got: %s", why)
	}
}

func TestPodsWithoutTheOperatorsLabelsHoldTheTakeoverBack(t *testing.T) {
	sts := chartStatefulSet()
	pods := chartPods(sts, false)
	pods[1].Labels["app.kubernetes.io/name"] = "queen"
	pods[1].Labels["app.kubernetes.io/instance"] = chartName
	expectBlocked(t, takeoverBlocked(chartQueenCluster(), sts, pods),
		"Services would select no pod",
		"kubectl -n queen label pod queen-mq-0 queen-mq-2 app.kubernetes.io/name=queen app.kubernetes.io/instance=queen-mq --overwrite")
}

func TestPodsOfAnotherControllerAreNotTheStatefulSets(t *testing.T) {
	sts := chartStatefulSet()
	pods := chartPods(sts, true)
	stray := chartPods(sts, false)[0]
	stray.Name = "queen-mq-job"
	stray.OwnerReferences = nil
	if why := takeoverBlocked(chartQueenCluster(), sts, append(pods, stray)); why != "" {
		t.Fatalf("a pod the StatefulSet does not control must not count, got: %s", why)
	}
}

func TestTheDataDirectoryMustBeTheOneThePodsUse(t *testing.T) {
	sts := chartStatefulSet()
	qc := chartQueenCluster()
	qc.Spec.Storage.DataSubdir = ""
	expectBlocked(t, takeoverBlocked(qc, sts, chartPods(sts, true)),
		`QUEEN_RAFT_DIR is "/var/lib/queen/raft/gen2" in its pods and would be "/var/lib/queen/raft"`,
		`delete the QueenCluster and create it again with spec.storage.dataSubdir "gen2"`, "controls nothing yet")

	qc.Spec.Storage.DataSubdir = "gen3"
	expectBlocked(t, takeoverBlocked(qc, sts, chartPods(sts, true)), `create it again with spec.storage.dataSubdir "gen2"`)

	root := chartStatefulSet()
	root.Spec.Template.Spec.Containers[0].Env[1].Value = "/var/lib/queen/raft"
	expectBlocked(t, takeoverBlocked(chartQueenCluster(), root, chartPods(root, true)), "create it again without spec.storage.dataSubdir")

	moved := chartStatefulSet()
	moved.Spec.Template.Spec.Containers[0].VolumeMounts[0].MountPath = "/data"
	expectBlocked(t, takeoverBlocked(chartQueenCluster(), moved, chartPods(moved, true)), `mount their volume at "/data"`)
}

func TestTheLayoutAndTheEngineMustNotChange(t *testing.T) {
	sts := chartStatefulSet()
	qc := chartQueenCluster()
	qc.Spec.Env = nil
	expectBlocked(t, takeoverBlocked(qc, sts, chartPods(sts, true)),
		`QUEEN_QLOG_SHARDS is "4" in its pods and would be "0": set it to "4" in spec.env`)

	// The last of two values is the one a pod gets.
	qc = chartQueenCluster()
	qc.Spec.Env = append(qc.Spec.Env, corev1.EnvVar{Name: "QUEEN_QLOG_SHARDS", Value: "8"})
	expectBlocked(t, takeoverBlocked(qc, sts, chartPods(sts, true)), `would be "8"`)

	qc = chartQueenCluster()
	qc.Spec.Env = append(qc.Spec.Env, corev1.EnvVar{Name: "QUEEN_RAFT_GROUPS", Value: "2"})
	expectBlocked(t, takeoverBlocked(qc, sts, chartPods(sts, true)),
		`QUEEN_RAFT_GROUPS is "1" in its pods and would be "2": remove it from spec.env`)

	local := chartStatefulSet()
	local.Spec.Template.Spec.Containers[0].Env = local.Spec.Template.Spec.Containers[0].Env[1:]
	expectBlocked(t, takeoverBlocked(chartQueenCluster(), local, chartPods(local, true)),
		`QUEEN_RAFT_REPLICATOR is "local" in its pods and would be "openraft"`)
}

// A setting left to the broker's default and the same value written out are
// one setting, and so are the replicator's two names for raft.
func TestADefaultAndTheSameValueWrittenOutAgree(t *testing.T) {
	sts := chartStatefulSet()
	env := sts.Spec.Template.Spec.Containers[0].Env
	env[0].Value = "raft"             // QUEEN_RAFT_REPLICATOR
	env[2].Value = "04"               // QUEEN_QLOG_SHARDS
	env = append(env[:6], env[7:]...) // no PORT: 6632
	env = append(env, corev1.EnvVar{Name: "QUEEN_RAFT_GROUPS", Value: "1"})
	sts.Spec.Template.Spec.Containers[0].Env = env
	if why := takeoverBlocked(chartQueenCluster(), sts, chartPods(sts, true)); why != "" {
		t.Fatalf("want nothing in the way, got: %s", why)
	}
}

// The StatefulSet of the manifest in the docs (manage/kubernetes.mdx): its
// pods selected by `app: queen`, no PORT, the data at the volume's top.
func TestTheDocsManifestIsTakenOver(t *testing.T) {
	sts := chartStatefulSet()
	sts.Name, sts.Spec.ServiceName = "queen", "queen-headless"
	sts.Spec.Selector.MatchLabels = map[string]string{"app": "queen"}
	sts.Spec.Template.Labels = map[string]string{"app": "queen"}
	c := &sts.Spec.Template.Spec.Containers[0]
	c.Name = "queen"
	var env []corev1.EnvVar
	for _, e := range c.Env {
		switch e.Name {
		case "PORT", "QUEEN_QLOG_SHARDS":
		case "QUEEN_RAFT_DIR":
			env = append(env, corev1.EnvVar{Name: e.Name, Value: "/var/lib/queen/raft"})
		case "QUEEN_RAFT_PEERS":
			env = append(env, corev1.EnvVar{Name: e.Name, Value: strings.ReplaceAll(e.Value, chartName, "queen")})
		default:
			env = append(env, e)
		}
	}
	c.Env = env
	qc := chartQueenCluster()
	qc.Name = "queen"
	qc.Spec.Storage.DataSubdir = ""
	qc.Spec.Env = nil
	qc.Spec.PodLabels = map[string]string{"app": "queen"}
	pods := chartPods(sts, true)
	for i := range pods {
		pods[i].Labels["app.kubernetes.io/instance"] = "queen"
	}
	if why := takeoverBlocked(qc, sts, pods); why != "" {
		t.Fatalf("want nothing in the way, got: %s", why)
	}
}

func TestTheAddressesMustBeTheClusters(t *testing.T) {
	sts := chartStatefulSet()
	qc := chartQueenCluster()
	qc.Spec.RaftPort = 7500
	expectBlocked(t, takeoverBlocked(qc, sts, chartPods(sts, true)), "QUEEN_RAFT_PEERS", "spec.raftPort")

	qc = chartQueenCluster()
	qc.Spec.Port = 6633
	expectBlocked(t, takeoverBlocked(qc, sts, chartPods(sts, true)), `PORT is "6632" in its pods and would be "6633"`)

	other := chartStatefulSet()
	other.Spec.ServiceName = "queen-peers"
	expectBlocked(t, takeoverBlocked(chartQueenCluster(), other, chartPods(other, true)), "named under the Service queen-peers")
}

func TestTheSelectorMustFindTheOperatorsPods(t *testing.T) {
	sts := chartStatefulSet()
	qc := chartQueenCluster()
	qc.Spec.PodLabels = nil
	expectBlocked(t, takeoverBlocked(qc, sts, chartPods(sts, true)), `add run: "queen-mq" to spec.podLabels`)

	byName := chartStatefulSet()
	byName.Spec.Selector.MatchLabels = map[string]string{"app.kubernetes.io/name": chartName}
	expectBlocked(t, takeoverBlocked(chartQueenCluster(), byName, nil),
		"app.kubernetes.io/name=queen-mq (the operator sets queen)", "cannot be taken over")

	expr := chartStatefulSet()
	expr.Spec.Selector.MatchExpressions = []metav1.LabelSelectorRequirement{{Key: "run", Operator: metav1.LabelSelectorOpExists}}
	expectBlocked(t, takeoverBlocked(chartQueenCluster(), expr, nil), "with expressions")
}

func TestAnotherControllersStatefulSetIsLeftAlone(t *testing.T) {
	sts := chartStatefulSet()
	sts.OwnerReferences = []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "x", UID: "x", Controller: ptr.To(true)}}
	expectBlocked(t, takeoverBlocked(chartQueenCluster(), sts, chartPods(sts, true)), "controlled by ReplicaSet x")
}

// After the takeover the selector stays the chart's: the operator's template
// must keep carrying what it selects by.
func TestATemplateTheSelectorWouldRefuseIsReported(t *testing.T) {
	qc := chartQueenCluster()
	sts := chartStatefulSet()
	if why := selectorBlocked(qc, sts, podTemplate(qc, 3).Labels); why != "" {
		t.Fatalf("want nothing in the way, got: %s", why)
	}
	qc.Spec.PodLabels = map[string]string{}
	expectBlocked(t, selectorBlocked(qc, sts, podTemplate(qc, 3).Labels), `add run: "queen-mq" to spec.podLabels`)
}

// noBroker is a broker port nobody answers on.
type noBroker struct{}

func (noBroker) Do(context.Context, string, string, string, []byte) (int, []byte, error) {
	return 0, nil, errors.New("no broker in this test")
}

func chartServices() []client.Object {
	sel := map[string]string{"run": chartName}
	svc := func(name string, headless bool) *corev1.Service {
		s := &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: chartNS, Labels: map[string]string{"run": chartName}},
			Spec:       corev1.ServiceSpec{Selector: sel, Ports: []corev1.ServicePort{{Name: "http", Port: 6632}}},
		}
		if headless {
			s.Spec.ClusterIP = corev1.ClusterIPNone
		}
		return s
	}
	return []client.Object{svc(chartName, false), svc(chartName+"-headless", true)}
}

func reconcileChart(t *testing.T, labeled bool) (client.Client, *QueenClusterReconciler) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := queenv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	sts := chartStatefulSet()
	objs := append(chartServices(), chartQueenCluster(), sts)
	for _, p := range chartPods(sts, labeled) {
		objs = append(objs, &p)
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).WithStatusSubresource(&queenv1.QueenCluster{}).Build()
	r := &QueenClusterReconciler{Client: c, Scheme: scheme,
		Transport: func(*queenv1.QueenCluster) broker.Transport { return noBroker{} }}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: chartNS, Name: chartName}}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	return c, r
}

func get(t *testing.T, c client.Client, name string, obj client.Object) {
	t.Helper()
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: chartNS, Name: name}, obj); err != nil {
		t.Fatal(err)
	}
}

// Before the pods carry the operator's labels, a QueenCluster applied over a
// chart's cluster changes nothing: its Services keep finding the pods (the
// headless one is how the nodes find each other), and the StatefulSet keeps
// its chart's template.
func TestAQueenClusterOverAChartClusterTouchesNothingUntilThePodsAreLabeled(t *testing.T) {
	c, _ := reconcileChart(t, false)

	for _, name := range []string{chartName, chartName + "-headless"} {
		var svc corev1.Service
		get(t, c, name, &svc)
		if svc.Spec.Selector["run"] != chartName || len(svc.Spec.Selector) != 1 {
			t.Fatalf("Service %s now selects %v: the pods it served are not in it", name, svc.Spec.Selector)
		}
	}
	var sts appsv1.StatefulSet
	get(t, c, chartName, &sts)
	if sts.Spec.UpdateStrategy.Type != appsv1.RollingUpdateStatefulSetStrategyType || sts.Spec.Template.Spec.Containers[0].Name != chartName {
		t.Fatalf("the StatefulSet changed before the takeover could: %v, container %s", sts.Spec.UpdateStrategy.Type, sts.Spec.Template.Spec.Containers[0].Name)
	}
	var qc queenv1.QueenCluster
	get(t, c, chartName, &qc)
	if qc.Status.Phase != PhaseBlocked || !strings.Contains(qc.Status.Message, "kubectl -n queen label pod queen-mq-0 queen-mq-1 queen-mq-2") {
		t.Fatalf("want Blocked with the label command, got %s: %s", qc.Status.Phase, qc.Status.Message)
	}
}

func TestOnceThePodsAreLabeledTheStatefulSetIsTakenOver(t *testing.T) {
	c, _ := reconcileChart(t, true)

	var svc corev1.Service
	get(t, c, chartName+"-headless", &svc)
	if svc.Spec.Selector["app.kubernetes.io/instance"] != chartName || svc.Spec.Selector["app.kubernetes.io/name"] != "queen" {
		t.Fatalf("the headless Service should select the operator's labels now, got %v", svc.Spec.Selector)
	}
	var sts appsv1.StatefulSet
	get(t, c, chartName, &sts)
	if sts.Spec.UpdateStrategy.Type != appsv1.OnDeleteStatefulSetStrategyType {
		t.Fatalf("want OnDelete, got %v", sts.Spec.UpdateStrategy.Type)
	}
	if sts.Spec.Selector.MatchLabels["run"] != chartName || sts.Spec.Template.Labels["run"] != chartName {
		t.Fatalf("the template must keep what the selector asks for: selector %v, template %v", sts.Spec.Selector.MatchLabels, sts.Spec.Template.Labels)
	}
	if n := sts.Spec.Template.Spec.Containers[0].Name; n != chartName {
		t.Fatalf("the container keeps the name spec.containerName gives, got %q", n)
	}
	if v, _ := envValue(&sts.Spec.Template.Spec.Containers[0], "QUEEN_RAFT_DIR"); v != "/var/lib/queen/raft/gen2" {
		t.Fatalf("QUEEN_RAFT_DIR in the new template is %q", v)
	}
	if owner := metav1.GetControllerOf(&sts); owner == nil || owner.Kind != "QueenCluster" {
		t.Fatalf("the StatefulSet should be the QueenCluster's now, owner %v", owner)
	}
}

func TestATakeOverSaysWhenTheContainerIsRenamed(t *testing.T) {
	chart := chartStatefulSet()
	qc := chartQueenCluster()
	if got := renamed(chart, statefulSet(qc, 3)); got != "" {
		t.Fatalf("same name, want no note, got %q", got)
	}
	qc.Spec.ContainerName = "queen"
	if got := renamed(chart, statefulSet(qc, 3)); !strings.Contains(got, `"queen-mq" becomes "queen"`) || !strings.Contains(got, "spec.containerName") {
		t.Fatalf("want the rename in the event, got %q", got)
	}
}

// The namespace settings are identity settings: a takeover that would change
// them is refused, and the same members written another way are the same.
func TestNamespaceGroupsAreIdentity(t *testing.T) {
	sts := chartStatefulSet()
	qc := chartQueenCluster()
	qc.Spec.Env = append(qc.Spec.Env, corev1.EnvVar{Name: "QUEEN_NAMESPACE_GROUPS", Value: "2"})
	expectBlocked(t, takeoverBlocked(qc, sts, chartPods(sts, true)),
		`QUEEN_NAMESPACE_GROUPS is "0" in its pods and would be "2"`)

	withMembers := func(v string) *appsv1.StatefulSet {
		s := chartStatefulSet()
		s.Spec.Template.Spec.Containers[0].Env = append(s.Spec.Template.Spec.Containers[0].Env,
			corev1.EnvVar{Name: "QUEEN_GROUP_MEMBERS", Value: v})
		return s
	}
	running := withMembers("1=3,2, 1")
	qc = chartQueenCluster()
	qc.Spec.Env = append(qc.Spec.Env, corev1.EnvVar{Name: "QUEEN_GROUP_MEMBERS", Value: "1=1,2,3"})
	if why := takeoverBlocked(qc, running, chartPods(running, true)); why != "" {
		t.Fatalf("the same members written another way: want nothing in the way, got: %s", why)
	}
	qc = chartQueenCluster()
	qc.Spec.Env = append(qc.Spec.Env, corev1.EnvVar{Name: "QUEEN_GROUP_MEMBERS", Value: "1=1,2"})
	expectBlocked(t, takeoverBlocked(qc, running, chartPods(running, true)), `QUEEN_GROUP_MEMBERS`)
}

func TestGroupMembersAreReadAsTheBrokerReadsThem(t *testing.T) {
	for in, want := range map[string]string{
		"":               "",
		"2=6,5,4; 1=3,1": "1=1,3;2=4,5,6",
		"1=1,2,3":        "1=1,2,3",
		"x=1":            "x=1",
	} {
		if got := canonicalGroupMembers(in); got != want {
			t.Errorf("%q: got %q, want %q", in, got, want)
		}
	}
}
