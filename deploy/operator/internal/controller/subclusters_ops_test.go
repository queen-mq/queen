package controller

import (
	"context"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	queenv1 "github.com/queen-mq/queen/deploy/operator/api/v1alpha1"
	"github.com/queen-mq/queen/deploy/operator/internal/broker"
)

// groupBroker answers as the nodes of a cluster made of sub-clusters do: a
// membership read names its group (`?group=`) and gets that group's alone;
// without one, a node answers every group's at once. Each sub-cluster's pod
// 0 leads its group, and the cluster's pod 0 leads the catalog. A probe
// commits only in the group of the pod it is sent to.
type groupBroker struct {
	mu      sync.Mutex
	retired []int32
	seen    []string
}

// subOfPod is the sub-cluster of a pod's name and its ordinal.
func subOfPod(pod string) (int, int) {
	rest := strings.TrimPrefix(pod, "queen-")
	if strings.HasPrefix(rest, "sc") {
		num, ord, _ := strings.Cut(strings.TrimPrefix(rest, "sc"), "-")
		n, _ := strconv.Atoi(num)
		o, _ := strconv.Atoi(ord)
		return n, o
	}
	o, _ := strconv.Atoi(rest)
	return 0, o
}

func membershipJSON(nodeID int64, leads bool, extra string) string {
	source := "follower"
	if leads {
		source = "leader"
	}
	members := `[{"nodeId":1,"voter":true,"lag":0,"live":true,"matched":50},{"nodeId":2,"voter":true,"lag":0,"live":true,"matched":50},{"nodeId":3,"voter":true,"lag":0,"live":true,"matched":50}]`
	return fmt.Sprintf(`{"engine":"raft"%s,"membership":{"nodeId":%d,"source":%q,"leader":1,"term":2,"voters":[1,2,3],"learners":[],"promoteMaxLag":1000,"members":%s}}`,
		extra, nodeID, source, members)
}

func (b *groupBroker) Do(_ context.Context, pod, method, path string, _ []byte) (int, []byte, error) {
	b.mu.Lock()
	b.seen = append(b.seen, pod+" "+method+" "+path)
	retired := append([]int32{}, b.retired...)
	b.mu.Unlock()
	p, rawQuery, _ := strings.Cut(path, "?")
	q, _ := url.ParseQuery(rawQuery)
	sub, ord := subOfPod(pod)
	id := int64(ord + 1)
	switch {
	case method == "GET" && p == "/health":
		role := "follower"
		if ord == 0 {
			role = "leader"
		}
		// As a node of sub-clusters answers: apply per group it runs.
		return 200, []byte(fmt.Sprintf(`{"status":"healthy","version":"2.13.0","raft":{"role":%q,"leader":%v,"term":2,"applied":50,"commit":50,"lag":0,"apply":[{"apply":{"failure":null,"skipped":[]},"group":%d}]}}`, role, ord == 0, sub)), nil
	case method == "GET" && p == "/api/v1/system/raft/membership":
		switch g := q.Get("group"); {
		case g == "catalog" && sub == 0:
			return 200, []byte(membershipJSON(id, ord == 0, `,"group":4095,"catalog":true`)), nil
		case g == strconv.Itoa(sub):
			return 200, []byte(membershipJSON(id, ord == 0, fmt.Sprintf(`,"group":%d`, sub))), nil
		case g == "":
			return 200, []byte(`{"engine":"raft","groups":[{"group":0,"status":200,"body":` + membershipJSON(id, false, "") + `}]}`), nil
		default:
			return 404, []byte(`{"ok":false,"code":"no_such_group"}`), nil
		}
	case method == "PUT" && p == "/api/v1/system/raft/probe":
		if q.Get("group") == strconv.Itoa(sub) {
			return 200, []byte(`{"applied":true}`), nil
		}
		return 409, []byte(`{"applied":false,"code":"not_local"}`), nil
	case method == "GET" && p == "/api/v1/cluster/sub-clusters":
		parts := []string{`{"id":0,"state":"active"}`}
		for _, n := range retired {
			parts = append(parts, fmt.Sprintf(`{"id":%d,"state":"retired"}`, n))
		}
		return 200, []byte(`{"subClusters":[` + strings.Join(parts, ",") + `]}`), nil
	}
	return 404, []byte(`{"code":"no_such_route"}`), nil
}

// runningPods are `n` Running, Ready pods of the StatefulSet `name` with the
// labels and hash of its template.
func runningPods(name string, n int, tmpl corev1.PodTemplateSpec) []client.Object {
	var out []client.Object
	for i := 0; i < n; i++ {
		labels := map[string]string{}
		for k, v := range tmpl.Labels {
			labels[k] = v
		}
		out = append(out, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("%s-%d", name, i), Namespace: subNS, Labels: labels,
				Annotations: map[string]string{hashAnnotation: tmpl.Annotations[hashAnnotation]}},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "queen", Image: "x"}}},
			Status: corev1.PodStatus{
				Phase:             corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{{Name: "queen", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}},
				Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue,
					LastTransitionTime: metav1.NewTime(time.Now().Add(-time.Hour))}},
			},
		})
	}
	return out
}

func getQC(t *testing.T, c client.Client) *queenv1.QueenCluster {
	t.Helper()
	var qc queenv1.QueenCluster
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: subNS, Name: "queen"}, &qc); err != nil {
		t.Fatal(err)
	}
	return &qc
}

// A cluster of two sub-clusters, brought up: both StatefulSets made, their
// pods running.
func twoSubClusters(t *testing.T, gb *groupBroker) (client.Client, *QueenClusterReconciler, *queenv1.QueenCluster) {
	t.Helper()
	qc := subClusterQC(queenv1.SubClusterSpec{Number: 1, Replicas: 3})
	objs := []client.Object{qc}
	objs = append(objs, runningPods("queen", 3, podTemplate(qc, 3))...)
	objs = append(objs, runningPods("queen-sc1", 3, subStatefulSet(qc, qc.Spec.SubClusters[0], 3).Spec.Template)...)
	var tr broker.Transport = gb
	c, r := subReconciler(t, &tr, objs...)
	for i := 0; i < 4; i++ {
		reconcileOnce(t, r)
	}
	return c, r, getQC(t, c)
}

// Each sub-cluster is run through its own raft group: the operator reads
// its membership with `?group=<number>` (a node of sub-clusters answers
// every group's without it), proves it commits through that group, and the
// cluster's own pods are read as group 0 and the catalog's.
func TestEachSubClusterIsRunThroughItsOwnGroup(t *testing.T) {
	gb := &groupBroker{}
	_, _, qc := twoSubClusters(t, gb)
	if len(qc.Status.SubClusters) != 1 {
		t.Fatalf("%+v", qc.Status.SubClusters)
	}
	s := qc.Status.SubClusters[0]
	if s.Number != 1 || len(s.Voters) != 3 || s.Leader != 1 || s.Phase != PhaseReady || !s.Commits {
		t.Fatalf("sub-cluster 1 is read and in place: %+v (asked: %v)", s, gb.seen)
	}
	if len(qc.Status.Voters) != 3 || qc.Status.Phase != PhaseReady || !qc.Status.Commits {
		t.Fatalf("the cluster's own pods, group 0: %+v", qc.Status)
	}
	if qc.Status.CatalogLeader != 1 || len(qc.Status.CatalogVoters) != 3 {
		t.Fatalf("the catalog's membership: %+v", qc.Status)
	}
	for _, s := range gb.seen {
		if strings.Contains(s, "/kv/") {
			t.Fatalf("a KV probe goes to its namespace's home, not to the group asked about: %s", s)
		}
		if strings.HasPrefix(s, "queen-sc1-") && strings.Contains(s, "/membership") && !strings.Contains(s, "group=1") {
			t.Fatalf("a read of sub-cluster 1 that does not name its group: %s", s)
		}
	}
}

// A cluster can be sub-cluster 0 alone: with subCluster0 and no other listed,
// its pods are told they are sub-cluster 0 and hold the catalog, the operator
// reads group 0 and the catalog, and no other StatefulSet is made. The first
// sub-cluster listed later restarts none of these pods.
func TestAClusterCanBeSubCluster0Alone(t *testing.T) {
	gb := &groupBroker{}
	qc := subClusterQC()
	plain := podTemplate(qc, 3)
	qc.Spec.SubCluster0 = true
	alone := podTemplate(qc, 3)
	if v, _ := envValue(&alone.Spec.Containers[0], "QUEEN_SUB_CLUSTER"); v != "0" {
		t.Fatalf("QUEEN_SUB_CLUSTER=%q", v)
	}
	if v, _ := envValue(&alone.Spec.Containers[0], "QUEEN_CATALOG_PEERS"); v == "" {
		t.Fatalf("its pods hold the catalog: no QUEEN_CATALOG_PEERS")
	}
	if alone.Annotations[hashAnnotation] == plain.Annotations[hashAnnotation] {
		t.Fatalf("the pods of a plain cluster restart into it: same hash")
	}
	var tr broker.Transport = gb
	c, r := subReconciler(t, &tr, append([]client.Object{qc}, runningPods("queen", 3, alone)...)...)
	for i := 0; i < 4; i++ {
		reconcileOnce(t, r)
	}
	got := getQC(t, c)
	if len(got.Status.Voters) != 3 || got.Status.Phase != PhaseReady || !got.Status.Commits {
		t.Fatalf("its own pods, read as group 0: %+v (asked: %v)", got.Status, gb.seen)
	}
	if got.Status.CatalogLeader != 1 || len(got.Status.CatalogVoters) != 3 {
		t.Fatalf("the catalog's membership: %+v", got.Status)
	}
	var all appsv1.StatefulSetList
	if err := c.List(context.Background(), &all, client.InNamespace(subNS)); err != nil {
		t.Fatal(err)
	}
	if len(all.Items) != 1 || len(got.Status.SubClusters) != 0 {
		t.Fatalf("no other sub-cluster: %d StatefulSets, %+v", len(all.Items), got.Status.SubClusters)
	}
	got.Spec.SubClusters = []queenv1.SubClusterSpec{{Number: 1, Replicas: 3}}
	if h := podTemplate(got, 3).Annotations[hashAnnotation]; h != alone.Annotations[hashAnnotation] {
		t.Fatalf("listing sub-cluster 1 would restart sub-cluster 0's pods: %s, was %s", h, alone.Annotations[hashAnnotation])
	}
	// Switched off with the catalog there: still sub-cluster 0, no restart.
	got.Spec.SubClusters, got.Spec.SubCluster0 = nil, false
	if h := podTemplate(got, 3).Annotations[hashAnnotation]; h != alone.Annotations[hashAnnotation] {
		t.Fatalf("switched off, its pods would restart as a plain cluster")
	}
}

// Every sub-cluster has its own disruption budget: one pod of it at a time.
func TestEachSubClusterHasItsOwnDisruptionBudget(t *testing.T) {
	c, _, _ := twoSubClusters(t, &groupBroker{})
	var pdb policyv1.PodDisruptionBudget
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: subNS, Name: "queen-sc1"}, &pdb); err != nil {
		t.Fatalf("sub-cluster 1's budget: %v", err)
	}
	if pdb.Spec.MaxUnavailable == nil || pdb.Spec.MaxUnavailable.IntValue() != 1 ||
		pdb.Spec.Selector.MatchLabels["app.kubernetes.io/instance"] != "queen-sc1" {
		t.Fatalf("%+v", pdb.Spec)
	}
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: subNS, Name: "queen"}, &pdb); err != nil {
		t.Fatalf("the cluster's own: %v", err)
	}
	if pdb.Spec.Selector.MatchLabels["app.kubernetes.io/instance"] != "queen" {
		t.Fatalf("%+v", pdb.Spec)
	}
}

// The client Service reaches every sub-cluster's pods once all of the
// cluster's own carry the cluster label, and only its own before.
func TestTheClientServiceReachesEverySubCluster(t *testing.T) {
	c, r, _ := twoSubClusters(t, &groupBroker{})
	var svc corev1.Service
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: subNS, Name: "queen"}, &svc); err != nil {
		t.Fatal(err)
	}
	if svc.Spec.Selector[clusterLabel] != "queen" || svc.Spec.Selector["app.kubernetes.io/instance"] != "" {
		t.Fatalf("every sub-cluster's pods: %v", svc.Spec.Selector)
	}
	// A pod of the cluster's own that has not restarted into the label yet.
	var pod corev1.Pod
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: subNS, Name: "queen-2"}, &pod); err != nil {
		t.Fatal(err)
	}
	delete(pod.Labels, clusterLabel)
	if err := c.Update(context.Background(), &pod); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r)
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: subNS, Name: "queen"}, &svc); err != nil {
		t.Fatal(err)
	}
	if svc.Spec.Selector["app.kubernetes.io/instance"] != "queen" {
		t.Fatalf("its own pods until each carries the label: %v", svc.Spec.Selector)
	}
	// A cluster of one group: as before.
	plain := subClusterQC()
	if sel := clientService(plain, false).Spec.Selector; len(sel) != 2 || sel["app.kubernetes.io/instance"] != "queen" {
		t.Fatalf("%v", sel)
	}
}

// A retired number is never made again; a retired sub-cluster that left the
// list goes, its budget and status too, then its claims once its pods are
// gone.
func TestARetiredSubClusterGoesWithItsVolumesAndItsNumberStaysUnused(t *testing.T) {
	gb := &groupBroker{}
	c, r, qc := twoSubClusters(t, gb)
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		claim := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("data-queen-sc1-%d", i), Namespace: subNS},
			Spec: corev1.PersistentVolumeClaimSpec{AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources: corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}}},
		}
		if err := c.Create(ctx, claim); err != nil {
			t.Fatal(err)
		}
	}
	// The cluster's own claims and another cluster's are never touched.
	for _, name := range []string{"data-queen-0", "data-queenx-sc1-0", "data-queen-sc1-x"} {
		claim := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: subNS},
			Spec: corev1.PersistentVolumeClaimSpec{AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources: corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("50Gi")}}}}
		if err := c.Create(ctx, claim); err != nil {
			t.Fatal(err)
		}
	}
	claims := func() int {
		var list corev1.PersistentVolumeClaimList
		if err := c.List(ctx, &list, client.InNamespace(subNS)); err != nil {
			t.Fatal(err)
		}
		n := 0
		for _, cl := range list.Items {
			if strings.HasPrefix(cl.Name, "data-queen-sc1-") && cl.Name != "data-queen-sc1-x" {
				n++
			}
		}
		return n
	}
	qc.Spec.SubClusters = nil
	if err := c.Update(ctx, qc); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r)
	var sts appsv1.StatefulSet
	if err := c.Get(ctx, types.NamespacedName{Namespace: subNS, Name: "queen-sc1"}, &sts); err != nil {
		t.Fatalf("not retired: kept: %v", err)
	}
	if claims() != 3 {
		t.Fatalf("not retired: its claims stay")
	}
	gb.retired = []int32{1}
	reconcileOnce(t, r)
	if err := c.Get(ctx, types.NamespacedName{Namespace: subNS, Name: "queen-sc1"}, &sts); !apierrors.IsNotFound(err) {
		t.Fatalf("retired: its StatefulSet goes: %v", err)
	}
	var pdb policyv1.PodDisruptionBudget
	if err := c.Get(ctx, types.NamespacedName{Namespace: subNS, Name: "queen-sc1"}, &pdb); !apierrors.IsNotFound(err) {
		t.Fatalf("and its budget: %v", err)
	}
	if got := getQC(t, c); len(got.Status.SubClusters) != 0 {
		t.Fatalf("and its status: %+v", got.Status.SubClusters)
	}
	// With no other sub-cluster listed the cluster stays one made of
	// sub-clusters: its own pods keep the catalog and are not restarted
	// into a cluster of one group.
	var own appsv1.StatefulSet
	if err := c.Get(ctx, types.NamespacedName{Namespace: subNS, Name: "queen"}, &own); err != nil {
		t.Fatal(err)
	}
	if v, _ := envValue(&own.Spec.Template.Spec.Containers[0], "QUEEN_SUB_CLUSTER"); v != "0" {
		t.Fatalf("sub-cluster 0 left its catalog: QUEEN_SUB_CLUSTER=%q", v)
	}
	// Its pods are still going: the claims wait for them.
	reconcileOnce(t, r)
	if claims() != 3 {
		t.Fatalf("claims deleted while pods of the sub-cluster are there")
	}
	for i := 0; i < 3; i++ {
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("queen-sc1-%d", i), Namespace: subNS}}
		if err := c.Delete(ctx, pod); err != nil {
			t.Fatal(err)
		}
	}
	reconcileOnce(t, r)
	if claims() != 0 {
		t.Fatalf("a retired sub-cluster's claims go once its pods are gone: %d left", claims())
	}
	for _, name := range []string{"data-queen-0", "data-queenx-sc1-0", "data-queen-sc1-x"} {
		var cl corev1.PersistentVolumeClaim
		if err := c.Get(ctx, types.NamespacedName{Namespace: subNS, Name: name}, &cl); err != nil {
			t.Fatalf("%s is not a retired sub-cluster's: %v", name, err)
		}
	}

	// Listed again, the retired number is not made again.
	got := getQC(t, c)
	got.Spec.SubClusters = []queenv1.SubClusterSpec{{Number: 1, Replicas: 3}}
	if err := c.Update(ctx, got); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r)
	if err := c.Get(ctx, types.NamespacedName{Namespace: subNS, Name: "queen-sc1"}, &sts); !apierrors.IsNotFound(err) {
		t.Fatalf("a retired number made again: %v", err)
	}
	if got := getQC(t, c); !strings.Contains(got.Status.Message, "never used twice") {
		t.Fatalf("and said: %q", got.Status.Message)
	}
}

// A sub-cluster's pods run what their hash says: its number and the
// catalog's addresses are in the hash, the catalog's peer list (which changes
// with the cluster's size) is not, and a scale of its StatefulSet keeps its
// own template.
func TestASubClustersPodsRunWhatTheirHashSays(t *testing.T) {
	qc := subClusterQC(queenv1.SubClusterSpec{Number: 1, Replicas: 3})
	sc := qc.Spec.SubClusters[0]
	tmpl := subStatefulSet(qc, sc, 3).Spec.Template
	if tmpl.Annotations[hashAnnotation] != configHash(tmpl) {
		t.Fatalf("the hash is the template's as written")
	}
	if v, _ := envValue(&tmpl.Spec.Containers[0], "QUEEN_SUB_CLUSTER"); v != "1" {
		t.Fatalf("%q", v)
	}
	five := qc.DeepCopy()
	five.Spec.Replicas = 5
	if subStatefulSet(five, sc, 3).Spec.Template.Annotations[hashAnnotation] != tmpl.Annotations[hashAnnotation] {
		t.Fatalf("a resize of sub-cluster 0 restarts every sub-cluster's pods")
	}
	if podTemplate(five, 5).Annotations[hashAnnotation] != podTemplate(qc, 3).Annotations[hashAnnotation] {
		t.Fatalf("a resize of sub-cluster 0 restarts its own pods")
	}

	// A scale of the sub-cluster's StatefulSet keeps its template.
	gb := &groupBroker{}
	c, r, got := twoSubClusters(t, gb)
	ctx := context.Background()
	var sts appsv1.StatefulSet
	if err := c.Get(ctx, types.NamespacedName{Namespace: subNS, Name: "queen-sc1"}, &sts); err != nil {
		t.Fatal(err)
	}
	v := subView(got, got.Spec.SubClusters[0])
	bc := &broker.Client{T: gb, Group: "1"}
	obs, err := r.observe(ctx, v, &sts, bc, func(p int) corev1.PodTemplateSpec {
		return subStatefulSet(got, got.Spec.SubClusters[0], p).Spec.Template
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.act(ctx, v, obs, bc, Action{Kind: ScalePods, Pods: 5, Message: "scale"}, got); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: subNS, Name: "queen-sc1"}, &sts); err != nil {
		t.Fatal(err)
	}
	if val, _ := envValue(&sts.Spec.Template.Spec.Containers[0], "QUEEN_SUB_CLUSTER"); val != "1" || *sts.Spec.Replicas != 5 {
		t.Fatalf("a scaled sub-cluster's pods would start as a cluster of their own: QUEEN_SUB_CLUSTER=%q, %d pods", val, *sts.Spec.Replicas)
	}
}

// The pods of a cluster of one group restart for nothing when the operator
// is upgraded: their hash is the one the operator before sub-clusters'
// operations wrote (b1f91637a, for this cluster).
func TestAPlainClustersHashIsTheOneBefore(t *testing.T) {
	qc := &queenv1.QueenCluster{ObjectMeta: metav1.ObjectMeta{Name: "queen", Namespace: "queen"},
		Spec: queenv1.QueenClusterSpec{Version: "2.12.3", Replicas: 3, SecretName: "queen-operator",
			PodLabels: map[string]string{"run": "queen-mq-v2"}}}
	qc.Spec.Kafka.Enabled = true
	qc.Spec.Proxy.Enabled = true
	setDefaults(qc)
	for _, pods := range []int{3, 5} {
		if h := podTemplate(qc, pods).Annotations[hashAnnotation]; h != "43a57dcc2c5cf397" {
			t.Fatalf("%d pods: hash %s", pods, h)
		}
	}
	if _, ok := podTemplate(qc, 3).Labels[clusterLabel]; ok {
		t.Fatalf("a cluster of one group has no cluster label")
	}
}

// A sub-cluster's pod is reconciled for the cluster it is part of.
func TestASubClustersPodReachesItsCluster(t *testing.T) {
	qc := subClusterQC(queenv1.SubClusterSpec{Number: 1, Replicas: 3})
	pod := runningPods("queen-sc1", 1, subStatefulSet(qc, qc.Spec.SubClusters[0], 3).Spec.Template)[0]
	reqs := podCluster(pod)
	if len(reqs) != 1 || reqs[0].Name != "queen" {
		t.Fatalf("%+v", reqs)
	}
	own := runningPods("queen", 1, podTemplate(qc, 3))[0]
	if reqs := podCluster(own); len(reqs) != 1 || reqs[0].Name != "queen" {
		t.Fatalf("%+v", reqs)
	}
	plain := runningPods("queen", 1, podTemplate(subClusterQC(), 3))[0]
	if reqs := podCluster(plain); len(reqs) != 1 || reqs[0].Name != "queen" {
		t.Fatalf("%+v", reqs)
	}
}

// The status of a sub-cluster that is gone (its StatefulSet removed, its
// claims too, the status write lost on the way) is dropped at the next look.
func TestAStatusOfASubClusterThatIsGoneIsDropped(t *testing.T) {
	qc := subClusterQC()
	qc.Status.SubClusters = []queenv1.SubClusterStatus{{Number: 7, Phase: PhaseReady}}
	objs := []client.Object{qc}
	objs = append(objs, runningPods("queen", 3, podTemplate(qc, 3))...)
	var tr broker.Transport = &groupBroker{retired: []int32{7}}
	c, r := subReconciler(t, &tr, objs...)
	for i := 0; i < 3; i++ {
		reconcileOnce(t, r)
	}
	if got := getQC(t, c); len(got.Status.SubClusters) != 0 {
		t.Fatalf("a gone sub-cluster's status: %+v", got.Status.SubClusters)
	}
}

// objectRecorder keeps the name of the object of every event.
type objectRecorder struct{ got []string }

func (o *objectRecorder) Event(obj runtime.Object, _, reason, msg string) {
	o.got = append(o.got, obj.(client.Object).GetName()+" "+reason+" "+msg)
}
func (o *objectRecorder) Eventf(obj runtime.Object, t, reason, f string, args ...any) {
	o.Event(obj, t, reason, fmt.Sprintf(f, args...))
}
func (o *objectRecorder) AnnotatedEventf(obj runtime.Object, _ map[string]string, t, reason, f string, args ...any) {
	o.Eventf(obj, t, reason, f, args...)
}

// A sub-cluster's steps are events of the QueenCluster, named by the
// sub-cluster: its view is no object `kubectl describe` can show.
func TestASubClustersStepsAreTheClustersEvents(t *testing.T) {
	gb := &groupBroker{}
	c, r, got := twoSubClusters(t, gb)
	rec := &objectRecorder{}
	r.Recorder = rec
	ctx := context.Background()
	var sts appsv1.StatefulSet
	if err := c.Get(ctx, types.NamespacedName{Namespace: subNS, Name: "queen-sc1"}, &sts); err != nil {
		t.Fatal(err)
	}
	v := subView(got, got.Spec.SubClusters[0])
	bc := &broker.Client{T: gb, Group: "1"}
	obs, err := r.observe(ctx, v, &sts, bc, func(p int) corev1.PodTemplateSpec {
		return subStatefulSet(got, got.Spec.SubClusters[0], p).Spec.Template
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.act(ctx, v, obs, bc, Action{Kind: ScalePods, Pods: 3, Message: "keeping 3 pods"}, got); err != nil {
		t.Fatal(err)
	}
	if len(rec.got) != 1 || rec.got[0] != "queen ScalePods queen-sc1: keeping 3 pods" {
		t.Fatalf("%q", rec.got)
	}
}
