package controller

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	queenv1 "github.com/queen-mq/queen/deploy/operator/api/v1alpha1"
	"github.com/queen-mq/queen/deploy/operator/internal/broker"
)

const subNS = "queen"

// catalogBroker answers the list of sub-clusters with `retired` retired, and
// nothing else (no node answers its health).
type catalogBroker struct{ retired []int32 }

func (c catalogBroker) Do(_ context.Context, _ string, method, path string, _ []byte) (int, []byte, error) {
	if method == "GET" && path == "/api/v1/cluster/sub-clusters" {
		parts := []string{}
		for _, n := range c.retired {
			parts = append(parts, `{"id":`+itoa(n)+`,"state":"retired"}`)
		}
		return 200, []byte(`{"subClusters":[` + strings.Join(parts, ",") + `]}`), nil
	}
	return 0, nil, errors.New("no broker in this test")
}

func itoa(n int32) string { return strconv.Itoa(int(n)) }

func subClusterQC(subs ...queenv1.SubClusterSpec) *queenv1.QueenCluster {
	qc := &queenv1.QueenCluster{
		TypeMeta:   metav1.TypeMeta{APIVersion: queenv1.GroupVersion.String(), Kind: "QueenCluster"},
		ObjectMeta: metav1.ObjectMeta{Name: "queen", Namespace: subNS, UID: "qc-uid", Generation: 1},
		Spec: queenv1.QueenClusterSpec{
			Version:     "2.13.0",
			Replicas:    3,
			SecretName:  "queen",
			SubClusters: subs,
		},
	}
	setDefaults(qc)
	return qc
}

func subReconciler(t *testing.T, tr *broker.Transport, objs ...client.Object) (client.Client, *QueenClusterReconciler) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := queenv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).WithStatusSubresource(&queenv1.QueenCluster{}).Build()
	r := &QueenClusterReconciler{Client: c, Scheme: scheme,
		Transport: func(*queenv1.QueenCluster) broker.Transport { return *tr }}
	return c, r
}

func reconcileOnce(t *testing.T, r *QueenClusterReconciler) {
	t.Helper()
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: subNS, Name: "queen"}}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
}

func TestASubClusterIsItsOwnStatefulSetRunByTheOperatorAndLeavesOnlyRetired(t *testing.T) {
	var tr broker.Transport = noBroker{}
	qc := subClusterQC(queenv1.SubClusterSpec{Number: 1, Replicas: 3})
	c, r := subReconciler(t, &tr, qc)
	// The cluster's own StatefulSet first, then the sub-cluster's.
	for i := 0; i < 3; i++ {
		reconcileOnce(t, r)
	}
	var sts appsv1.StatefulSet
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: subNS, Name: "queen-sc1"}, &sts); err != nil {
		t.Fatalf("the sub-cluster's StatefulSet: %v", err)
	}
	if sts.Spec.UpdateStrategy.Type != appsv1.OnDeleteStatefulSetStrategyType {
		t.Fatalf("the operator rolls it: %s", sts.Spec.UpdateStrategy.Type)
	}
	if !metav1.IsControlledBy(&sts, qc) {
		t.Fatalf("it belongs to the QueenCluster")
	}
	var svc corev1.Service
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: subNS, Name: "queen-sc1-headless"}, &svc); err != nil {
		t.Fatalf("its peer Service: %v", err)
	}
	var got queenv1.QueenCluster
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: subNS, Name: "queen"}, &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Status.SubClusters) != 1 || got.Status.SubClusters[0].Number != 1 || got.Status.SubClusters[0].Phase == "" {
		t.Fatalf("the operator keeps a status for sub-cluster 1: %+v", got.Status.SubClusters)
	}

	// Left out of the list while the catalog cannot say it is retired: kept.
	got.Spec.SubClusters = nil
	if err := c.Update(context.Background(), &got); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r)
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: subNS, Name: "queen-sc1"}, &sts); err != nil {
		t.Fatalf("kept until the catalog says it is retired: %v", err)
	}
	// The catalog lists it as not retired: kept, and said.
	tr = catalogBroker{}
	reconcileOnce(t, r)
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: subNS, Name: "queen-sc1"}, &sts); err != nil {
		t.Fatalf("not retired: kept: %v", err)
	}
	// Retired: the StatefulSet and its Service go.
	tr = catalogBroker{retired: []int32{1}}
	reconcileOnce(t, r)
	err := c.Get(context.Background(), types.NamespacedName{Namespace: subNS, Name: "queen-sc1"}, &sts)
	if !apierrors.IsNotFound(err) {
		t.Fatalf("a retired sub-cluster's StatefulSet goes: %v", err)
	}
	err = c.Get(context.Background(), types.NamespacedName{Namespace: subNS, Name: "queen-sc1-headless"}, &svc)
	if !apierrors.IsNotFound(err) {
		t.Fatalf("and its Service: %v", err)
	}
}
