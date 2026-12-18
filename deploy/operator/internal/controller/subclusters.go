package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	queenv1 "github.com/queen-mq/queen/deploy/operator/api/v1alpha1"
	"github.com/queen-mq/queen/deploy/operator/internal/broker"
)

// retiredSubClusters reads which sub-clusters the catalog lists as retired,
// from the cluster's own pods (any of them answers; the first that does is
// enough).
func retiredSubClusters(ctx context.Context, qc *queenv1.QueenCluster, bc *broker.Client) (map[int32]bool, error) {
	var last error
	for i := 0; i < int(qc.Spec.Replicas); i++ {
		status, body, err := bc.T.Do(ctx, podName(qc, i), "GET", "/api/v1/cluster/sub-clusters", nil)
		if err != nil {
			last = err
			continue
		}
		if status != 200 {
			last = fmt.Errorf("%s answered %d to the list of sub-clusters", podName(qc, i), status)
			continue
		}
		var out struct {
			SubClusters []struct {
				ID    int32  `json:"id"`
				State string `json:"state"`
			} `json:"subClusters"`
		}
		if err := json.Unmarshal(body, &out); err != nil {
			last = err
			continue
		}
		retired := map[int32]bool{}
		for _, s := range out.SubClusters {
			if s.State == "retired" {
				retired[s.ID] = true
			}
		}
		return retired, nil
	}
	return nil, last
}

// syncSubClusters keeps one StatefulSet and one peer Service per listed
// sub-cluster, and removes a sub-cluster that left the list once the
// catalog says it is retired. A sub-cluster keeps the size it was created
// with: its membership is its own Raft group's. The answer is what holds
// the cluster up, empty when nothing does.
func (r *QueenClusterReconciler) syncSubClusters(ctx context.Context, qc *queenv1.QueenCluster, bc *broker.Client) (string, error) {
	listed := map[int32]bool{}
	for _, sc := range qc.Spec.SubClusters {
		listed[sc.Number] = true
		want := subHeadlessService(qc, sc)
		got := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: want.Name, Namespace: want.Namespace}}
		if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, got, func() error {
			got.Labels = mergeLabels(got.Labels, want.Labels)
			got.Spec.Selector = want.Spec.Selector
			got.Spec.Ports = want.Spec.Ports
			if got.CreationTimestamp.IsZero() {
				got.Spec.ClusterIP = want.Spec.ClusterIP
				got.Spec.PublishNotReadyAddresses = want.Spec.PublishNotReadyAddresses
			}
			return controllerutil.SetControllerReference(qc, got, r.Scheme)
		}); err != nil {
			return "", err
		}
		var sts appsv1.StatefulSet
		key := types.NamespacedName{Namespace: qc.Namespace, Name: subName(qc, sc.Number)}
		err := r.Get(ctx, key, &sts)
		if apierrors.IsNotFound(err) {
			fresh := subStatefulSet(qc, sc, int(subView(qc, sc).Spec.Replicas))
			if err := controllerutil.SetControllerReference(qc, fresh, r.Scheme); err != nil {
				return "", err
			}
			if err := r.Create(ctx, fresh); err != nil {
				return "", err
			}
			r.event(qc, "SubClusterCreated", "created sub-cluster %d: StatefulSet %s with %d pods", sc.Number, fresh.Name, *fresh.Spec.Replicas)
			continue
		}
		if err != nil {
			return "", err
		}
		want2 := subStatefulSet(qc, sc, int(*sts.Spec.Replicas))
		before := sts.DeepCopy()
		sts.Labels = mergeLabels(sts.Labels, want2.Labels)
		sts.Spec.Template = want2.Spec.Template
		sts.Spec.UpdateStrategy = want2.Spec.UpdateStrategy
		sts.Spec.MinReadySeconds = want2.Spec.MinReadySeconds
		if err := r.Patch(ctx, &sts, client.MergeFrom(before)); err != nil {
			return "", err
		}
		// The sub-cluster's own Raft group, run as the cluster's is: its
		// voters, its rolling restarts (the leader last), its replacements.
		if err := r.reconcileSubCluster(ctx, qc, sc, &sts); err != nil {
			return "", err
		}
	}
	// Sub-clusters that left the list.
	var all appsv1.StatefulSetList
	if err := r.List(ctx, &all, client.InNamespace(qc.Namespace), client.MatchingLabels{clusterLabel: qc.Name}); err != nil {
		return "", err
	}
	var gone []appsv1.StatefulSet
	for _, sts := range all.Items {
		n, err := strconv.Atoi(sts.Labels[subClusterLabel])
		if err != nil || listed[int32(n)] || !metav1.IsControlledBy(&sts, qc) {
			continue
		}
		gone = append(gone, sts)
	}
	if len(gone) == 0 {
		return "", nil
	}
	retired, err := retiredSubClusters(ctx, qc, bc)
	if err != nil {
		return fmt.Sprintf("a sub-cluster left the list and the catalog cannot be read to see whether it is retired: %v", err), nil
	}
	for i := range gone {
		sts := &gone[i]
		n, _ := strconv.Atoi(sts.Labels[subClusterLabel])
		if !retired[int32(n)] {
			return fmt.Sprintf("sub-cluster %d left the list but is not retired: move its namespaces out and retire it (POST /api/v1/cluster/sub-clusters/%d/retire) first; it keeps running", n, n), nil
		}
		if err := r.Delete(ctx, sts); err != nil && !apierrors.IsNotFound(err) {
			return "", err
		}
		svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: headlessName(&queenv1.QueenCluster{ObjectMeta: metav1.ObjectMeta{Name: sts.Name}}), Namespace: qc.Namespace}}
		if err := r.Delete(ctx, svc); err != nil && !apierrors.IsNotFound(err) {
			return "", err
		}
		r.event(qc, "SubClusterRemoved", "removed retired sub-cluster %d (StatefulSet %s; its volume claims are kept)", n, sts.Name)
	}
	return "", nil
}

// reconcileSubCluster runs the cluster's own steps (observe, plan, act) on
// sub-cluster sc: the cluster as its view sees it (`subView`), with the
// status the operator keeps for it in the cluster's. Only the cluster's
// object is written: a replacement's annotation is cleared on it.
func (r *QueenClusterReconciler) reconcileSubCluster(ctx context.Context, qc *queenv1.QueenCluster, sc queenv1.SubClusterSpec, sts *appsv1.StatefulSet) error {
	v := subView(qc, sc)
	v.Status = clusterStatusOf(subStatus(qc, sc.Number))
	bc := &broker.Client{T: r.Transport(v)}
	obs, err := r.observe(ctx, v, sts, bc)
	if err != nil {
		return err
	}
	action := plan(&obs.o)
	action, err = r.act(ctx, v, obs, bc, action, qc)
	if err != nil {
		return err
	}
	r.fillStatus(ctx, v, obs, action)
	setSubStatus(qc, subStatusOf(sc.Number, &v.Status))
	return nil
}

// subStatus is sub-cluster `n`'s part of the cluster's status.
func subStatus(qc *queenv1.QueenCluster, n int32) queenv1.SubClusterStatus {
	for _, s := range qc.Status.SubClusters {
		if s.Number == n {
			return s
		}
	}
	return queenv1.SubClusterStatus{Number: n}
}

func setSubStatus(qc *queenv1.QueenCluster, s queenv1.SubClusterStatus) {
	for i := range qc.Status.SubClusters {
		if qc.Status.SubClusters[i].Number == s.Number {
			qc.Status.SubClusters[i] = s
			return
		}
	}
	qc.Status.SubClusters = append(qc.Status.SubClusters, s)
}

func clusterStatusOf(s queenv1.SubClusterStatus) queenv1.QueenClusterStatus {
	return queenv1.QueenClusterStatus{
		Phase:         s.Phase,
		Message:       s.Message,
		Version:       s.Version,
		Leader:        s.Leader,
		Term:          s.Term,
		Voters:        s.Voters,
		Learners:      s.Learners,
		Members:       s.Members,
		Commits:       s.Commits,
		LastProbeTime: s.LastProbeTime,
		Replace:       s.Replace,
	}
}

func subStatusOf(n int32, st *queenv1.QueenClusterStatus) queenv1.SubClusterStatus {
	return queenv1.SubClusterStatus{
		Number:        n,
		Phase:         st.Phase,
		Message:       st.Message,
		Version:       st.Version,
		Leader:        st.Leader,
		Term:          st.Term,
		Voters:        st.Voters,
		Learners:      st.Learners,
		Members:       st.Members,
		Commits:       st.Commits,
		LastProbeTime: st.LastProbeTime,
		Replace:       st.Replace,
	}
}
