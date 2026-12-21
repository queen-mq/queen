package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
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

// syncSubClusters keeps one StatefulSet, one peer Service and one disruption
// budget per listed sub-cluster, and removes a sub-cluster that left the list
// once the catalog says it is retired, then its volume claims. A number the
// catalog lists as retired is never created again. A sub-cluster's size
// changes like the cluster's (its own Raft group's membership), between 3 and
// 5 only. The answer is what holds the cluster up, empty when nothing does.
func (r *QueenClusterReconciler) syncSubClusters(ctx context.Context, qc *queenv1.QueenCluster, bc *broker.Client) (string, error) {
	listed := map[int32]bool{}
	var held []string
	// The catalog's retired numbers, read once and only when needed.
	var retired map[int32]bool
	var retiredErr error
	readRetired := func() (map[int32]bool, error) {
		if retired == nil && retiredErr == nil {
			retired, retiredErr = retiredSubClusters(ctx, qc, bc)
		}
		return retired, retiredErr
	}
	for _, sc := range qc.Spec.SubClusters {
		listed[sc.Number] = true
		var sts appsv1.StatefulSet
		key := types.NamespacedName{Namespace: qc.Namespace, Name: subName(qc, sc.Number)}
		err := r.Get(ctx, key, &sts)
		if err != nil && !apierrors.IsNotFound(err) {
			return "", err
		}
		if apierrors.IsNotFound(err) {
			// A number is never used twice: the catalog refuses the nodes of
			// a retired one. A catalog that cannot be read (none yet, while
			// the first sub-cluster is made) knows no retired number.
			if ret, err := readRetired(); err == nil && ret[sc.Number] {
				held = append(held, fmt.Sprintf("sub-cluster %d was retired and a number is never used twice: list the new one under a new number", sc.Number))
				continue
			}
		}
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
		wantPDB := subDisruptionBudget(qc, sc)
		gotPDB := &policyv1.PodDisruptionBudget{ObjectMeta: metav1.ObjectMeta{Name: wantPDB.Name, Namespace: wantPDB.Namespace}}
		if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, gotPDB, func() error {
			gotPDB.Labels = mergeLabels(gotPDB.Labels, wantPDB.Labels)
			gotPDB.Spec = wantPDB.Spec
			return controllerutil.SetControllerReference(qc, gotPDB, r.Scheme)
		}); err != nil {
			return "", err
		}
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
	running := map[int32]bool{}
	for _, sts := range all.Items {
		n, err := strconv.Atoi(sts.Labels[subClusterLabel])
		if err != nil || !metav1.IsControlledBy(&sts, qc) {
			continue
		}
		running[int32(n)] = true
		if listed[int32(n)] {
			continue
		}
		gone = append(gone, sts)
	}
	pruneSubStatus(qc, listed, running)
	if len(gone) > 0 {
		ret, err := readRetired()
		if err != nil {
			held = append(held, fmt.Sprintf("a sub-cluster left the list and the catalog cannot be read to see whether it is retired: %v", err))
			return strings.Join(held, "; "), nil
		}
		for i := range gone {
			sts := &gone[i]
			n, _ := strconv.Atoi(sts.Labels[subClusterLabel])
			if !ret[int32(n)] {
				held = append(held, fmt.Sprintf("sub-cluster %d left the list but is not retired: move its namespaces out and retire it (POST /api/v1/cluster/sub-clusters/%d/retire) first; it keeps running", n, n))
				continue
			}
			if err := r.Delete(ctx, sts); err != nil && !apierrors.IsNotFound(err) {
				return "", err
			}
			svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: headlessName(&queenv1.QueenCluster{ObjectMeta: metav1.ObjectMeta{Name: sts.Name}}), Namespace: qc.Namespace}}
			if err := r.Delete(ctx, svc); err != nil && !apierrors.IsNotFound(err) {
				return "", err
			}
			pdb := &policyv1.PodDisruptionBudget{ObjectMeta: metav1.ObjectMeta{Name: sts.Name, Namespace: qc.Namespace}}
			if err := r.Delete(ctx, pdb); err != nil && !apierrors.IsNotFound(err) {
				return "", err
			}
			r.event(qc, "SubClusterRemoved", "removed retired sub-cluster %d (StatefulSet %s); its volume claims go once its pods are gone", n, sts.Name)
			delete(running, int32(n))
		}
		pruneSubStatus(qc, listed, running)
	}
	if err := r.deleteRetiredClaims(ctx, qc, listed, running, readRetired); err != nil {
		return "", err
	}
	return strings.Join(held, "; "), nil
}

// deleteRetiredClaims deletes the volume claims of a sub-cluster the catalog
// lists as retired, once nothing of it is left: not listed, no StatefulSet,
// no pod. A retired sub-cluster owns nothing (the retire refuses one that
// does), and its number is never used again, so its claims would only cost
// their disks. Each is deleted by the UID it was seen with.
func (r *QueenClusterReconciler) deleteRetiredClaims(ctx context.Context, qc *queenv1.QueenCluster,
	listed, running map[int32]bool, readRetired func() (map[int32]bool, error)) error {
	var claims corev1.PersistentVolumeClaimList
	if err := r.List(ctx, &claims, client.InNamespace(qc.Namespace)); err != nil {
		return err
	}
	byNumber := map[int32][]corev1.PersistentVolumeClaim{}
	for _, c := range claims.Items {
		n, ok := subClaimNumber(qc, c.Name)
		if !ok || listed[n] || running[n] || c.DeletionTimestamp != nil {
			continue
		}
		byNumber[n] = append(byNumber[n], c)
	}
	if len(byNumber) == 0 {
		return nil
	}
	ret, err := readRetired()
	if err != nil {
		return nil
	}
	for n, cs := range byNumber {
		if !ret[n] {
			continue
		}
		var pods corev1.PodList
		if err := r.List(ctx, &pods, client.InNamespace(qc.Namespace), client.MatchingLabels(selectorLabels(&queenv1.QueenCluster{ObjectMeta: metav1.ObjectMeta{Name: subName(qc, n)}}))); err != nil {
			return err
		}
		if len(pods.Items) > 0 {
			continue
		}
		for i := range cs {
			uid := cs[i].UID
			if err := r.Delete(ctx, &cs[i], client.Preconditions{UID: &uid}); err != nil && !apierrors.IsNotFound(err) {
				return err
			}
		}
		r.event(qc, "SubClusterVolumesDeleted", "deleted the %d volume claims of retired sub-cluster %d", len(cs), n)
	}
	return nil
}

// subClaimNumber is the sub-cluster number of a claim of a sub-cluster's
// StatefulSet: data-<cluster>-sc<number>-<ordinal>.
func subClaimNumber(qc *queenv1.QueenCluster, name string) (int32, bool) {
	rest, ok := strings.CutPrefix(name, dataVolume+"-"+qc.Name+"-sc")
	if !ok {
		return 0, false
	}
	num, ord, ok := strings.Cut(rest, "-")
	if !ok {
		return 0, false
	}
	n, err := strconv.Atoi(num)
	if err != nil || n < 1 || strconv.Itoa(n) != num {
		return 0, false
	}
	if o, err := strconv.Atoi(ord); err != nil || o < 0 || strconv.Itoa(o) != ord {
		return 0, false
	}
	return int32(n), true
}

// pruneSubStatus drops the status of a sub-cluster that is neither listed
// nor running any more.
func pruneSubStatus(qc *queenv1.QueenCluster, listed, running map[int32]bool) {
	kept := qc.Status.SubClusters[:0]
	for _, s := range qc.Status.SubClusters {
		if listed[s.Number] || running[s.Number] {
			kept = append(kept, s)
		}
	}
	qc.Status.SubClusters = kept
}

// reconcileSubCluster runs the cluster's own steps (observe, plan, act) on
// sub-cluster sc: the cluster as its view sees it (`subView`), with the
// status the operator keeps for it in the cluster's. Only the cluster's
// object is written: a replacement's annotation is cleared on it.
func (r *QueenClusterReconciler) reconcileSubCluster(ctx context.Context, qc *queenv1.QueenCluster, sc queenv1.SubClusterSpec, sts *appsv1.StatefulSet) error {
	v := subView(qc, sc)
	v.Status = clusterStatusOf(subStatus(qc, sc.Number))
	// Every request names the sub-cluster's own group: its nodes run that
	// group alone and learn the others from the catalog.
	bc := &broker.Client{T: r.Transport(v), Group: strconv.Itoa(int(sc.Number))}
	tmpl := func(pods int) corev1.PodTemplateSpec { return subStatefulSet(qc, sc, pods).Spec.Template }
	obs, err := r.observe(ctx, v, sts, bc, tmpl, nil)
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
