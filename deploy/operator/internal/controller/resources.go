package controller

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	queenv1 "github.com/queen-mq/queen/deploy/operator/api/v1alpha1"
)

const (
	// The hash of everything in the pod template that a running pod must be
	// restarted to take. The peer list is left out: it changes with the
	// number of voters, and a running node takes its members from its log.
	hashAnnotation = "queenmq.com/config-hash"

	dataDir = "/var/lib/queen/raft"
	// The broker container's name when spec.containerName does not say.
	containerName = "queen"
	dataVolume    = "data"
)

// The selector of everything a QueenCluster owns. It is not the `app: queen`
// of the manifest in the docs: a StatefulSet applied from that manifest keeps
// its own selector, and is not something a QueenCluster of the same name can
// take over.
func selectorLabels(qc *queenv1.QueenCluster) map[string]string {
	return map[string]string{
		"app.kubernetes.io/name":     "queen",
		"app.kubernetes.io/instance": qc.Name,
	}
}

func objectLabels(qc *queenv1.QueenCluster, component string) map[string]string {
	l := selectorLabels(qc)
	l["app.kubernetes.io/managed-by"] = "queen-operator"
	if component != "" {
		l["app.kubernetes.io/component"] = component
	}
	return l
}

func headlessName(qc *queenv1.QueenCluster) string { return qc.Name + "-headless" }

// The domain every pod is reachable under, whether it is Ready or not.
func headlessDomain(qc *queenv1.QueenCluster) string {
	return fmt.Sprintf("%s.%s.svc.%s", headlessName(qc), qc.Namespace, qc.Spec.ClusterDomain)
}

// HeadlessDomain is headlessDomain for the transport that reaches the pods
// by name.
func HeadlessDomain(qc *queenv1.QueenCluster) string { return headlessDomain(qc) }

func resourceMustParse(s string) resource.Quantity { return resource.MustParse(s) }

// raftDir is where the node keeps its data: the volume, or the directory in
// it that spec.storage.dataSubdir names. The proxy's spool stays at the
// volume's top either way, as the chart puts it.
func raftDir(qc *queenv1.QueenCluster) string {
	if sub := qc.Spec.Storage.DataSubdir; sub != "" {
		return dataDir + "/" + sub
	}
	return dataDir
}

func podName(qc *queenv1.QueenCluster, ordinal int) string {
	return fmt.Sprintf("%s-%d", qc.Name, ordinal)
}

// Pod N is raft node N+1.
func nodeID(ordinal int) int64 { return int64(ordinal) + 1 }

func ordinalOf(qc *queenv1.QueenCluster, pod string) (int, bool) {
	rest, ok := strings.CutPrefix(pod, qc.Name+"-")
	if !ok {
		return 0, false
	}
	n, err := strconv.Atoi(rest)
	return n, err == nil && n >= 0
}

func raftAddr(qc *queenv1.QueenCluster, ordinal int) string {
	return fmt.Sprintf("%s.%s:%d", podName(qc, ordinal), headlessDomain(qc), qc.Spec.RaftPort)
}

func httpAddr(qc *queenv1.QueenCluster, ordinal int) string {
	return fmt.Sprintf("%s.%s:%d", podName(qc, ordinal), headlessDomain(qc), qc.Spec.Port)
}

// peerCount is how many nodes the peer list names: every pod the
// StatefulSet has, and never fewer than the voters the spec asks for. A
// `kubectl scale` to zero leaves a StatefulSet with no pods, and a pod
// started from a template with an empty list runs as a single voter
// without a Raft network: one whose log names other voters never elects
// a leader, and one with an empty volume becomes a cluster of its own.
func peerCount(qc *queenv1.QueenCluster, pods int) int {
	if r := int(qc.Spec.Replicas); r > pods {
		return r
	}
	return pods
}

// QUEEN_RAFT_PEERS for a cluster of `pods` pods: id=raft address/HTTP address.
func peers(qc *queenv1.QueenCluster, pods int) string {
	parts := make([]string, 0, pods)
	for i := 0; i < pods; i++ {
		parts = append(parts, fmt.Sprintf("%d=%s/%s", nodeID(i), raftAddr(qc, i), httpAddr(qc, i)))
	}
	return strings.Join(parts, ",")
}

// clientService is the Service clients reach the cluster at: its own pods,
// or, with `everySubCluster`, the pods of every sub-cluster of it (any node
// serves any queue: traffic for a sub-cluster's namespaces then need not
// enter through sub-cluster 0's pods).
func clientService(qc *queenv1.QueenCluster, everySubCluster bool) *corev1.Service {
	selector := selectorLabels(qc)
	if everySubCluster {
		selector = map[string]string{"app.kubernetes.io/name": "queen", clusterLabel: qc.Name}
	}
	s := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: qc.Name, Namespace: qc.Namespace, Labels: objectLabels(qc, "client")},
		Spec: corev1.ServiceSpec{
			Selector: selector,
			Ports:    []corev1.ServicePort{{Name: "http", Port: qc.Spec.Port, TargetPort: intstr.FromString("http")}},
		},
	}
	if qc.Spec.Kafka.Enabled {
		s.Spec.Ports = append(s.Spec.Ports, corev1.ServicePort{Name: "kafka", Port: qc.Spec.Kafka.Port, TargetPort: intstr.FromString("kafka")})
	}
	return s
}

// The pods' own names, resolvable before they are Ready: without that no
// leader is elected after a full restart.
func headlessService(qc *queenv1.QueenCluster) *corev1.Service {
	s := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: headlessName(qc), Namespace: qc.Namespace, Labels: objectLabels(qc, "peers")},
		Spec: corev1.ServiceSpec{
			ClusterIP:                corev1.ClusterIPNone,
			PublishNotReadyAddresses: true,
			Selector:                 selectorLabels(qc),
			Ports: []corev1.ServicePort{
				{Name: "http", Port: qc.Spec.Port, TargetPort: intstr.FromString("http")},
				{Name: "raft", Port: qc.Spec.RaftPort, TargetPort: intstr.FromString("raft")},
			},
		},
	}
	if qc.Spec.Kafka.Enabled {
		s.Spec.Ports = append(s.Spec.Ports, corev1.ServicePort{Name: "kafka", Port: qc.Spec.Kafka.Port, TargetPort: intstr.FromString("kafka")})
	}
	return s
}

func proxyService(qc *queenv1.QueenCluster) *corev1.Service {
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: qc.Name + "-proxy", Namespace: qc.Namespace, Labels: objectLabels(qc, "proxy")},
		Spec: corev1.ServiceSpec{
			Selector: selectorLabels(qc),
			Ports:    []corev1.ServicePort{{Name: "proxy", Port: qc.Spec.Proxy.Port, TargetPort: intstr.FromString("proxy")}},
		},
	}
}

func disruptionBudget(qc *queenv1.QueenCluster) *policyv1.PodDisruptionBudget {
	one := intstr.FromInt32(1)
	return &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{Name: qc.Name, Namespace: qc.Namespace, Labels: objectLabels(qc, "")},
		Spec: policyv1.PodDisruptionBudgetSpec{
			MaxUnavailable: &one,
			Selector:       &metav1.LabelSelector{MatchLabels: selectorLabels(qc)},
		},
	}
}

func secretEnv(qc *queenv1.QueenCluster, key string, optional bool) corev1.EnvVar {
	ref := &corev1.SecretKeySelector{
		LocalObjectReference: corev1.LocalObjectReference{Name: qc.Spec.SecretName},
		Key:                  key,
	}
	if optional {
		ref.Optional = ptr.To(true)
	}
	return corev1.EnvVar{Name: key, ValueFrom: &corev1.EnvVarSource{SecretKeyRef: ref}}
}

func resources(qc *queenv1.QueenCluster) corev1.ResourceRequirements {
	if qc.Spec.Resources != nil {
		return *qc.Spec.Resources
	}
	// No CPU limit: throttling turns a burst of work into a missed heartbeat.
	return corev1.ResourceRequirements{
		Requests: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("1"),
			corev1.ResourceMemory: resource.MustParse("4Gi"),
		},
		Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("4Gi")},
	}
}

// The Kafka node id is the pod's ordinal plus one; it does not take `ordinal`.
const kafkaNodeIDWrapper = `ord="${HOSTNAME##*-}"
case "$ord" in
  ''|*[!0-9]*)
    echo "queen: cannot derive QUEEN_KAFKA_NODE_ID from HOSTNAME=$HOSTNAME" >&2
    exit 1 ;;
esac
QUEEN_KAFKA_NODE_ID=$(( ord + 1 ))
export QUEEN_KAFKA_NODE_ID
exec /app/bin/queen
`

// podTemplate renders the pod of a cluster of `pods` pods. Everything in it
// but the peer list goes into the config hash.
func podTemplate(qc *queenv1.QueenCluster, pods int) corev1.PodTemplateSpec {
	spec := &qc.Spec
	kafkaCluster := spec.Kafka.Enabled && spec.Replicas > 1

	env := []corev1.EnvVar{
		{Name: "PORT", Value: strconv.Itoa(int(spec.Port))},
		{Name: "QUEEN_RAFT_REPLICATOR", Value: "openraft"},
		{Name: "QUEEN_RAFT_DIR", Value: raftDir(qc)},
		{Name: "QUEEN_RAFT_NODE_ID", Value: "ordinal"},
		{Name: "QUEEN_RAFT_PEERS", Value: peers(qc, peerCount(qc, pods))},
		secretEnv(qc, "QUEEN_RAFT_TOKEN", false),
		secretEnv(qc, "QUEEN_ENCRYPTION_KEY", true),
		{Name: "QUEEN_SERVER_ID", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"}}},
		{Name: "QUEEN_LOG_JSON", Value: "true"},
	}
	// Left out when unset: a field more in the template is another config hash,
	// and a restart of every running cluster's pods.
	var dns corev1.DNSPolicy
	if spec.HostNetwork {
		// On the machine's network a pod has the machine's host name, and the
		// node id comes from the pod's. The peers are cluster names, which the
		// machine's own DNS does not know.
		env = append(env, corev1.EnvVar{Name: "HOSTNAME", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"}}})
		dns = corev1.DNSClusterFirstWithHostNet
	}
	// A cluster made of sub-clusters: these pods are sub-cluster 0 and hold
	// the catalog.
	if madeOfSubClusters(qc) {
		env = append(env,
			corev1.EnvVar{Name: "QUEEN_SUB_CLUSTER", Value: "0"},
			corev1.EnvVar{Name: "QUEEN_CATALOG_PEERS", Value: peers(qc, peerCount(qc, pods))},
			corev1.EnvVar{Name: "QUEEN_NODE_NAME", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"}}},
		)
	}
	ports := []corev1.ContainerPort{
		{Name: "http", ContainerPort: spec.Port},
		{Name: "raft", ContainerPort: spec.RaftPort},
	}
	if spec.Proxy.Enabled {
		ports = append(ports, corev1.ContainerPort{Name: "proxy", ContainerPort: spec.Proxy.Port})
		env = append(env,
			corev1.EnvVar{Name: "QUEEN_PROXY_EMBEDDED", Value: "true"},
			corev1.EnvVar{Name: "QUEEN_PROXY_PORT", Value: strconv.Itoa(int(spec.Proxy.Port))},
			corev1.EnvVar{Name: "QUEEN_PROXY_SPOOL_DIR", Value: dataDir + "/proxy-spool"},
			secretEnv(qc, "QUEEN_PROXY_JWT_SECRET", false),
			secretEnv(qc, "QUEEN_PROXY_CP_TOKEN", true),
			secretEnv(qc, "QUEEN_PROXY_BOOTSTRAP_API_KEY", true),
		)
		if spec.Proxy.PublicURL != "" {
			env = append(env, corev1.EnvVar{Name: "QUEEN_PROXY_PUBLIC_URL", Value: spec.Proxy.PublicURL})
		}
	}
	var command []string
	if spec.Kafka.Enabled {
		ports = append(ports, corev1.ContainerPort{Name: "kafka", ContainerPort: spec.Kafka.Port})
		env = append(env,
			corev1.EnvVar{Name: "QUEEN_KAFKA_EMBEDDED", Value: "true"},
			corev1.EnvVar{Name: "QUEEN_KAFKA_ADDR", Value: fmt.Sprintf("0.0.0.0:%d", spec.Kafka.Port)},
			corev1.EnvVar{Name: "QUEEN_KAFKA_ADVERTISED_ADDR", Value: fmt.Sprintf("$(QUEEN_SERVER_ID).%s:%d", headlessDomain(qc), spec.Kafka.Port)},
		)
		if kafkaCluster {
			env = append(env, secretEnv(qc, "QUEEN_TOKEN", false))
			command = []string{"/bin/sh", "-c", kafkaNodeIDWrapper}
		}
	}
	env = append(env, spec.Env...)

	antiAffinityTerm := corev1.PodAffinityTerm{
		TopologyKey:   "kubernetes.io/hostname",
		LabelSelector: &metav1.LabelSelector{MatchLabels: selectorLabels(qc)},
	}
	antiAffinity := &corev1.PodAntiAffinity{}
	if spec.PodAntiAffinity == "preferred" {
		antiAffinity.PreferredDuringSchedulingIgnoredDuringExecution = []corev1.WeightedPodAffinityTerm{{Weight: 100, PodAffinityTerm: antiAffinityTerm}}
	} else {
		antiAffinity.RequiredDuringSchedulingIgnoredDuringExecution = []corev1.PodAffinityTerm{antiAffinityTerm}
	}

	labels := selectorLabels(qc)
	if madeOfSubClusters(qc) {
		// The label every sub-cluster's pods share: the client Service's.
		labels[clusterLabel] = qc.Name
	}
	for k, v := range spec.PodLabels {
		if _, reserved := labels[k]; !reserved {
			labels[k] = v
		}
	}
	annotations := map[string]string{}
	for k, v := range spec.PodAnnotations {
		annotations[k] = v
	}

	tmpl := corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{Labels: labels, Annotations: annotations},
		Spec: corev1.PodSpec{
			TerminationGracePeriodSeconds: ptr.To(spec.TerminationGracePeriodSeconds),
			AutomountServiceAccountToken:  ptr.To(false),
			ImagePullSecrets:              spec.ImagePullSecrets,
			PriorityClassName:             spec.PriorityClassName,
			NodeSelector:                  spec.NodeSelector,
			Tolerations:                   spec.Tolerations,
			HostNetwork:                   spec.HostNetwork,
			DNSPolicy:                     dns,
			SecurityContext: &corev1.PodSecurityContext{
				RunAsNonRoot:   ptr.To(true),
				RunAsUser:      ptr.To(int64(65532)),
				RunAsGroup:     ptr.To(int64(65532)),
				FSGroup:        ptr.To(int64(65532)),
				SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
			},
			Affinity: &corev1.Affinity{PodAntiAffinity: antiAffinity},
			TopologySpreadConstraints: []corev1.TopologySpreadConstraint{{
				MaxSkew:           1,
				TopologyKey:       "topology.kubernetes.io/zone",
				WhenUnsatisfiable: spec.ZoneSpread,
				LabelSelector:     &metav1.LabelSelector{MatchLabels: selectorLabels(qc)},
			}},
			Containers: []corev1.Container{{
				Name:            spec.ContainerName,
				Image:           spec.Image + ":" + spec.Version,
				ImagePullPolicy: spec.ImagePullPolicy,
				Command:         command,
				Ports:           ports,
				Env:             env,
				Resources:       resources(qc),
				// An open port means the boot finished: the node binds it after
				// the store and the replicator have opened. 360 probes give a
				// long replay 30 minutes.
				StartupProbe: &corev1.Probe{
					ProbeHandler:     corev1.ProbeHandler{TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromString("http")}},
					PeriodSeconds:    5,
					TimeoutSeconds:   5,
					FailureThreshold: 360,
				},
				ReadinessProbe: &corev1.Probe{
					ProbeHandler:     corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/health", Port: intstr.FromString("http")}},
					PeriodSeconds:    5,
					TimeoutSeconds:   5,
					FailureThreshold: 3,
				},
				// Never /health: an election would restart every pod at once.
				LivenessProbe: &corev1.Probe{
					ProbeHandler:     corev1.ProbeHandler{TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromString("http")}},
					PeriodSeconds:    20,
					TimeoutSeconds:   5,
					FailureThreshold: 3,
				},
				Lifecycle: &corev1.Lifecycle{PreStop: &corev1.LifecycleHandler{Exec: &corev1.ExecAction{Command: []string{"/bin/sleep", "5"}}}},
				SecurityContext: &corev1.SecurityContext{
					AllowPrivilegeEscalation: ptr.To(false),
					ReadOnlyRootFilesystem:   ptr.To(true),
					Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
				},
				VolumeMounts: []corev1.VolumeMount{
					{Name: dataVolume, MountPath: dataDir},
					{Name: "tmp", MountPath: "/tmp"},
				},
			}},
			Volumes: []corev1.Volume{{Name: "tmp", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}},
		},
	}
	tmpl.Annotations[hashAnnotation] = configHash(tmpl)
	return tmpl
}

// configHash is the hash of a pod template with the peer lists blanked: what
// a running pod has to be restarted for. QUEEN_CATALOG_PEERS changes with the
// number of sub-cluster 0's pods like QUEEN_RAFT_PEERS: a node that holds the
// catalog takes its members from the catalog's log, and any other reaches the
// catalog through any member its list still names.
func configHash(tmpl corev1.PodTemplateSpec) string {
	t := tmpl.DeepCopy()
	delete(t.Annotations, hashAnnotation)
	for c := range t.Spec.Containers {
		for e := range t.Spec.Containers[c].Env {
			switch t.Spec.Containers[c].Env[e].Name {
			case "QUEEN_RAFT_PEERS", "QUEEN_CATALOG_PEERS":
				t.Spec.Containers[c].Env[e].Value = ""
			}
		}
	}
	raw, _ := json.Marshal(t)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:8])
}

// statefulSet renders the StatefulSet of a cluster of `pods` pods.
//
// The update strategy is OnDelete: the operator restarts the pods itself, one
// at a time, the leader last, each behind a write that commits.
//
// The StatefulSet keeps every claim, whatever scales it: a `kubectl scale` to
// zero in an emergency, or by mistake, must not delete the cluster's data,
// and Kubernetes applies a StatefulSet's claim policy to every scale-down,
// not only to the operator's. The claim of a node the operator removed from
// the membership is deleted by the operator itself (planClaims), so a pod
// added again later starts empty and never comes back with an old copy of
// the log.
func statefulSet(qc *queenv1.QueenCluster, pods int) *appsv1.StatefulSet {
	return &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: qc.Name, Namespace: qc.Namespace, Labels: objectLabels(qc, "")},
		Spec: appsv1.StatefulSetSpec{
			Replicas:            ptr.To(int32(pods)),
			ServiceName:         headlessName(qc),
			PodManagementPolicy: appsv1.ParallelPodManagement,
			MinReadySeconds:     qc.Spec.MinReadySeconds,
			UpdateStrategy:      appsv1.StatefulSetUpdateStrategy{Type: appsv1.OnDeleteStatefulSetStrategyType},
			Selector:            &metav1.LabelSelector{MatchLabels: selectorLabels(qc)},
			PersistentVolumeClaimRetentionPolicy: &appsv1.StatefulSetPersistentVolumeClaimRetentionPolicy{
				WhenDeleted: appsv1.RetainPersistentVolumeClaimRetentionPolicyType,
				WhenScaled:  appsv1.RetainPersistentVolumeClaimRetentionPolicyType,
			},
			Template: podTemplate(qc, pods),
			VolumeClaimTemplates: []corev1.PersistentVolumeClaim{{
				ObjectMeta: metav1.ObjectMeta{Name: dataVolume},
				Spec: corev1.PersistentVolumeClaimSpec{
					AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					StorageClassName: qc.Spec.Storage.StorageClassName,
					Resources: corev1.VolumeResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceStorage: qc.Spec.Storage.Size},
					},
				},
			}},
		},
	}
}

func claimName(qc *queenv1.QueenCluster, ordinal int) string {
	return fmt.Sprintf("%s-%s", dataVolume, podName(qc, ordinal))
}

// Labels of a sub-cluster's objects: which cluster, which number.
const (
	clusterLabel    = "queenmq.com/cluster"
	subClusterLabel = "queenmq.com/sub-cluster"
)

// subView is the QueenCluster as sub-cluster sc sees it: its own name
// (<cluster>-sc<number>), size, resources and machines, without the proxy
// (the cluster's own pods run the proxy; Kafka runs on every sub-cluster when
// enabled so each sub-cluster leads its own topics directly). Every name the
// builders make from it is the sub-cluster's own.
func subView(qc *queenv1.QueenCluster, sc queenv1.SubClusterSpec) *queenv1.QueenCluster {
	v := qc.DeepCopy()
	v.Name = subName(qc, sc.Number)
	v.Spec.Replicas = sc.Replicas
	if v.Spec.Replicas == 0 {
		v.Spec.Replicas = 3
	}
	if sc.Resources != nil {
		v.Spec.Resources = sc.Resources
	}
	if sc.NodeSelector != nil {
		v.Spec.NodeSelector = sc.NodeSelector
	}
	v.Spec.SubClusters = nil
	v.Spec.Proxy.Enabled = false
	v.Status = queenv1.QueenClusterStatus{}
	return v
}

func subName(qc *queenv1.QueenCluster, number int32) string {
	return fmt.Sprintf("%s-sc%d", qc.Name, number)
}

// subStatefulSet is sub-cluster sc's StatefulSet with `pods` pods: the
// cluster's template under its own name, its number, and the catalog's
// addresses (the cluster's own pods). The operator rolls it as it rolls the
// cluster's own: one pod at a time, the leader last (OnDelete).
func subStatefulSet(qc *queenv1.QueenCluster, sc queenv1.SubClusterSpec, pods int) *appsv1.StatefulSet {
	v := subView(qc, sc)
	sts := statefulSet(v, pods)
	sts.Labels[clusterLabel] = qc.Name
	sts.Labels[subClusterLabel] = strconv.Itoa(int(sc.Number))
	tmpl := &sts.Spec.Template
	tmpl.Labels[clusterLabel] = qc.Name
	tmpl.Labels[subClusterLabel] = strconv.Itoa(int(sc.Number))
	c := &tmpl.Spec.Containers[0]
	c.Env = append(c.Env,
		corev1.EnvVar{Name: "QUEEN_SUB_CLUSTER", Value: strconv.Itoa(int(sc.Number))},
		corev1.EnvVar{Name: "QUEEN_CATALOG_PEERS", Value: peers(qc, peerCount(qc, int(qc.Spec.Replicas)))},
		corev1.EnvVar{Name: "QUEEN_NODE_NAME", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"}}},
	)
	// The hash of the template as it is now: its number and the catalog's
	// addresses are part of what a pod runs.
	tmpl.Annotations[hashAnnotation] = configHash(*tmpl)
	return sts
}

// subDisruptionBudget is sub-cluster sc's own: one of its pods at a time,
// like the cluster's. A budget over every sub-cluster's pods would let a
// drain stop pods of one sub-cluster only one at a time across all of them,
// and one over sub-cluster 0's alone leaves the others with none.
func subDisruptionBudget(qc *queenv1.QueenCluster, sc queenv1.SubClusterSpec) *policyv1.PodDisruptionBudget {
	b := disruptionBudget(subView(qc, sc))
	b.Labels[clusterLabel] = qc.Name
	b.Labels[subClusterLabel] = strconv.Itoa(int(sc.Number))
	return b
}

// subHeadlessService is sub-cluster sc's peer Service.
func subHeadlessService(qc *queenv1.QueenCluster, sc queenv1.SubClusterSpec) *corev1.Service {
	s := headlessService(subView(qc, sc))
	s.Labels[clusterLabel] = qc.Name
	s.Labels[subClusterLabel] = strconv.Itoa(int(sc.Number))
	return s
}
