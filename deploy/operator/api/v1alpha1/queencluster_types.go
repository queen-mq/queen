package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// storage.dataSubdir is held here rather than on its field: a rule on a field
// does not run when the old object did not have it.
// +kubebuilder:validation:XValidation:rule="(has(self.storage) && has(self.storage.dataSubdir) ? self.storage.dataSubdir : '') == (has(oldSelf.storage) && has(oldSelf.storage.dataSubdir) ? oldSelf.storage.dataSubdir : '')",message="storage.dataSubdir is where every node keeps its data: it cannot change once the cluster exists"
// The size of sub-cluster 0 in a cluster made of sub-clusters: a transaction
// across namespaces is never decided in a sub-cluster of one node while a
// bigger one takes part, so a size of 1 is fixed there.
// +kubebuilder:validation:XValidation:rule="((!has(self.subClusters) || size(self.subClusters) == 0) && (!has(self.subCluster0) || !self.subCluster0)) || !has(oldSelf.replicas) || !has(self.replicas) || self.replicas == oldSelf.replicas || (self.replicas != 1 && oldSelf.replicas != 1)",message="in a cluster made of sub-clusters, replicas changes between 3 and 5 only: a sub-cluster of one node decides no transaction while a bigger one takes part"

// QueenClusterSpec is the cluster an operator wants: the release it runs, how
// many voters it has and what each pod gets.
type QueenClusterSpec struct {
	// The broker release to run: the image tag.
	// +kubebuilder:validation:MinLength=1
	Version string `json:"version"`

	// The image repository.
	// +kubebuilder:default="ghcr.io/queen-mq/queen"
	Image string `json:"image,omitempty"`

	// +kubebuilder:default=IfNotPresent
	ImagePullPolicy corev1.PullPolicy `json:"imagePullPolicy,omitempty"`

	ImagePullSecrets []corev1.LocalObjectReference `json:"imagePullSecrets,omitempty"`

	// The name of the broker's container in each pod. Metrics, log queries and
	// `kubectl exec -c` commands name it, so a cluster taken over from a chart
	// can keep the chart's name (the release's). Changing it restarts the
	// pods, one at a time.
	// +kubebuilder:default=queen
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	ContainerName string `json:"containerName,omitempty"`

	// Voters: 1, 3 or 5. Changing it adds or removes voters through the
	// membership API, one change at a time; in a cluster made of
	// sub-clusters the catalog's members follow them, and the size changes
	// between 3 and 5 only.
	// +kubebuilder:validation:Enum=1;3;5
	// +kubebuilder:default=3
	Replicas int32 `json:"replicas,omitempty"`

	// An existing Secret. QUEEN_RAFT_TOKEN is required in it;
	// QUEEN_ENCRYPTION_KEY, QUEEN_PROXY_JWT_SECRET, QUEEN_PROXY_CP_TOKEN,
	// QUEEN_PROXY_BOOTSTRAP_API_KEY and QUEEN_TOKEN are read when present.
	// +kubebuilder:validation:MinLength=1
	SecretName string `json:"secretName"`

	Storage StorageSpec `json:"storage,omitempty"`

	// Defaults to 1 CPU and 4Gi of memory, with no CPU limit.
	Resources *corev1.ResourceRequirements `json:"resources,omitempty"`

	// required: one voter per machine. preferred: for a one-machine test cluster.
	// +kubebuilder:validation:Enum=required;preferred
	// +kubebuilder:default=required
	PodAntiAffinity string `json:"podAntiAffinity,omitempty"`

	// +kubebuilder:validation:Enum=ScheduleAnyway;DoNotSchedule
	// +kubebuilder:default=ScheduleAnyway
	ZoneSpread corev1.UnsatisfiableConstraintAction `json:"zoneSpread,omitempty"`

	NodeSelector      map[string]string   `json:"nodeSelector,omitempty"`
	Tolerations       []corev1.Toleration `json:"tolerations,omitempty"`
	PriorityClassName string              `json:"priorityClassName,omitempty"`

	// Run the pods, those of every sub-cluster included, on their machine's
	// own network instead of the pod network, which costs CPU and a part of
	// the throughput at a high load. Every port of the pod is then open on
	// the machine's address, network policies mostly do not apply to it, and
	// one machine takes one pod: a second one that wants the same ports stays
	// Pending. The namespace's Pod Security level must allow host networking.
	// Changing it restarts the pods, one at a time.
	HostNetwork bool `json:"hostNetwork,omitempty"`

	Proxy ProxySpec `json:"proxy,omitempty"`
	Kafka KafkaSpec `json:"kafka,omitempty"`

	// Any other broker setting.
	Env            []corev1.EnvVar   `json:"env,omitempty"`
	PodLabels      map[string]string `json:"podLabels,omitempty"`
	PodAnnotations map[string]string `json:"podAnnotations,omitempty"`

	// The broker port. Part of the peer addresses: fixed once the cluster exists.
	// +kubebuilder:default=6632
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="port is part of the peer addresses and cannot change"
	Port int32 `json:"port,omitempty"`

	// The raft port. Fixed once the cluster exists.
	// +kubebuilder:default=7400
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="raftPort is part of the peer addresses and cannot change"
	RaftPort int32 `json:"raftPort,omitempty"`

	// The cluster's DNS domain. Fixed once the cluster exists.
	// +kubebuilder:default="cluster.local"
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="clusterDomain is part of the peer addresses and cannot change"
	ClusterDomain string `json:"clusterDomain,omitempty"`

	// How long a restarted pod must stay Ready before the next one is stopped.
	// +kubebuilder:default=30
	// +kubebuilder:validation:Minimum=0
	MinReadySeconds int32 `json:"minReadySeconds,omitempty"`

	// +kubebuilder:default=90
	TerminationGracePeriodSeconds int64 `json:"terminationGracePeriodSeconds,omitempty"`

	// Run this cluster as sub-cluster 0 of a cluster made of sub-clusters,
	// also while subClusters lists no other: its pods hold the catalog, and
	// the first sub-cluster listed later restarts none of them. Turning it on
	// restarts the pods, one at a time. Once the catalog exists the cluster
	// stays one of sub-clusters: turning it off then changes nothing.
	SubCluster0 bool `json:"subCluster0,omitempty"`

	// More sub-clusters beside this one (a cluster made of sub-clusters,
	// PLAN_GROUPS_AND_MOVES.md): each its own StatefulSet,
	// <name>-sc<number>, with its own disruption budget, numbered for life.
	// Empty: one cluster, as before (sub-cluster 0 alone with subCluster0).
	// With any, this StatefulSet is
	// sub-cluster 0, its pods hold the catalog, every tenant's home is here,
	// and the client Service selects the pods of every sub-cluster. A
	// sub-cluster leaves the list only once the catalog says it is retired
	// (POST /api/v1/cluster/sub-clusters/<n>/retire); until then the
	// operator keeps it and says so. A retired sub-cluster's volume claims
	// are deleted once its pods are gone, and its number is never created
	// again.
	// +listType=map
	// +listMapKey=number
	SubClusters []SubClusterSpec `json:"subClusters,omitempty"`
}

// SubClusterSpec is one more sub-cluster: a StatefulSet of 1, 3 or 5 pods
// that run one data group, number `number`.
type SubClusterSpec struct {
	// Never 0 (the cluster's own StatefulSet) and never used twice: the
	// number is in every partition id and lease the sub-cluster makes.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=4094
	Number int32 `json:"number"`

	// 1, 3 or 5. It changes between 3 and 5 like the cluster's own voters,
	// through the sub-cluster's own membership; a size of 1 is fixed once the
	// sub-cluster exists. A sub-cluster of one pod keeps one copy of its data
	// and takes no part in transactions across namespaces unless
	// QUEEN_SINGLE_NODE_CROSS_STEPS=1.
	// +kubebuilder:validation:Enum=1;3;5
	// +kubebuilder:default=3
	// +kubebuilder:validation:XValidation:rule="self == oldSelf || (self != 1 && oldSelf != 1)",message="a sub-cluster's size changes between 3 and 5 only: one of one node decides no transaction while a bigger one takes part"
	Replicas int32 `json:"replicas,omitempty"`

	// The cluster's when empty.
	Resources    *corev1.ResourceRequirements `json:"resources,omitempty"`
	NodeSelector map[string]string            `json:"nodeSelector,omitempty"`
}

type StorageSpec struct {
	// One volume per pod. It can grow, never shrink.
	// +kubebuilder:default="50Gi"
	Size resource.Quantity `json:"size,omitempty"`

	// Empty: the cluster's default StorageClass. Fixed once the cluster exists.
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="storageClassName cannot change"
	StorageClassName *string `json:"storageClassName,omitempty"`

	// A directory inside the volume that holds the node's data, for a cluster
	// that already keeps it there (a chart's raftDataSubdir). Empty: the
	// volume itself. Fixed once the cluster exists: set on a running cluster,
	// it would start every node on an empty directory.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9][A-Za-z0-9._-]*$`
	// +kubebuilder:validation:XValidation:rule="self != 'proxy-spool'",message="proxy-spool is the proxy's own directory on the volume"
	DataSubdir string `json:"dataSubdir,omitempty"`
}

// ProxySpec turns on the proxy: tenants, API keys and the console, on a port
// of its own, with a Service named <cluster>-proxy.
type ProxySpec struct {
	Enabled bool `json:"enabled,omitempty"`
	// +kubebuilder:default=6711
	Port int32 `json:"port,omitempty"`
	// The address users reach it at, for OAuth callbacks and sessions.
	PublicURL string `json:"publicUrl,omitempty"`
}

// KafkaSpec turns on the Kafka facade. With more than one voter the pods
// present themselves as one Kafka cluster and need QUEEN_TOKEN in the Secret.
type KafkaSpec struct {
	Enabled bool `json:"enabled,omitempty"`
	// +kubebuilder:default=9092
	Port int32 `json:"port,omitempty"`
}

// QueenClusterStatus is what the operator last saw, and what it is doing.
type QueenClusterStatus struct {
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Forming, Ready, Scaling, Upgrading, Replacing, Resizing or Blocked.
	Phase string `json:"phase,omitempty"`

	// What the operator is doing or waiting for, in one line.
	Message string `json:"message,omitempty"`

	// The release every pod runs; empty while they differ.
	Version string `json:"version,omitempty"`

	// The raft membership as the leader reports it.
	Leader   int64   `json:"leader,omitempty"`
	Term     int64   `json:"term,omitempty"`
	Voters   []int64 `json:"voters,omitempty"`
	Learners []int64 `json:"learners,omitempty"`

	Members []MemberStatus `json:"members,omitempty"`

	// Whether the last write probe committed, and when it ran. A cluster
	// commits or it does not: this is the one figure to alert on.
	Commits       bool         `json:"commits,omitempty"`
	LastProbeTime *metav1.Time `json:"lastProbeTime,omitempty"`

	// A node replacement in progress.
	Replace *ReplaceStatus `json:"replace,omitempty"`

	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// Each listed sub-cluster as the operator last saw it.
	SubClusters []SubClusterStatus `json:"subClusters,omitempty"`

	// In a cluster made of sub-clusters, the catalog's own raft membership
	// as its leader reports it: its members follow this StatefulSet's
	// voters.
	CatalogLeader   int64   `json:"catalogLeader,omitempty"`
	CatalogVoters   []int64 `json:"catalogVoters,omitempty"`
	CatalogLearners []int64 `json:"catalogLearners,omitempty"`
}

// SubClusterStatus is one sub-cluster's part of the status: what the
// cluster's own fields say of the cluster, for its own StatefulSet.
type SubClusterStatus struct {
	Number        int32          `json:"number"`
	Phase         string         `json:"phase,omitempty"`
	Message       string         `json:"message,omitempty"`
	Version       string         `json:"version,omitempty"`
	Leader        int64          `json:"leader,omitempty"`
	Term          int64          `json:"term,omitempty"`
	Voters        []int64        `json:"voters,omitempty"`
	Learners      []int64        `json:"learners,omitempty"`
	Members       []MemberStatus `json:"members,omitempty"`
	Commits       bool           `json:"commits,omitempty"`
	LastProbeTime *metav1.Time   `json:"lastProbeTime,omitempty"`
	Replace       *ReplaceStatus `json:"replace,omitempty"`
}

type MemberStatus struct {
	NodeID int64  `json:"nodeId"`
	Pod    string `json:"pod"`
	Voter  bool   `json:"voter"`
	// The leader heard from it within its liveness window.
	Live bool `json:"live"`
	// Entries behind the leader's last one.
	Lag *int64 `json:"lag,omitempty"`
	// The pod is Ready.
	Ready   bool   `json:"ready"`
	Version string `json:"version,omitempty"`
}

// ReplaceStatus records the volume a replacement started from, so a restart
// of the operator in the middle of one never wipes the new volume.
type ReplaceStatus struct {
	Pod string `json:"pod"`
	// The UID of the claim that is being replaced.
	ClaimUID string `json:"claimUID,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=qc
// +kubebuilder:printcolumn:name="Version",type=string,JSONPath=`.status.version`
// +kubebuilder:printcolumn:name="Voters",type=string,JSONPath=`.status.voters`
// +kubebuilder:printcolumn:name="Commits",type=boolean,JSONPath=`.status.commits`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Message",type=string,JSONPath=`.status.message`,priority=1
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// QueenCluster is one Queen cluster: a StatefulSet of voters, its Services
// and its raft membership.
type QueenCluster struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   QueenClusterSpec   `json:"spec,omitempty"`
	Status QueenClusterStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

type QueenClusterList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []QueenCluster `json:"items"`
}

func init() {
	SchemeBuilder.Register(&QueenCluster{}, &QueenClusterList{})
}

// The annotation that asks for a node to be replaced: its value is the pod's
// name. The operator removes the member, deletes the pod's volume, and adds
// the empty pod back as a learner, then a voter.
const ReplaceAnnotation = "queenmq.com/replace-pod"
