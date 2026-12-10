package controller

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
)

func runningPod(container string, running bool) *corev1.Pod {
	state := corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}}
	if running {
		state = corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}
	}
	return &corev1.Pod{
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: container}}},
		Status: corev1.PodStatus{
			Phase:             corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{{Name: container, State: state}},
		},
	}
}

// A pod a chart made names its container after the release. Until it is
// restarted into the operator's template it is still a running broker: the
// operator must ask it for its health and the membership, or it never
// learns the leader and waits for good.
func TestABrokerInAContainerOfAnotherNameIsRunning(t *testing.T) {
	if !podRunning(runningPod("queen", true)) {
		t.Fatal("the operator's own container")
	}
	if !podRunning(runningPod("queen-mq", true)) {
		t.Fatal("a chart's container, named after the release")
	}
	if podRunning(runningPod("queen-mq", false)) {
		t.Fatal("a container that is not running")
	}
	pending := runningPod("queen", true)
	pending.Status.Phase = corev1.PodPending
	if podRunning(pending) {
		t.Fatal("a pod that is not running")
	}
}
