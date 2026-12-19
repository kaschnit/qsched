package kassert

import (
	"context"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// PodGetter retrieves a pod by name (satisfied by *kubetest.Harness).
type PodGetter interface {
	GetPod(ctx context.Context, name string) (*corev1.Pod, error)
}

// PodNominatedForNode asserts that pod appears to be nominated to schedule on the node.
func PodNominatedForNode(t TestingT, pod *corev1.Pod, node string) {
	t.Helper()

	assert.NotEmpty(t, pod.Status.NominatedNodeName, "Pod should have nominatedNode")
	assert.Equalf(t, node, pod.Status.NominatedNodeName,
		"Pod's nominated node should be %s", node)
}

// PodNominatedForOneOfNodes asserts that preemptor appears to be nominated to schedule on one
// of the provided nodes.
func PodNominatedForOneOfNodes(t TestingT, pod *corev1.Pod, nodes []string) {
	t.Helper()

	assert.NotEmpty(t, pod.Status.NominatedNodeName, "Pod should have nominatedNode")
	assert.Containsf(t, nodes, pod.Status.NominatedNodeName,
		"Pod's nominated node should be one of: %s", nodes)
}

// PodRunningOnNode asserts that the pod is running and bound to the node with the provided name.
func PodRunningOnNode(t TestingT, pod *corev1.Pod, nodeName string) {
	t.Helper()

	PodRunning(t, pod)
	assert.Equal(t, nodeName, pod.Spec.NodeName, "Pod does not have expected spec.NodeName")
}

// PodRunning asserts that the pod is running on some node.
func PodRunning(t TestingT, pod *corev1.Pod) {
	t.Helper()

	assert.Equalf(t, corev1.PodRunning, pod.Status.Phase,
		"Pod %s/%s should be running (nodeName=%q, podIP=%q, conditions=%+v)",
		pod.Namespace, pod.Name, pod.Spec.NodeName, pod.Status.PodIP, pod.Status.Conditions)
	assert.NotEmptyf(t, pod.Spec.NodeName,
		"Running pod %s/%s should have spec.nodeName", pod.Namespace, pod.Name)
}

// PodListRunning asserts that all pods in the list are running on some node.
func PodListAllRunning(t TestingT, pods *corev1.PodList) {
	t.Helper()

	require.NotNil(t, pods, "Pods list should not be nil")
	for _, pod := range pods.Items {
		PodRunning(t, &pod)
	}
}

// PodUnschedulable asserts that the is unable to be scheduled.
func PodUnschedulable(t TestingT, pod *corev1.Pod) {
	t.Helper()

	// Unschedulable pods must be pending, though pending phase does not necessarily mean
	// the pod is unschedulable.
	assert.Equal(t, corev1.PodPending, pod.Status.Phase, "Pod should be pending")
	// Unschedulable pods must not be bound to a node, though lack of node does not necessarily
	// mean the pod is unschedulable.
	assert.Empty(t, pod.Spec.NodeName, "Pod should not have spec.nodeName")
	// Pod will have an PodScheduled=False condition with Reason=Unschedulable if it meets the
	// above conditions due to actually being unschedulable.
	assert.Condition(t, func() bool {
		return slices.ContainsFunc(pod.Status.Conditions, func(cond corev1.PodCondition) bool {
			return cond.Type == corev1.PodScheduled &&
				cond.Status == corev1.ConditionFalse &&
				cond.Reason == corev1.PodReasonUnschedulable
		})
	}, "Pod should have unschedulable condition")
}

// PodInPodListByUID asserts that pod is in podList based on UID.
func PodInPodListByUID(t TestingT, pod *corev1.Pod, podList *corev1.PodList) {
	require.NotNil(t, podList, "podList should not be nil")

	objs := make([]metav1.Object, 0, len(podList.Items))
	for _, p := range podList.Items {
		objs = append(objs, &p)
	}

	ObjectInListByUID(t, pod, objs)
}

// EventuallyPodRunning asserts that the named pod eventually reaches Running on some node.
func EventuallyPodRunning(t *testing.T, getter PodGetter, name string, opts ...EventuallyConfigOpt) {
	t.Helper()

	Eventually(t, func(c *assert.CollectT) {
		got, err := getter.GetPod(t.Context(), name)
		require.NoError(c, err)
		PodRunning(c, got)
	}, opts...)
}

// EventuallyPodRunningOnNode asserts that the named pod eventually reaches Running on nodeName.
func EventuallyPodRunningOnNode(t *testing.T, getter PodGetter, name, nodeName string, opts ...EventuallyConfigOpt) {
	t.Helper()

	Eventually(t, func(c *assert.CollectT) {
		got, err := getter.GetPod(t.Context(), name)
		require.NoError(c, err)
		PodRunningOnNode(c, got, nodeName)
	}, opts...)
}

// EventuallyPodUnschedulable asserts that the named pod eventually becomes Unschedulable.
func EventuallyPodUnschedulable(t *testing.T, getter PodGetter, name string, opts ...EventuallyConfigOpt) {
	t.Helper()

	Eventually(t, func(c *assert.CollectT) {
		got, err := getter.GetPod(t.Context(), name)
		require.NoError(c, err)
		PodUnschedulable(c, got)
	}, opts...)
}

// EventuallyPodDeleted asserts that the named pod is eventually NotFound.
func EventuallyPodDeleted(t *testing.T, getter PodGetter, name string, opts ...EventuallyConfigOpt) {
	t.Helper()

	EventuallyPodsDeleted(t, getter, []string{name}, opts...)
}

// EventuallyPodsDeleted asserts that all named pods are eventually NotFound.
func EventuallyPodsDeleted(t *testing.T, getter PodGetter, names []string, opts ...EventuallyConfigOpt) {
	t.Helper()

	Eventually(t, func(c *assert.CollectT) {
		for _, name := range names {
			_, err := getter.GetPod(t.Context(), name)
			IsErrNotFound(c, err)
		}
	}, opts...)
}

// EventuallyPodNominatedForNode asserts that the named pod is eventually nominated for nodeName.
func EventuallyPodNominatedForNode(t *testing.T, getter PodGetter, name, nodeName string, opts ...EventuallyConfigOpt) {
	t.Helper()

	Eventually(t, func(c *assert.CollectT) {
		got, err := getter.GetPod(t.Context(), name)
		require.NoError(c, err)
		PodNominatedForNode(c, got, nodeName)
	}, opts...)
}
