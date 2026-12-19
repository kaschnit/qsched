//go:build unit

package quotaawarepreempt_test

import (
	"testing"

	schedv1 "github.com/kaschnit/qsched/apis/scheduling/v1"
	"github.com/kaschnit/qsched/internal/plugins/quotaawarepreempt"
	"github.com/kaschnit/qsched/internal/queue"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/klog/v2/ktesting"
	fwk "k8s.io/kube-scheduler/framework"
)

func findEventHint(t *testing.T, events []fwk.ClusterEventWithHint, res fwk.EventResource, action fwk.ActionType) fwk.QueueingHintFn {
	t.Helper()
	for _, e := range events {
		if e.Event.Resource == res && e.Event.ActionType&action != 0 {
			require.NotNil(t, e.QueueingHintFn)
			return e.QueueingHintFn
		}
	}
	t.Fatalf("event resource %q with action %v not registered", res, action)
	return nil
}

func TestEventsToRegister_QueueingHints(t *testing.T) {
	logger, _ := ktesting.NewTestContext(t)
	plugin := &quotaawarepreempt.Plugin{}

	qm := queue.NewManager()

	events, err := plugin.EventsToRegister(t.Context())
	require.NoError(t, err)

	podQ := registerTestPod(qm, "pending", "q-a", 10, nil)
	podUnqueued := registerTestPod(qm, "pending-vanilla", "", 10, nil)

	t.Run("AssignedPod delete requeues pods in the same queue", func(t *testing.T) {
		hintFn := findEventHint(t, events, fwk.AssignedPod, fwk.Delete)

		hint, err := hintFn(logger, podQ, registerTestPod(qm, "del-same", "q-a", 10, nil), nil)
		require.NoError(t, err)
		assert.Equal(t, fwk.Queue, hint)
	})

	t.Run("AssignedPod delete skips pods in other queues or unqueued pods", func(t *testing.T) {
		hintFn := findEventHint(t, events, fwk.AssignedPod, fwk.Delete)

		hint, err := hintFn(logger, podQ, registerTestPod(qm, "del-other", "q-b", 10, nil), nil)
		require.NoError(t, err)
		assert.Equal(t, fwk.QueueSkip, hint)

		hint, err = hintFn(logger, podUnqueued, registerTestPod(qm, "del-unqueued", "", 10, nil), nil)
		require.NoError(t, err)
		assert.Equal(t, fwk.QueueSkip, hint)
	})

	t.Run("AssignedPod delete requeues cross-queue pod nominated for the deleted pod's node", func(t *testing.T) {
		hintFn := findEventHint(t, events, fwk.AssignedPod, fwk.Delete)

		nominatedPod := podQ.DeepCopy()
		nominatedPod.Status.NominatedNodeName = "node-1"

		otherOnSameNode := registerTestPod(qm, "del-other-n1", "q-b", 10, nil)
		otherOnSameNode.Spec.NodeName = "node-1"
		hint, err := hintFn(logger, nominatedPod, otherOnSameNode, nil)
		require.NoError(t, err)
		assert.Equal(t, fwk.Queue, hint)

		otherOnDiffNode := registerTestPod(qm, "del-other-n2", "q-b", 10, nil)
		otherOnDiffNode.Spec.NodeName = "node-2"
		hint, err = hintFn(logger, nominatedPod, otherOnDiffNode, nil)
		require.NoError(t, err)
		assert.Equal(t, fwk.QueueSkip, hint)
	})

	t.Run("AssignedPod scale-down requeues only pods in the same queue when resources decrease", func(t *testing.T) {
		hintFn := findEventHint(t, events, fwk.AssignedPod, fwk.UpdatePodScaleDown)

		newSizedPod := func(name, qName, cpu string) *corev1.Pod {
			p := registerTestPod(qm, name, qName, 10, nil)
			p.Spec.Containers = []corev1.Container{{
				Name: "app",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu)},
				},
			}}
			return p
		}

		// Same queue scale-down -> queue.
		oldSame := newSizedPod("peer-same", "q-a", "4")
		newSame := oldSame.DeepCopy()
		newSame.Spec.Containers[0].Resources.Requests[corev1.ResourceCPU] = resource.MustParse("2")
		hint, err := hintFn(logger, podQ, oldSame, newSame)
		require.NoError(t, err)
		assert.Equal(t, fwk.Queue, hint)

		// Same queue scale-up (no decrease) -> skip.
		scaledUp := oldSame.DeepCopy()
		scaledUp.Spec.Containers[0].Resources.Requests[corev1.ResourceCPU] = resource.MustParse("6")
		hint, err = hintFn(logger, podQ, oldSame, scaledUp)
		require.NoError(t, err)
		assert.Equal(t, fwk.QueueSkip, hint)

		// Same queue pending actuation (status still holds old allocation) -> skip.
		pendingOld := oldSame.DeepCopy()
		pendingOld.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name:               "app",
			AllocatedResources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
		}}
		pendingNew := pendingOld.DeepCopy()
		pendingNew.Spec.Containers[0].Resources.Requests[corev1.ResourceCPU] = resource.MustParse("2")
		hint, err = hintFn(logger, podQ, pendingOld, pendingNew)
		require.NoError(t, err)
		assert.Equal(t, fwk.QueueSkip, hint)

		// Other queue scale-down -> skip.
		oldOther := newSizedPod("peer-other", "q-b", "4")
		newOther := oldOther.DeepCopy()
		newOther.Spec.Containers[0].Resources.Requests[corev1.ResourceCPU] = resource.MustParse("2")
		hint, err = hintFn(logger, podQ, oldOther, newOther)
		require.NoError(t, err)
		assert.Equal(t, fwk.QueueSkip, hint)

		// Unqueued target pod -> skip.
		oldUnqueued := newSizedPod("peer-unqueued", "", "4")
		newUnqueued := oldUnqueued.DeepCopy()
		newUnqueued.Spec.Containers[0].Resources.Requests[corev1.ResourceCPU] = resource.MustParse("2")
		hint, err = hintFn(logger, podUnqueued, oldUnqueued, newUnqueued)
		require.NoError(t, err)
		assert.Equal(t, fwk.QueueSkip, hint)
	})

	t.Run("TargetPod update requeues on queue label or request change", func(t *testing.T) {
		hintFn := findEventHint(t, events, fwk.TargetPod, fwk.UpdatePodScaleDown)

		oldPod := registerTestPod(qm, "pending", "q-a", 10, map[string]string{"app": "v1"})
		oldPod.Spec.Containers = []corev1.Container{{
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
			},
		}}

		// Unrelated label change -> skip.
		sameQPod := oldPod.DeepCopy()
		sameQPod.Labels["app"] = "v2"
		hint, err := hintFn(logger, sameQPod, oldPod, sameQPod)
		require.NoError(t, err)
		assert.Equal(t, fwk.QueueSkip, hint)

		// Queue label change -> queue.
		movedQPod := registerTestPod(qm, "pending", "q-b", 10, map[string]string{"app": "v1"})
		movedQPod.Spec.Containers = oldPod.Spec.Containers
		hint, err = hintFn(logger, movedQPod, oldPod, movedQPod)
		require.NoError(t, err)
		assert.Equal(t, fwk.Queue, hint)

		// Request scale down -> queue.
		scaledPod := oldPod.DeepCopy()
		scaledPod.Spec.Containers[0].Resources.Requests[corev1.ResourceCPU] = resource.MustParse("1")
		hint, err = hintFn(logger, scaledPod, oldPod, scaledPod)
		require.NoError(t, err)
		assert.Equal(t, fwk.Queue, hint)
	})

	t.Run("Queue CRD events skip other queues and status-only updates", func(t *testing.T) {
		hintFn := findEventHint(t, events, fwk.EventResource(schedv1.QueueFQRN), fwk.Add)

		newQueueObj := func(name string, gen int64) *unstructured.Unstructured {
			u := &unstructured.Unstructured{}
			u.SetName(name)
			u.SetGeneration(gen)
			return u
		}

		// Queue Add for same queue -> queue.
		hint, err := hintFn(logger, podQ, nil, newQueueObj("q-a", 1))
		require.NoError(t, err)
		assert.Equal(t, fwk.Queue, hint)

		// Queue Update for another queue -> skip.
		hint, err = hintFn(logger, podQ, newQueueObj("q-b", 1), newQueueObj("q-b", 2))
		require.NoError(t, err)
		assert.Equal(t, fwk.QueueSkip, hint)

		// Status-only update (same generation) for same queue -> skip.
		hint, err = hintFn(logger, podQ, newQueueObj("q-a", 2), newQueueObj("q-a", 2))
		require.NoError(t, err)
		assert.Equal(t, fwk.QueueSkip, hint)

		// Spec update (generation bumped) for same queue -> queue.
		hint, err = hintFn(logger, podQ, newQueueObj("q-a", 2), newQueueObj("q-a", 3))
		require.NoError(t, err)
		assert.Equal(t, fwk.Queue, hint)

		// Unqueued pod -> skip.
		hint, err = hintFn(logger, podUnqueued, nil, newQueueObj("q-a", 1))
		require.NoError(t, err)
		assert.Equal(t, fwk.QueueSkip, hint)
	})
}
