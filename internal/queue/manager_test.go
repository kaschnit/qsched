//go:build unit

package queue_test

import (
	"testing"

	"github.com/kaschnit/qsched/apis/scheduling"
	"github.com/kaschnit/qsched/internal/alloc"
	"github.com/kaschnit/qsched/internal/queue"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

func TestManager(t *testing.T) {
	newQueuedPod := func(queueName string, cpu string) *corev1.Pod {
		pod := newPodWithReq(corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse(cpu),
		})
		if queueName != "" {
			pod.Labels = map[string]string{scheduling.LabelKeyQueue: queueName}
		}
		return pod
	}

	t.Run("Update preserves existing quota usage and creates if missing", func(t *testing.T) {
		mgr := queue.NewManager()
		mgr.Update("q-a", queue.WithQuotaMax(alloc.FromResourceList(corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("2"),
		})))

		pod := newQueuedPod("q-a", "1")
		require.NoError(t, mgr.AddPodIfNotPresent(pod))

		// Updating max must preserve tracked pod usage.
		mgr.Update("q-a", queue.WithQuotaMax(alloc.FromResourceList(corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("5"),
		})))

		q := mgr.Get(pod)
		require.NotNil(t, q)
		assert.True(t, q.Quota().ContainsPod(pod))
		assert.True(t, q.Quota().Max().Equal(alloc.FromResourceList(corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("5"),
		})))
	})

	t.Run("AddPod and DeletePod handle missing queues and unqueued pods", func(t *testing.T) {
		mgr := queue.NewManager()

		// Unqueued pod is silently ignored.
		unqueued := newQueuedPod("", "1")
		assert.NoError(t, mgr.AddPodIfNotPresent(unqueued))
		assert.NoError(t, mgr.UpdatePodIfPresent(unqueued))
		assert.NoError(t, mgr.DeletePodIfPresent(unqueued))
		assert.Nil(t, mgr.Get(unqueued))

		// Pod referencing non-existent queue returns sentinel errors.
		missingQPod := newQueuedPod("does-not-exist", "1")
		assert.ErrorIs(t, mgr.AddPodIfNotPresent(missingQPod), queue.ErrAddPodToQuota)
		assert.ErrorIs(t, mgr.UpdatePodIfPresent(missingQPod), queue.ErrUpdatePodInQuota)
		assert.ErrorIs(t, mgr.DeletePodIfPresent(missingQPod), queue.ErrRemovePodFromQuota)
	})

	t.Run("UpdatePodIfPresent updates tracked pod usage", func(t *testing.T) {
		mgr := queue.NewManager()
		mgr.Put("q-a", queue.WithQuotaMax(alloc.FromResourceList(corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("4"),
		})))

		pod := newQueuedPod("q-a", "3")
		require.NoError(t, mgr.AddPodIfNotPresent(pod))

		resized := pod.DeepCopy()
		resized.Spec.Resources.Requests[corev1.ResourceCPU] = resource.MustParse("1")
		require.NoError(t, mgr.UpdatePodIfPresent(resized))

		q := mgr.GetByName("q-a")
		require.NotNil(t, q)
		assert.True(t, q.Quota().Used().Equal(alloc.Resources{
			alloc.ResourceNameCPU:  resource.MustParse("1"),
			alloc.ResourceNamePods: resource.MustParse("1"),
		}))
	})

	t.Run("Clone isolates queue mutations", func(t *testing.T) {
		mgr := queue.NewManager()
		mgr.Put("q-a", queue.WithQuotaMax(alloc.FromResourceList(corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("4"),
		})))
		pod1 := newQueuedPod("q-a", "1")
		pod2 := newQueuedPod("q-a", "2")
		require.NoError(t, mgr.AddPodIfNotPresent(pod1))

		clone := mgr.Clone()
		require.NoError(t, clone.AddPodIfNotPresent(pod2))
		clone.Delete("q-a")

		assert.Nil(t, clone.GetByName("q-a"))
		origQ := mgr.GetByName("q-a")
		require.NotNil(t, origQ)
		assert.True(t, origQ.Quota().ContainsPod(pod1))
		assert.False(t, origQ.Quota().ContainsPod(pod2))
	})
}
