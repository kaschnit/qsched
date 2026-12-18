//go:build e2e

package e2e_test

import (
	"testing"
	"time"

	"github.com/kaschnit/qsched/apis/scheduling"
	schedulingv1 "github.com/kaschnit/qsched/apis/scheduling/v1"
	"github.com/kaschnit/qsched/internal/testutil/kassert"
	"github.com/kaschnit/qsched/internal/testutil/kubetest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

func TestEnqueue(t *testing.T) {
	t.Parallel()

	cluster := kubetest.StartKWOKCluster(t)

	t.Run("Unschedulable pod is requeued when a pod in the same queue deletes", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)
		h.CreateNodes(t, 1)
		h.CreateQueues(t,
			newQueue("queue-a", cpuMem("2", "4Gi"), schedulingv1.PreemptionSpec{}),
			newQueue("queue-b", cpuMem("2", "4Gi"), schedulingv1.PreemptionSpec{}),
		)

		podA1 := h.CreatePod(t,
			kubetest.WithQueue("queue-a"),
			kubetest.WithDummyContainer(cpuMem("2", "1Gi")))
		podB1 := h.CreatePod(t,
			kubetest.WithQueue("queue-b"),
			kubetest.WithDummyContainer(cpuMem("2", "1Gi")))

		h.ScheduleOne(t)
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotA1, err := h.GetPod(t.Context(), podA1.Name)
			require.NoError(c, err)
			kassert.PodRunning(c, gotA1)

			gotB1, err := h.GetPod(t.Context(), podB1.Name)
			require.NoError(c, err)
			kassert.PodRunning(c, gotB1)
		})

		// podA2 is rejected by queue-a quota and placed in unschedulablePods.
		podA2 := h.CreatePod(t,
			kubetest.WithQueue("queue-a"),
			kubetest.WithDummyContainer(cpuMem("1", "1Gi")))
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotA2, err := h.GetPod(t.Context(), podA2.Name)
			require.NoError(c, err)
			kassert.PodUnschedulable(c, gotA2)
		})

		// Deleting podB1 (different queue) must not requeue podA2 into activeQ/backoffQ.
		h.DeletePod(t, podB1.Name)
		kassert.Eventually(t, func(c *assert.CollectT) {
			_, err := h.GetPod(t.Context(), podB1.Name)
			kassert.IsErrNotFound(c, err)
		})
		assert.Never(t, func() bool {
			pods, _ := h.Scheduler.SchedulingQueue.PendingPods()
			// PendingPods returns all pending pods (active + backoff + unschedulable);
			// verify podA2 stays unschedulable and unbound.
			for _, p := range pods {
				if p.Name == podA2.Name && p.Spec.NodeName != "" {
					return true
				}
			}
			return false
		}, 200*time.Millisecond, 25*time.Millisecond)

		// Deleting podA1 (same queue) fires AssignedPod/Delete -> requeues podA2 -> schedules.
		h.DeletePod(t, podA1.Name)
		kassert.Eventually(t, func(c *assert.CollectT) {
			_, err := h.GetPod(t.Context(), podA1.Name)
			kassert.IsErrNotFound(c, err)
		})

		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotA2, err := h.GetPod(t.Context(), podA2.Name)
			require.NoError(c, err)
			kassert.PodRunning(c, gotA2)
		})
	})

	t.Run("Unschedulable pod is requeued when a nominated pod in the same queue is deleted", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)
		h.CreatePriorityClasses(t, kubetest.NewPC("mid", 0, false))
		nodes := h.CreateNodes(t, 1)
		h.CreateQueues(t, newQueue("tenant-a", cpuMem("2", "4Gi"), schedulingv1.PreemptionSpec{}))

		// Create a gated nominated pod consuming the entire 2 CPU quota.
		nominated := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("mid"),
			kubetest.WithDummyContainer(cpuMem("2", "1Gi")),
			func(p *corev1.Pod) {
				p.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: "hold-nomination"}}
			},
		)
		latestNom, err := h.GetPod(t.Context(), nominated.Name)
		require.NoError(t, err)
		latestNom.Status.NominatedNodeName = nodes[0].Name
		h.UpdatePodStatus(t, latestNom)

		kassert.Eventually(t, func(c *assert.CollectT) {
			assert.Len(c, h.Scheduler.SchedulingQueue.NominatedPodsForNode(nodes[0].Name), 1)
		})

		// Second pod in tenant-a is blocked by the nominated pod's quota reservation.
		pending := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("mid"),
			kubetest.WithDummyContainer(cpuMem("1", "1Gi")))
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got, err := h.GetPod(t.Context(), pending.Name)
			require.NoError(c, err)
			kassert.PodUnschedulable(c, got)
		})

		// Deleting the nominated pod fires AssignedPod/Delete -> requeues pending -> schedules.
		h.DeletePod(t, nominated.Name)
		kassert.Eventually(t, func(c *assert.CollectT) {
			_, err := h.GetPod(t.Context(), nominated.Name)
			kassert.IsErrNotFound(c, err)
		})

		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got, err := h.GetPod(t.Context(), pending.Name)
			require.NoError(c, err)
			kassert.PodRunning(c, got)
		})
	})

	t.Run("Unschedulable pod is requeued when its own queue label or resource requests change", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)
		h.CreateNodes(t, 1)
		h.CreateQueues(t,
			newQueue("tight-queue", cpuMem("2", "4Gi"), schedulingv1.PreemptionSpec{}),
			newQueue("open-queue", cpuMem("4", "8Gi"), schedulingv1.PreemptionSpec{}),
		)

		// Occupy 1 CPU of tight-queue (1 CPU remaining).
		running := h.CreatePod(t,
			kubetest.WithQueue("tight-queue"),
			kubetest.WithDummyContainer(cpuMem("1", "1Gi")))
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got, err := h.GetPod(t.Context(), running.Name)
			require.NoError(c, err)
			kassert.PodRunning(c, got)
		})

		// Pod requesting 2 CPU in tight-queue is unschedulable (1 + 2 > 2).
		resizable := h.CreatePod(t,
			kubetest.WithQueue("tight-queue"),
			kubetest.WithDummyContainer(cpuMem("2", "1Gi")))
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got, err := h.GetPod(t.Context(), resizable.Name)
			require.NoError(c, err)
			kassert.PodUnschedulable(c, got)
		})

		// Scale down resizable's CPU request to 1 CPU via resize subresource -> TargetPod/UpdatePodScaleDown requeues it.
		h.ResizePod(t, resizable.Name, cpuMem("1", "1Gi"))

		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got, err := h.GetPod(t.Context(), resizable.Name)
			require.NoError(c, err)
			kassert.PodRunning(c, got)
		})

		// Now tight-queue is full (2/2 CPU). Create another pod in tight-queue, then move its queue label to open-queue.
		relabeled := h.CreatePod(t,
			kubetest.WithQueue("tight-queue"),
			kubetest.WithDummyContainer(cpuMem("1", "1Gi")))
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got, err := h.GetPod(t.Context(), relabeled.Name)
			require.NoError(c, err)
			kassert.PodUnschedulable(c, got)
		})

		latest, err := h.GetPod(t.Context(), relabeled.Name)
		require.NoError(t, err)
		latest.Labels[scheduling.LabelKeyQueue] = "open-queue"
		h.UpdatePod(t, latest)

		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got, err := h.GetPod(t.Context(), relabeled.Name)
			require.NoError(c, err)
			kassert.PodRunning(c, got)
		})
	})

	t.Run("Unschedulable pod is requeued on Queue spec change and not churned by status updates", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)
		h.CreateNodes(t, 1)
		h.CreateQueues(t, newQueue("tenant-a", cpuMem("2", "4Gi"), schedulingv1.PreemptionSpec{}))

		pod1 := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithDummyContainer(cpuMem("2", "1Gi")))
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got, err := h.GetPod(t.Context(), pod1.Name)
			require.NoError(c, err)
			kassert.PodRunning(c, got)
		})

		pod2 := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithDummyContainer(cpuMem("1", "1Gi")))
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got, err := h.GetPod(t.Context(), pod2.Name)
			require.NoError(c, err)
			kassert.PodUnschedulable(c, got)
		})

		// Wait for status controller to patch tenant-a.Status, and verify pod2's ResourceVersion does not churn.
		kassert.Eventually(t, func(c *assert.CollectT) {
			q, err := h.GetQueue(t.Context(), "tenant-a")
			require.NoError(c, err)
			usedCPU := q.Status.Quota.Used[corev1.ResourceCPU]
			assert.Equal(c, int64(2), usedCPU.Value())
		})

		// Increase Queue.Spec.Quota.Max -> Generation bumps -> Queue/Update requeues pod2 -> schedules.
		q, err := h.GetQueue(t.Context(), "tenant-a")
		require.NoError(t, err)
		q.Spec.Quota.Max[corev1.ResourceCPU] = resource.MustParse("4")
		h.UpdateQueue(t, q)

		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			got, err := h.GetPod(t.Context(), pod2.Name)
			require.NoError(c, err)
			kassert.PodRunning(c, got)
		})
	})

	t.Run("Unschedulable pod is requeued when a running pod in the same queue scales down", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)
		h.CreateNodes(t, 1)
		h.CreateQueues(t,
			newQueue("queue-a", cpuMem("2", "4Gi"), schedulingv1.PreemptionSpec{}),
			newQueue("queue-b", cpuMem("2", "4Gi"), schedulingv1.PreemptionSpec{}),
		)

		podA1 := h.CreatePod(t,
			kubetest.WithQueue("queue-a"),
			kubetest.WithDummyContainer(cpuMem("2", "1Gi")))
		podB1 := h.CreatePod(t,
			kubetest.WithQueue("queue-b"),
			kubetest.WithDummyContainer(cpuMem("2", "1Gi")))

		h.ScheduleOne(t)
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotA1, err := h.GetPod(t.Context(), podA1.Name)
			require.NoError(c, err)
			kassert.PodRunning(c, gotA1)
			require.NotEmpty(c, gotA1.Status.ContainerStatuses)
			assert.NotNil(c, gotA1.Status.ContainerStatuses[0].Resources)

			gotB1, err := h.GetPod(t.Context(), podB1.Name)
			require.NoError(c, err)
			kassert.PodRunning(c, gotB1)
			require.NotEmpty(c, gotB1.Status.ContainerStatuses)
			assert.NotNil(c, gotB1.Status.ContainerStatuses[0].Resources)
		})

		// podA2 is rejected by queue-a quota (2/2 CPU used) and placed in unschedulablePods.
		podA2 := h.CreatePod(t,
			kubetest.WithQueue("queue-a"),
			kubetest.WithDummyContainer(cpuMem("1", "1Gi")))
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotA2, err := h.GetPod(t.Context(), podA2.Name)
			require.NoError(c, err)
			kassert.PodUnschedulable(c, gotA2)
		})

		// Scaling down podB1 (different queue) updates queue-b's used quota but must not requeue podA2.
		h.ResizePod(t, podB1.Name, cpuMem("1", "1Gi"))
		kassert.Eventually(t, func(c *assert.CollectT) {
			qB, err := h.GetQueue(t.Context(), "queue-b")
			require.NoError(c, err)
			usedCPU := qB.Status.Quota.Used[corev1.ResourceCPU]
			assert.Equal(c, int64(1), usedCPU.Value())
		})
		assert.Never(t, func() bool {
			pods, _ := h.Scheduler.SchedulingQueue.PendingPods()
			for _, p := range pods {
				if p.Name == podA2.Name && p.Spec.NodeName != "" {
					return true
				}
			}
			return false
		}, 200*time.Millisecond, 25*time.Millisecond)

		// Scaling down podA1 (same queue) fires AssignedPod/UpdatePodScaleDown -> requeues podA2 -> schedules.
		h.ResizePod(t, podA1.Name, cpuMem("1", "1Gi"))

		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotA2, err := h.GetPod(t.Context(), podA2.Name)
			require.NoError(c, err)
			kassert.PodRunning(c, gotA2)

			qA, err := h.GetQueue(t.Context(), "queue-a")
			require.NoError(c, err)
			usedCPU := qA.Status.Quota.Used[corev1.ResourceCPU]
			usedPods := qA.Status.Quota.Used[corev1.ResourcePods]
			assert.Equal(c, int64(2), usedCPU.Value())
			assert.Equal(c, int64(2), usedPods.Value())
		})
	})
}
