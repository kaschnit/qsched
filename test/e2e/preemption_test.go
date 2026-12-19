//go:build e2e

package e2e_test

import (
	"context"
	"testing"

	schedulingv1 "github.com/kaschnit/qsched/apis/scheduling/v1"
	"github.com/kaschnit/qsched/internal/testutil/kassert"
	"github.com/kaschnit/qsched/internal/testutil/kubetest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

func TestPreemptionIntraQueue(t *testing.T) {
	t.Parallel()

	cluster := kubetest.StartKWOKCluster(t)

	t.Run("Preempt one in same queue for capacity", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)

		h.CreatePriorityClasses(t,
			kubetest.NewPC("high", 1000, true),
			kubetest.NewPC("low", -1000, true))

		h.CreateNodes(t, 1)
		nodeName, nodeAllocatable := singleNodeCPUMem(t, h)

		preemptAll := schedulingv1.PreemptionSpec{
			Preempts:    schedulingv1.PreemptionEverything(),
			PreemptedBy: schedulingv1.PreemptionEverything(),
		}

		// Ensure quota is well above capacity.
		h.CreateQueues(t, newQueue("tenant-a", scaleCPUMem(nodeAllocatable, 4, 1), preemptAll))

		victimOpts := []kubetest.PodOption{
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("low"),
			kubetest.WithDummyContainer(nodeAllocatable),
		}
		victim := h.CreatePod(t, victimOpts...)
		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, victim.Name, nodeName)

		preemptor := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(cpuMem("2", "1Gi")))

		h.ScheduleOne(t)
		kassert.EventuallyPodNominatedForNode(t, h, preemptor.Name, nodeName)
		kassert.EventuallyPodDeleted(t, h, victim.Name)

		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, preemptor.Name, nodeName)

		// Recreated victim should now be unschedulable.
		victim = h.CreatePod(t, victimOpts...)
		h.ScheduleOne(t)
		kassert.EventuallyPodUnschedulable(t, h, victim.Name)
	})

	t.Run("Preempt one in same queue for quota", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)

		h.CreatePriorityClasses(t,
			kubetest.NewPC("high", 1000, true),
			kubetest.NewPC("low", -1000, true))

		h.CreateNodes(t, 10)

		h.CreateQueues(t, newQueue("tenant-a", cpuMem("3", "5Gi"), schedulingv1.PreemptionSpec{
			Preempts:    schedulingv1.PreemptionEverything(),
			PreemptedBy: schedulingv1.PreemptionEverything(),
		}))

		victimOpts := []kubetest.PodOption{
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("low"),
			kubetest.WithDummyContainer(cpuMem("3", "1Gi")),
		}
		victim := h.CreatePod(t, victimOpts...)
		h.ScheduleOne(t)
		kassert.EventuallyPodRunning(t, h, victim.Name)

		gotVictim, err := h.GetPod(t.Context(), victim.Name)
		require.NoError(t, err, "Failed to get victim pod")
		nodeName := gotVictim.Spec.NodeName

		preemptor := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(cpuMem("2", "1Gi")))

		h.ScheduleOne(t)
		kassert.EventuallyPodNominatedForNode(t, h, preemptor.Name, nodeName)
		kassert.EventuallyPodDeleted(t, h, victim.Name)

		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, preemptor.Name, nodeName)

		// Recreated victim should now be unschedulable.
		victim = h.CreatePod(t, victimOpts...)
		h.ScheduleOne(t)
		kassert.EventuallyPodUnschedulable(t, h, victim.Name)
	})

	t.Run("Preempt multiple in same queue for quota", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)

		h.CreatePriorityClasses(t,
			kubetest.NewPC("high", 1000, true),
			kubetest.NewPC("low", -1000, true))

		h.CreateNodes(t, 1)
		nodeName, _ := singleNodeCPUMem(t, h)

		h.CreateQueues(t, newQueue("tenant-a", cpuMem("4", "5Gi"), schedulingv1.PreemptionSpec{
			Preempts:    schedulingv1.PreemptionEverything(),
			PreemptedBy: schedulingv1.PreemptionEverything(),
		}))

		createVictim := func(req corev1.ResourceList) *corev1.Pod {
			t.Helper()

			return h.CreatePod(t,
				kubetest.WithQueue("tenant-a"),
				kubetest.WithPriorityClass("low"),
				kubetest.WithDummyContainer(req))
		}

		// Combined the three victims take up entire quota.
		victims := []*corev1.Pod{
			createVictim(cpuMem("2", "1Gi")),
			createVictim(cpuMem("1", "1Gi")),
			createVictim(cpuMem("1", "1Gi")),
		}

		for range len(victims) {
			h.ScheduleOne(t)
		}
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotVictims, err := h.ListPods(t.Context())
			require.NoError(c, err, "Failed to list pods")
			assert.Lenf(c, gotVictims.Items, len(victims), "Expected %d pods", len(victims))
			kassert.PodListAllRunning(c, gotVictims)
		})

		preemptor := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(cpuMem("3", "1Gi")))

		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotPreemptor, err := h.GetPod(t.Context(), preemptor.Name)
			require.NoError(c, err, "Failed to get preemptor pod")
			kassert.PodNominatedForNode(c, gotPreemptor, nodeName)

			// Exactly two victim pods had to be chosen to make room for preemptor.
			// That leaves 1 preemptor pod and 1 victim pod.
			remainingPods, err := h.ListPods(t.Context())
			require.NoError(c, err, "Failed to list pods")
			assert.Len(c, remainingPods.Items, 2)
			kassert.PodInPodListByUID(c, gotPreemptor, remainingPods)
		})

		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, preemptor.Name, nodeName)

		remainingPods, err := h.ListPods(t.Context())
		require.NoError(t, err, "Failed to list pods")
		assert.Len(t, remainingPods.Items, 2)
		kassert.PodInPodListByUID(t, preemptor, remainingPods)
		kassert.PodListAllRunning(t, remainingPods)
	})
}

func TestPreemptionInterQueue(t *testing.T) {
	t.Parallel()

	cluster := kubetest.StartKWOKCluster(t)

	t.Run("Inter-queue preemption respects guaranteed quota floor", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)

		h.CreatePriorityClasses(t,
			kubetest.NewPC("high", 1000, true),
			kubetest.NewPC("mid", 0, true),
			kubetest.NewPC("low", -1000, true))

		h.CreateNodes(t, 1)
		nodeName, nodeAllocatable := singleNodeCPUMem(t, h)
		oneSlice := scaleCPUMem(nodeAllocatable, 1, 3)
		twoSlices := scaleCPUMem(nodeAllocatable, 2, 3)

		preemptAll := schedulingv1.PreemptionSpec{
			Preempts:    schedulingv1.PreemptionEverything(),
			PreemptedBy: schedulingv1.PreemptionEverything(),
		}

		tenantA := newQueue("tenant-a", nodeAllocatable, preemptAll)
		tenantB := newQueue("tenant-b", nodeAllocatable, preemptAll)
		tenantB.Spec.Quota.Guaranteed = twoSlices
		h.CreateQueues(t, tenantA, tenantB)

		// Fill the node with 3 pods in tenant-b (total = 3 slices > 2 slices guaranteed).
		vLow := h.CreatePod(t,
			kubetest.WithQueue("tenant-b"),
			kubetest.WithPriorityClass("low"),
			kubetest.WithDummyContainer(oneSlice))
		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, vLow.Name, nodeName)

		vMid1 := h.CreatePod(t,
			kubetest.WithQueue("tenant-b"),
			kubetest.WithPriorityClass("mid"),
			kubetest.WithDummyContainer(oneSlice))
		vMid2 := h.CreatePod(t,
			kubetest.WithQueue("tenant-b"),
			kubetest.WithPriorityClass("mid"),
			kubetest.WithDummyContainer(oneSlice))
		h.ScheduleOne(t)
		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, vMid1.Name, nodeName)
		kassert.EventuallyPodRunningOnNode(t, h, vMid2.Name, nodeName)

		// A tenant-a pod needing 2 slices cannot fit because tenant-b can only lose 1 slice
		// before hitting its 2-slice guarantee.
		bigPreemptor := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(twoSlices))
		h.ScheduleOne(t)
		kassert.EventuallyPodUnschedulable(t, h, bigPreemptor.Name)

		h.DeletePod(t, bigPreemptor.Name)
		kassert.EventuallyPodDeleted(t, h, bigPreemptor.Name)

		// A tenant-a pod needing 1 slice succeeds by preempting only the lowest-priority
		// pod (vLow), leaving vMid1 and vMid2 running at tenant-b's 2-slice guarantee.
		smallPreemptor := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(oneSlice))

		h.ScheduleOne(t)
		kassert.EventuallyPodNominatedForNode(t, h, smallPreemptor.Name, nodeName)
		kassert.EventuallyPodDeleted(t, h, vLow.Name)

		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, smallPreemptor.Name, nodeName)
		kassert.EventuallyPodRunningOnNode(t, h, vMid1.Name, nodeName)
		kassert.EventuallyPodRunningOnNode(t, h, vMid2.Name, nodeName)
	})

	t.Run("Inter-queue preemption allows preempting a pod that straddles the guarantee boundary", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)

		h.CreatePriorityClasses(t,
			kubetest.NewPC("high", 1000, true),
			kubetest.NewPC("low", -1000, true))

		h.CreateNodes(t, 1)
		nodeName, nodeAllocatable := singleNodeCPUMem(t, h)

		// Guarantee is 3/4 of node capacity; a single pod taking 4/4 exceeds the guarantee
		// and should still be preemptable even though removing it drops usage to 0 (< 3/4).
		preemptAll := schedulingv1.PreemptionSpec{
			Preempts:    schedulingv1.PreemptionEverything(),
			PreemptedBy: schedulingv1.PreemptionEverything(),
		}

		tenantA := newQueue("tenant-a", nodeAllocatable, preemptAll)
		tenantB := newQueue("tenant-b", nodeAllocatable, preemptAll)
		tenantB.Spec.Quota.Guaranteed = scaleCPUMem(nodeAllocatable, 3, 4)
		h.CreateQueues(t, tenantA, tenantB)

		bigVictim := h.CreatePod(t,
			kubetest.WithQueue("tenant-b"),
			kubetest.WithPriorityClass("low"),
			kubetest.WithDummyContainer(nodeAllocatable))
		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, bigVictim.Name, nodeName)

		preemptor := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(cpuMem("2", "1Gi")))

		h.ScheduleOne(t)
		kassert.EventuallyPodNominatedForNode(t, h, preemptor.Name, nodeName)
		kassert.EventuallyPodDeleted(t, h, bigVictim.Name)

		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, preemptor.Name, nodeName)
	})

	t.Run("Inter-queue preemption for node capacity", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)

		h.CreatePriorityClasses(t,
			kubetest.NewPC("high", 1000, true),
			kubetest.NewPC("low", -1000, true))

		h.CreateNodes(t, 1)
		nodeName, nodeAllocatable := singleNodeCPUMem(t, h)

		preemptAll := schedulingv1.PreemptionSpec{
			Preempts:    schedulingv1.PreemptionEverything(),
			PreemptedBy: schedulingv1.PreemptionEverything(),
		}
		h.CreateQueues(t,
			newQueue("tenant-a", nodeAllocatable, preemptAll),
			newQueue("tenant-b", nodeAllocatable, preemptAll),
		)

		victim := h.CreatePod(t,
			kubetest.WithQueue("tenant-b"),
			kubetest.WithPriorityClass("low"),
			kubetest.WithDummyContainer(nodeAllocatable))
		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, victim.Name, nodeName)

		preemptor := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(cpuMem("2", "1Gi")))
		h.ScheduleOne(t)
		kassert.EventuallyPodNominatedForNode(t, h, preemptor.Name, nodeName)
		kassert.EventuallyPodDeleted(t, h, victim.Name)

		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, preemptor.Name, nodeName)
	})

	t.Run("Inter-queue preemption denied when preemptor is over own quota", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)

		h.CreatePriorityClasses(t,
			kubetest.NewPC("high", 1000, true),
			kubetest.NewPC("low", -1000, true))

		h.CreateNodes(t, 2)

		preemptAll := schedulingv1.PreemptionSpec{
			Preempts:    schedulingv1.PreemptionEverything(),
			PreemptedBy: schedulingv1.PreemptionEverything(),
		}
		h.CreateQueues(t,
			newQueue("tenant-a", cpuMem("2", "4Gi"), preemptAll),
			newQueue("tenant-b", cpuMem("4", "4Gi"), preemptAll),
		)

		// Fill tenant-a's quota with an equal-priority pod (not preemptable) and put a low-priority pod in tenant-b.
		ownPod := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(cpuMem("2", "1Gi")))
		otherVictim := h.CreatePod(t,
			kubetest.WithQueue("tenant-b"),
			kubetest.WithPriorityClass("low"),
			kubetest.WithDummyContainer(cpuMem("2", "1Gi")))
		h.ScheduleOne(t)
		h.ScheduleOne(t)
		kassert.EventuallyPodRunning(t, h, ownPod.Name)
		kassert.EventuallyPodRunning(t, h, otherVictim.Name)

		// Preemptor in tenant-a is over tenant-a's quota; evicting tenant-b cannot help.
		preemptor := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(cpuMem("1", "1Gi")))
		h.ScheduleOne(t)
		kassert.EventuallyPodUnschedulable(t, h, preemptor.Name)
		kassert.EventuallyPodRunning(t, h, otherVictim.Name)
	})

	t.Run("Combined capacity and quota preemption across queues", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)

		h.CreatePriorityClasses(t,
			kubetest.NewPC("high", 1000, true),
			kubetest.NewPC("low", -1000, true))

		h.CreateNodes(t, 1)
		nodeName, nodeAllocatable := singleNodeCPUMem(t, h)
		oneSlice := scaleCPUMem(nodeAllocatable, 1, 3)
		twoSlices := scaleCPUMem(nodeAllocatable, 2, 3)

		preemptAll := schedulingv1.PreemptionSpec{
			Preempts:    schedulingv1.PreemptionEverything(),
			PreemptedBy: schedulingv1.PreemptionEverything(),
		}
		h.CreateQueues(t,
			newQueue("tenant-a", twoSlices, preemptAll),
			newQueue("tenant-b", nodeAllocatable, preemptAll),
		)

		// tenant-a uses 1 slice (1 slice quota free); tenant-b uses 2 slices (node full).
		vA := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("low"),
			kubetest.WithDummyContainer(oneSlice))
		vB := h.CreatePod(t,
			kubetest.WithQueue("tenant-b"),
			kubetest.WithPriorityClass("low"),
			kubetest.WithDummyContainer(twoSlices))
		h.ScheduleOne(t)
		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, vA.Name, nodeName)
		kassert.EventuallyPodRunningOnNode(t, h, vB.Name, nodeName)

		// Preemptor in tenant-a needs 2 slices: requires vA for quota AND vB for node capacity.
		preemptor := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(twoSlices))
		h.ScheduleOne(t)
		kassert.EventuallyPodNominatedForNode(t, h, preemptor.Name, nodeName)
		kassert.EventuallyPodsDeleted(t, h, []string{vA.Name, vB.Name})

		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, preemptor.Name, nodeName)
	})

	t.Run("Multiple mixed victims reprieve highest-priority unnecessary victims", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)

		h.CreatePriorityClasses(t,
			kubetest.NewPC("high", 1000, true),
			kubetest.NewPC("mid", 0, true),
			kubetest.NewPC("low", -1000, true))

		h.CreateNodes(t, 1)
		nodeName, nodeAllocatable := singleNodeCPUMem(t, h)
		oneSlice := scaleCPUMem(nodeAllocatable, 1, 4)
		twoSlices := scaleCPUMem(nodeAllocatable, 2, 4)

		preemptAll := schedulingv1.PreemptionSpec{
			Preempts:    schedulingv1.PreemptionEverything(),
			PreemptedBy: schedulingv1.PreemptionEverything(),
		}
		h.CreateQueues(t,
			newQueue("tenant-a", nodeAllocatable, preemptAll),
			newQueue("tenant-b", nodeAllocatable, preemptAll),
		)

		vLowA := h.CreatePod(t, kubetest.WithQueue("tenant-a"), kubetest.WithPriorityClass("low"), kubetest.WithDummyContainer(oneSlice))
		vLowB := h.CreatePod(t, kubetest.WithQueue("tenant-b"), kubetest.WithPriorityClass("low"), kubetest.WithDummyContainer(oneSlice))
		h.ScheduleOne(t)
		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, vLowA.Name, nodeName)
		kassert.EventuallyPodRunningOnNode(t, h, vLowB.Name, nodeName)

		vMidA := h.CreatePod(t, kubetest.WithQueue("tenant-a"), kubetest.WithPriorityClass("mid"), kubetest.WithDummyContainer(oneSlice))
		vMidB := h.CreatePod(t, kubetest.WithQueue("tenant-b"), kubetest.WithPriorityClass("mid"), kubetest.WithDummyContainer(oneSlice))
		h.ScheduleOne(t)
		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, vMidA.Name, nodeName)
		kassert.EventuallyPodRunningOnNode(t, h, vMidB.Name, nodeName)

		// Needs 2 slices: should evict vLowA + vLowB and reprieve both mid-priority pods.
		preemptor := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(twoSlices))
		h.ScheduleOne(t)
		kassert.EventuallyPodNominatedForNode(t, h, preemptor.Name, nodeName)
		kassert.EventuallyPodsDeleted(t, h, []string{vLowA.Name, vLowB.Name})

		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, preemptor.Name, nodeName)
		kassert.EventuallyPodRunningOnNode(t, h, vMidA.Name, nodeName)
		kassert.EventuallyPodRunningOnNode(t, h, vMidB.Name, nodeName)
	})
}

func TestPreemptionRules(t *testing.T) {
	t.Parallel()

	cluster := kubetest.StartKWOKCluster(t)

	t.Run("Asymmetric Preempts and PreemptedBy rules", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)

		h.CreatePriorityClasses(t,
			kubetest.NewPC("high", 1000, true),
			kubetest.NewPC("low", -1000, true))

		h.CreateNodes(t, 1)
		nodeName, nodeAllocatable := singleNodeCPUMem(t, h)

		h.CreateQueues(t,
			newQueue("q-egress-only", nodeAllocatable, schedulingv1.PreemptionSpec{
				Preempts:    schedulingv1.PreemptionEverything(),
				PreemptedBy: schedulingv1.PreemptionNothing(),
			}),
			newQueue("q-deny-all", nodeAllocatable, schedulingv1.PreemptionSpec{
				Preempts:    schedulingv1.PreemptionNothing(),
				PreemptedBy: schedulingv1.PreemptionNothing(),
			}),
			newQueue("q-ingress-only", nodeAllocatable, schedulingv1.PreemptionSpec{
				Preempts:    schedulingv1.PreemptionNothing(),
				PreemptedBy: schedulingv1.PreemptionEverything(),
			}),
		)

		// Preemptor allows preempting, but victim's PreemptedBy denies -> no preemption.
		victimDenied := h.CreatePod(t,
			kubetest.WithQueue("q-deny-all"),
			kubetest.WithPriorityClass("low"),
			kubetest.WithDummyContainer(nodeAllocatable))
		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, victimDenied.Name, nodeName)

		preemptorA := h.CreatePod(t,
			kubetest.WithQueue("q-egress-only"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(cpuMem("1", "1Gi")))
		h.ScheduleOne(t)
		kassert.EventuallyPodUnschedulable(t, h, preemptorA.Name)
		kassert.EventuallyPodRunningOnNode(t, h, victimDenied.Name, nodeName)

		h.DeletePod(t, preemptorA.Name)
		h.DeletePod(t, victimDenied.Name)
		kassert.EventuallyPodDeleted(t, h, preemptorA.Name)
		kassert.EventuallyPodDeleted(t, h, victimDenied.Name)

		// Victim allows being preempted, but preemptor's Preempts denies -> no preemption.
		victimAllowed := h.CreatePod(t,
			kubetest.WithQueue("q-ingress-only"),
			kubetest.WithPriorityClass("low"),
			kubetest.WithDummyContainer(nodeAllocatable))
		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, victimAllowed.Name, nodeName)

		preemptorDenied := h.CreatePod(t,
			kubetest.WithQueue("q-deny-all"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(cpuMem("1", "1Gi")))
		h.ScheduleOne(t)
		kassert.EventuallyPodUnschedulable(t, h, preemptorDenied.Name)
		kassert.EventuallyPodRunningOnNode(t, h, victimAllowed.Name, nodeName)

		h.DeletePod(t, preemptorDenied.Name)
		kassert.EventuallyPodDeleted(t, h, preemptorDenied.Name)

		// Both egress (q-egress-only) and ingress (q-ingress-only) match -> preemption succeeds.
		preemptorAllowed := h.CreatePod(t,
			kubetest.WithQueue("q-egress-only"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(cpuMem("1", "1Gi")))
		h.ScheduleOne(t)
		kassert.EventuallyPodNominatedForNode(t, h, preemptorAllowed.Name, nodeName)
		kassert.EventuallyPodDeleted(t, h, victimAllowed.Name)

		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, preemptorAllowed.Name, nodeName)
	})

	t.Run("Label-scoped FromPods and ToPods selectors", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)

		h.CreatePriorityClasses(t,
			kubetest.NewPC("high", 1000, true),
			kubetest.NewPC("low", -1000, true))

		h.CreateNodes(t, 1)
		nodeName, nodeAllocatable := singleNodeCPUMem(t, h)

		rule := schedulingv1.PreemptionRule{
			FromPods: &metav1.LabelSelector{MatchLabels: map[string]string{"tier": "gold"}},
			ToPods:   &metav1.LabelSelector{MatchLabels: map[string]string{"role": "batch"}},
		}
		h.CreateQueues(t,
			newQueue("tenant-a", nodeAllocatable, schedulingv1.PreemptionSpec{
				Preempts:    rule,
				PreemptedBy: schedulingv1.PreemptionNothing(),
			}),
			newQueue("tenant-b", nodeAllocatable, schedulingv1.PreemptionSpec{
				Preempts:    schedulingv1.PreemptionNothing(),
				PreemptedBy: rule,
			}),
		)

		// Victim does not match ToPods (role=service) -> gold preemptor cannot preempt it.
		serviceVictim := h.CreatePod(t,
			kubetest.WithQueue("tenant-b"),
			kubetest.WithPriorityClass("low"),
			kubetest.WithLabels(map[string]string{"role": "service"}),
			kubetest.WithDummyContainer(nodeAllocatable))
		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, serviceVictim.Name, nodeName)

		goldPreemptor := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithLabels(map[string]string{"tier": "gold"}),
			kubetest.WithDummyContainer(cpuMem("1", "1Gi")))
		h.ScheduleOne(t)
		kassert.EventuallyPodUnschedulable(t, h, goldPreemptor.Name)

		h.DeletePod(t, goldPreemptor.Name)
		h.DeletePod(t, serviceVictim.Name)
		kassert.EventuallyPodDeleted(t, h, goldPreemptor.Name)
		kassert.EventuallyPodDeleted(t, h, serviceVictim.Name)

		// Victim matches ToPods (role=batch), but silver preemptor does not match FromPods.
		batchVictim := h.CreatePod(t,
			kubetest.WithQueue("tenant-b"),
			kubetest.WithPriorityClass("low"),
			kubetest.WithLabels(map[string]string{"role": "batch"}),
			kubetest.WithDummyContainer(nodeAllocatable))
		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, batchVictim.Name, nodeName)

		silverPreemptor := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithLabels(map[string]string{"tier": "silver"}),
			kubetest.WithDummyContainer(cpuMem("1", "1Gi")))
		h.ScheduleOne(t)
		kassert.EventuallyPodUnschedulable(t, h, silverPreemptor.Name)

		h.DeletePod(t, silverPreemptor.Name)
		kassert.EventuallyPodDeleted(t, h, silverPreemptor.Name)

		// Gold preemptor + batch victim -> both selectors match, preemption succeeds.
		goldPreemptor2 := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithLabels(map[string]string{"tier": "gold"}),
			kubetest.WithDummyContainer(cpuMem("1", "1Gi")))
		h.ScheduleOne(t)
		kassert.EventuallyPodNominatedForNode(t, h, goldPreemptor2.Name, nodeName)
		kassert.EventuallyPodDeleted(t, h, batchVictim.Name)

		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, goldPreemptor2.Name, nodeName)
	})

	t.Run("Dynamic update of Queue preemption rules takes effect", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)

		h.CreatePriorityClasses(t,
			kubetest.NewPC("high", 1000, true),
			kubetest.NewPC("low", -1000, true))

		h.CreateNodes(t, 1)
		nodeName, nodeAllocatable := singleNodeCPUMem(t, h)

		h.CreateQueues(t,
			newQueue("tenant-a", nodeAllocatable, schedulingv1.PreemptionSpec{
				Preempts:    schedulingv1.PreemptionNothing(),
				PreemptedBy: schedulingv1.PreemptionEverything(),
			}),
		)

		victim := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("low"),
			kubetest.WithDummyContainer(nodeAllocatable))
		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, victim.Name, nodeName)

		preemptor := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(cpuMem("1", "1Gi")))
		h.ScheduleOne(t)
		kassert.EventuallyPodUnschedulable(t, h, preemptor.Name)

		// Enable preemption on tenant-a dynamically.
		qA, err := h.GetQueue(t.Context(), "tenant-a")
		require.NoError(t, err)
		qA.Spec.Preemption.Preempts = schedulingv1.PreemptionEverything()
		h.UpdateQueue(t, qA)

		h.ScheduleOne(t)
		kassert.EventuallyPodNominatedForNode(t, h, preemptor.Name, nodeName)
		kassert.EventuallyPodDeleted(t, h, victim.Name)

		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, preemptor.Name, nodeName)
	})

	t.Run("Same or higher priority pods and PreemptNever policy are never preempted", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)

		h.CreatePriorityClasses(t,
			kubetest.NewPC("high-never", 1000, false),
			kubetest.NewPC("mid", 0, true),
			kubetest.NewPC("low", -1000, true))

		h.CreateNodes(t, 1)
		nodeName, nodeAllocatable := singleNodeCPUMem(t, h)

		preemptAll := schedulingv1.PreemptionSpec{
			Preempts:    schedulingv1.PreemptionEverything(),
			PreemptedBy: schedulingv1.PreemptionEverything(),
		}
		h.CreateQueues(t, newQueue("tenant-a", nodeAllocatable, preemptAll))

		runningMid := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("mid"),
			kubetest.WithDummyContainer(nodeAllocatable))
		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, runningMid.Name, nodeName)

		// Same priority, lower priority, and higher priority with PreemptionPolicy=Never all fail to preempt.
		for _, pc := range []string{"mid", "low", "high-never"} {
			candidate := h.CreatePod(t,
				kubetest.WithQueue("tenant-a"),
				kubetest.WithPriorityClass(pc),
				kubetest.WithDummyContainer(cpuMem("1", "1Gi")))
			h.ScheduleOne(t)
			kassert.EventuallyPodUnschedulable(t, h, candidate.Name)
			kassert.EventuallyPodRunningOnNode(t, h, runningMid.Name, nodeName)

			h.DeletePod(t, candidate.Name)
			kassert.EventuallyPodDeleted(t, h, candidate.Name)
		}
	})

	t.Run("Vanilla unqueued preemption isolation", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)

		h.CreatePriorityClasses(t,
			kubetest.NewPC("high", 1000, true),
			kubetest.NewPC("low", -1000, true))

		h.CreateNodes(t, 1)
		nodeName, nodeAllocatable := singleNodeCPUMem(t, h)

		preemptAll := schedulingv1.PreemptionSpec{
			Preempts:    schedulingv1.PreemptionEverything(),
			PreemptedBy: schedulingv1.PreemptionEverything(),
		}
		h.CreateQueues(t, newQueue("tenant-a", nodeAllocatable, preemptAll))

		// 1. Unqueued low fills node; queued high cannot preempt unqueued low.
		unqueuedLow := h.CreatePod(t,
			kubetest.WithPriorityClass("low"),
			kubetest.WithDummyContainer(nodeAllocatable))
		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, unqueuedLow.Name, nodeName)

		queuedHigh := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(cpuMem("1", "1Gi")))
		h.ScheduleOne(t)
		kassert.EventuallyPodUnschedulable(t, h, queuedHigh.Name)
		kassert.EventuallyPodRunningOnNode(t, h, unqueuedLow.Name, nodeName)

		h.DeletePod(t, queuedHigh.Name)
		kassert.EventuallyPodDeleted(t, h, queuedHigh.Name)

		// 2. Unqueued high CAN preempt unqueued low.
		unqueuedHigh := h.CreatePod(t,
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(cpuMem("1", "1Gi")))
		h.ScheduleOne(t)
		kassert.EventuallyPodNominatedForNode(t, h, unqueuedHigh.Name, nodeName)
		kassert.EventuallyPodDeleted(t, h, unqueuedLow.Name)

		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, unqueuedHigh.Name, nodeName)

		h.DeletePod(t, unqueuedHigh.Name)
		kassert.EventuallyPodDeleted(t, h, unqueuedHigh.Name)

		// 3. Queued low fills node; unqueued high cannot preempt queued low.
		queuedLow := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("low"),
			kubetest.WithDummyContainer(nodeAllocatable))
		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, queuedLow.Name, nodeName)

		unqueuedHigh2 := h.CreatePod(t,
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(cpuMem("1", "1Gi")))
		h.ScheduleOne(t)
		kassert.EventuallyPodUnschedulable(t, h, unqueuedHigh2.Name)
		kassert.EventuallyPodRunningOnNode(t, h, queuedLow.Name, nodeName)
	})
}

func TestPreemptionNominationStability(t *testing.T) {
	t.Parallel()

	cluster := kubetest.StartKWOKCluster(t)
	const holdFinalizer = "test.qsched.io/hold-termination"

	t.Run("Waits for terminating same-queue victim instead of double-preempting", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)

		h.CreatePriorityClasses(t,
			kubetest.NewPC("high", 1000, true),
			kubetest.NewPC("low", -1000, true))

		h.CreateNodes(t, 1)
		nodeName, nodeAllocatable := singleNodeCPUMem(t, h)
		slice := scaleCPUMem(nodeAllocatable, 9, 20)
		tiny := scaleCPUMem(nodeAllocatable, 1, 20)

		preemptAll := schedulingv1.PreemptionSpec{
			Preempts:    schedulingv1.PreemptionEverything(),
			PreemptedBy: schedulingv1.PreemptionEverything(),
		}
		h.CreateQueues(t, newQueue("tenant-a", nodeAllocatable, preemptAll))

		v1 := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("low"),
			kubetest.WithFinalizer(holdFinalizer),
			kubetest.WithDummyContainer(slice))
		v2 := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("low"),
			kubetest.WithFinalizer(holdFinalizer),
			kubetest.WithDummyContainer(slice))
		t.Cleanup(func() {
			h.ClearPodFinalizers(context.Background(), v1.Name)
			h.ClearPodFinalizers(context.Background(), v2.Name)
		})

		h.ScheduleOne(t)
		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, v1.Name, nodeName)
		kassert.EventuallyPodRunningOnNode(t, h, v2.Name, nodeName)

		// Small high-priority pod in the same queue: deleting it later triggers a
		// realistic requeue of preemptor while one victim is still terminating.
		vTrigger := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(tiny))
		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, vTrigger.Name, nodeName)

		preemptor := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(slice))

		// First cycle: preempts exactly one victim (held in Terminating by finalizer).
		h.ScheduleOne(t)
		var terminatingName, survivingName string
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotP, err := h.GetPod(t.Context(), preemptor.Name)
			require.NoError(c, err)
			kassert.PodNominatedForNode(c, gotP, nodeName)

			got1, err := h.GetPod(t.Context(), v1.Name)
			require.NoError(c, err)
			got2, err := h.GetPod(t.Context(), v2.Name)
			require.NoError(c, err)

			v1Term := got1.DeletionTimestamp != nil
			v2Term := got2.DeletionTimestamp != nil
			assert.NotEqual(c, v1Term, v2Term, "expected exactly one victim to be terminating")
			if v1Term {
				terminatingName, survivingName = v1.Name, v2.Name
			} else if v2Term {
				terminatingName, survivingName = v2.Name, v1.Name
			}
		})

		// Trigger a real requeue event while the first victim is still terminating.
		h.DeletePod(t, vTrigger.Name)
		kassert.EventuallyPodDeleted(t, h, vTrigger.Name)

		// Second cycle while first victim is still terminating: must wait and NOT preempt survivor.
		h.ScheduleOne(t)
		gotSurvivor, err := h.GetPod(t.Context(), survivingName)
		require.NoError(t, err)
		assert.Nil(t, gotSurvivor.DeletionTimestamp, "surviving victim must not be double-preempted")

		// Release the terminating victim; next cycle schedules preemptor alongside survivor.
		h.ClearPodFinalizers(t.Context(), terminatingName)
		kassert.EventuallyPodDeleted(t, h, terminatingName)

		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, preemptor.Name, nodeName)
		kassert.EventuallyPodRunningOnNode(t, h, survivingName, nodeName)
	})

	t.Run("Nominated pod over quota does not wait solely for terminating different-queue victim", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)

		h.CreatePriorityClasses(t,
			kubetest.NewPC("high", 1000, true),
			kubetest.NewPC("low", -1000, true))

		h.CreateNodes(t, 1)
		nodeName, nodeAllocatable := singleNodeCPUMem(t, h)
		halfNode := scaleCPUMem(nodeAllocatable, 1, 2)

		preemptAll := schedulingv1.PreemptionSpec{
			Preempts:    schedulingv1.PreemptionEverything(),
			PreemptedBy: schedulingv1.PreemptionEverything(),
		}
		qA := newQueue("tenant-a", halfNode, preemptAll)
		qA.Spec.Quota.Guaranteed = halfNode
		h.CreateQueues(t,
			qA,
			newQueue("tenant-b", nodeAllocatable, preemptAll),
		)

		vA := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("low"),
			kubetest.WithDummyContainer(halfNode))
		vB := h.CreatePod(t,
			kubetest.WithQueue("tenant-b"),
			kubetest.WithPriorityClass("low"),
			kubetest.WithFinalizer(holdFinalizer),
			kubetest.WithDummyContainer(halfNode))
		t.Cleanup(func() {
			h.ClearPodFinalizers(context.Background(), vB.Name)
		})

		h.ScheduleOne(t)
		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, vA.Name, nodeName)
		kassert.EventuallyPodRunningOnNode(t, h, vB.Name, nodeName)

		// Trigger real preemption of vB so vB is TerminatingByPreemption on nodeName.
		pB := h.CreatePod(t,
			kubetest.WithQueue("tenant-b"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(halfNode))
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotB, err := h.GetPod(t.Context(), vB.Name)
			require.NoError(c, err)
			assert.NotNil(c, gotB.DeletionTimestamp, "vB should be terminating by preemption")
		})
		h.DeletePod(t, pB.Name)
		kassert.EventuallyPodDeleted(t, h, pB.Name)

		// Create pA already nominated for nodeName while tenant-a is at max quota (vA running).
		// Even though vB (tenant-b) is terminating on nodeName, pA is over tenant-a's quota
		// so it must NOT wait for vB — it must preempt vA.
		pA := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(halfNode))
		pA.Status.NominatedNodeName = nodeName
		h.UpdatePodStatus(t, pA)

		h.ScheduleOne(t)
		kassert.EventuallyPodDeleted(t, h, vA.Name)

		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, pA.Name, nodeName)
	})

	t.Run("Re-preempts on another node when nominated node is cordoned", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)

		h.CreatePriorityClasses(t,
			kubetest.NewPC("high", 1000, true),
			kubetest.NewPC("mid", 0, true),
			kubetest.NewPC("low", -1000, true))

		nodes := h.CreateNodes(t, 2)
		require.Len(t, nodes, 2)
		allocByNode := h.GetNodeAllocatable(t)
		nodeAllocatable := corev1.ResourceList{
			corev1.ResourceCPU:    allocByNode[nodes[0].Name][corev1.ResourceCPU],
			corev1.ResourceMemory: allocByNode[nodes[0].Name][corev1.ResourceMemory],
		}
		threeNodesQuota := scaleCPUMem(nodeAllocatable, 3, 1)

		preemptAll := schedulingv1.PreemptionSpec{
			Preempts:    schedulingv1.PreemptionEverything(),
			PreemptedBy: schedulingv1.PreemptionEverything(),
		}
		h.CreateQueues(t, newQueue("tenant-a", threeNodesQuota, preemptAll))

		// Put low-priority victim (with finalizer) on node0, mid-priority victim on node1.
		v0 := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("low"),
			kubetest.WithFinalizer(holdFinalizer),
			kubetest.WithNodeSelector(map[string]string{corev1.LabelHostname: nodes[0].Name}),
			kubetest.WithDummyContainer(nodeAllocatable))
		t.Cleanup(func() {
			h.ClearPodFinalizers(context.Background(), v0.Name)
		})
		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, v0.Name, nodes[0].Name)

		v1 := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("mid"),
			kubetest.WithNodeSelector(map[string]string{corev1.LabelHostname: nodes[1].Name}),
			kubetest.WithDummyContainer(scaleCPUMem(nodeAllocatable, 9, 10)))
		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, v1.Name, nodes[1].Name)

		// Small high-priority pod on node1: deleting it after cordoning node0
		// triggers a realistic requeue of preemptor without freeing enough space for it.
		vTrigger := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithNodeSelector(map[string]string{corev1.LabelHostname: nodes[1].Name}),
			kubetest.WithDummyContainer(scaleCPUMem(nodeAllocatable, 1, 10)))
		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, vTrigger.Name, nodes[1].Name)

		// First preemption picks node0 (lower victim priority) and nominates preemptor for node0.
		preemptor := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(scaleCPUMem(nodeAllocatable, 1, 2)))
		h.ScheduleOne(t)
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotP, err := h.GetPod(t.Context(), preemptor.Name)
			require.NoError(c, err)
			kassert.PodNominatedForNode(c, gotP, nodes[0].Name)

			got0, err := h.GetPod(t.Context(), v0.Name)
			require.NoError(c, err)
			assert.NotNil(c, got0.DeletionTimestamp)
		})

		// Cordon node0 so nominated node becomes UnschedulableAndUnresolvable, then
		// delete vTrigger to requeue preemptor.
		n0, err := h.K8sClient().CoreV1().Nodes().Get(t.Context(), nodes[0].Name, metav1.GetOptions{})
		require.NoError(t, err)
		n0.Spec.Unschedulable = true
		_, err = h.K8sClient().CoreV1().Nodes().Update(t.Context(), n0, metav1.UpdateOptions{})
		require.NoError(t, err)

		h.DeletePod(t, vTrigger.Name)
		kassert.EventuallyPodDeleted(t, h, vTrigger.Name)

		// Next cycle re-preempts v1 on node1 and nominates preemptor for node1.
		h.ScheduleOne(t)
		kassert.EventuallyPodNominatedForNode(t, h, preemptor.Name, nodes[1].Name)
		kassert.EventuallyPodDeleted(t, h, v1.Name)

		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, preemptor.Name, nodes[1].Name)
	})
}

func TestPreemptionConstraintsAndResources(t *testing.T) {
	t.Parallel()

	cluster := kubetest.StartKWOKCluster(t)

	t.Run("Prefers non-PDB-violating victim and falls back to violating victim when required", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)

		h.CreatePriorityClasses(t,
			kubetest.NewPC("very-high", 2000, true),
			kubetest.NewPC("high", 1000, true),
			kubetest.NewPC("low", -1000, true))

		h.CreateNodes(t, 1)
		nodeName, nodeAllocatable := singleNodeCPUMem(t, h)
		halfNode := scaleCPUMem(nodeAllocatable, 1, 2)

		preemptAll := schedulingv1.PreemptionSpec{
			Preempts:    schedulingv1.PreemptionEverything(),
			PreemptedBy: schedulingv1.PreemptionEverything(),
		}
		h.CreateQueues(t, newQueue("tenant-a", nodeAllocatable, preemptAll))

		vProtected := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("low"),
			kubetest.WithLabels(map[string]string{"app": "protected"}),
			kubetest.WithDummyContainer(halfNode))
		vUnprotected := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("low"),
			kubetest.WithLabels(map[string]string{"app": "unprotected"}),
			kubetest.WithDummyContainer(halfNode))
		h.ScheduleOne(t)
		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, vProtected.Name, nodeName)
		kassert.EventuallyPodRunningOnNode(t, h, vUnprotected.Name, nodeName)

		minAvail := intstr.FromInt32(1)
		pdb, err := h.K8sClient().PolicyV1().PodDisruptionBudgets(h.Namespace).Create(
			t.Context(),
			&policyv1.PodDisruptionBudget{
				Name: "protect-low",
				Spec: policyv1.PodDisruptionBudgetSpec{
					MinAvailable: &minAvail,
					Selector: &metav1.LabelSelector{
						MatchLabels: map[string]string{"app": "protected"},
					},
				},
			},
			metav1.CreateOptions{},
		)
		require.NoError(t, err)

		// Wait until the disruption controller populates PDB status (0 disruptions allowed).
		kassert.Eventually(t, func(c *assert.CollectT) {
			gotPDB, err := h.K8sClient().PolicyV1().PodDisruptionBudgets(h.Namespace).Get(t.Context(), pdb.Name, metav1.GetOptions{})
			require.NoError(c, err)
			assert.Equal(c, int32(1), gotPDB.Status.ExpectedPods)
			assert.Equal(c, int32(0), gotPDB.Status.DisruptionsAllowed)
		})

		// Part 1: Preemptor needing halfNode should evict vUnprotected and keep PDB-protected vProtected.
		preemptor1 := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("very-high"),
			kubetest.WithDummyContainer(halfNode))
		h.ScheduleOne(t)
		kassert.EventuallyPodNominatedForNode(t, h, preemptor1.Name, nodeName)
		kassert.EventuallyPodDeleted(t, h, vUnprotected.Name)
		kassert.EventuallyPodRunningOnNode(t, h, vProtected.Name, nodeName)

		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, preemptor1.Name, nodeName)

		// Part 2: Now only vProtected (low) is lower priority than preemptor2 (high);
		// preemptor1 (very-high) cannot be preempted, so vProtected is preempted despite PDB.
		preemptor2 := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(halfNode))
		h.ScheduleOne(t)
		kassert.EventuallyPodNominatedForNode(t, h, preemptor2.Name, nodeName)
		kassert.EventuallyPodDeleted(t, h, vProtected.Name)

		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, preemptor2.Name, nodeName)
	})

	t.Run("Respects taints, node selectors, and pod anti-affinity", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)

		h.CreatePriorityClasses(t,
			kubetest.NewPC("very-high", 2000, true),
			kubetest.NewPC("high", 1000, true),
			kubetest.NewPC("mid", 0, true),
			kubetest.NewPC("low", -1000, true))

		nodes := h.CreateNodes(t, 2)
		require.Len(t, nodes, 2)
		allocByNode := h.GetNodeAllocatable(t)
		nodeAllocatable := corev1.ResourceList{
			corev1.ResourceCPU:    allocByNode[nodes[0].Name][corev1.ResourceCPU],
			corev1.ResourceMemory: allocByNode[nodes[0].Name][corev1.ResourceMemory],
		}
		halfNode := scaleCPUMem(nodeAllocatable, 1, 2)

		// Taint and label node0 (zone=a, dedicated=gpu:NoSchedule); label node1 (zone=b).
		n0, err := h.K8sClient().CoreV1().Nodes().Get(t.Context(), nodes[0].Name, metav1.GetOptions{})
		require.NoError(t, err)
		n0.Labels["zone"] = "a"
		n0.Spec.Taints = append(n0.Spec.Taints, corev1.Taint{
			Key:    "dedicated",
			Value:  "gpu",
			Effect: corev1.TaintEffectNoSchedule,
		})
		_, err = h.K8sClient().CoreV1().Nodes().Update(t.Context(), n0, metav1.UpdateOptions{})
		require.NoError(t, err)

		n1, err := h.K8sClient().CoreV1().Nodes().Get(t.Context(), nodes[1].Name, metav1.GetOptions{})
		require.NoError(t, err)
		n1.Labels["zone"] = "b"
		_, err = h.K8sClient().CoreV1().Nodes().Update(t.Context(), n1, metav1.UpdateOptions{})
		require.NoError(t, err)

		preemptAll := schedulingv1.PreemptionSpec{
			Preempts:    schedulingv1.PreemptionEverything(),
			PreemptedBy: schedulingv1.PreemptionEverything(),
		}
		h.CreateQueues(t, newQueue("tenant-a", scaleCPUMem(nodeAllocatable, 2, 1), preemptAll))

		gpuToleration := corev1.Toleration{
			Key:      "dedicated",
			Operator: corev1.TolerationOpEqual,
			Value:    "gpu",
			Effect:   corev1.TaintEffectNoSchedule,
		}

		// node0 has lower-priority victim (low), node1 has higher-priority victim (mid) and blocker (very-high).
		v0 := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("low"),
			kubetest.WithToleration(gpuToleration),
			kubetest.WithNodeSelector(map[string]string{"zone": "a"}),
			kubetest.WithDummyContainer(nodeAllocatable))
		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, v0.Name, nodes[0].Name)

		v1 := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("mid"),
			kubetest.WithNodeSelector(map[string]string{"zone": "b"}),
			kubetest.WithDummyContainer(halfNode))
		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, v1.Name, nodes[1].Name)

		blocker := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("very-high"),
			kubetest.WithLabels(map[string]string{"app": "conflict"}),
			kubetest.WithNodeSelector(map[string]string{"zone": "b"}),
			kubetest.WithDummyContainer(halfNode))
		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, blocker.Name, nodes[1].Name)

		// Preemptor 1 cannot tolerate node0 taint and selects zone=b -> must preempt v1 on node1, leaving v0.
		pZoneB := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithNodeSelector(map[string]string{"zone": "b"}),
			kubetest.WithDummyContainer(halfNode))
		h.ScheduleOne(t)
		kassert.EventuallyPodNominatedForNode(t, h, pZoneB.Name, nodes[1].Name)
		kassert.EventuallyPodDeleted(t, h, v1.Name)
		kassert.EventuallyPodRunningOnNode(t, h, v0.Name, nodes[0].Name)

		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, pZoneB.Name, nodes[1].Name)

		// Preemptor 2 tolerates node0 taint and has podAntiAffinity against app=conflict (on node1)
		// -> cannot use node1, must preempt v0 on node0.
		pAntiAff := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithToleration(gpuToleration),
			kubetest.WithPodAntiAffinity(map[string]string{"app": "conflict"}),
			kubetest.WithDummyContainer(halfNode))
		h.ScheduleOne(t)
		kassert.EventuallyPodNominatedForNode(t, h, pAntiAff.Name, nodes[0].Name)
		kassert.EventuallyPodDeleted(t, h, v0.Name)

		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, pAntiAff.Name, nodes[0].Name)
	})

	t.Run("Extended resource preemption for quota and capacity", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)

		const gpuRes = corev1.ResourceName("nvidia.com/gpu")

		h.CreatePriorityClasses(t,
			kubetest.NewPC("high", 1000, true),
			kubetest.NewPC("low", -1000, true))

		nodes := h.CreateNodes(t, 1)
		require.Len(t, nodes, 1)
		nodeName := nodes[0].Name
		h.AddNodeResources(t, nodeName, corev1.ResourceList{
			gpuRes: resource.MustParse("2"),
		})

		preemptAll := schedulingv1.PreemptionSpec{
			Preempts:    schedulingv1.PreemptionEverything(),
			PreemptedBy: schedulingv1.PreemptionEverything(),
		}
		h.CreateQueues(t,
			newQueue("tenant-a", corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("10"),
				corev1.ResourceMemory: resource.MustParse("10Gi"),
				gpuRes:                resource.MustParse("1"),
			}, preemptAll),
			newQueue("tenant-b", corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("10"),
				corev1.ResourceMemory: resource.MustParse("10Gi"),
				gpuRes:                resource.MustParse("2"),
			}, preemptAll),
		)

		oneGPU := corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("1"),
			corev1.ResourceMemory: resource.MustParse("1Gi"),
			gpuRes:                resource.MustParse("1"),
		}

		// Part 1 (GPU quota): tenant-a uses its 1-GPU quota even though node has 2 GPUs.
		vA := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("low"),
			kubetest.WithDummyContainer(oneGPU))
		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, vA.Name, nodeName)

		pA := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(oneGPU))
		h.ScheduleOne(t)
		kassert.EventuallyPodNominatedForNode(t, h, pA.Name, nodeName)
		kassert.EventuallyPodDeleted(t, h, vA.Name)

		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, pA.Name, nodeName)

		// Part 2 (GPU capacity): tenant-b takes the 2nd GPU; tenant-b high pod fits in its
		// 2-GPU quota but needs GPU capacity -> preempts tenant-b low pod.
		vB := h.CreatePod(t,
			kubetest.WithQueue("tenant-b"),
			kubetest.WithPriorityClass("low"),
			kubetest.WithDummyContainer(oneGPU))
		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, vB.Name, nodeName)

		pB := h.CreatePod(t,
			kubetest.WithQueue("tenant-b"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(oneGPU))
		h.ScheduleOne(t)
		kassert.EventuallyPodNominatedForNode(t, h, pB.Name, nodeName)
		kassert.EventuallyPodDeleted(t, h, vB.Name)

		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, pB.Name, nodeName)
		kassert.EventuallyPodRunningOnNode(t, h, pA.Name, nodeName)
	})

	t.Run("Multi-dimensional resource preemption", func(t *testing.T) {
		h := kubetest.NewHarness(t, cluster)

		const (
			gpuRes  = corev1.ResourceName("nvidia.com/gpu")
			fpgaRes = corev1.ResourceName("example.com/fpga")
		)

		h.CreatePriorityClasses(t,
			kubetest.NewPC("very-high", 2000, true),
			kubetest.NewPC("high", 1000, true),
			kubetest.NewPC("low", -1000, true))

		nodes := h.CreateNodes(t, 1)
		require.Len(t, nodes, 1)
		nodeName := nodes[0].Name
		h.AddNodeResources(t, nodeName, corev1.ResourceList{
			gpuRes:  resource.MustParse("2"),
			fpgaRes: resource.MustParse("1"),
		})

		preemptAll := schedulingv1.PreemptionSpec{
			Preempts:    schedulingv1.PreemptionEverything(),
			PreemptedBy: schedulingv1.PreemptionEverything(),
		}
		h.CreateQueues(t, newQueue("tenant-a", corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("10"),
			corev1.ResourceMemory: resource.MustParse("10Gi"),
			gpuRes:                resource.MustParse("2"),
			fpgaRes:               resource.MustParse("1"),
		}, preemptAll))

		// Part 1: Victim consumes X (2 GPU) + Y (1 FPGA); preemptor only needs X (1 GPU) -> succeeds.
		vXY := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("low"),
			kubetest.WithDummyContainer(corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("1"),
				corev1.ResourceMemory: resource.MustParse("1Gi"),
				gpuRes:                resource.MustParse("2"),
				fpgaRes:               resource.MustParse("1"),
			}))
		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, vXY.Name, nodeName)

		pX := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("1"),
				corev1.ResourceMemory: resource.MustParse("1Gi"),
				gpuRes:                resource.MustParse("1"),
			}))
		h.ScheduleOne(t)
		kassert.EventuallyPodNominatedForNode(t, h, pX.Name, nodeName)
		kassert.EventuallyPodDeleted(t, h, vXY.Name)

		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, pX.Name, nodeName)

		// Part 2: Victim consumes X (1 GPU) + CPU; unpreemptable blocker holds Z (1 FPGA).
		// Preemptor requesting X (1 GPU) + Z (1 FPGA) must NOT preempt victim while Z cannot fit.
		vX := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("low"),
			kubetest.WithDummyContainer(corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("1"),
				corev1.ResourceMemory: resource.MustParse("1Gi"),
				gpuRes:                resource.MustParse("1"),
			}))
		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, vX.Name, nodeName)

		zBlocker := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("very-high"),
			kubetest.WithDummyContainer(corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("1"),
				corev1.ResourceMemory: resource.MustParse("1Gi"),
				fpgaRes:               resource.MustParse("1"),
			}))
		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, zBlocker.Name, nodeName)

		pXZ := h.CreatePod(t,
			kubetest.WithQueue("tenant-a"),
			kubetest.WithPriorityClass("high"),
			kubetest.WithDummyContainer(corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("1"),
				corev1.ResourceMemory: resource.MustParse("1Gi"),
				gpuRes:                resource.MustParse("1"),
				fpgaRes:               resource.MustParse("1"),
			}))
		h.ScheduleOne(t)
		kassert.EventuallyPodUnschedulable(t, h, pXZ.Name)
		kassert.EventuallyPodRunningOnNode(t, h, vX.Name, nodeName)

		// Free Z by deleting blocker -> now preempting vX makes X+Z fit, so pXZ succeeds.
		h.DeletePod(t, zBlocker.Name)
		kassert.EventuallyPodDeleted(t, h, zBlocker.Name)

		h.ScheduleOne(t)
		kassert.EventuallyPodNominatedForNode(t, h, pXZ.Name, nodeName)
		kassert.EventuallyPodDeleted(t, h, vX.Name)

		h.ScheduleOne(t)
		kassert.EventuallyPodRunningOnNode(t, h, pXZ.Name, nodeName)
	})
}
