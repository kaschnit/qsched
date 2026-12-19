//go:build e2e

package e2e_test

import (
	"testing"

	schedulingv1 "github.com/kaschnit/qsched/apis/scheduling/v1"
	"github.com/kaschnit/qsched/internal/testutil/kubetest"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

func cpuMem(cpu, mem string) corev1.ResourceList {
	return corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse(cpu),
		corev1.ResourceMemory: resource.MustParse(mem),
	}
}

func newQueue(name string, max corev1.ResourceList, preemption schedulingv1.PreemptionSpec) *schedulingv1.Queue {
	return &schedulingv1.Queue{
		Name: name,
		Spec: schedulingv1.QueueSpec{
			Quota: schedulingv1.QuotaSpec{
				Max: max,
			},
			Preemption: preemption,
		},
	}
}

func singleNodeCPUMem(t *testing.T, h *kubetest.Harness) (string, corev1.ResourceList) {
	t.Helper()

	allocatableByNode := h.GetNodeAllocatable(t)
	require.Len(t, allocatableByNode, 1, "Expected exactly 1 node")
	for name, alloc := range allocatableByNode {
		return name, corev1.ResourceList{
			corev1.ResourceCPU:    alloc[corev1.ResourceCPU],
			corev1.ResourceMemory: alloc[corev1.ResourceMemory],
		}
	}
	t.Fatal("no node allocatable found")
	return "", nil
}

func scaleCPUMem(res corev1.ResourceList, num, denom int64) corev1.ResourceList {
	return corev1.ResourceList{
		corev1.ResourceCPU:    *resource.NewMilliQuantity((res.Cpu().MilliValue()*num)/denom, resource.DecimalSI),
		corev1.ResourceMemory: *resource.NewQuantity((res.Memory().Value()*num)/denom, resource.BinarySI),
	}
}
