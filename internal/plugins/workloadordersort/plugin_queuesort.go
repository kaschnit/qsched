package workloadordersort

import (
	"github.com/kaschnit/qsched/internal/podutil"
	corev1 "k8s.io/api/core/v1"
	corev1helpers "k8s.io/component-helpers/scheduling/corev1"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework"
)

var _ fwk.QueueSortPlugin = (*Plugin)(nil)

func (plugin *Plugin) Less(a, b fwk.QueuedEntityInfo) bool {
	aOrder, aOrdered := entityWorkloadOrder(a)
	bOrder, bOrdered := entityWorkloadOrder(b)
	if c := comparePrecedence(
		a.GetPriority(), aOrder, aOrdered,
		b.GetPriority(), bOrder, bOrdered,
	); c != 0 {
		return c < 0
	}

	// Break remaining ties by scheduler queue time.
	return a.GetTimestamp().Before(b.GetTimestamp())
}

// comparePrecedence compares two scheduling entities by priority (higher first),
// then by valid workload-order (lower first, ordered before unordered).
// Returns -1 if a precedes b, +1 if b precedes a, and 0 if they have equal precedence.
func comparePrecedence(
	aPriority int32, aOrder uint64, aOrdered bool,
	bPriority int32, bOrder uint64, bOrdered bool,
) int {
	if aPriority != bPriority {
		if aPriority > bPriority {
			return -1
		}
		return 1
	}

	if aOrdered != bOrdered {
		if aOrdered {
			return -1
		}
		return 1
	}

	if aOrdered && aOrder != bOrder {
		if aOrder < bOrder {
			return -1
		}
		return 1
	}

	return 0
}

// precedenceKey groups pending pods that have identical QueueSort precedence
// (same priority and same normalized workload-order).
type precedenceKey struct {
	priority int32
	ordered  bool
	order    uint64
}

func podPrecedenceKey(pod *corev1.Pod) precedenceKey {
	order, ordered := podWorkloadOrder(pod)
	return precedenceKey{
		priority: corev1helpers.PodPriority(pod),
		ordered:  ordered,
		order:    order,
	}
}

func comparePrecedenceKey(a, b precedenceKey) int {
	return comparePrecedence(a.priority, a.order, a.ordered, b.priority, b.order, b.ordered)
}

func entityWorkloadOrder(entity fwk.QueuedEntityInfo) (uint64, bool) {
	podInfo, ok := entity.(*framework.QueuedPodInfo)
	if !ok {
		return 0, false
	}
	return podWorkloadOrder(podInfo.Pod)
}

func podWorkloadOrder(pod *corev1.Pod) (uint64, bool) {
	order, present, err := podutil.GetWorkloadOrder(pod)
	return order, present && err == nil
}
