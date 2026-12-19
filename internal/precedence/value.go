package precedence

import (
	corev1 "k8s.io/api/core/v1"
	schedulingv1alpha3 "k8s.io/api/scheduling/v1alpha3"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	corev1helpers "k8s.io/component-helpers/scheduling/corev1"
	fwk "k8s.io/kube-scheduler/framework"
)

// Value indicates the precedence value of a schedulable entity.
type Value struct {
	Ordered  bool
	Priority int32
	Order    uint64
}

// Compare compares two scheduling entities by priority (higher first),
// then by valid workload-order (lower first, ordered before unordered).
// Returns -1 if a precedes b, +1 if b precedes a, and 0 if they have equal precedence.
func (p Value) Compare(other Value) int {
	if p.Priority != other.Priority {
		if p.Priority > other.Priority {
			return -1
		}
		return 1
	}

	if p.Ordered != other.Ordered {
		if p.Ordered {
			return -1
		}
		return 1
	}

	if p.Ordered && p.Order != other.Order {
		if p.Order < other.Order {
			return -1
		}
		return 1
	}

	return 0
}

// PodValue returns the [Value] for pod.
func PodValue(pod *corev1.Pod) Value {
	if pod == nil {
		return Value{}
	}

	order, ordered, err := workloadOrderFromLabels(pod.Labels)
	return Value{
		Priority: corev1helpers.PodPriority(pod),
		Ordered:  ordered && err == nil,
		Order:    order,
	}
}

// PodGroupValue returns the [Value] for podGroup.
func PodGroupValue(podGroup *schedulingv1beta1.PodGroup) Value {
	if podGroup == nil {
		return Value{}
	}

	order, ordered, err := workloadOrderFromLabels(podGroup.Labels)
	return Value{
		Priority: podGroupPriority(podGroup),
		Ordered:  ordered && err == nil,
		Order:    order,
	}
}

// CompositePodGroupValue returns the [Value] for compositePG.
func CompositePodGroupValue(compositePG *schedulingv1alpha3.CompositePodGroup) Value {
	if compositePG == nil {
		return Value{}
	}

	order, ordered, err := workloadOrderFromLabels(compositePG.Labels)
	return Value{
		Priority: compositeGroupPriority(compositePG),
		Ordered:  ordered && err == nil,
		Order:    order,
	}
}

// QueuedEntityValue returns the [Value] for entity.
func QueuedEntityValue(entity fwk.QueuedEntityInfo) Value {
	if entity == nil {
		return Value{}
	}

	order, ordered, err := EntityWorkloadOrder(entity)
	return Value{
		Priority: entity.GetPriority(),
		Ordered:  ordered && err == nil,
		Order:    order,
	}
}

// podGroupPriority returns the priority of podGroup.
func podGroupPriority(podGroup *schedulingv1beta1.PodGroup) int32 {
	if podGroup != nil && podGroup.Spec.Priority != nil {
		return *podGroup.Spec.Priority
	}
	return 0
}

// compositeGroupPriority returns the priority of compositePG.
func compositeGroupPriority(compositePG *schedulingv1alpha3.CompositePodGroup) int32 {
	if compositePG != nil && compositePG.Spec.Priority != nil {
		return *compositePG.Spec.Priority
	}
	return 0
}
