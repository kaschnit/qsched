package podutil

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

// NamespacedName returns pod's namespaced name.
func NamespacedName(pod *corev1.Pod) string {
	if pod == nil {
		return ""
	}

	return types.NamespacedName{Namespace: pod.Namespace, Name: pod.Name}.String()
}

// GroupNameOf returns the name of Pod's PodGroup.
// If pod doesn't belong to a PodGroup, returns an empty string.
func GroupNameOf(pod *corev1.Pod) string {
	if pod == nil || pod.Spec.SchedulingGroup == nil || pod.Spec.SchedulingGroup.PodGroupName == nil {
		return ""
	}
	return *pod.Spec.SchedulingGroup.PodGroupName
}
