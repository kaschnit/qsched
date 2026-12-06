package podutil

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

func NamespacedName(pod *corev1.Pod) string {
	if pod == nil {
		return ""
	}

	return types.NamespacedName{Namespace: pod.Namespace, Name: pod.Name}.String()
}
