package workloadordersort

import (
	"context"
	"strconv"

	"github.com/kaschnit/qsched/apis/scheduling"
	corev1 "k8s.io/api/core/v1"
	fwk "k8s.io/kube-scheduler/framework"
)

var _ fwk.SignPlugin = (*Plugin)(nil)

// WorkloadOrderSignerName is the [fwk.SignFragment] key for the pod's normalized workload order.
const WorkloadOrderSignerName = "v1.Pod.Labels[" + scheduling.LabelKeyWorkloadOrder + "]"

// SignPod implements [fwk.SignPlugin] so enabling PreFilter preserves kube-scheduler's
// opportunistic batching for pods with the same normalized workload order.
func (plugin *Plugin) SignPod(_ context.Context, pod *corev1.Pod) ([]fwk.SignFragment, *fwk.Status) {
	val := ""

	if prec, ok := plugin.resolver.Resolve(pod); ok && prec.Ordered {
		val = strconv.FormatUint(prec.Order, 10)
	}

	return []fwk.SignFragment{{
		Key:   WorkloadOrderSignerName,
		Value: val,
	}}, nil
}
