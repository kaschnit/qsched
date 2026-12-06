package workloadordersort

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	fwk "k8s.io/kube-scheduler/framework"
)

var _ fwk.PreFilterPlugin = (*Plugin)(nil)

// yieldPreFilterMessage is intentionally constant so kube-scheduler's updatePod
// skips redundant PatchPodStatus API calls on repeated yields.
const yieldPreFilterMessage = "yielding to higher-precedence pending pods"

func (plugin *Plugin) PreFilter(ctx context.Context, _ fwk.CycleState, pod *corev1.Pod, _ []fwk.NodeInfo) (*fwk.PreFilterResult, *fwk.Status) {
	if plugin.activator == nil {
		return nil, nil
	}
	return plugin.activator.PreFilter(ctx, pod)
}

func (plugin *Plugin) PreFilterExtensions() fwk.PreFilterExtensions {
	return nil
}
