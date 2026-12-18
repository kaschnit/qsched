package quotaawarepreempt

import (
	"context"
	"fmt"

	schedv1 "github.com/kaschnit/qsched/apis/scheduling/v1"
	"github.com/kaschnit/qsched/internal/alloc"
	"github.com/kaschnit/qsched/internal/podutil"
	"github.com/kaschnit/qsched/internal/queue"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"
)

var _ fwk.EnqueueExtensions = (*Plugin)(nil)

// EventsToRegister implements [framework.EnqueueExtensions].
func (plugin *Plugin) EventsToRegister(_ context.Context) ([]fwk.ClusterEventWithHint, error) {
	return []fwk.ClusterEventWithHint{
		// Deleting or terminating an assigned pod frees quota in its queue.
		// Also satisfies async preemption un-gating (matching DefaultPreemption).
		{
			Event: fwk.ClusterEvent{
				Resource:   fwk.AssignedPod,
				ActionType: fwk.Delete,
			},
			QueueingHintFn: plugin.isSchedulableAfterPodDelete,
		},
		// Scaling down an assigned pod in-place frees quota in its queue.
		{
			Event: fwk.ClusterEvent{
				Resource:   fwk.AssignedPod,
				ActionType: fwk.UpdatePodScaleDown,
			},
			QueueingHintFn: plugin.isSchedulableAfterAssignedPodScaleDown,
		},
		// Deleting an unscheduled (possibly nominated) pod can free nominated quota in its queue.
		{
			Event: fwk.ClusterEvent{
				Resource:   fwk.UnscheduledPod,
				ActionType: fwk.Delete,
			},
			QueueingHintFn: plugin.isSchedulableAfterPodDelete,
		},
		// Scaling down an unscheduled (possibly nominated) pod can free nominated quota in its queue.
		{
			Event: fwk.ClusterEvent{
				Resource:   fwk.UnscheduledPod,
				ActionType: fwk.UpdatePodScaleDown,
			},
			QueueingHintFn: plugin.isSchedulableAfterUnassignedPodScaleDown,
		},
		// Updating the rejected pod's queue label or scaling down its requests may allow it to fit in quota.
		{
			Event: fwk.ClusterEvent{
				Resource:   fwk.TargetPod,
				ActionType: fwk.UpdatePodLabel | fwk.UpdatePodScaleDown,
			},
			QueueingHintFn: plugin.isSchedulableAfterTargetPodUpdate,
		},
		// Creating or updating the pod's Queue spec (e.g. raising quota or changing preemption rules)
		// may make the pod schedulable. Status-only patches are filtered out in the hint.
		{
			Event: fwk.ClusterEvent{
				Resource:   fwk.EventResource(schedv1.QueueFQRN),
				ActionType: fwk.Add | fwk.Update,
			},
			QueueingHintFn: plugin.isSchedulableAfterQueueChange,
		},
	}, nil
}

func (plugin *Plugin) isSchedulableAfterPodDelete(
	_ klog.Logger,
	pod *corev1.Pod,
	oldObj, _ any,
) (fwk.QueueingHint, error) {
	deletedPod, ok := oldObj.(*corev1.Pod)
	if !ok {
		return fwk.Queue, fmt.Errorf("expected *corev1.Pod in oldObj, got %T", oldObj)
	}

	if podutil.InSameQueue(pod, deletedPod) {
		return fwk.Queue, nil
	}

	return fwk.QueueSkip, nil
}

func (plugin *Plugin) isSchedulableAfterAssignedPodScaleDown(
	logger klog.Logger,
	pod *corev1.Pod,
	oldObj, newObj any,
) (fwk.QueueingHint, error) {
	hint, newPod, err := isSchedulableAfterPeerPodScaleDown(pod, oldObj, newObj)
	if err != nil || hint != fwk.Queue {
		return hint, err
	}

	// Ensure queueMgr reflects the resized pod before PreFilter re-evaluates pod,
	// avoiding a handler-ordering race with queue.Synchronizer.
	if plugin.queueMgr != nil {
		if err := plugin.queueMgr.UpdatePodIfPresent(newPod); err != nil {
			logger.Error(err, "Failed to update Pod in queueing hint", "pod", klog.KObj(newPod))
		}
	}

	return fwk.Queue, nil
}

func (plugin *Plugin) isSchedulableAfterUnassignedPodScaleDown(
	_ klog.Logger,
	pod *corev1.Pod,
	oldObj, newObj any,
) (fwk.QueueingHint, error) {
	hint, _, err := isSchedulableAfterPeerPodScaleDown(pod, oldObj, newObj)
	return hint, err
}

func isSchedulableAfterPeerPodScaleDown(
	pod *corev1.Pod,
	oldObj, newObj any,
) (fwk.QueueingHint, *corev1.Pod, error) {
	oldPod, ok := oldObj.(*corev1.Pod)
	if !ok {
		return fwk.Queue, nil, fmt.Errorf("expected *corev1.Pod in oldObj, got %T", oldObj)
	}

	newPod, ok := newObj.(*corev1.Pod)
	if !ok {
		return fwk.Queue, nil, fmt.Errorf("expected *corev1.Pod in newObj, got %T", newObj)
	}

	if !podutil.InSameQueue(pod, newPod) {
		// Don't requeue if they're in different queues as this would not change the PreFilter
		// result if they're in different queues.
		return fwk.QueueSkip, newPod, nil
	}

	if !alloc.PodRequest(oldPod).AnyGreater(alloc.PodRequest(newPod)) {
		// If there's no resource decreased in the updated pod, don't re-enqueue.
		return fwk.QueueSkip, newPod, nil
	}

	return fwk.Queue, newPod, nil
}

func (plugin *Plugin) isSchedulableAfterTargetPodUpdate(
	_ klog.Logger,
	_ *corev1.Pod,
	oldObj, newObj any,
) (fwk.QueueingHint, error) {
	oldPod, ok := oldObj.(*corev1.Pod)
	if !ok {
		return fwk.Queue, fmt.Errorf("expected *corev1.Pod in oldObj, got %T", oldObj)
	}

	newPod, ok := newObj.(*corev1.Pod)
	if !ok {
		return fwk.Queue, fmt.Errorf("expected *corev1.Pod in newObj, got %T", newObj)
	}

	if podutil.GetQueueName(oldPod) != podutil.GetQueueName(newPod) {
		return fwk.Queue, nil
	}

	if !alloc.PodRequest(oldPod).Equal(alloc.PodRequest(newPod)) {
		// Requeue if resource requests changed (in-place vertical scaling).
		return fwk.Queue, nil
	}

	return fwk.QueueSkip, nil
}

func (plugin *Plugin) isSchedulableAfterQueueChange(
	logger klog.Logger,
	pod *corev1.Pod,
	oldObj, newObj any,
) (fwk.QueueingHint, error) {
	podQueue := podutil.GetQueueName(pod)
	if podQueue == "" {
		return fwk.QueueSkip, nil
	}

	// Dynamic informer events pass *unstructured.Unstructured (which implements metav1.Object).
	newMeta, ok := newObj.(metav1.Object)
	if !ok {
		return fwk.Queue, fmt.Errorf("expected metav1.Object in newObj, got %T", newObj)
	}

	if newMeta.GetName() != podQueue {
		return fwk.QueueSkip, nil
	}

	// On updates, skip status-only patches (e.g. the periodic statusUpdateLoop), which do not bump generation.
	if oldObj != nil {
		oldMeta, ok := oldObj.(metav1.Object)
		if !ok {
			return fwk.Queue, fmt.Errorf("expected metav1.Object in oldObj, got %T", oldObj)
		}

		if oldMeta.GetGeneration() != 0 && oldMeta.GetGeneration() == newMeta.GetGeneration() {
			return fwk.QueueSkip, nil
		}
	}

	// Ensure queueMgr reflects this Queue before the pod is immediately re-evaluated in PreFilter,
	// avoiding a race between kube-scheduler's dynamic informer and queue.Synchronizer's typed informer.
	if plugin.queueMgr != nil {
		if u, ok := newObj.(*unstructured.Unstructured); ok {
			var queueObj schedv1.Queue
			if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &queueObj); err != nil {
				logger.Error(err, "Failed to convert unstructured Queue in queueing hint", "queue", podQueue)
			} else {
				preemptionCfg, err := queue.NewPreemptionConfigFromSpec(queueObj.Spec.Preemption)
				if err != nil {
					logger.Error(err, "Invalid spec.preemption in queueing hint", "queue", podQueue)
				}
				plugin.queueMgr.Update(queueObj.Name,
					queue.WithQuotaMax(alloc.FromResourceList(queueObj.Spec.Quota.Max)),
					queue.WithQuotaGuaranteed(alloc.FromResourceList(queueObj.Spec.Quota.Guaranteed)),
					queue.WithLabels(labels.Set(queueObj.Labels)),
					queue.WithPreemptionConfig(preemptionCfg))
			}
		}
	}

	return fwk.Queue, nil
}
