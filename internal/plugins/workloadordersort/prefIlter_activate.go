package workloadordersort

import (
	"context"

	"github.com/kaschnit/qsched/internal/podutil"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"
)

// preFilterActivator provides an interface for yielding to higher-importance pods within PreFilter
// to preserves scheduling order. It should only be used in the PreFilter extension point; it will
// not work as expected in other extension points.
type preFilterActivator struct {
	handle            fwk.Handle
	handlerReg        cache.ResourceEventHandlerRegistration
	maxPodsToActivate int
	pending           *pendingIndex
}

func newPreFilterActivator(handle fwk.Handle, maxPodsToActivate int) (*preFilterActivator, error) {
	podsInformer := handle.SharedInformerFactory().Core().V1().Pods()
	a := &preFilterActivator{
		handle:            handle,
		maxPodsToActivate: maxPodsToActivate,
		pending:           newPendingIndex(handle.ProfileName()),
	}

	reg, err := podsInformer.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    a.onPodAdd,
		UpdateFunc: a.onPodUpdate,
		DeleteFunc: a.onPodDelete,
	})
	if err != nil {
		return nil, err
	}
	a.handlerReg = reg

	return a, nil
}

// PerFilter finds any "better" pods, based on priority, who have not yet been tried ahead of pod.
// If any are found, they are activated and an UnschedulableAndUnresolvable status is returned. If
// this status is propagated, pod will effectively "yield" from the PreFilter plugin to allow the
// activated "better" pods a chance to schedule.
func (a *preFilterActivator) PreFilter(ctx context.Context, pod *corev1.Pod) (*fwk.PreFilterResult, *fwk.Status) {
	better := a.pending.ClaimBetter(pod, a.maxPodsToActivate)
	if len(better) == 0 {
		return nil, nil
	}

	toActivate := make(map[string]*corev1.Pod, len(better)+1)
	for _, cand := range better {
		toActivate[podutil.NamespacedName(cand)] = cand
	}
	// Re-activate the yielding pod so it retries immediately after the activated pods
	// if they cannot fit.
	toActivate[podutil.NamespacedName(pod)] = pod
	a.handle.Activate(klog.FromContext(ctx), toActivate)

	return nil, fwk.NewStatus(fwk.UnschedulableAndUnresolvable, yieldPreFilterMessage)
}

func (a *preFilterActivator) onPodAdd(obj any) {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return
	}
	a.pending.Upsert(pod)
}

func (a *preFilterActivator) onPodUpdate(oldObj, newObj any) {
	oldPod, ok1 := oldObj.(*corev1.Pod)
	newPod, ok2 := newObj.(*corev1.Pod)
	if !ok1 || !ok2 {
		return
	}

	if oldPod.Spec.NodeName == "" && newPod.Spec.NodeName != "" {
		a.pending.Forget(newPod.UID)
	} else {
		a.pending.Upsert(newPod)
	}

	// Pod was released.
	// This potentially results in available schedulable capacity, so epoch is advanced.
	if newPod.Spec.NodeName != "" &&
		!podutil.IsTerminalPhase(oldPod.Status.Phase) &&
		podutil.IsTerminalPhase(newPod.Status.Phase) {
		a.pending.AdvanceEpoch()
	}
}

func (a *preFilterActivator) onPodDelete(obj any) {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		tombstone, ok := obj.(cache.DeletedFinalStateUnknown)
		if !ok {
			return
		}
		pod, ok = tombstone.Obj.(*corev1.Pod)
		if !ok || pod == nil {
			return
		}
	}

	a.pending.Forget(pod.UID)

	if pod.Spec.NodeName != "" {
		a.pending.AdvanceEpoch()
	}
}
