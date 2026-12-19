package workloadordersort

import (
	"context"

	"github.com/kaschnit/qsched/internal/podutil"
	"github.com/kaschnit/qsched/internal/precedence"
	"github.com/kaschnit/qsched/internal/ptr"
	corev1 "k8s.io/api/core/v1"
	schedulingv1alpha3 "k8s.io/api/scheduling/v1alpha3"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/feature"
)

// preFilterActivator provides an interface for yielding to higher-importance pods within PreFilter
// to preserves scheduling order. It should only be used in the PreFilter extension point; it will
// not work as expected in other extension points.
type preFilterActivator struct {
	handle            fwk.Handle
	handlerRegs       []cache.ResourceEventHandlerRegistration
	maxPodsToActivate int
	pending           *pendingIndex
}

func newPreFilterActivator(
	handle fwk.Handle,
	fts feature.Features,
	maxPodsToActivate int,
	resolver precedence.Resolver,
) (*preFilterActivator, error) {
	podsInformer := handle.SharedInformerFactory().Core().V1().Pods()
	a := &preFilterActivator{
		handle:            handle,
		maxPodsToActivate: maxPodsToActivate,
		pending:           newPendingIndex(handle.ProfileName(), fts, resolver),
	}

	reg, err := podsInformer.TypedInformer().AddTypedEventHandler(cache.TypedResourceEventHandlerFuncs[*corev1.Pod]{
		AddFunc:    a.onPodAdd,
		UpdateFunc: a.onPodUpdate,
		DeleteFunc: a.onPodDelete,
	})
	if err != nil {
		return nil, err
	}
	a.handlerRegs = append(a.handlerRegs, reg)

	if fts.EnableGenericWorkload {
		pgReg, err := handle.SharedInformerFactory().Scheduling().V1beta1().PodGroups().TypedInformer().AddTypedEventHandler(
			cache.TypedResourceEventHandlerFuncs[*schedulingv1beta1.PodGroup]{
				AddFunc:    a.onPodGroupAdd,
				UpdateFunc: a.onPodGroupUpdate,
				DeleteFunc: a.onPodGroupDelete,
			},
		)
		if err != nil {
			return nil, err
		}
		a.handlerRegs = append(a.handlerRegs, pgReg)

		if fts.EnableCompositePodGroup {
			cpgReg, err := handle.SharedInformerFactory().Scheduling().V1alpha3().CompositePodGroups().TypedInformer().AddTypedEventHandler(
				cache.TypedResourceEventHandlerFuncs[*schedulingv1alpha3.CompositePodGroup]{
					AddFunc:    a.onCompositePodGroupAdd,
					UpdateFunc: a.onCompositePodGroupUpdate,
					DeleteFunc: a.onCompositePodGroupDelete,
				},
			)
			if err != nil {
				return nil, err
			}
			a.handlerRegs = append(a.handlerRegs, cpgReg)
		}
	}

	return a, nil
}

func (a *preFilterActivator) hasSynced() bool {
	for _, reg := range a.handlerRegs {
		if !reg.HasSynced() {
			return false
		}
	}
	return true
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

func (a *preFilterActivator) onPodAdd(pod *corev1.Pod) {
	if pod == nil {
		return
	}
	a.pending.UpsertPod(pod)
}

func (a *preFilterActivator) onPodUpdate(oldPod, newPod *corev1.Pod) {
	if oldPod == nil || newPod == nil {
		return
	}

	if oldPod.Spec.NodeName == "" && newPod.Spec.NodeName != "" {
		a.pending.DeletePod(newPod.UID)
	} else {
		a.pending.UpsertPod(newPod)
	}

	// Pod was released.
	// This potentially results in available schedulable capacity, so epoch is advanced.
	if newPod.Spec.NodeName != "" &&
		!podutil.IsTerminalPhase(oldPod.Status.Phase) &&
		podutil.IsTerminalPhase(newPod.Status.Phase) {
		a.pending.AdvanceEpoch()
	}
}

func (a *preFilterActivator) onPodDelete(obj cache.DeletedObject[*corev1.Pod]) {
	pod := obj.OptionalObj
	if pod == nil {
		return
	}

	a.pending.DeletePod(pod.UID)

	if pod.Spec.NodeName != "" {
		a.pending.AdvanceEpoch()
	}
}

func (a *preFilterActivator) onPodGroupAdd(pg *schedulingv1beta1.PodGroup) {
	a.pending.UpsertPodGroup(pg)
}

func (a *preFilterActivator) onPodGroupUpdate(oldPG, newPG *schedulingv1beta1.PodGroup) {
	if oldPG == nil || newPG == nil {
		return
	}
	if precedence.PodGroupValue(oldPG) == precedence.PodGroupValue(newPG) &&
		ptr.Deref(oldPG.Spec.ParentCompositePodGroupName) == ptr.Deref(newPG.Spec.ParentCompositePodGroupName) {
		return
	}
	a.pending.UpsertPodGroup(newPG)
}

func (a *preFilterActivator) onPodGroupDelete(obj cache.DeletedObject[*schedulingv1beta1.PodGroup]) {
	a.pending.DeletePodGroup(obj.OptionalObj)
}

func (a *preFilterActivator) onCompositePodGroupAdd(cpg *schedulingv1alpha3.CompositePodGroup) {
	a.pending.UpsertCompositePodGroup(cpg)
}

func (a *preFilterActivator) onCompositePodGroupUpdate(oldCPG, newCPG *schedulingv1alpha3.CompositePodGroup) {
	if oldCPG == nil || newCPG == nil {
		return
	}
	if precedence.CompositePodGroupValue(oldCPG) == precedence.CompositePodGroupValue(newCPG) &&
		ptr.Deref(oldCPG.Spec.ParentCompositePodGroupName) == ptr.Deref(newCPG.Spec.ParentCompositePodGroupName) {
		return
	}
	a.pending.UpsertCompositePodGroup(newCPG)
}

func (a *preFilterActivator) onCompositePodGroupDelete(obj cache.DeletedObject[*schedulingv1alpha3.CompositePodGroup]) {
	a.pending.DeleteCompositePodGroup(obj.OptionalObj)
}
