package queue

import (
	"context"

	schedv1 "github.com/kaschnit/qsched/apis/scheduling/v1"
	schedinformers "github.com/kaschnit/qsched/client/informers/externalversions"
	"github.com/kaschnit/qsched/internal/alloc"
	"github.com/kaschnit/qsched/internal/podutil"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
)

// Synchronizer keeps a [Manager] in sync with cluster Queue and bound Pod state.
type Synchronizer struct {
	queueMgr *Manager
}

// NewSynchronizer creates a new [Synchronizer].
func NewSynchronizer(
	ctx context.Context,
	queueMgr *Manager,
	informerFactory informers.SharedInformerFactory,
	schedInformerFactory schedinformers.SharedInformerFactory,
) (*Synchronizer, error) {
	syn := Synchronizer{
		queueMgr: queueMgr,
	}

	queueInformer := schedInformerFactory.Scheduling().V1().Queues().TypedInformer()
	if _, err := queueInformer.AddTypedEventHandler(cache.TypedResourceEventHandlerFuncs[*schedv1.Queue]{
		AddFunc:    syn.addQueue,
		UpdateFunc: syn.updateQueue,
		DeleteFunc: syn.deleteQueue,
	}); err != nil {
		return nil, err
	}

	schedInformerFactory.Start(ctx.Done())
	cache.WaitForCacheSync(ctx.Done(), queueInformer.HasSynced)

	podInformer := informerFactory.Core().V1().Pods().TypedInformer()
	if _, err := podInformer.AddTypedEventHandler(
		cache.TypedFilteringResourceEventHandler[*corev1.Pod]{
			FilterFunc: isBoundPod,
			Handler: cache.TypedResourceEventHandlerFuncs[*corev1.Pod]{
				AddFunc:    syn.addPod,
				UpdateFunc: syn.updatePod,
				DeleteFunc: syn.deletePod,
			},
		},
	); err != nil {
		return nil, err
	}

	informerFactory.Start(ctx.Done())
	cache.WaitForCacheSync(ctx.Done(), podInformer.HasSynced)

	return &syn, nil
}

func isBoundPod(pod *corev1.Pod) bool {
	return pod != nil && len(pod.Spec.NodeName) > 0
}

func (syn *Synchronizer) addQueue(queueObj *schedv1.Queue) {
	if queueObj == nil {
		return
	}
	ctx := context.Background()
	logger := klog.FromContext(ctx)

	logger.Info("handling queue added",
		"queue", klog.KObj(queueObj))

	preemptionCfg, err := NewPreemptionConfigFromSpec(queueObj.Spec.Preemption)
	if err != nil {
		logger.Error(err, "invalid spec.preemption",
			"preemptionSpec", queueObj.Spec.Preemption)
	}

	syn.queueMgr.Update(queueObj.Name,
		WithQuotaMax(alloc.FromResourceList(queueObj.Spec.Quota.Max)),
		WithQuotaGuaranteed(alloc.FromResourceList(queueObj.Spec.Quota.Guaranteed)),
		WithLabels(labels.Set(queueObj.Labels)),
		WithPreemptionConfig(preemptionCfg))
}

func (syn *Synchronizer) updateQueue(oldQueue, newQueue *schedv1.Queue) {
	if oldQueue == nil || newQueue == nil {
		return
	}
	ctx := context.Background()
	logger := klog.FromContext(ctx)

	logger.Info("handling queue updated",
		"oldQueue", klog.KObj(oldQueue),
		"newQueue", klog.KObj(newQueue))

	preemptionCfg, err := NewPreemptionConfigFromSpec(newQueue.Spec.Preemption)
	if err != nil {
		logger.Error(err, "invalid spec.preemption",
			"preemptionSpec", newQueue.Spec.Preemption)
	}

	syn.queueMgr.Update(newQueue.Name,
		WithQuotaMax(alloc.FromResourceList(newQueue.Spec.Quota.Max)),
		WithQuotaGuaranteed(alloc.FromResourceList(newQueue.Spec.Quota.Guaranteed)),
		WithLabels(labels.Set(newQueue.Labels)),
		WithPreemptionConfig(preemptionCfg))
}

func (syn *Synchronizer) deleteQueue(obj cache.DeletedObject[*schedv1.Queue]) {
	queueObj := obj.OptionalObj
	if queueObj == nil {
		return
	}
	ctx := context.Background()
	logger := klog.FromContext(ctx)

	logger.Info("handling queue deleted",
		"queue", klog.KObj(queueObj))

	syn.queueMgr.Delete(queueObj.Name)
}

func (syn *Synchronizer) addPod(pod *corev1.Pod) {
	if pod == nil || podutil.IsTerminal(pod) {
		return
	}
	ctx := context.Background()
	logger := klog.FromContext(ctx)

	if err := syn.queueMgr.AddPodIfNotPresent(pod); err != nil {
		logger.Error(err, "Failed to add Pod to its associated quota",
			"pod", klog.KObj(pod))
	}
}

func (syn *Synchronizer) updatePod(oldPod, newPod *corev1.Pod) {
	if oldPod == nil || newPod == nil {
		return
	}
	ctx := context.Background()
	logger := klog.FromContext(ctx)

	if podutil.IsTerminal(oldPod) {
		// Pod was already terminal, no update to make.
		return
	}

	if podutil.IsTerminal(newPod) {
		// Pod has transitioned to terminal, remove it from queue.
		if err := syn.queueMgr.DeletePodIfPresent(newPod); err != nil {
			logger.Error(err, "Failed to delete Pod from its associated quota",
				"pod", klog.KObj(newPod))
		}
		return
	}

	if !alloc.PodRequest(oldPod).Equal(alloc.PodRequest(newPod)) {
		// Pod's resource request was changed (in-place veritcal scaling).
		// We must update its resource accounting.
		// Note that this may allow a tenant's quota to be exceeded. It is not ideal, but updating the
		// resource accounting is better than ignoring it.
		if err := syn.queueMgr.UpdatePodIfPresent(newPod); err != nil {
			logger.Error(err, "Failed to update Pod in its associated quota",
				"pod", klog.KObj(newPod))
		}
	}
}

func (syn *Synchronizer) deletePod(obj cache.DeletedObject[*corev1.Pod]) {
	pod := obj.OptionalObj
	if pod == nil {
		return
	}
	ctx := context.Background()
	logger := klog.FromContext(ctx)

	if err := syn.queueMgr.DeletePodIfPresent(pod); err != nil {
		logger.Error(err, "Failed to delete Pod from its associated quota",
			"pod", klog.KObj(pod))
	}
}
