package workloadordersort

import (
	"context"
	"fmt"

	"github.com/kaschnit/qsched/apis/scheduling"
	"github.com/kaschnit/qsched/internal/podutil"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/events"
	"k8s.io/klog/v2"
)

type warningHandler struct {
	logger      klog.Logger
	profileName string
	recorder    events.EventRecorderLogger
}

var _ cache.ResourceEventHandler = (*warningHandler)(nil)

func newWarningHandler(ctx context.Context, profileName string, recorder events.EventRecorderLogger) *warningHandler {
	return &warningHandler{
		logger:      klog.FromContext(ctx),
		profileName: profileName,
		recorder:    recorder,
	}
}

func (handler *warningHandler) OnAdd(obj any, _ bool) {
	pod, ok := obj.(*corev1.Pod)
	if !ok || pod == nil {
		handler.logger.Error(fmt.Errorf("expected *v1.Pod, got %T", obj), "Unable to report workload-order warning")
		return
	}
	handler.reportInvalid(pod)
}

func (handler *warningHandler) OnUpdate(oldObj, newObj any) {
	oldPod, oldOK := oldObj.(*corev1.Pod)
	newPod, newOK := newObj.(*corev1.Pod)
	if !oldOK || !newOK || oldPod == nil || newPod == nil {
		handler.logger.Error(fmt.Errorf("expected *v1.Pod, got %T and %T", oldObj, newObj), "Unable to report workload-order warning")
		return
	}

	oldValue, oldPresent := oldPod.Labels[scheduling.LabelKeyWorkloadOrder]
	newValue, newPresent := newPod.Labels[scheduling.LabelKeyWorkloadOrder]
	if oldPod.UID == newPod.UID && handler.isPendingPodForProfile(oldPod) &&
		oldValue == newValue && oldPresent == newPresent {
		return
	}
	handler.reportInvalid(newPod)
}

func (handler *warningHandler) OnDelete(_ any) {}

func (handler *warningHandler) reportInvalid(pod *corev1.Pod) {
	if !handler.isPendingPodForProfile(pod) {
		return
	}
	_, _, err := podutil.GetWorkloadOrder(pod)
	if err != nil {
		handler.recorder.Eventf(pod, nil, corev1.EventTypeWarning, "InvalidWorkloadOrder", "ValidateWorkloadOrder",
			"Pod %s/%s: %v; treating workload order as unspecified", pod.Namespace, pod.Name, err)
	}
}

func (handler *warningHandler) isPendingPodForProfile(pod *corev1.Pod) bool {
	return pod.Spec.SchedulerName == handler.profileName &&
		pod.Spec.NodeName == "" &&
		pod.DeletionTimestamp == nil &&
		!podutil.IsTerminalPhase(pod.Status.Phase)
}
