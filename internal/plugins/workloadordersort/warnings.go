package workloadordersort

import (
	"context"

	"github.com/kaschnit/qsched/apis/scheduling"
	"github.com/kaschnit/qsched/internal/podutil"
	"github.com/kaschnit/qsched/internal/precedence"
	corev1 "k8s.io/api/core/v1"
	schedulingv1alpha3 "k8s.io/api/scheduling/v1alpha3"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/events"
	"k8s.io/klog/v2"
)

type podWarningHandler struct {
	logger      klog.Logger
	profileName string
	recorder    events.EventRecorderLogger
}

var _ cache.TypedResourceEventHandler[*corev1.Pod] = (*podWarningHandler)(nil)

func newWarningHandler(ctx context.Context, profileName string, recorder events.EventRecorderLogger) *podWarningHandler {
	return &podWarningHandler{
		logger:      klog.FromContext(ctx),
		profileName: profileName,
		recorder:    recorder,
	}
}

func (handler *podWarningHandler) OnAdd(pod *corev1.Pod, _ bool) {
	if pod == nil {
		return
	}
	handler.reportInvalid(pod)
}

func (handler *podWarningHandler) OnUpdate(oldPod, newPod *corev1.Pod) {
	if oldPod == nil || newPod == nil {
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

func (handler *podWarningHandler) OnDelete(_ cache.DeletedObject[*corev1.Pod]) {}

func (handler *podWarningHandler) reportInvalid(pod *corev1.Pod) {
	if !handler.isPendingPodForProfile(pod) {
		return
	}
	_, _, err := precedence.PodWorkloadOrder(pod)
	if err != nil {
		handler.recorder.Eventf(pod, nil, corev1.EventTypeWarning, "InvalidWorkloadOrder", "ValidateWorkloadOrder",
			"Pod %s/%s: %v; treating workload order as unspecified", pod.Namespace, pod.Name, err)
	}
}

func (handler *podWarningHandler) isPendingPodForProfile(pod *corev1.Pod) bool {
	return pod.Spec.SchedulerName == handler.profileName &&
		pod.Spec.NodeName == "" &&
		pod.DeletionTimestamp == nil &&
		!podutil.IsTerminalPhase(pod.Status.Phase)
}

type podGroupWarningHandler struct {
	recorder events.EventRecorderLogger
}

var _ cache.TypedResourceEventHandler[*schedulingv1beta1.PodGroup] = (*podGroupWarningHandler)(nil)

func newPodGroupWarningHandler(recorder events.EventRecorderLogger) *podGroupWarningHandler {
	return &podGroupWarningHandler{recorder: recorder}
}

func (handler *podGroupWarningHandler) OnAdd(pg *schedulingv1beta1.PodGroup, _ bool) {
	if pg == nil {
		return
	}
	handler.reportInvalid(pg)
}

func (handler *podGroupWarningHandler) OnUpdate(oldPG, newPG *schedulingv1beta1.PodGroup) {
	if oldPG == nil || newPG == nil {
		return
	}

	oldValue, oldPresent := oldPG.Labels[scheduling.LabelKeyWorkloadOrder]
	newValue, newPresent := newPG.Labels[scheduling.LabelKeyWorkloadOrder]
	if oldPG.UID == newPG.UID && isPendingPodGroup(oldPG) &&
		oldValue == newValue && oldPresent == newPresent {
		return
	}
	handler.reportInvalid(newPG)
}

func (handler *podGroupWarningHandler) OnDelete(_ cache.DeletedObject[*schedulingv1beta1.PodGroup]) {}

func (handler *podGroupWarningHandler) reportInvalid(pg *schedulingv1beta1.PodGroup) {
	if !isPendingPodGroup(pg) {
		return
	}
	if _, _, err := precedence.PodGroupWorkloadOrder(pg); err != nil {
		handler.recorder.Eventf(pg, nil, corev1.EventTypeWarning, "InvalidWorkloadOrder", "ValidateWorkloadOrder",
			"PodGroup %s/%s: %v; treating workload order as unspecified", pg.Namespace, pg.Name, err)
	}
}

func isPendingPodGroup(pg *schedulingv1beta1.PodGroup) bool {
	return pg.DeletionTimestamp == nil &&
		!meta.IsStatusConditionTrue(pg.Status.Conditions, schedulingv1beta1.PodGroupInitiallyScheduled)
}

type compositePodGroupWarningHandler struct {
	recorder events.EventRecorderLogger
}

var _ cache.TypedResourceEventHandler[*schedulingv1alpha3.CompositePodGroup] = (*compositePodGroupWarningHandler)(nil)

func newCompositePodGroupWarningHandler(recorder events.EventRecorderLogger) *compositePodGroupWarningHandler {
	return &compositePodGroupWarningHandler{recorder: recorder}
}

func (handler *compositePodGroupWarningHandler) OnAdd(cpg *schedulingv1alpha3.CompositePodGroup, _ bool) {
	if cpg == nil {
		return
	}
	handler.reportInvalid(cpg)
}

func (handler *compositePodGroupWarningHandler) OnUpdate(oldCPG, newCPG *schedulingv1alpha3.CompositePodGroup) {
	if oldCPG == nil || newCPG == nil {
		return
	}

	oldValue, oldPresent := oldCPG.Labels[scheduling.LabelKeyWorkloadOrder]
	newValue, newPresent := newCPG.Labels[scheduling.LabelKeyWorkloadOrder]
	if oldCPG.UID == newCPG.UID && isPendingCompositePodGroup(oldCPG) &&
		oldValue == newValue && oldPresent == newPresent {
		return
	}
	handler.reportInvalid(newCPG)
}

func (handler *compositePodGroupWarningHandler) OnDelete(_ cache.DeletedObject[*schedulingv1alpha3.CompositePodGroup]) {
}

func (handler *compositePodGroupWarningHandler) reportInvalid(cpg *schedulingv1alpha3.CompositePodGroup) {
	if !isPendingCompositePodGroup(cpg) {
		return
	}

	if _, _, err := precedence.CompositePodGroupWorkloadOrder(cpg); err != nil {
		handler.recorder.Eventf(cpg, nil, corev1.EventTypeWarning, "InvalidWorkloadOrder", "ValidateWorkloadOrder",
			"CompositePodGroup %s/%s: %v; treating workload order as unspecified", cpg.Namespace, cpg.Name, err)
	}
}

func isPendingCompositePodGroup(cpg *schedulingv1alpha3.CompositePodGroup) bool {
	const compositePodGroupInitiallyScheduledCondition = "CompositePodGroupInitiallyScheduled"

	return cpg.DeletionTimestamp == nil &&
		!meta.IsStatusConditionTrue(cpg.Status.Conditions, compositePodGroupInitiallyScheduledCondition)
}
