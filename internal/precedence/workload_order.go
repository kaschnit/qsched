package precedence

import (
	"fmt"
	"strconv"

	"github.com/kaschnit/qsched/apis/scheduling"
	corev1 "k8s.io/api/core/v1"
	schedulingv1alpha3 "k8s.io/api/scheduling/v1alpha3"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	fwk "k8s.io/kube-scheduler/framework"
)

// EntityWorkloadOrder gets the workload order of entity.
func EntityWorkloadOrder(entity fwk.QueuedEntityInfo) (uint64, bool, error) {
	switch e := entity.(type) {
	case fwk.PodInfo:
		return PodWorkloadOrder(e.GetPod())
	case fwk.PodGroupInfo:
		return PodGroupInfoWorkloadOrder(e)
	default:
		return 0, false, nil
	}
}

// PodWorkloadOrder gets the workload order of pod.
func PodWorkloadOrder(pod *corev1.Pod) (uint64, bool, error) {
	if pod == nil {
		return 0, false, nil
	}

	return workloadOrderFromLabels(pod.Labels)
}

// PodGroupWorkloadOrder gets the workload order of podGroup.
func PodGroupWorkloadOrder(podGroup *schedulingv1beta1.PodGroup) (uint64, bool, error) {
	if podGroup == nil {
		return 0, false, nil
	}

	return workloadOrderFromLabels(podGroup.Labels)
}

// CompositePodGroupWorkloadOrder gets the workload order of cpg.
func CompositePodGroupWorkloadOrder(cpg *schedulingv1alpha3.CompositePodGroup) (uint64, bool, error) {
	if cpg == nil {
		return 0, false, nil
	}

	return workloadOrderFromLabels(cpg.Labels)
}

// PodGroupInfoWorkloadOrder gets the workload order of pgInfo.
func PodGroupInfoWorkloadOrder(pgInfo fwk.PodGroupInfo) (uint64, bool, error) {
	if pgInfo == nil {
		return 0, false, nil
	}
	if pg := pgInfo.GetPodGroup(); pg != nil {
		return workloadOrderFromLabels(pg.Labels)
	}
	if cpg := pgInfo.GetCompositePodGroup(); cpg != nil {
		return workloadOrderFromLabels(cpg.Labels)
	}
	return 0, false, nil
}

// workloadOrderFromLabels gets the workload order value from the labels.
func workloadOrderFromLabels(labels map[string]string) (uint64, bool, error) {
	value, present := labels[scheduling.LabelKeyWorkloadOrder]
	if !present {
		return 0, false, nil
	}

	order, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		return 0, true, fmt.Errorf("invalid %s label %q: %w", scheduling.LabelKeyWorkloadOrder, value, err)
	}

	return order, true, nil
}
