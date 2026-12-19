//go:build unit

package workloadordersort_test

import (
	"testing"
	"time"

	"github.com/kaschnit/qsched/apis/scheduling"
	"github.com/kaschnit/qsched/internal/plugins/workloadordersort"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	schedulingv1alpha3 "k8s.io/api/scheduling/v1alpha3"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework"
)

var baseTime = time.Unix(1000, 0)

func queuedPod(t *testing.T, priority int32, order *string, offset time.Duration) *framework.QueuedPodInfo {
	t.Helper()

	pod := &corev1.Pod{
		Spec: corev1.PodSpec{Priority: &priority},
	}
	if order != nil {
		pod.Labels = map[string]string{scheduling.LabelKeyWorkloadOrder: *order}
	}
	info, err := framework.NewPodInfo(pod)
	require.NoError(t, err)
	return &framework.QueuedPodInfo{
		PodInfo:   info,
		Timestamp: baseTime.Add(offset),
	}
}

func queuedGroup(priority int32, order *string, offset time.Duration, members ...*framework.QueuedPodInfo) *framework.QueuedPodGroupInfo {
	pg := &schedulingv1beta1.PodGroup{
		Spec: schedulingv1beta1.PodGroupSpec{Priority: &priority},
	}
	if order != nil {
		pg.Labels = map[string]string{scheduling.LabelKeyWorkloadOrder: *order}
	}
	return &framework.QueuedPodGroupInfo{
		PodGroupInfo: &framework.PodGroupInfo{
			PodGroup: pg,
		},
		Timestamp: baseTime.Add(offset),
		QueuedPodInfos: map[fwk.EntityKey][]*framework.QueuedPodInfo{
			{}: members,
		},
	}
}

func queuedCompositeGroup(priority int32, order *string, offset time.Duration) *framework.QueuedPodGroupInfo {
	cpg := &schedulingv1alpha3.CompositePodGroup{
		Spec: schedulingv1alpha3.CompositePodGroupSpec{Priority: &priority},
	}
	if order != nil {
		cpg.Labels = map[string]string{scheduling.LabelKeyWorkloadOrder: *order}
	}
	return &framework.QueuedPodGroupInfo{
		PodGroupInfo: &framework.PodGroupInfo{
			CompositePodGroup: cpg,
		},
		Timestamp: baseTime.Add(offset),
	}
}

func TestLess(t *testing.T) {
	plugin := &workloadordersort.Plugin{}
	tests := []struct {
		name string
		a    fwk.QueuedEntityInfo
		b    fwk.QueuedEntityInfo
	}{
		{
			name: "priority precedes workload order",
			a:    queuedPod(t, 100, nil, time.Second),
			b:    queuedPod(t, 50, new("0"), 0),
		},
		{
			name: "workload orders compare numerically",
			a:    queuedPod(t, 50, new("2"), time.Second),
			b:    queuedPod(t, 50, new("10"), 0),
		},
		{
			name: "zero is a valid order",
			a:    queuedPod(t, 50, new("0"), time.Second),
			b:    queuedPod(t, 50, nil, 0),
		},
		{
			name: "maximum is ahead of missing",
			a:    queuedPod(t, 50, new("18446744073709551615"), time.Second),
			b:    queuedPod(t, 50, nil, 0),
		},
		{
			name: "valid is ahead of invalid",
			a:    queuedPod(t, 50, new("10"), time.Second),
			b:    queuedPod(t, 50, new("invalid"), 0),
		},
		{
			name: "numerically equal orders use timestamp",
			a:    queuedPod(t, 50, new("0002"), 0),
			b:    queuedPod(t, 50, new("2"), time.Second),
		},
		{
			name: "missing and invalid use timestamp",
			a:    queuedPod(t, 50, new("invalid"), 0),
			b:    queuedPod(t, 50, nil, time.Second),
		},
		{
			name: "pod group members' labels are ignored",
			a:    queuedPod(t, 50, new("10"), time.Second),
			b:    queuedGroup(50, nil, 0, queuedPod(t, 50, new("1"), 0)),
		},
		{
			name: "pod group workload order precedes pod with higher order",
			a:    queuedGroup(50, new("2"), time.Second, queuedPod(t, 50, new("100"), 0)),
			b:    queuedPod(t, 50, new("10"), 0),
		},
		{
			name: "pod group workload order compared numerically against pod group",
			a:    queuedGroup(50, new("2"), time.Second),
			b:    queuedGroup(50, new("10"), 0),
		},
		{
			name: "pod group invalid workload order treated as unordered",
			a:    queuedPod(t, 50, new("10"), time.Second),
			b:    queuedGroup(50, new("invalid"), 0),
		},
		{
			name: "composite pod group workload order precedes pod",
			a:    queuedCompositeGroup(50, new("5"), time.Second),
			b:    queuedPod(t, 50, new("10"), 0),
		},
		{
			name: "composite pod group and pod group compare numerically",
			a:    queuedCompositeGroup(50, new("2"), time.Second),
			b:    queuedGroup(50, new("10"), 0),
		},
		{
			name: "pod group priority takes precedence",
			a:    queuedGroup(100, new("99"), time.Second, queuedPod(t, 50, new("1"), 0)),
			b:    queuedPod(t, 50, new("0"), 0),
		},
		{
			name: "unordered pod group and pod use timestamp",
			a:    queuedGroup(50, nil, 0),
			b:    queuedPod(t, 50, nil, time.Second),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.True(t, plugin.Less(tt.a, tt.b))
			assert.False(t, plugin.Less(tt.b, tt.a))
		})
	}
}

func TestLessOrderingIsConsistent(t *testing.T) {
	plugin := &workloadordersort.Plugin{}
	entities := []fwk.QueuedEntityInfo{
		queuedPod(t, 100, nil, 0),
		queuedPod(t, 50, new("0"), 0),
		queuedPod(t, 50, new("2"), 0),
		queuedPod(t, 50, new("02"), 0),
		queuedPod(t, 50, new("10"), time.Second),
		queuedPod(t, 50, nil, 0),
		queuedPod(t, 50, new("invalid"), time.Second),
		queuedGroup(50, new("1"), 0),
		queuedGroup(50, new("2"), time.Second),
		queuedGroup(50, nil, 0),
		queuedCompositeGroup(50, new("3"), 0),
		queuedCompositeGroup(50, nil, time.Second),
	}

	for i, a := range entities {
		assert.False(t, plugin.Less(a, a), "entity %d", i)
		for j, b := range entities {
			if plugin.Less(a, b) {
				assert.False(t, plugin.Less(b, a), "entities %d and %d", i, j)
				for k, c := range entities {
					if plugin.Less(b, c) {
						assert.True(t, plugin.Less(a, c), "entities %d, %d, %d", i, j, k)
					}
				}
			}
		}
	}
}

func TestLessEqualKeys(t *testing.T) {
	plugin := &workloadordersort.Plugin{}
	a := queuedPod(t, 50, new("002"), 0)
	b := queuedPod(t, 50, new("2"), 0)

	assert.False(t, plugin.Less(a, b))
	assert.False(t, plugin.Less(b, a))
}

func TestLessUsesUpdatedPodLabel(t *testing.T) {
	plugin := &workloadordersort.Plugin{}
	a := queuedPod(t, 50, new("10"), 0)
	b := queuedPod(t, 50, new("20"), 0)

	require.True(t, plugin.Less(a, b))
	updated := a.Pod.DeepCopy()
	updated.Labels[scheduling.LabelKeyWorkloadOrder] = "30"
	_, err := a.Update(updated)
	require.NoError(t, err)
	assert.True(t, plugin.Less(b, a))
	assert.False(t, plugin.Less(a, b))
}

func TestLessUsesUpdatedPodGroupLabel(t *testing.T) {
	plugin := &workloadordersort.Plugin{}
	a := queuedGroup(50, new("10"), 0)
	b := queuedGroup(50, new("20"), 0)

	require.True(t, plugin.Less(a, b))
	updated := a.PodGroup.DeepCopy()
	updated.Labels[scheduling.LabelKeyWorkloadOrder] = "30"
	a.UpdatePodGroup(updated)
	assert.True(t, plugin.Less(b, a))
	assert.False(t, plugin.Less(a, b))
}
