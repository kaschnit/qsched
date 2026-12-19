//go:build unit

package precedence

import (
	"testing"

	"github.com/kaschnit/qsched/apis/scheduling"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	schedulingv1alpha3 "k8s.io/api/scheduling/v1alpha3"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
)

func TestPodWorkloadOrder(t *testing.T) {
	tests := []struct {
		name    string
		pod     *corev1.Pod
		order   uint64
		present bool
		invalid bool
	}{
		{
			name: "nil pod",
		},
		{
			name: "missing label",
			pod:  &corev1.Pod{},
		},
		{
			name:    "zero",
			pod:     podWithWorkloadOrder("0"),
			present: true,
		},
		{
			name:    "decimal value",
			pod:     podWithWorkloadOrder("1735689600000"),
			order:   1735689600000,
			present: true,
		},
		{
			name:    "leading zeroes",
			pod:     podWithWorkloadOrder("00042"),
			order:   42,
			present: true,
		},
		{
			name:    "maximum",
			pod:     podWithWorkloadOrder("18446744073709551615"),
			order:   ^uint64(0),
			present: true,
		},
		{
			name:    "empty",
			pod:     podWithWorkloadOrder(""),
			present: true,
			invalid: true,
		},
		{
			name:    "overflow",
			pod:     podWithWorkloadOrder("18446744073709551616"),
			present: true,
			invalid: true,
		},
		{
			name:    "negative",
			pod:     podWithWorkloadOrder("-1"),
			present: true,
			invalid: true,
		},
		{
			name:    "positive sign",
			pod:     podWithWorkloadOrder("+1"),
			present: true,
			invalid: true,
		},
		{
			name:    "whitespace",
			pod:     podWithWorkloadOrder(" 1"),
			present: true,
			invalid: true,
		},
		{
			name:    "non-decimal",
			pod:     podWithWorkloadOrder("1a"),
			present: true,
			invalid: true,
		},
		{
			name:    "decimal point",
			pod:     podWithWorkloadOrder("1.0"),
			present: true,
			invalid: true,
		},
		{
			name:    "unicode digit",
			pod:     podWithWorkloadOrder("１"),
			present: true,
			invalid: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			order, present, err := PodWorkloadOrder(tt.pod)
			assert.Equal(t, tt.order, order)
			assert.Equal(t, tt.present, present)
			if tt.invalid {
				require.Error(t, err)
				assert.Contains(t, err.Error(), scheduling.LabelKeyWorkloadOrder)
				assert.Contains(t, err.Error(), tt.pod.Labels[scheduling.LabelKeyWorkloadOrder])
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestPodGroupWorkloadOrder(t *testing.T) {
	order, present, err := PodGroupWorkloadOrder(nil)
	require.NoError(t, err)
	assert.Zero(t, order)
	assert.False(t, present)

	pg := &schedulingv1beta1.PodGroup{
		Labels: map[string]string{scheduling.LabelKeyWorkloadOrder: "42"},
	}
	order, present, err = PodGroupWorkloadOrder(pg)
	require.NoError(t, err)
	assert.Equal(t, uint64(42), order)
	assert.True(t, present)
}

func TestCompositePodGroupWorkloadOrder(t *testing.T) {
	order, present, err := CompositePodGroupWorkloadOrder(nil)
	require.NoError(t, err)
	assert.Zero(t, order)
	assert.False(t, present)

	order, present, err = CompositePodGroupWorkloadOrder(&schedulingv1alpha3.CompositePodGroup{
		Labels: map[string]string{scheduling.LabelKeyWorkloadOrder: "99"},
	})
	require.NoError(t, err)
	assert.Equal(t, uint64(99), order)
	assert.True(t, present)
}

func podWithWorkloadOrder(value string) *corev1.Pod {
	return &corev1.Pod{
		Labels: map[string]string{
			scheduling.LabelKeyWorkloadOrder: value,
		},
	}
}
