//go:build unit

package alloc_test

import (
	"testing"

	"github.com/kaschnit/qsched/internal/alloc"
	"github.com/stretchr/testify/assert"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

func TestResourcePlus(t *testing.T) {
	cpuOnlyRes := alloc.Resources{
		alloc.ResourceNameCPU: *resource.NewMilliQuantity(1, resource.DecimalSI),
	}
	cpuMemRes1 := alloc.Resources{
		alloc.ResourceNameCPU:    *resource.NewMilliQuantity(5, resource.DecimalSI),
		alloc.ResourceNameMemory: *resource.NewQuantity(3, resource.BinarySI),
	}
	cpuMemRes2 := alloc.Resources{
		alloc.ResourceNameCPU:    *resource.NewMilliQuantity(4, resource.DecimalSI),
		alloc.ResourceNameMemory: *resource.NewQuantity(100, resource.BinarySI),
	}
	gpuRes1 := alloc.Resources{
		"nvidia.com/gpu": *resource.NewQuantity(8, resource.DecimalSI),
	}
	gpuRes2 := alloc.Resources{
		"nvidia.com/gpu": *resource.NewQuantity(1, resource.DecimalSI),
	}

	t.Run("sum resources with some overlap", func(t *testing.T) {
		result := cpuOnlyRes.Plus(cpuMemRes1)
		assert.Equal(t, alloc.Resources{
			alloc.ResourceNameCPU:    *resource.NewMilliQuantity(6, resource.DecimalSI),
			alloc.ResourceNameMemory: *resource.NewQuantity(3, resource.BinarySI),
		}, result)
	})

	t.Run("sum resources with strict overlap", func(t *testing.T) {
		result := cpuMemRes1.Plus(cpuMemRes2)
		assert.Equal(t, alloc.Resources{
			alloc.ResourceNameCPU:    *resource.NewMilliQuantity(9, resource.DecimalSI),
			alloc.ResourceNameMemory: *resource.NewQuantity(103, resource.BinarySI),
		}, result)
	})

	t.Run("sum multiple resources with overlap and no overlap", func(t *testing.T) {
		result := cpuOnlyRes.Plus(cpuMemRes1).Plus(gpuRes1).Plus(gpuRes2)
		assert.Equal(t, alloc.Resources{
			alloc.ResourceNameCPU:    *resource.NewMilliQuantity(6, resource.DecimalSI),
			alloc.ResourceNameMemory: *resource.NewQuantity(3, resource.BinarySI),
			"nvidia.com/gpu":         *resource.NewQuantity(9, resource.DecimalSI),
		}, result)
	})
}

func TestResourceMinus(t *testing.T) {
	cpuOnlyRes := alloc.Resources{
		alloc.ResourceNameCPU: *resource.NewMilliQuantity(1, resource.DecimalSI),
	}
	cpuMemRes1 := alloc.Resources{
		alloc.ResourceNameCPU:    *resource.NewMilliQuantity(5, resource.DecimalSI),
		alloc.ResourceNameMemory: *resource.NewQuantity(3, resource.BinarySI),
	}
	cpuMemRes2 := alloc.Resources{
		alloc.ResourceNameCPU:    *resource.NewMilliQuantity(4, resource.DecimalSI),
		alloc.ResourceNameMemory: *resource.NewQuantity(100, resource.BinarySI),
	}
	gpuRes1 := alloc.Resources{
		"nvidia.com/gpu": *resource.NewQuantity(8, resource.DecimalSI),
	}
	gpuRes2 := alloc.Resources{
		"nvidia.com/gpu": *resource.NewQuantity(1, resource.DecimalSI),
	}

	t.Run("subtract resources with some overlap", func(t *testing.T) {
		result := cpuMemRes1.Minus(cpuOnlyRes)
		assert.Equal(t, alloc.Resources{
			alloc.ResourceNameCPU:    *resource.NewMilliQuantity(4, resource.DecimalSI),
			alloc.ResourceNameMemory: *resource.NewQuantity(3, resource.BinarySI),
		}, result)
	})

	t.Run("subtract resources with strict overlap", func(t *testing.T) {
		result := cpuMemRes1.Minus(cpuMemRes2)

		assert.Equal(t, alloc.Resources{
			alloc.ResourceNameCPU:    *resource.NewMilliQuantity(1, resource.DecimalSI),
			alloc.ResourceNameMemory: *resource.NewQuantity(-97, resource.BinarySI),
		}, result)

		result = cpuMemRes2.Minus(cpuMemRes1)
		assert.Equal(t, alloc.Resources{
			alloc.ResourceNameCPU:    *resource.NewMilliQuantity(-1, resource.DecimalSI),
			alloc.ResourceNameMemory: *resource.NewQuantity(97, resource.BinarySI),
		}, result)
	})

	t.Run("subtract multiple resources with overlap and no overlap", func(t *testing.T) {
		result := cpuMemRes1.Minus(cpuOnlyRes).Minus(gpuRes1).Minus(gpuRes2)
		assert.Equal(t, alloc.Resources{
			alloc.ResourceNameCPU:    *resource.NewMilliQuantity(4, resource.DecimalSI),
			alloc.ResourceNameMemory: *resource.NewQuantity(3, resource.BinarySI),
			"nvidia.com/gpu":         *resource.NewQuantity(-9, resource.DecimalSI),
		}, result)
	})
}

func TestResourcesAnyGreater(t *testing.T) {
	base := alloc.Resources{
		alloc.ResourceNameCPU:    resource.MustParse("2"),
		alloc.ResourceNameMemory: resource.MustParse("4Gi"),
	}

	tests := []struct {
		name  string
		r     alloc.Resources
		other alloc.Resources
		want  bool
	}{
		{
			name: "equal quantities with different units",
			r:    base,
			other: alloc.Resources{
				alloc.ResourceNameCPU:    resource.MustParse("2000m"),
				alloc.ResourceNameMemory: resource.MustParse("4Gi"),
			},
			want: false,
		},
		{
			name: "smaller on all resources",
			r:    base,
			other: alloc.Resources{
				alloc.ResourceNameCPU:    resource.MustParse("4"),
				alloc.ResourceNameMemory: resource.MustParse("8Gi"),
			},
			want: false,
		},
		{
			name: "greater on one resource",
			r:    base,
			other: alloc.Resources{
				alloc.ResourceNameCPU:    resource.MustParse("1"),
				alloc.ResourceNameMemory: resource.MustParse("8Gi"),
			},
			want: true,
		},
		{
			name:  "positive resource absent in other",
			r:     alloc.Resources{"nvidia.com/gpu": resource.MustParse("1")},
			other: alloc.Resources{},
			want:  true,
		},
		{
			name:  "resource absent in r and positive in other",
			r:     alloc.Resources{},
			other: alloc.Resources{"nvidia.com/gpu": resource.MustParse("1")},
			want:  false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, tc.r.AnyGreater(tc.other))
		})
	}
}

func TestResourcesAnyGreaterIntersecting(t *testing.T) {
	max := alloc.Resources{
		alloc.ResourceNameCPU:    resource.MustParse("4"),
		alloc.ResourceNameMemory: resource.MustParse("8Gi"),
	}

	// Within bounds on all intersecting resources.
	assert.False(t, alloc.Resources{
		alloc.ResourceNameCPU:    resource.MustParse("4"),
		alloc.ResourceNameMemory: resource.MustParse("4Gi"),
	}.AnyGreaterIntersecting(max))

	// Exceeds one intersecting resource.
	assert.True(t, alloc.Resources{
		alloc.ResourceNameCPU:    resource.MustParse("5"),
		alloc.ResourceNameMemory: resource.MustParse("1Gi"),
	}.AnyGreaterIntersecting(max))

	// Non-intersecting resource (not constrained by max) does not trigger.
	assert.False(t, alloc.Resources{
		"nvidia.com/gpu": resource.MustParse("10"),
	}.AnyGreaterIntersecting(max))

	// Empty max never triggers.
	assert.False(t, alloc.Resources{
		alloc.ResourceNameCPU: resource.MustParse("100"),
	}.AnyGreaterIntersecting(nil))
}

func TestResourcesTakeMinExisting(t *testing.T) {
	clusterTotal := alloc.Resources{
		alloc.ResourceNameCPU:    resource.MustParse("8"),
		alloc.ResourceNameMemory: resource.MustParse("16Gi"),
	}
	quotaMax := alloc.Resources{
		alloc.ResourceNameCPU:    resource.MustParse("4"),
		alloc.ResourceNameMemory: resource.MustParse("32Gi"),
		"nvidia.com/gpu":         resource.MustParse("2"),
	}

	effective := clusterTotal.TakeMinExisting(quotaMax)
	assert.True(t, effective.Equal(alloc.Resources{
		alloc.ResourceNameCPU:    resource.MustParse("4"),
		alloc.ResourceNameMemory: resource.MustParse("16Gi"),
	}))
	// Original clusterTotal must not be mutated.
	assert.True(t, clusterTotal.Equal(alloc.Resources{
		alloc.ResourceNameCPU:    resource.MustParse("8"),
		alloc.ResourceNameMemory: resource.MustParse("16Gi"),
	}))
}

func TestResourcesTakeMinOrZero(t *testing.T) {
	effectiveMax := alloc.Resources{
		alloc.ResourceNameCPU:    resource.MustParse("8"),
		alloc.ResourceNameMemory: resource.MustParse("16Gi"),
	}
	guaranteed := alloc.Resources{
		alloc.ResourceNameCPU: resource.MustParse("10"),
		"nvidia.com/gpu":      resource.MustParse("2"),
	}

	effective := effectiveMax.TakeMinOrZero(guaranteed)
	assert.True(t, effective.Equal(alloc.Resources{
		alloc.ResourceNameCPU:    resource.MustParse("8"),
		alloc.ResourceNameMemory: resource.MustParse("0"),
	}))
	// Original effectiveMax must not be mutated.
	assert.True(t, effectiveMax.Equal(alloc.Resources{
		alloc.ResourceNameCPU:    resource.MustParse("8"),
		alloc.ResourceNameMemory: resource.MustParse("16Gi"),
	}))
}

func TestResourcesEqual(t *testing.T) {
	a := alloc.Resources{
		alloc.ResourceNameCPU: resource.MustParse("1000m"),
	}
	b := alloc.Resources{
		alloc.ResourceNameCPU: resource.MustParse("1"),
	}
	c := alloc.Resources{
		alloc.ResourceNameCPU:    resource.MustParse("1"),
		alloc.ResourceNameMemory: resource.MustParse("0"),
	}
	d := alloc.Resources{
		alloc.ResourceNameCPU: resource.MustParse("2"),
	}

	assert.True(t, a.Equal(b))
	assert.False(t, a.Equal(c))
	assert.False(t, a.Equal(d))
}

func TestPodRequest(t *testing.T) {
	t.Run("nil pod returns empty resources", func(t *testing.T) {
		assert.True(t, alloc.PodRequest(nil).Equal(alloc.Resources{}))
	})

	t.Run("in-place container scale-down pending actuation retains allocated resources", func(t *testing.T) {
		pod := &corev1.Pod{
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{
					Name: "app",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("1"),
							corev1.ResourceMemory: resource.MustParse("1Gi"),
						},
					},
				}},
			},
			Status: corev1.PodStatus{
				ContainerStatuses: []corev1.ContainerStatus{{
					Name: "app",
					AllocatedResources: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("2"),
						corev1.ResourceMemory: resource.MustParse("1Gi"),
					},
					Resources: &corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("2"),
							corev1.ResourceMemory: resource.MustParse("1Gi"),
						},
					},
				}},
			},
		}

		got := alloc.PodRequest(pod)
		assert.True(t, got.Equal(alloc.Resources{
			alloc.ResourceNameCPU:    resource.MustParse("2"),
			alloc.ResourceNameMemory: resource.MustParse("1Gi"),
			alloc.ResourceNamePods:   resource.MustParse("1"),
		}), "got %s", got)
	})

	t.Run("in-place container scale-down completed uses reduced resources", func(t *testing.T) {
		pod := &corev1.Pod{
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{
					Name: "app",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("1"),
							corev1.ResourceMemory: resource.MustParse("1Gi"),
						},
					},
				}},
			},
			Status: corev1.PodStatus{
				ContainerStatuses: []corev1.ContainerStatus{{
					Name: "app",
					AllocatedResources: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("1"),
						corev1.ResourceMemory: resource.MustParse("1Gi"),
					},
					Resources: &corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("1"),
							corev1.ResourceMemory: resource.MustParse("1Gi"),
						},
					},
				}},
			},
		}

		got := alloc.PodRequest(pod)
		assert.True(t, got.Equal(alloc.Resources{
			alloc.ResourceNameCPU:    resource.MustParse("1"),
			alloc.ResourceNameMemory: resource.MustParse("1Gi"),
			alloc.ResourceNamePods:   resource.MustParse("1"),
		}), "got %s", got)
	})

	t.Run("in-place container scale-up uses higher spec requests", func(t *testing.T) {
		pod := &corev1.Pod{
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{
					Name: "app",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU: resource.MustParse("4"),
						},
					},
				}},
			},
			Status: corev1.PodStatus{
				ContainerStatuses: []corev1.ContainerStatus{{
					Name: "app",
					AllocatedResources: corev1.ResourceList{
						corev1.ResourceCPU: resource.MustParse("2"),
					},
				}},
			},
		}

		got := alloc.PodRequest(pod)
		assert.True(t, got.Equal(alloc.Resources{
			alloc.ResourceNameCPU:  resource.MustParse("4"),
			alloc.ResourceNamePods: resource.MustParse("1"),
		}), "got %s", got)
	})

	t.Run("in-place pod-level scale-down pending actuation retains allocated resources", func(t *testing.T) {
		pod := &corev1.Pod{
			Spec: corev1.PodSpec{
				Resources: &corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU: resource.MustParse("2"),
					},
				},
				Containers: []corev1.Container{{
					Name: "app",
				}},
			},
			Status: corev1.PodStatus{
				AllocatedResources: corev1.ResourceList{
					corev1.ResourceCPU: resource.MustParse("4"),
				},
				Resources: &corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU: resource.MustParse("4"),
					},
				},
			},
		}

		got := alloc.PodRequest(pod)
		assert.True(t, got.Equal(alloc.Resources{
			alloc.ResourceNameCPU:  resource.MustParse("4"),
			alloc.ResourceNamePods: resource.MustParse("1"),
		}), "got %s", got)
	})
}
