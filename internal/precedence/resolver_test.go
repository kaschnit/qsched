//go:build unit

package precedence

import (
	"fmt"
	"testing"

	"github.com/kaschnit/qsched/apis/scheduling"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	schedulingv1alpha3 "k8s.io/api/scheduling/v1alpha3"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	schedulingv1alpha3listers "k8s.io/client-go/listers/scheduling/v1alpha3"
	schedulingv1beta1listers "k8s.io/client-go/listers/scheduling/v1beta1"
	"k8s.io/client-go/tools/cache"
)

func newTestResolver(
	t *testing.T,
	pgs []*schedulingv1beta1.PodGroup,
	cpgs []*schedulingv1alpha3.CompositePodGroup,
) Resolver {
	t.Helper()

	pgIndexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
		cache.NamespaceIndex: cache.MetaNamespaceIndexFunc,
	})
	for _, pg := range pgs {
		require.NoError(t, pgIndexer.Add(pg))
	}

	cpgIndexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
		cache.NamespaceIndex: cache.MetaNamespaceIndexFunc,
	})
	for _, cpg := range cpgs {
		require.NoError(t, cpgIndexer.Add(cpg))
	}

	return NewResolver(
		WithPodGroupLister(schedulingv1beta1listers.NewPodGroupLister(pgIndexer)),
		WithCompositePodGroupLister(schedulingv1alpha3listers.NewCompositePodGroupLister(cpgIndexer)),
	)
}

func TestResolverResolve(t *testing.T) {
	t.Run("nil pod returns false", func(t *testing.T) {
		r := NewResolver()
		_, ok := r.Resolve(nil)
		assert.False(t, ok)
	})

	t.Run("standalone pod resolves directly", func(t *testing.T) {
		r := NewResolver()
		pod := &corev1.Pod{
			Namespace: "default",
			Labels:    map[string]string{scheduling.LabelKeyWorkloadOrder: "007"},
			Spec:      corev1.PodSpec{Priority: new(int32(50))},
		}
		got, ok := r.Resolve(pod)
		require.True(t, ok)
		assert.Equal(t, Value{Priority: 50, Ordered: true, Order: 7}, got)
	})

	t.Run("missing PodGroup returns false", func(t *testing.T) {
		r := newTestResolver(t, nil, nil)
		pod := &corev1.Pod{
			Namespace: "default",
			Spec: corev1.PodSpec{
				Priority:        new(int32(10)),
				SchedulingGroup: &corev1.PodSchedulingGroup{PodGroupName: new("missing-pg")},
			},
		}
		_, ok := r.Resolve(pod)
		assert.False(t, ok)
	})

	t.Run("missing ancestor CompositePodGroup returns false", func(t *testing.T) {
		pg := &schedulingv1beta1.PodGroup{
			Name:      "pg-a",
			Namespace: "default",
			Spec: schedulingv1beta1.PodGroupSpec{
				ParentCompositePodGroupName: new("missing-cpg"),
				Priority:                    new(int32(20)),
			},
		}
		r := newTestResolver(t, []*schedulingv1beta1.PodGroup{pg}, nil)
		_, ok := r.ResolvePodGroup("default", "pg-a")
		assert.False(t, ok)
	})

	t.Run("invalid workload-order label resolves as unordered with group priority", func(t *testing.T) {
		pg := &schedulingv1beta1.PodGroup{
			Name:      "pg-bad-label",
			Namespace: "default",
			Labels:    map[string]string{scheduling.LabelKeyWorkloadOrder: "not-a-number"},
			Spec:      schedulingv1beta1.PodGroupSpec{Priority: new(int32(80))},
		}
		r := newTestResolver(t, []*schedulingv1beta1.PodGroup{pg}, nil)
		got, ok := r.ResolvePodGroup("default", "pg-bad-label")
		require.True(t, ok)
		assert.Equal(t, Value{Priority: 80, Ordered: false, Order: 0}, got)
	})

	t.Run("self-referencing CompositePodGroup cycle returns false", func(t *testing.T) {
		pg := &schedulingv1beta1.PodGroup{
			Name:      "pg-cyc",
			Namespace: "default",
			Spec: schedulingv1beta1.PodGroupSpec{
				ParentCompositePodGroupName: new("cpg-self"),
			},
		}
		cpg := &schedulingv1alpha3.CompositePodGroup{
			Name:      "cpg-self",
			Namespace: "default",
			Spec: schedulingv1alpha3.CompositePodGroupSpec{
				ParentCompositePodGroupName: new("cpg-self"),
			},
		}
		r := newTestResolver(t, []*schedulingv1beta1.PodGroup{pg}, []*schedulingv1alpha3.CompositePodGroup{cpg})
		_, ok := r.ResolvePodGroup("default", "pg-cyc")
		assert.False(t, ok)
	})

	t.Run("two-node CompositePodGroup cycle returns false", func(t *testing.T) {
		pg := &schedulingv1beta1.PodGroup{
			Name:      "pg-cyc",
			Namespace: "default",
			Spec: schedulingv1beta1.PodGroupSpec{
				ParentCompositePodGroupName: new("cpg-a"),
			},
		}
		cpgA := &schedulingv1alpha3.CompositePodGroup{
			Name:      "cpg-a",
			Namespace: "default",
			Spec: schedulingv1alpha3.CompositePodGroupSpec{
				ParentCompositePodGroupName: new("cpg-b"),
			},
		}
		cpgB := &schedulingv1alpha3.CompositePodGroup{
			Name:      "cpg-b",
			Namespace: "default",
			Spec: schedulingv1alpha3.CompositePodGroupSpec{
				ParentCompositePodGroupName: new("cpg-a"),
			},
		}
		r := newTestResolver(t, []*schedulingv1beta1.PodGroup{pg}, []*schedulingv1alpha3.CompositePodGroup{cpgA, cpgB})
		_, ok := r.ResolvePodGroup("default", "pg-cyc")
		assert.False(t, ok)
	})

	t.Run("deep CompositePodGroup chain resolves to root", func(t *testing.T) {
		const depth = 12
		cpgs := make([]*schedulingv1alpha3.CompositePodGroup, 0, depth)
		for i := range depth {
			cpg := &schedulingv1alpha3.CompositePodGroup{
				Name:      fmt.Sprintf("cpg-%d", i),
				Namespace: "default",
			}
			if i == depth-1 {
				cpg.Labels = map[string]string{scheduling.LabelKeyWorkloadOrder: "3"}
				cpg.Spec.Priority = new(int32(90))
			} else {
				cpg.Spec.ParentCompositePodGroupName = new(fmt.Sprintf("cpg-%d", i+1))
			}
			cpgs = append(cpgs, cpg)
		}
		pg := &schedulingv1beta1.PodGroup{
			Name:      "pg-leaf",
			Namespace: "default",
			Spec: schedulingv1beta1.PodGroupSpec{
				ParentCompositePodGroupName: new("cpg-0"),
			},
		}

		r := newTestResolver(t, []*schedulingv1beta1.PodGroup{pg}, cpgs)
		got, ok := r.ResolvePodGroup("default", "pg-leaf")
		require.True(t, ok)
		assert.Equal(t, Value{Priority: 90, Ordered: true, Order: 3}, got)
	})
}
