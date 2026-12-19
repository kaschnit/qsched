//go:build unit

package queue_test

import (
	"sync"
	"testing"

	"github.com/kaschnit/qsched/internal/alloc"
	"github.com/kaschnit/qsched/internal/queue"
	"github.com/stretchr/testify/assert"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/kubernetes/pkg/scheduler/framework"
)

func TestQuota(t *testing.T) {
	t.Run("quota counting", func(t *testing.T) {
		quota := queue.NewQuota()
		pod1 := newPodWithReq(corev1.ResourceList{corev1.ResourceCPU: *resource.NewQuantity(1, resource.DecimalSI)})
		pod2 := newPodWithReq(corev1.ResourceList{corev1.ResourceCPU: *resource.NewQuantity(2, resource.DecimalSI)})

		t.Run("add pods to quota", func(t *testing.T) {
			// Add pod1 cpu
			quota.AddPodIfNotPresent(pod1)
			assert.Equal(t, framework.Resource{MilliCPU: 1000, AllowedPodNumber: 1},
				*quota.Used().ToFrameworkResource())
			assert.True(t, quota.ContainsPod(pod1))

			// Add pod2 cpu
			quota.AddPodIfNotPresent(pod2)
			assert.Equal(t, framework.Resource{MilliCPU: 3000, AllowedPodNumber: 2},
				*quota.Used().ToFrameworkResource())

			t.Run("idempotent", func(t *testing.T) {
				// Add pod1 cpu again does nothing
				quota.AddPodIfNotPresent(pod1)
				assert.Equal(t, framework.Resource{MilliCPU: 3000, AllowedPodNumber: 2},
					*quota.Used().ToFrameworkResource())
			})
		})

		t.Run("delete pods from quota", func(t *testing.T) {
			// Delete pod1 cpu
			quota.DeletePodIfPresent(pod1)
			assert.Equal(t, framework.Resource{MilliCPU: 2000, AllowedPodNumber: 1},
				*quota.Used().ToFrameworkResource())

			t.Run("idempotent", func(t *testing.T) {
				// Remove pod1 again does nothing
				quota.DeletePodIfPresent(pod1)
				assert.Equal(t, framework.Resource{MilliCPU: 2000, AllowedPodNumber: 1},
					*quota.Used().ToFrameworkResource()) // No change
			})

			t.Run("delete random pod does nothing", func(t *testing.T) {
				podNotInQuota := newPodWithReq(corev1.ResourceList{corev1.ResourceCPU: *resource.NewQuantity(1, resource.DecimalSI)})
				quota.DeletePodIfPresent(podNotInQuota)
				assert.Equal(t, framework.Resource{MilliCPU: 2000, AllowedPodNumber: 1},
					*quota.Used().ToFrameworkResource()) // No change
			})

			// Delete pod2 cpu
			quota.DeletePodIfPresent(pod2)
			assert.Equal(t, framework.Resource{}, *quota.Used().ToFrameworkResource())

			t.Run("delete random pod from empty quota does nothing", func(t *testing.T) {
				podNotInQuota := newPodWithReq(corev1.ResourceList{corev1.ResourceCPU: *resource.NewQuantity(1, resource.DecimalSI)})
				quota.DeletePodIfPresent(podNotInQuota)
				assert.Equal(t, framework.Resource{}, *quota.Used().ToFrameworkResource())
			})
		})
	})

	t.Run("UpdatePodIfPresent", func(t *testing.T) {
		q := queue.NewQuota()
		pod := newPodWithReq(corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("2"),
			corev1.ResourceMemory: resource.MustParse("1Gi"),
		})

		// Updating a pod not in the quota is a no-op.
		q.UpdatePodIfPresent(pod)
		assert.False(t, q.ContainsPod(pod))
		assert.Equal(t, framework.Resource{}, *q.Used().ToFrameworkResource())

		// Add pod, then scale up CPU.
		q.AddPodIfNotPresent(pod)
		scaledUp := pod.DeepCopy()
		scaledUp.Spec.Resources.Requests[corev1.ResourceCPU] = resource.MustParse("4")
		q.UpdatePodIfPresent(scaledUp)
		assert.Equal(t, framework.Resource{MilliCPU: 4000, Memory: 1 << 30, AllowedPodNumber: 1},
			*q.Used().ToFrameworkResource())

		// Repeating the same update is idempotent (no drift).
		q.UpdatePodIfPresent(scaledUp)
		assert.Equal(t, framework.Resource{MilliCPU: 4000, Memory: 1 << 30, AllowedPodNumber: 1},
			*q.Used().ToFrameworkResource())

		// Scale down CPU.
		scaledDown := pod.DeepCopy()
		scaledDown.Spec.Resources.Requests[corev1.ResourceCPU] = resource.MustParse("1")
		q.UpdatePodIfPresent(scaledDown)
		assert.Equal(t, framework.Resource{MilliCPU: 1000, Memory: 1 << 30, AllowedPodNumber: 1},
			*q.Used().ToFrameworkResource())

		// Deleting with an older pod snapshot still subtracts the tracked (updated) request.
		q.DeletePodIfPresent(pod)
		assert.False(t, q.ContainsPod(pod))
		assert.Equal(t, framework.Resource{}, *q.Used().ToFrameworkResource())
	})

	t.Run("WouldPutOverMax", func(t *testing.T) {
		q := queue.NewQuota()
		q.SetMax(alloc.FromResourceList(corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("3"),
		}))
		q.AddPodIfNotPresent(newPodWithReq(corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("2"),
		}))

		// Exactly at max fits.
		assert.False(t, q.WouldPutOverMax(alloc.FromResourceList(corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("1"),
		})))
		// Over max fails.
		assert.True(t, q.WouldPutOverMax(alloc.FromResourceList(corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("2"),
		})))
		// Unconstrained resource does not trigger over-max.
		assert.False(t, q.WouldPutOverMax(alloc.FromResourceList(corev1.ResourceList{
			corev1.ResourceMemory: resource.MustParse("64Gi"),
		})))
		// Nil quota never exceeds.
		var nilQuota *queue.Quota
		assert.False(t, nilQuota.WouldPutOverMax(alloc.FromResourceList(corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("100"),
		})))
	})

	t.Run("DeletePodsFunc", func(t *testing.T) {
		q := queue.NewQuota()
		keep := newPodWithReq(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")})
		drop := newPodWithReq(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")})
		q.AddPodIfNotPresent(keep, drop)

		q.DeletePodsFunc(func(p *corev1.Pod) bool {
			return p.UID == drop.UID
		})

		assert.True(t, q.ContainsPod(keep))
		assert.False(t, q.ContainsPod(drop))
		assert.Equal(t, framework.Resource{MilliCPU: 1000, AllowedPodNumber: 1}, *q.Used().ToFrameworkResource())
	})

	t.Run("Clone isolates mutations", func(t *testing.T) {
		orig := queue.NewQuota()
		orig.SetMax(alloc.FromResourceList(corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("4"),
		}))
		orig.SetGuaranteed(alloc.FromResourceList(corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("2"),
		}))
		pod1 := newPodWithReq(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")})
		pod2 := newPodWithReq(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")})
		orig.AddPodIfNotPresent(pod1)

		clone := orig.Clone()
		clone.AddPodIfNotPresent(pod2)
		clone.SetMax(alloc.FromResourceList(corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("10"),
		}))
		clone.SetGuaranteed(alloc.FromResourceList(corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("8"),
		}))

		assert.True(t, clone.ContainsPod(pod2))
		assert.False(t, orig.ContainsPod(pod2))
		assert.Equal(t, framework.Resource{MilliCPU: 1000, AllowedPodNumber: 1}, *orig.Used().ToFrameworkResource())
		assert.True(t, orig.Max().Equal(alloc.FromResourceList(corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("4"),
		})))
		assert.True(t, orig.Guaranteed().Equal(alloc.FromResourceList(corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("2"),
		})))
	})

	t.Run("IsOverGuaranteeFor", func(t *testing.T) {
		t.Run("nil quota is always over guarantee", func(t *testing.T) {
			var nilQuota *queue.Quota
			assert.True(t, nilQuota.IsOverGuaranteeFor(alloc.FromResourceList(corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("1"),
			})))
		})

		t.Run("no guarantee configured", func(t *testing.T) {
			q := queue.NewQuota()

			// Not over guarantee if nothing is used.
			assert.False(t, q.IsOverGuaranteeFor(alloc.FromResourceList(corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("1"),
			})))

			// Add pod using 2 CPU (and implicitly, 1 pod).
			q.AddPodIfNotPresent(newPodWithReq(corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("2"),
			}))

			// Zero request quantity is skipped.
			assert.False(t, q.IsOverGuaranteeFor(alloc.FromResourceList(corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("0"),
			})))

			// Used > 0 for requested resource means over the zero guarantee.
			assert.True(t, q.IsOverGuaranteeFor(alloc.FromResourceList(corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("1"),
			})))
			// Same check but include other resources.
			assert.True(t, q.IsOverGuaranteeFor(alloc.FromResourceList(corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("1"),
				corev1.ResourceMemory: resource.MustParse("1Gi"),
			})))

			// Requested resource has 0 usage means not over guarantee.
			assert.False(t, q.IsOverGuaranteeFor(alloc.FromResourceList(corev1.ResourceList{
				corev1.ResourceMemory: resource.MustParse("1Gi"),
			})))
		})

		t.Run("guarantee configured", func(t *testing.T) {
			q := queue.NewQuota()
			q.SetMax(alloc.FromResourceList(corev1.ResourceList{
				corev1.ResourceCPU:              resource.MustParse("10"),
				corev1.ResourceEphemeralStorage: resource.MustParse("5Gi"),
			}))
			q.SetGuaranteed(alloc.FromResourceList(corev1.ResourceList{
				corev1.ResourceCPU:              resource.MustParse("4"),
				corev1.ResourceEphemeralStorage: resource.MustParse("4.5Gi"),
			}))

			// Used < guaranteed means is not over guarantee.
			pod1 := newPodWithReq(corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("2"),
				corev1.ResourceMemory: resource.MustParse("4Gi"),
			})
			q.AddPodIfNotPresent(pod1)
			assert.False(t, q.IsOverGuaranteeFor(alloc.PodRequest(pod1)))

			// Used == guaranteed means not over guarantee.
			// Unguaranteed pods/memory in PodRequest are ignored.
			pod2 := newPodWithReq(corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("2"),
				corev1.ResourceMemory: resource.MustParse("4Gi"),
			})
			q.AddPodIfNotPresent(pod2)
			assert.False(t, q.IsOverGuaranteeFor(alloc.PodRequest(pod2)))

			// Used > guaranteed -> true.
			pod3 := newPodWithReq(corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("1"),
				corev1.ResourceMemory: resource.MustParse("1Gi"),
			})
			q.AddPodIfNotPresent(pod3)
			assert.True(t, q.IsOverGuaranteeFor(alloc.PodRequest(pod3)))

			// Requesting only unguaranteed memory or zero CPU -> false even while CPU is over guarantee.
			assert.False(t, q.IsOverGuaranteeFor(alloc.FromResourceList(corev1.ResourceList{
				corev1.ResourceMemory: resource.MustParse("2Gi"),
				corev1.ResourceCPU:    resource.MustParse("0"),
			})))
		})

		t.Run("guaranteed clamped to max", func(t *testing.T) {
			q := queue.NewQuota()
			q.SetMax(alloc.FromResourceList(corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("2"),
			}))
			q.SetGuaranteed(alloc.FromResourceList(corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("4"),
			}))

			// Used = 2 CPU == clamped guarantee (min(4, 2) = 2) -> false.
			q.AddPodIfNotPresent(newPodWithReq(corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("2"),
			}))
			assert.False(t, q.IsOverGuaranteeFor(alloc.FromResourceList(corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("1"),
			})))

			// Used = 3 CPU > clamped guarantee (2), even though 3 < raw guaranteed (4) -> true.
			q.AddPodIfNotPresent(newPodWithReq(corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("1"),
			}))
			assert.True(t, q.IsOverGuaranteeFor(alloc.FromResourceList(corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("1"),
			})))
		})
	})

	t.Run("concurrent read and write accessors", func(t *testing.T) {
		q := queue.NewQuota()
		pod := newPodWithReq(corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("1"),
			corev1.ResourceMemory: resource.MustParse("1Gi"),
		})
		res := alloc.FromResourceList(corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("4"),
			corev1.ResourceMemory: resource.MustParse("4Gi"),
		})

		var wg sync.WaitGroup
		wg.Go(func() {
			for range 200 {
				q.AddPodIfNotPresent(pod)
				q.SetMax(res)
				q.SetGuaranteed(res)
				q.DeletePodIfPresent(pod)
			}
		})
		wg.Go(func() {
			for range 200 {
				_ = q.Used().Equal(res)
				_ = q.Max().Equal(res)
				_ = q.Guaranteed().Equal(res)
			}
		})
		wg.Wait()
	})
}

func newPodWithReq(req corev1.ResourceList) *corev1.Pod {
	return &corev1.Pod{
		Name:      "pod-" + string(uuid.NewUUID()),
		Namespace: "default",
		UID:       uuid.NewUUID(),
		Spec: corev1.PodSpec{
			Resources: &corev1.ResourceRequirements{
				Requests: req,
			},
		},
	}
}
