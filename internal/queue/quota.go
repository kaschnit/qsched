package queue

import (
	"fmt"
	"strings"
	"sync"

	"github.com/kaschnit/immut"
	"github.com/kaschnit/qsched/internal/alloc"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

// Quota tracks the max and available quota.
type Quota struct {
	// max is the max available resources in the quota.
	max alloc.Resources
	// guaranteed is the guaranteed resources in the quota.
	guaranteed alloc.Resources
	// used is the used resources.
	used alloc.Resources
	// podsByID are pods that currently contribute to quota.
	// Immutable map is used to make clones cheap and lock-free.
	podsByID immut.Map[types.UID, *corev1.Pod]

	lock sync.RWMutex
}

// NewQuota creates a new [Quota].
func NewQuota() *Quota {
	return &Quota{
		used:     make(alloc.Resources),
		podsByID: immut.NewMap[types.UID, *corev1.Pod](),
	}
}

// AddPodIfNotPresent adds the pod to the quota if it's not part of the quota.
func (q *Quota) AddPodIfNotPresent(pods ...*corev1.Pod) {
	if q == nil || len(pods) == 0 {
		return
	}

	q.lock.Lock()
	defer q.lock.Unlock()

	for _, pod := range pods {
		if pod == nil {
			continue
		}

		if _, exists := q.podsByID.Get(pod.UID); !exists {
			q.podsByID = q.podsByID.Set(pod.UID, pod)
			q.used.Add(alloc.PodRequest(pod))
		}
	}
}

// UpdatePodIfPresent updates the pod's resource accounting in the quota if it's part of the quota.
func (q *Quota) UpdatePodIfPresent(pods ...*corev1.Pod) {
	if q == nil || len(pods) == 0 {
		return
	}

	q.lock.Lock()
	defer q.lock.Unlock()

	for _, pod := range pods {
		if pod == nil {
			continue
		}

		if oldPod, exists := q.podsByID.Get(pod.UID); exists {
			oldReq := alloc.PodRequest(oldPod)
			newReq := alloc.PodRequest(pod)
			q.podsByID = q.podsByID.Set(pod.UID, pod)
			if !oldReq.Equal(newReq) {
				q.used.Sub(oldReq)
				q.used.Add(newReq)
			}
		}
	}
}

// DeletePodIfPresent removes the pod from the quota if it's part of the quota.
func (q *Quota) DeletePodIfPresent(pods ...*corev1.Pod) {
	if q == nil || len(pods) == 0 {
		return
	}

	q.lock.Lock()
	defer q.lock.Unlock()

	for _, pod := range pods {
		if pod == nil {
			continue
		}

		if oldPod, exists := q.podsByID.Get(pod.UID); exists {
			q.podsByID = q.podsByID.Delete(pod.UID)
			q.used.Sub(alloc.PodRequest(oldPod))
		}
	}
}

// DeletePodsFunc deletes the pods matching the predicate from the quota.
// The entire set of the quota's pods is iterated and checked against the predicate.
func (q *Quota) DeletePodsFunc(predicate func(*corev1.Pod) bool) {
	if q == nil || predicate == nil {
		return
	}

	var victims []*corev1.Pod

	q.lock.RLock()
	podsByID := q.podsByID
	q.lock.RUnlock()

	for otherPod := range podsByID.Values() {
		if predicate(otherPod) {
			victims = append(victims, otherPod)
		}
	}

	q.DeletePodIfPresent(victims...)
}

// Max gets a copy of the max quota.
func (q *Quota) Max() alloc.Resources {
	if q == nil {
		return nil
	}

	q.lock.RLock()
	defer q.lock.RUnlock()

	return q.max.Clone()
}

// SetMax sets the max quota to a copy of the provided max.
func (q *Quota) SetMax(max alloc.Resources) {
	if q == nil {
		return
	}

	q.lock.Lock()
	defer q.lock.Unlock()

	q.max = max.Clone()
}

// Guaranteed gets a copy of the guaranteed quota.
func (q *Quota) Guaranteed() alloc.Resources {
	if q == nil {
		return nil
	}

	q.lock.RLock()
	defer q.lock.RUnlock()

	return q.guaranteed.Clone()
}

// IsOverGuarantee returns true if any resource of q is above its guarantee.
// This does not use any of the values of request; it only uses the names of the
// resources specified by request to check used vs guaranteed for those named resources.
func (q *Quota) IsOverGuaranteeFor(request alloc.Resources) bool {
	if q == nil {
		return true
	}

	q.lock.RLock()
	defer q.lock.RUnlock()

	if len(q.guaranteed) == 0 {
		// No guarantee, check if any of the requested resource is used at all.
		// If anything is used, it's over its guarantee.
		for resName, reqQty := range request {
			if reqQty.IsZero() {
				continue
			}

			usedRes := q.used[resName]
			if !usedRes.IsZero() {
				return true
			}
		}

		return false
	} else {
		// Has some guarantee, check if over for the requested resources.
		for resName, reqQty := range request {
			if reqQty.IsZero() {
				continue
			}

			if guaranteedQty, ok := q.guaranteed[resName]; ok {
				// Guarantee>Max does not make sense; clamp the guarantee to the max before using it.
				if maxQty, hasMax := q.max[resName]; hasMax && maxQty.Cmp(guaranteedQty) < 0 {
					guaranteedQty = maxQty
				}
				// If any used quantity from the request is greater than the guarantee, it is over guarantee.
				if usedQty := q.used[resName]; usedQty.Cmp(guaranteedQty) > 0 {
					return true
				}
			}
		}

		return false
	}
}

// SetGuaranteed sets the guaranteed quota to a copy of the provided guaranteed.
func (q *Quota) SetGuaranteed(guaranteed alloc.Resources) {
	if q == nil {
		return
	}

	q.lock.Lock()
	defer q.lock.Unlock()

	q.guaranteed = guaranteed.Clone()
}

// Used gets a copy of the used quota.
func (q *Quota) Used() alloc.Resources {
	if q == nil {
		return nil
	}

	q.lock.RLock()
	defer q.lock.RUnlock()

	return q.used.Clone()
}

// ContainsPod returns true if the pod is counted towards the quota.
func (q *Quota) ContainsPod(pod *corev1.Pod) bool {
	if q == nil {
		return false
	}

	q.lock.RLock()
	defer q.lock.RUnlock()

	_, ok := q.podsByID.Get(pod.UID)
	return ok
}

// WouldPutOverMax returns true if request would put the quota over its max
// for any resource when added to the used amount.
func (q *Quota) WouldPutOverMax(request alloc.Resources) bool {
	if q == nil {
		// No max on q if q is nil.
		return false
	}

	q.lock.RLock()
	defer q.lock.RUnlock()

	for name, maxQty := range q.max {
		usedAfterAdd := q.used[name].DeepCopy()
		if reqQty, ok := request[name]; ok {
			usedAfterAdd.Add(reqQty)
		}
		if usedAfterAdd.Cmp(maxQty) > 0 {
			return true
		}
	}

	return false
}

// Clone clones the [Quota].
func (q *Quota) Clone() *Quota {
	if q == nil {
		return nil
	}

	q.lock.RLock()
	defer q.lock.RUnlock()

	return &Quota{
		podsByID:   q.podsByID, // immutable data structure
		max:        q.max.Clone(),
		guaranteed: q.guaranteed.Clone(),
		used:       q.used.Clone(),
	}
}

// String converts q to a string representation.
func (q *Quota) String() string {
	return q.Clone().stringNoLock()
}

func (q *Quota) stringNoLock() string {
	if q == nil {
		return "<nil>"
	}

	const maxPodSamples = 3
	podSamples := make([]string, 0, maxPodSamples)
	for pod := range q.podsByID.Values() {
		if len(podSamples) >= maxPodSamples {
			break
		}
		if pod != nil {
			podSamples = append(podSamples, fmt.Sprintf("%s/%s", pod.Namespace, pod.Name))
		}
	}

	var podsSummary string
	if q.podsByID.Len() == 0 {
		podsSummary = "[]"
	} else if q.podsByID.Len() <= maxPodSamples {
		podsSummary = fmt.Sprintf("[%s]", strings.Join(podSamples, ", "))
	} else {
		podsSummary = fmt.Sprintf("[%s, ... (+%d more)]", strings.Join(podSamples, ", "), q.podsByID.Len()-maxPodSamples)
	}

	return fmt.Sprintf("{Max: %s, Guaranteed: %s, Used: %s, Pods: %s}",
		q.max, q.guaranteed, q.used, podsSummary)
}
