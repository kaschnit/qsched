package workloadordersort

import (
	"cmp"
	"sync"
	"sync/atomic"

	"github.com/google/btree"
	"github.com/kaschnit/qsched/internal/podutil"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

const pendingIndexBTreeDegree = 16

type indexedPod struct {
	key              precedenceKey
	pod              *corev1.Pod
	lastClaimedEpoch uint64
}

type pendingBucket struct {
	key  precedenceKey
	pods *btree.BTreeG[*indexedPod]
	// exhaustedEpoch is set to the current releaseEpoch once every pod in the
	// bucket has been claimed in that epoch, letting subsequent ClaimBetter calls
	// skip the entire bucket in O(1) until a new pod enters it or the epoch advances.
	exhaustedEpoch uint64
	// cursor snapshots the last pod visited so draining a large bucket across
	// multiple ClaimBetter calls in the same epoch resumes in O(log K) instead
	// of rescanning already-claimed pods from the beginning.
	cursor indexedPod
}

// pendingIndex is an index of eligible pending pods for a scheduler profile.
// Pending pods are bucketed by their precedence in the scheduler queue. Each pending pod
// tracks its last claimed epoch to prevent repeatedly claiming pods in the same release epoch.
type pendingIndex struct {
	profileName string

	// releaseEpoch starts at 1 and increments whenever an assigned pod completes
	// or is deleted. Any pod with lastClaimedEpoch < releaseEpoch is
	// eligible to be claimed once in that epoch.
	releaseEpoch atomic.Uint64

	mu      sync.Mutex
	byUID   map[types.UID]*indexedPod
	buckets *btree.BTreeG[*pendingBucket]

	// Buffer to avoid reallocating to construct a bucket key.
	probe pendingBucket
}

func newPendingIndex(profileName string) *pendingIndex {
	idx := &pendingIndex{
		profileName: profileName,
		byUID:       make(map[types.UID]*indexedPod),
		buckets: btree.NewG(pendingIndexBTreeDegree, func(a, b *pendingBucket) bool {
			return comparePrecedenceKey(a.key, b.key) < 0
		}),
	}
	idx.releaseEpoch.Store(1)
	return idx
}

func (idx *pendingIndex) AdvanceEpoch() {
	idx.releaseEpoch.Add(1)
}

func (idx *pendingIndex) Upsert(pod *corev1.Pod) {
	idx.mu.Lock()
	defer idx.mu.Unlock()

	if !idx.isEligible(pod) {
		if pod != nil {
			idx.removeLocked(pod.UID)
		}
		return
	}

	key := podPrecedenceKey(pod)
	var entry *indexedPod
	if existing, exists := idx.byUID[pod.UID]; exists {
		if existing.key == key {
			// Refresh the stored pod pointer in place without resetting exhaustedEpoch
			// or cursor; routine status updates on already-tried pods must not reopen the bucket.
			existing.pod = pod
			return
		}
		idx.removeLocked(pod.UID)
		entry = existing
		entry.key = key
		entry.pod = pod
	} else {
		entry = &indexedPod{key: key, pod: pod}
	}

	bucket, ok := idx.buckets.Get(idx.bucketProbe(key))
	if !ok {
		bucket = &pendingBucket{
			key:  key,
			pods: btree.NewG(pendingIndexBTreeDegree, lessSameBucketPod),
		}
		idx.buckets.ReplaceOrInsert(bucket)
	}
	bucket.pods.ReplaceOrInsert(entry)
	bucket.exhaustedEpoch = 0
	if bucket.cursor.pod != nil && compareSameBucketPod(entry, &bucket.cursor) < 0 {
		bucket.cursor = indexedPod{}
	}
	idx.byUID[pod.UID] = entry
}

func (idx *pendingIndex) Forget(uid types.UID) {
	idx.mu.Lock()
	idx.removeLocked(uid)
	idx.mu.Unlock()
}

// ClaimBetter selects up to limit pending pods strictly preceding current that
// have not yet been claimed in the current release epoch, marks them as
// claimed in that epoch (or marks current if none are found), and returns them
// ordered by QueueSort precedence.
func (idx *pendingIndex) ClaimBetter(current *corev1.Pod, limit int) []*corev1.Pod {
	epoch := idx.releaseEpoch.Load()
	currentKey := podPrecedenceKey(current)

	idx.mu.Lock()
	defer idx.mu.Unlock()

	var selected []*corev1.Pod
	idx.buckets.AscendLessThan(idx.bucketProbe(currentKey), func(bucket *pendingBucket) bool {
		if bucket.exhaustedEpoch >= epoch {
			return true
		}

		stoppedEarly := false
		var lastVisited *indexedPod
		visit := func(cand *indexedPod) bool {
			lastVisited = cand
			if cand.pod.UID == current.UID || cand.lastClaimedEpoch >= epoch {
				return true
			}
			// Mark candidates at claim time so each pod can be claimed at most once
			// per epoch, preventing loops even if another plugin blocks it before PreFilter.
			cand.lastClaimedEpoch = epoch
			selected = append(selected, cand.pod)
			if len(selected) >= limit {
				stoppedEarly = true
				return false
			}
			return true
		}

		if bucket.cursor.pod != nil && bucket.cursor.lastClaimedEpoch == epoch {
			bucket.pods.AscendGreaterOrEqual(&bucket.cursor, visit)
		} else {
			bucket.pods.Ascend(visit)
		}

		if lastVisited != nil {
			bucket.cursor = *lastVisited
		}
		if !stoppedEarly {
			bucket.exhaustedEpoch = epoch
		}

		return len(selected) < limit
	})

	if len(selected) == 0 {
		if entry, ok := idx.byUID[current.UID]; ok {
			entry.lastClaimedEpoch = epoch
		}
		return nil
	}
	return selected
}

func (idx *pendingIndex) removeLocked(uid types.UID) {
	existing, exists := idx.byUID[uid]
	if !exists {
		return
	}
	delete(idx.byUID, uid)

	bucket, ok := idx.buckets.Get(idx.bucketProbe(existing.key))
	if !ok {
		return
	}
	bucket.pods.Delete(existing)
	if bucket.pods.Len() == 0 {
		idx.buckets.Delete(bucket)
	}
}

func (idx *pendingIndex) bucketProbe(key precedenceKey) *pendingBucket {
	idx.probe.key = key
	return &idx.probe
}

func (idx *pendingIndex) isEligible(pod *corev1.Pod) bool {
	return pod != nil &&
		pod.Spec.NodeName == "" &&
		pod.DeletionTimestamp == nil &&
		pod.Spec.SchedulerName == idx.profileName &&
		len(pod.Spec.SchedulingGates) == 0 &&
		!podutil.IsTerminalPhase(pod.Status.Phase)
}

func lessSameBucketPod(a, b *indexedPod) bool {
	return compareSameBucketPod(a, b) < 0
}

func compareSameBucketPod(a, b *indexedPod) int {
	if !a.pod.CreationTimestamp.Equal(&b.pod.CreationTimestamp) {
		if a.pod.CreationTimestamp.Before(&b.pod.CreationTimestamp) {
			return -1
		}
		return 1
	}
	if c := cmp.Compare(a.pod.Namespace, b.pod.Namespace); c != 0 {
		return c
	}
	if c := cmp.Compare(a.pod.Name, b.pod.Name); c != 0 {
		return c
	}
	return cmp.Compare(a.pod.UID, b.pod.UID)
}
