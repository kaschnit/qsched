package workloadordersort

import (
	"cmp"
	"iter"
	"sync"
	"sync/atomic"

	"github.com/kaschnit/qsched/internal/podutil"
	"github.com/kaschnit/qsched/internal/precedence"
	"github.com/kaschnit/qsched/internal/ptr"
	"github.com/tidwall/btree/v2"
	corev1 "k8s.io/api/core/v1"
	schedulingv1alpha3 "k8s.io/api/scheduling/v1alpha3"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/feature"
)

type indexedPod struct {
	prec             precedence.Value
	pod              *corev1.Pod
	lastClaimedEpoch uint64
}

type pendingBucket struct {
	prec precedence.Value
	pods *btree.Table[*indexedPod]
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
	fts         feature.Features
	resolver    precedence.Resolver

	// releaseEpoch starts at 1 and increments whenever an assigned pod completes
	// or is deleted. Any pod with lastClaimedEpoch < releaseEpoch is
	// eligible to be claimed once in that epoch.
	releaseEpoch atomic.Uint64

	mu sync.Mutex
	// byUID maps each indexed pending pod UID to its bucket entry.
	byUID map[types.UID]*indexedPod
	// buckets orders pending pods by precedence for ClaimBetter scans.
	buckets *btree.Table[*pendingBucket]
	// podsByPG maps each PodGroup to its eligible pending member pods for reindexing.
	podsByPG map[types.NamespacedName]map[types.UID]*corev1.Pod
	// pgByPodUID maps each member pod UID back to its PodGroup for O(1) removal from podsByPG.
	pgByPodUID map[types.UID]types.NamespacedName
	// parentCPGByPG maps each PodGroup to its parent CompositePodGroup for O(1) reparenting/cleanup.
	parentCPGByPG map[types.NamespacedName]types.NamespacedName
	// childPGsByCPG maps each CompositePodGroup to its direct child PodGroups.
	childPGsByCPG map[types.NamespacedName]map[types.NamespacedName]struct{}
	// parentCPGByCPG maps each CompositePodGroup to its parent CompositePodGroup for O(1) reparenting/cleanup.
	parentCPGByCPG map[types.NamespacedName]types.NamespacedName
	// childCPGsByCPG maps each CompositePodGroup to its direct child CompositePodGroups.
	childCPGsByCPG map[types.NamespacedName]map[types.NamespacedName]struct{}

	// Buffer to avoid reallocating to construct a bucket key.
	probe pendingBucket
}

func newPendingIndex(
	profileName string,
	fts feature.Features,
	resolver precedence.Resolver,
) *pendingIndex {
	idx := &pendingIndex{
		profileName:    profileName,
		fts:            fts,
		resolver:       resolver,
		byUID:          make(map[types.UID]*indexedPod),
		podsByPG:       make(map[types.NamespacedName]map[types.UID]*corev1.Pod),
		pgByPodUID:     make(map[types.UID]types.NamespacedName),
		parentCPGByPG:  make(map[types.NamespacedName]types.NamespacedName),
		childPGsByCPG:  make(map[types.NamespacedName]map[types.NamespacedName]struct{}),
		parentCPGByCPG: make(map[types.NamespacedName]types.NamespacedName),
		childCPGsByCPG: make(map[types.NamespacedName]map[types.NamespacedName]struct{}),
		buckets: btree.NewTableOptions(btree.TableOptions[*pendingBucket]{
			Compare: func(a, b *pendingBucket) int {
				return a.prec.Compare(b.prec)
			},
		}),
	}
	idx.releaseEpoch.Store(1)
	return idx
}

// ClaimBetter selects up to limit pending pods strictly preceding current that
// have not yet been claimed in the current release epoch, marks them as
// claimed in that epoch (or marks current if none are found), and returns them
// ordered by QueueSort precedence.
func (idx *pendingIndex) ClaimBetter(current *corev1.Pod, limit int) []*corev1.Pod {
	epoch := idx.releaseEpoch.Load()
	currentKey, ok := idx.resolver.Resolve(current)
	if !ok {
		return nil
	}

	idx.mu.Lock()
	defer idx.mu.Unlock()

	var selected []*corev1.Pod
	for bucket := range idx.buckets.All() {
		if bucket.prec.Compare(currentKey) >= 0 {
			break
		}
		if bucket.exhaustedEpoch >= epoch {
			continue
		}

		var seq iter.Seq[*indexedPod]
		if bucket.cursor.pod != nil && bucket.cursor.lastClaimedEpoch == epoch {
			seq = bucket.pods.Ascend(&bucket.cursor)
		} else {
			seq = bucket.pods.All()
		}

		stoppedEarly := false
		var lastVisited *indexedPod
		for cand := range seq {
			lastVisited = cand
			if cand.pod.UID == current.UID || cand.lastClaimedEpoch >= epoch {
				continue
			}
			// Mark candidates at claim time so each pod can be claimed at most once
			// per epoch, preventing loops even if another plugin blocks it before PreFilter.
			cand.lastClaimedEpoch = epoch
			selected = append(selected, cand.pod)
			if len(selected) >= limit {
				stoppedEarly = true
				break
			}
		}

		if lastVisited != nil {
			bucket.cursor = *lastVisited
		}
		if !stoppedEarly {
			bucket.exhaustedEpoch = epoch
		}

		if len(selected) >= limit {
			break
		}
	}

	if len(selected) == 0 {
		if entry, ok := idx.byUID[current.UID]; ok {
			entry.lastClaimedEpoch = epoch
		}
		return nil
	}
	return selected
}

func (idx *pendingIndex) AdvanceEpoch() {
	idx.releaseEpoch.Add(1)
}

func (idx *pendingIndex) UpsertPod(pod *corev1.Pod) {
	eligible := idx.isEligible(pod)

	idx.mu.Lock()
	defer idx.mu.Unlock()

	if !eligible {
		if pod != nil {
			idx.removeLocked(pod.UID)
			idx.untrackMemberLocked(pod.UID)
		}
		return
	}

	if idx.fts.EnableGenericWorkload {
		if pgName := podutil.GroupNameOf(pod); pgName != "" {
			idx.trackMemberLocked(pod, types.NamespacedName{Namespace: pod.Namespace, Name: pgName})
		} else {
			idx.untrackMemberLocked(pod.UID)
		}
	}

	idx.upsertResolvedLocked(pod)
}

func (idx *pendingIndex) DeletePod(uid types.UID) {
	idx.mu.Lock()
	idx.removeLocked(uid)
	idx.untrackMemberLocked(uid)
	idx.mu.Unlock()
}

func (idx *pendingIndex) UpsertPodGroup(pg *schedulingv1beta1.PodGroup) {
	if pg == nil {
		return
	}

	key := types.NamespacedName{Namespace: pg.Namespace, Name: pg.Name}

	idx.mu.Lock()
	defer idx.mu.Unlock()

	setParentLink(idx.parentCPGByPG, idx.childPGsByCPG, key, ptr.Deref(pg.Spec.ParentCompositePodGroupName))
	idx.reindexPodGroupLocked(key)
}

func (idx *pendingIndex) DeletePodGroup(pg *schedulingv1beta1.PodGroup) {
	if pg == nil {
		return
	}

	key := types.NamespacedName{Namespace: pg.Namespace, Name: pg.Name}

	idx.mu.Lock()
	defer idx.mu.Unlock()

	deleteParentLink(idx.parentCPGByPG, idx.childPGsByCPG, key)
	idx.reindexPodGroupLocked(key)
}

func (idx *pendingIndex) UpsertCompositePodGroup(cpg *schedulingv1alpha3.CompositePodGroup) {
	if cpg == nil {
		return
	}

	key := types.NamespacedName{Namespace: cpg.Namespace, Name: cpg.Name}

	idx.mu.Lock()
	defer idx.mu.Unlock()

	setParentLink(idx.parentCPGByCPG, idx.childCPGsByCPG, key, ptr.Deref(cpg.Spec.ParentCompositePodGroupName))
	idx.reindexCompositePodGroupLocked(key)
}

func (idx *pendingIndex) DeleteCompositePodGroup(cpg *schedulingv1alpha3.CompositePodGroup) {
	if cpg == nil {
		return
	}

	key := types.NamespacedName{Namespace: cpg.Namespace, Name: cpg.Name}

	idx.mu.Lock()
	defer idx.mu.Unlock()

	deleteParentLink(idx.parentCPGByCPG, idx.childCPGsByCPG, key)
	idx.reindexCompositePodGroupLocked(key)
}

func (idx *pendingIndex) upsertResolvedLocked(pod *corev1.Pod) {
	prec, ok := idx.resolver.Resolve(pod)
	if !ok {
		idx.removeLocked(pod.UID)
		return
	}
	idx.upsertWithPrecedenceLocked(pod, prec)
}

func (idx *pendingIndex) upsertWithPrecedenceLocked(pod *corev1.Pod, prec precedence.Value) {
	var entry *indexedPod
	if existing, exists := idx.byUID[pod.UID]; exists {
		if existing.prec == prec {
			// Refresh the stored pod pointer in place without resetting exhaustedEpoch
			// or cursor; routine status updates on already-tried pods must not reopen the bucket.
			existing.pod = pod
			return
		}
		idx.removeLocked(pod.UID)
		entry = existing
		entry.prec = prec
		entry.pod = pod
	} else {
		entry = &indexedPod{prec: prec, pod: pod}
	}

	bucket, ok := idx.buckets.Lookup(idx.bucketProbe(prec))
	if !ok {
		bucket = &pendingBucket{
			prec: prec,
			pods: btree.NewTableOptions(btree.TableOptions[*indexedPod]{
				Compare: compareSameBucketPod,
			}),
		}
		idx.buckets.Set(bucket)
	}
	bucket.pods.Set(entry)
	bucket.exhaustedEpoch = 0
	if bucket.cursor.pod != nil && compareSameBucketPod(entry, &bucket.cursor) < 0 {
		bucket.cursor = indexedPod{}
	}
	idx.byUID[pod.UID] = entry
}

func (idx *pendingIndex) reindexCompositePodGroupLocked(root types.NamespacedName) {
	visitedCPGs := sets.New[types.NamespacedName](root)

	// BFS the pod group tree.
	queue := []types.NamespacedName{root}
	for len(queue) > 0 {
		curr := queue[0]
		queue = queue[1:]

		for pgKey := range idx.childPGsByCPG[curr] {
			idx.reindexPodGroupLocked(pgKey)
		}
		for childCPG := range idx.childCPGsByCPG[curr] {
			if visitedCPGs.Has(childCPG) {
				continue
			}
			visitedCPGs.Insert(childCPG)
			queue = append(queue, childCPG)
		}
	}
}

func (idx *pendingIndex) reindexPodGroupLocked(key types.NamespacedName) {
	pods := idx.podsByPG[key]
	if len(pods) == 0 {
		return
	}

	prec, ok := idx.resolver.ResolvePodGroup(key.Namespace, key.Name)
	if !ok {
		for uid := range pods {
			idx.removeLocked(uid)
		}
		return
	}

	for _, pod := range pods {
		idx.upsertWithPrecedenceLocked(pod, prec)
	}
}

func setParentLink(
	parentByChild map[types.NamespacedName]types.NamespacedName,
	childrenByParent map[types.NamespacedName]map[types.NamespacedName]struct{},
	child types.NamespacedName,
	parentName string,
) {
	if parentName == "" {
		deleteParentLink(parentByChild, childrenByParent, child)
		return
	}
	newParent := types.NamespacedName{Namespace: child.Namespace, Name: parentName}
	if prevParent, exists := parentByChild[child]; exists {
		if prevParent == newParent {
			return
		}
		deleteParentLink(parentByChild, childrenByParent, child)
	}
	parentByChild[child] = newParent
	children := childrenByParent[newParent]
	if children == nil {
		children = make(map[types.NamespacedName]struct{})
		childrenByParent[newParent] = children
	}
	children[child] = struct{}{}
}

func deleteParentLink(
	parentByChild map[types.NamespacedName]types.NamespacedName,
	childrenByParent map[types.NamespacedName]map[types.NamespacedName]struct{},
	child types.NamespacedName,
) {
	parent, exists := parentByChild[child]
	if !exists {
		return
	}
	delete(parentByChild, child)
	if children := childrenByParent[parent]; children != nil {
		delete(children, child)
		if len(children) == 0 {
			delete(childrenByParent, parent)
		}
	}
}

func (idx *pendingIndex) trackMemberLocked(pod *corev1.Pod, key types.NamespacedName) {
	if prevKey, exists := idx.pgByPodUID[pod.UID]; exists && prevKey != key {
		idx.untrackMemberLocked(pod.UID)
	}
	pgPods := idx.podsByPG[key]
	if pgPods == nil {
		pgPods = make(map[types.UID]*corev1.Pod)
		idx.podsByPG[key] = pgPods
	}
	pgPods[pod.UID] = pod
	idx.pgByPodUID[pod.UID] = key
}

func (idx *pendingIndex) untrackMemberLocked(uid types.UID) {
	key, exists := idx.pgByPodUID[uid]
	if !exists {
		return
	}
	delete(idx.pgByPodUID, uid)
	if pods := idx.podsByPG[key]; pods != nil {
		delete(pods, uid)
		if len(pods) == 0 {
			delete(idx.podsByPG, key)
		}
	}
}

func (idx *pendingIndex) removeLocked(uid types.UID) {
	existing, exists := idx.byUID[uid]
	if !exists {
		return
	}
	delete(idx.byUID, uid)

	bucket, ok := idx.buckets.Lookup(idx.bucketProbe(existing.prec))
	if !ok {
		return
	}
	bucket.pods.Delete(existing)
	if bucket.pods.Len() == 0 {
		idx.buckets.Delete(bucket)
	}
}

func (idx *pendingIndex) bucketProbe(prec precedence.Value) *pendingBucket {
	idx.probe.prec = prec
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
