//go:build unit

package workloadordersort

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"testing"

	configv1 "github.com/kaschnit/qsched/apis/config/v1"
	"github.com/kaschnit/qsched/apis/scheduling"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	schedulingv1alpha3 "k8s.io/api/scheduling/v1alpha3"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/events"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/feature"
)

type preFilterTestHandle struct {
	fwk.Handle
	factory   informers.SharedInformerFactory
	recorder  events.EventRecorderLogger
	activated []map[string]*corev1.Pod
}

func (h *preFilterTestHandle) SharedInformerFactory() informers.SharedInformerFactory {
	return h.factory
}

func (h *preFilterTestHandle) EventRecorder() events.EventRecorderLogger {
	return h.recorder
}

func (h *preFilterTestHandle) ProfileName() string {
	return "qsched"
}

func (h *preFilterTestHandle) Activate(_ klog.Logger, pods map[string]*corev1.Pod) {
	copied := make(map[string]*corev1.Pod, len(pods))
	maps.Copy(copied, pods)
	h.activated = append(h.activated, copied)
}

func pendingPod(name string, priority int32, order string) *corev1.Pod {
	pod := &corev1.Pod{
		Name:      name,
		Namespace: "default",
		UID:       types.UID(name + "-uid"),
		Spec: corev1.PodSpec{
			SchedulerName: "qsched",
			Priority:      new(priority),
		},
	}
	if order != "" {
		pod.Labels = map[string]string{scheduling.LabelKeyWorkloadOrder: order}
	}
	return pod
}

func rawPluginArgs(t *testing.T, args configv1.WorkloadOrderSortArgs) runtime.Object {
	t.Helper()
	raw, err := json.Marshal(&args)
	require.NoError(t, err)
	return &runtime.Unknown{Raw: raw}
}

func newSyncedPluginWithObjects(t *testing.T, args runtime.Object, fts feature.Features, objs ...runtime.Object) (*Plugin, *preFilterTestHandle, informers.SharedInformerFactory) {
	t.Helper()

	client := fake.NewSimpleClientset(objs...)
	factory := informers.NewSharedInformerFactory(client, 0)
	handle := &preFilterTestHandle{
		factory:  factory,
		recorder: events.NewFakeRecorder(10),
	}

	rawPlugin, err := NewPlugin(t.Context(), args, handle, fts)
	require.NoError(t, err)
	plugin, ok := rawPlugin.(*Plugin)
	require.True(t, ok)

	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	factory.Start(ctx.Done())
	factory.WaitForCacheSync(ctx.Done())
	if plugin.activator != nil {
		require.True(t, cache.WaitForCacheSync(ctx.Done(), plugin.activator.hasSynced))
	}

	return plugin, handle, factory
}

func newSyncedPlugin(t *testing.T, args runtime.Object, pods ...*corev1.Pod) (*Plugin, *preFilterTestHandle, informers.SharedInformerFactory) {
	t.Helper()

	objs := make([]runtime.Object, len(pods))
	for i, pod := range pods {
		objs[i] = pod
	}
	return newSyncedPluginWithObjects(t, args, feature.Features{}, objs...)
}

func TestPreFilterDisabledViaArgs(t *testing.T) {
	favored := pendingPod("favored", 50, "10")
	unfavored := pendingPod("unfavored", 50, "20")

	args := rawPluginArgs(t, configv1.WorkloadOrderSortArgs{
		PreFilterActivate: configv1.PreFilterActivateConfig{
			Enabled: new(false),
		},
	})
	plugin, handle, _ := newSyncedPlugin(t, args, favored, unfavored)

	res, status := plugin.PreFilter(t.Context(), nil, unfavored, nil)
	assert.Nil(t, res)
	assert.True(t, status.IsSuccess())
	assert.Empty(t, handle.activated)

	evts, err := plugin.EventsToRegister(t.Context())
	require.NoError(t, err)
	assert.Empty(t, evts)
}

func TestNewRejectsNonPositiveMaxPodsToActivate(t *testing.T) {
	factory := informers.NewSharedInformerFactory(fake.NewSimpleClientset(), 0)
	handle := &preFilterTestHandle{
		factory:  factory,
		recorder: events.NewFakeRecorder(10),
	}

	args := rawPluginArgs(t, configv1.WorkloadOrderSortArgs{
		PreFilterActivate: configv1.PreFilterActivateConfig{
			MaxPodsToActivate: new(int32(0)),
		},
	})
	_, err := NewPlugin(t.Context(), args, handle, feature.Features{})
	require.ErrorContains(t, err, "maxPodsToActivate must be positive")
}

func TestPreFilterYieldsActivatesOncePerEpochAndReactsToRelease(t *testing.T) {
	favored := pendingPod("favored", 50, "10")
	unfavored := pendingPod("unfavored", 50, "20")
	gated := pendingPod("gated", 50, "5")
	gated.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: "wait"}}

	running := pendingPod("running", 50, "1")
	running.Spec.NodeName = "node-1"

	plugin, handle, _ := newSyncedPlugin(t, nil, favored, unfavored, gated, running)

	// Unfavored pod yields and activates favored (skipping gated and already-bound pods) + itself.
	_, status := plugin.PreFilter(t.Context(), nil, unfavored, nil)
	require.Equal(t, fwk.UnschedulableAndUnresolvable, status.Code())
	assert.Equal(t, yieldPreFilterMessage, status.Message())
	require.Len(t, handle.activated, 1)
	assert.ElementsMatch(t, []string{"default/favored", "default/unfavored"}, slices.Collect(maps.Keys(handle.activated[0])))

	// Second PreFilter for unfavored in the same epoch does NOT re-activate favored,
	// even if favored never reached PreFilter (loop-prevention guarantee).
	_, status = plugin.PreFilter(t.Context(), nil, unfavored, nil)
	assert.True(t, status.IsSuccess())
	assert.Len(t, handle.activated, 1)

	// Deleting an assigned pod bumps releaseEpoch, allowing favored to be activated again.
	plugin.activator.onPodDelete(cache.DeletedObject[*corev1.Pod]{OptionalObj: running})
	_, status = plugin.PreFilter(t.Context(), nil, unfavored, nil)
	require.Equal(t, fwk.UnschedulableAndUnresolvable, status.Code())
	require.Len(t, handle.activated, 2)
	assert.ElementsMatch(t, []string{"default/favored", "default/unfavored"}, slices.Collect(maps.Keys(handle.activated[1])))
}

func TestPreFilterRespectsMaxPodsToActivateAndPrecedenceOrder(t *testing.T) {
	p1 := pendingPod("p1", 50, "1")
	p2 := pendingPod("p2", 50, "2")
	p3 := pendingPod("p3", 50, "3")
	unfavored := pendingPod("unfavored", 50, "10")

	args := rawPluginArgs(t, configv1.WorkloadOrderSortArgs{
		PreFilterActivate: configv1.PreFilterActivateConfig{
			MaxPodsToActivate: new(int32(2)),
		},
	})
	plugin, handle, _ := newSyncedPlugin(t, args, p3, p1, p2, unfavored)

	_, status := plugin.PreFilter(t.Context(), nil, unfavored, nil)
	require.Equal(t, fwk.UnschedulableAndUnresolvable, status.Code())
	require.Len(t, handle.activated, 1)
	assert.ElementsMatch(t, []string{"default/p1", "default/p2", "default/unfavored"}, slices.Collect(maps.Keys(handle.activated[0])))
}

func TestPreFilterIndexExhaustionReopensOnNewPodNotStatusUpdate(t *testing.T) {
	favored := pendingPod("favored", 50, "10")
	unfavored := pendingPod("unfavored", 50, "20")

	plugin, handle, _ := newSyncedPlugin(t, nil, favored, unfavored)

	// First call activates favored and marks the (50, 10) bucket exhausted for epoch 1.
	_, status := plugin.PreFilter(t.Context(), nil, unfavored, nil)
	require.Equal(t, fwk.UnschedulableAndUnresolvable, status.Code())
	require.Len(t, handle.activated, 1)

	// Routine status update on favored (same precedence key) must NOT reopen the bucket.
	favoredStatusUpdate := favored.DeepCopy()
	favoredStatusUpdate.Status.Conditions = []corev1.PodCondition{{
		Type:   corev1.PodScheduled,
		Status: corev1.ConditionFalse,
		Reason: corev1.PodReasonUnschedulable,
	}}
	plugin.activator.onPodUpdate(favored, favoredStatusUpdate)

	_, status = plugin.PreFilter(t.Context(), nil, unfavored, nil)
	assert.True(t, status.IsSuccess())
	assert.Len(t, handle.activated, 1)

	// A new pod arriving in the (50, 10) bucket reopens it and gets activated.
	newFavored := pendingPod("favored-2", 50, "10")
	plugin.activator.onPodAdd(newFavored)

	_, status = plugin.PreFilter(t.Context(), nil, unfavored, nil)
	require.Equal(t, fwk.UnschedulableAndUnresolvable, status.Code())
	require.Len(t, handle.activated, 2)
	assert.ElementsMatch(t, []string{"default/favored-2", "default/unfavored"}, slices.Collect(maps.Keys(handle.activated[1])))
}

func TestPreFilterIndexTracksLabelMoveAndBindCleanup(t *testing.T) {
	podA := pendingPod("pod-a", 50, "30")
	unfavored := pendingPod("unfavored", 50, "20")

	plugin, handle, _ := newSyncedPlugin(t, nil, podA, unfavored)

	// Initially pod-a has lower precedence than unfavored, so unfavored proceeds.
	_, status := plugin.PreFilter(t.Context(), nil, unfavored, nil)
	assert.True(t, status.IsSuccess())
	assert.Empty(t, handle.activated)

	// Updating pod-a's workload-order to 5 moves it ahead of unfavored.
	podAPromoted := podA.DeepCopy()
	podAPromoted.Labels[scheduling.LabelKeyWorkloadOrder] = "5"
	plugin.activator.onPodUpdate(podA, podAPromoted)

	_, status = plugin.PreFilter(t.Context(), nil, unfavored, nil)
	require.Equal(t, fwk.UnschedulableAndUnresolvable, status.Code())
	require.Len(t, handle.activated, 1)
	assert.ElementsMatch(t, []string{"default/pod-a", "default/unfavored"}, slices.Collect(maps.Keys(handle.activated[0])))

	// Binding pod-a removes it from the pending index.
	podABound := podAPromoted.DeepCopy()
	podABound.Spec.NodeName = "node-1"
	plugin.activator.onPodUpdate(podAPromoted, podABound)

	plugin.activator.pending.mu.Lock()
	_, inIndex := plugin.activator.pending.byUID[podA.UID]
	plugin.activator.pending.mu.Unlock()
	assert.False(t, inIndex)
}

func TestPreFilterIndexBucketCursorDrainsAndRewindsOnEarlierArrival(t *testing.T) {
	// All three pods share the same precedence bucket (priority=50, order=10),
	// ordered by Name: p1 < p2 < p3.
	p1 := pendingPod("p1", 50, "10")
	p2 := pendingPod("p2", 50, "10")
	p3 := pendingPod("p3", 50, "10")
	unfavored := pendingPod("unfavored", 50, "20")

	args := rawPluginArgs(t, configv1.WorkloadOrderSortArgs{
		PreFilterActivate: configv1.PreFilterActivateConfig{
			MaxPodsToActivate: new(int32(2)),
		},
	})
	plugin, handle, _ := newSyncedPlugin(t, args, p3, p1, p2, unfavored)

	// First call claims p1, p2 and parks the bucket cursor at p2.
	_, status := plugin.PreFilter(t.Context(), nil, unfavored, nil)
	require.Equal(t, fwk.UnschedulableAndUnresolvable, status.Code())
	require.Len(t, handle.activated, 1)
	assert.ElementsMatch(t, []string{"default/p1", "default/p2", "default/unfavored"}, slices.Collect(maps.Keys(handle.activated[0])))

	// Second call resumes from the cursor and claims p3, exhausting the bucket.
	_, status = plugin.PreFilter(t.Context(), nil, unfavored, nil)
	require.Equal(t, fwk.UnschedulableAndUnresolvable, status.Code())
	require.Len(t, handle.activated, 2)
	assert.ElementsMatch(t, []string{"default/p3", "default/unfavored"}, slices.Collect(maps.Keys(handle.activated[1])))

	// Third call sees the bucket is exhausted and lets unfavored proceed.
	_, status = plugin.PreFilter(t.Context(), nil, unfavored, nil)
	assert.True(t, status.IsSuccess())
	assert.Len(t, handle.activated, 2)

	// A new pod sorting ahead of the cursor (p0 < p3) rewinds the cursor and gets claimed.
	p0 := pendingPod("p0", 50, "10")
	plugin.activator.onPodAdd(p0)

	_, status = plugin.PreFilter(t.Context(), nil, unfavored, nil)
	require.Equal(t, fwk.UnschedulableAndUnresolvable, status.Code())
	require.Len(t, handle.activated, 3)
	assert.ElementsMatch(t, []string{"default/p0", "default/unfavored"}, slices.Collect(maps.Keys(handle.activated[2])))
}

func TestPreFilterAndSignPodResolvePodGroupPrecedence(t *testing.T) {
	pg := &schedulingv1beta1.PodGroup{
		Name:      "pg-favored",
		Namespace: "default",
		Labels:    map[string]string{scheduling.LabelKeyWorkloadOrder: "0010"},
		Spec: schedulingv1beta1.PodGroupSpec{
			Priority: new(int32(50)),
		},
	}
	// Member pod intentionally has no workload-order label and a different pod priority.
	member := pendingPod("member-1", 10, "")
	member.Spec.SchedulingGroup = &corev1.PodSchedulingGroup{PodGroupName: new("pg-favored")}
	standalone := pendingPod("standalone", 50, "20")

	fts := feature.Features{EnableGenericWorkload: true}
	plugin, handle, factory := newSyncedPluginWithObjects(t, nil, fts, pg, member, standalone)

	// SignPod uses the PodGroup's normalized workload order.
	frags, status := plugin.SignPod(t.Context(), member)
	require.True(t, status.IsSuccess())
	require.Len(t, frags, 1)
	assert.Equal(t, "10", frags[0].Value)

	// Member pod (effective priority=50, order=10) does NOT yield to standalone (50, 20).
	_, status = plugin.PreFilter(t.Context(), nil, member, nil)
	assert.True(t, status.IsSuccess())
	assert.Empty(t, handle.activated)

	// Standalone pod (50, 20) yields to and activates member pod (50, 10) after epoch advance.
	plugin.activator.pending.AdvanceEpoch()
	_, status = plugin.PreFilter(t.Context(), nil, standalone, nil)
	require.Equal(t, fwk.UnschedulableAndUnresolvable, status.Code())
	require.Len(t, handle.activated, 1)
	assert.ElementsMatch(t, []string{"default/member-1", "default/standalone"}, slices.Collect(maps.Keys(handle.activated[0])))

	// Updating the PodGroup's workload-order to 30 demotes member below standalone.
	pgDemoted := pg.DeepCopy()
	pgDemoted.Labels[scheduling.LabelKeyWorkloadOrder] = "30"
	require.NoError(t, factory.Scheduling().V1beta1().PodGroups().Informer().GetIndexer().Update(pgDemoted))
	plugin.activator.onPodGroupUpdate(pg, pgDemoted)

	plugin.activator.pending.AdvanceEpoch()
	_, status = plugin.PreFilter(t.Context(), nil, standalone, nil)
	assert.True(t, status.IsSuccess())
	assert.Len(t, handle.activated, 1)
}

func TestPreFilterAndSignPodResolveCompositePodGroupPrecedence(t *testing.T) {
	rootCPG := &schedulingv1alpha3.CompositePodGroup{
		Name:      "cpg-root",
		Namespace: "default",
		Labels:    map[string]string{scheduling.LabelKeyWorkloadOrder: "5"},
		Spec: schedulingv1alpha3.CompositePodGroupSpec{
			Priority: new(int32(50)),
		},
	}
	childPG := &schedulingv1beta1.PodGroup{
		Name:      "pg-child",
		Namespace: "default",
		Labels:    map[string]string{scheduling.LabelKeyWorkloadOrder: "99"},
		Spec: schedulingv1beta1.PodGroupSpec{
			ParentCompositePodGroupName: new("cpg-root"),
			Priority:                    new(int32(10)),
		},
	}
	member := pendingPod("cpg-member", 10, "")
	member.Spec.SchedulingGroup = &corev1.PodSchedulingGroup{PodGroupName: new("pg-child")}
	standalone := pendingPod("standalone", 50, "20")

	fts := feature.Features{
		EnableGenericWorkload:   true,
		EnableCompositePodGroup: true,
	}
	plugin, handle, _ := newSyncedPluginWithObjects(t, nil, fts, rootCPG, childPG, member, standalone)

	frags, status := plugin.SignPod(t.Context(), member)
	require.True(t, status.IsSuccess())
	require.Len(t, frags, 1)
	assert.Equal(t, "5", frags[0].Value)

	// Standalone (50, 20) yields to and activates cpg-member (root CPG priority=50, order=5).
	_, status = plugin.PreFilter(t.Context(), nil, standalone, nil)
	require.Equal(t, fwk.UnschedulableAndUnresolvable, status.Code())
	require.Len(t, handle.activated, 1)
	assert.ElementsMatch(t, []string{"default/cpg-member", "default/standalone"}, slices.Collect(maps.Keys(handle.activated[0])))
}

func TestPreFilterNestedCompositePodGroupReindex(t *testing.T) {
	rootCPG := &schedulingv1alpha3.CompositePodGroup{
		Name:      "cpg-root",
		Namespace: "default",
		Labels:    map[string]string{scheduling.LabelKeyWorkloadOrder: "30"},
		Spec: schedulingv1alpha3.CompositePodGroupSpec{
			Priority: new(int32(50)),
		},
	}
	midCPG := &schedulingv1alpha3.CompositePodGroup{
		Name:      "cpg-mid",
		Namespace: "default",
		Spec: schedulingv1alpha3.CompositePodGroupSpec{
			ParentCompositePodGroupName: new("cpg-root"),
			Priority:                    new(int32(10)),
		},
	}
	childPG := &schedulingv1beta1.PodGroup{
		Name:      "pg-child",
		Namespace: "default",
		Spec: schedulingv1beta1.PodGroupSpec{
			ParentCompositePodGroupName: new("cpg-mid"),
			Priority:                    new(int32(10)),
		},
	}
	member := pendingPod("cpg-member", 10, "")
	member.Spec.SchedulingGroup = &corev1.PodSchedulingGroup{PodGroupName: new("pg-child")}
	standalone := pendingPod("standalone", 50, "20")

	fts := feature.Features{
		EnableGenericWorkload:   true,
		EnableCompositePodGroup: true,
	}
	plugin, handle, factory := newSyncedPluginWithObjects(t, nil, fts, rootCPG, midCPG, childPG, member, standalone)
	cpgIndexer := factory.Scheduling().V1alpha3().CompositePodGroups().Informer().GetIndexer()

	// Initially root CPG is (50, 30), so standalone (50, 20) does not yield.
	_, status := plugin.PreFilter(t.Context(), nil, standalone, nil)
	assert.True(t, status.IsSuccess())
	assert.Empty(t, handle.activated)

	// Promoting root CPG to (50, 5) reindexes nested descendant cpg-member.
	rootPromoted := rootCPG.DeepCopy()
	rootPromoted.Labels[scheduling.LabelKeyWorkloadOrder] = "5"
	require.NoError(t, cpgIndexer.Update(rootPromoted))
	plugin.activator.onCompositePodGroupUpdate(rootCPG, rootPromoted)

	plugin.activator.pending.AdvanceEpoch()
	_, status = plugin.PreFilter(t.Context(), nil, standalone, nil)
	require.Equal(t, fwk.UnschedulableAndUnresolvable, status.Code())
	require.Len(t, handle.activated, 1)
	assert.ElementsMatch(t, []string{"default/cpg-member", "default/standalone"}, slices.Collect(maps.Keys(handle.activated[0])))

	// Deleting root CPG removes descendant cpg-member from the index.
	require.NoError(t, cpgIndexer.Delete(rootPromoted))
	plugin.activator.onCompositePodGroupDelete(cache.DeletedObject[*schedulingv1alpha3.CompositePodGroup]{
		OptionalObj: rootPromoted,
	})

	plugin.activator.pending.AdvanceEpoch()
	_, status = plugin.PreFilter(t.Context(), nil, standalone, nil)
	assert.True(t, status.IsSuccess())
	assert.Len(t, handle.activated, 1)
}

func TestPreFilterOutOfOrderPodGroupAndCPGArrivalAndPodGroupDelete(t *testing.T) {
	// Member pod arrives before its PodGroup and parent CompositePodGroup exist.
	member := pendingPod("late-member", 10, "")
	member.Spec.SchedulingGroup = &corev1.PodSchedulingGroup{PodGroupName: new("pg-late")}
	standalone := pendingPod("standalone", 50, "20")

	fts := feature.Features{
		EnableGenericWorkload:   true,
		EnableCompositePodGroup: true,
	}
	plugin, handle, factory := newSyncedPluginWithObjects(t, nil, fts, member, standalone)
	pgIndexer := factory.Scheduling().V1beta1().PodGroups().Informer().GetIndexer()
	cpgIndexer := factory.Scheduling().V1alpha3().CompositePodGroups().Informer().GetIndexer()

	// Unresolved member pod signs as "" and does not trigger yielding.
	frags, status := plugin.SignPod(t.Context(), member)
	require.True(t, status.IsSuccess())
	assert.Equal(t, "", frags[0].Value)

	_, status = plugin.PreFilter(t.Context(), nil, standalone, nil)
	assert.True(t, status.IsSuccess())
	assert.Empty(t, handle.activated)

	// PodGroup arrives referencing a still-missing parent CPG: member stays unindexed.
	pg := &schedulingv1beta1.PodGroup{
		Name:      "pg-late",
		Namespace: "default",
		Spec: schedulingv1beta1.PodGroupSpec{
			ParentCompositePodGroupName: new("cpg-late"),
			Priority:                    new(int32(50)),
		},
	}
	require.NoError(t, pgIndexer.Add(pg))
	plugin.activator.onPodGroupAdd(pg)

	plugin.activator.pending.AdvanceEpoch()
	_, status = plugin.PreFilter(t.Context(), nil, standalone, nil)
	assert.True(t, status.IsSuccess())
	assert.Empty(t, handle.activated)

	// Parent CPG arrives: member becomes resolvable and standalone yields to it.
	cpg := &schedulingv1alpha3.CompositePodGroup{
		Name:      "cpg-late",
		Namespace: "default",
		Labels:    map[string]string{scheduling.LabelKeyWorkloadOrder: "5"},
		Spec:      schedulingv1alpha3.CompositePodGroupSpec{Priority: new(int32(50))},
	}
	require.NoError(t, cpgIndexer.Add(cpg))
	plugin.activator.onCompositePodGroupAdd(cpg)

	plugin.activator.pending.AdvanceEpoch()
	_, status = plugin.PreFilter(t.Context(), nil, standalone, nil)
	require.Equal(t, fwk.UnschedulableAndUnresolvable, status.Code())
	require.Len(t, handle.activated, 1)
	assert.ElementsMatch(t, []string{"default/late-member", "default/standalone"}, slices.Collect(maps.Keys(handle.activated[0])))

	// Deleting the PodGroup removes member from the index.
	require.NoError(t, pgIndexer.Delete(pg))
	plugin.activator.onPodGroupDelete(cache.DeletedObject[*schedulingv1beta1.PodGroup]{OptionalObj: pg})

	plugin.activator.pending.AdvanceEpoch()
	_, status = plugin.PreFilter(t.Context(), nil, standalone, nil)
	assert.True(t, status.IsSuccess())
	assert.Len(t, handle.activated, 1)
}

func TestPreFilterPodGroupAndCompositePodGroupReparenting(t *testing.T) {
	cpgLow := &schedulingv1alpha3.CompositePodGroup{
		Name:      "cpg-low",
		Namespace: "default",
		Labels:    map[string]string{scheduling.LabelKeyWorkloadOrder: "30"},
		Spec:      schedulingv1alpha3.CompositePodGroupSpec{Priority: new(int32(50))},
	}
	cpgHigh := &schedulingv1alpha3.CompositePodGroup{
		Name:      "cpg-high",
		Namespace: "default",
		Labels:    map[string]string{scheduling.LabelKeyWorkloadOrder: "5"},
		Spec:      schedulingv1alpha3.CompositePodGroupSpec{Priority: new(int32(50))},
	}
	pg := &schedulingv1beta1.PodGroup{
		Name:      "pg-reparent",
		Namespace: "default",
		Labels:    map[string]string{scheduling.LabelKeyWorkloadOrder: "10"},
		Spec: schedulingv1beta1.PodGroupSpec{
			ParentCompositePodGroupName: new("cpg-low"),
			Priority:                    new(int32(50)),
		},
	}
	member := pendingPod("reparent-member", 10, "")
	member.Spec.SchedulingGroup = &corev1.PodSchedulingGroup{PodGroupName: new("pg-reparent")}
	standalone := pendingPod("standalone", 50, "20")

	fts := feature.Features{
		EnableGenericWorkload:   true,
		EnableCompositePodGroup: true,
	}
	plugin, handle, factory := newSyncedPluginWithObjects(t, nil, fts, cpgLow, cpgHigh, pg, member, standalone)
	pgIndexer := factory.Scheduling().V1beta1().PodGroups().Informer().GetIndexer()
	cpgIndexer := factory.Scheduling().V1alpha3().CompositePodGroups().Informer().GetIndexer()

	// Under cpg-low (50, 30), standalone (50, 20) does not yield.
	_, status := plugin.PreFilter(t.Context(), nil, standalone, nil)
	assert.True(t, status.IsSuccess())
	assert.Empty(t, handle.activated)

	// Reparent pg to cpg-high (50, 5): standalone now yields to member.
	pgMoved := pg.DeepCopy()
	pgMoved.Spec.ParentCompositePodGroupName = new("cpg-high")
	require.NoError(t, pgIndexer.Update(pgMoved))
	plugin.activator.onPodGroupUpdate(pg, pgMoved)

	plugin.activator.pending.AdvanceEpoch()
	_, status = plugin.PreFilter(t.Context(), nil, standalone, nil)
	require.Equal(t, fwk.UnschedulableAndUnresolvable, status.Code())
	require.Len(t, handle.activated, 1)

	// Updating old parent cpg-low does not affect member (still under cpg-high).
	cpgLowPromoted := cpgLow.DeepCopy()
	cpgLowPromoted.Labels[scheduling.LabelKeyWorkloadOrder] = "99"
	require.NoError(t, cpgIndexer.Update(cpgLowPromoted))
	plugin.activator.onCompositePodGroupUpdate(cpgLow, cpgLowPromoted)

	// Detach pg from cpg-high (nil parent): pg uses its own (50, 10), still ahead of standalone (50, 20).
	pgDetached := pgMoved.DeepCopy()
	pgDetached.Spec.ParentCompositePodGroupName = nil
	require.NoError(t, pgIndexer.Update(pgDetached))
	plugin.activator.onPodGroupUpdate(pgMoved, pgDetached)

	// Deleting cpg-high does not evict member now that pg is detached.
	require.NoError(t, cpgIndexer.Delete(cpgHigh))
	plugin.activator.onCompositePodGroupDelete(cache.DeletedObject[*schedulingv1alpha3.CompositePodGroup]{OptionalObj: cpgHigh})

	plugin.activator.pending.AdvanceEpoch()
	_, status = plugin.PreFilter(t.Context(), nil, standalone, nil)
	require.Equal(t, fwk.UnschedulableAndUnresolvable, status.Code())
	require.Len(t, handle.activated, 2)
}

func TestPreFilterNoOpPodGroupAndCPGStatusUpdatesDoNotReopenExhaustedBucket(t *testing.T) {
	cpg := &schedulingv1alpha3.CompositePodGroup{
		Name:      "cpg-root",
		Namespace: "default",
		Labels:    map[string]string{scheduling.LabelKeyWorkloadOrder: "5"},
		Spec:      schedulingv1alpha3.CompositePodGroupSpec{Priority: new(int32(50))},
	}
	pg := &schedulingv1beta1.PodGroup{
		Name:      "pg-child",
		Namespace: "default",
		Spec: schedulingv1beta1.PodGroupSpec{
			ParentCompositePodGroupName: new("cpg-root"),
			Priority:                    new(int32(10)),
		},
	}
	member := pendingPod("member", 10, "")
	member.Spec.SchedulingGroup = &corev1.PodSchedulingGroup{PodGroupName: new("pg-child")}
	standalone := pendingPod("standalone", 50, "20")

	fts := feature.Features{
		EnableGenericWorkload:   true,
		EnableCompositePodGroup: true,
	}
	plugin, handle, _ := newSyncedPluginWithObjects(t, nil, fts, cpg, pg, member, standalone)

	// First PreFilter claims member and exhausts its bucket for this epoch.
	_, status := plugin.PreFilter(t.Context(), nil, standalone, nil)
	require.Equal(t, fwk.UnschedulableAndUnresolvable, status.Code())
	require.Len(t, handle.activated, 1)

	// Routine annotation/status updates on PG and CPG must not reopen the exhausted bucket.
	pgStatusUpdate := pg.DeepCopy()
	pgStatusUpdate.Annotations = map[string]string{"status-tick": "1"}
	plugin.activator.onPodGroupUpdate(pg, pgStatusUpdate)

	cpgStatusUpdate := cpg.DeepCopy()
	cpgStatusUpdate.Annotations = map[string]string{"status-tick": "1"}
	plugin.activator.onCompositePodGroupUpdate(cpg, cpgStatusUpdate)

	_, status = plugin.PreFilter(t.Context(), nil, standalone, nil)
	assert.True(t, status.IsSuccess())
	assert.Len(t, handle.activated, 1)
}

func TestPreFilterFeatureGateFallbacks(t *testing.T) {
	t.Run("GenericWorkload disabled falls back to pod precedence", func(t *testing.T) {
		// Pod references a PodGroup, but GenericWorkload is disabled so pod's own (50, 5) is used.
		member := pendingPod("member-fallback", 50, "5")
		member.Spec.SchedulingGroup = &corev1.PodSchedulingGroup{PodGroupName: new("nonexistent-pg")}
		standalone := pendingPod("standalone", 50, "20")

		plugin, handle, _ := newSyncedPluginWithObjects(t, nil, feature.Features{}, member, standalone)

		frags, status := plugin.SignPod(t.Context(), member)
		require.True(t, status.IsSuccess())
		assert.Equal(t, "5", frags[0].Value)

		_, status = plugin.PreFilter(t.Context(), nil, standalone, nil)
		require.Equal(t, fwk.UnschedulableAndUnresolvable, status.Code())
		require.Len(t, handle.activated, 1)
		assert.ElementsMatch(t, []string{"default/member-fallback", "default/standalone"}, slices.Collect(maps.Keys(handle.activated[0])))
	})

	t.Run("CompositePodGroup disabled uses PodGroup precedence without walking parent CPG", func(t *testing.T) {
		pg := &schedulingv1beta1.PodGroup{
			Name:      "pg-with-parent",
			Namespace: "default",
			Labels:    map[string]string{scheduling.LabelKeyWorkloadOrder: "5"},
			Spec: schedulingv1beta1.PodGroupSpec{
				ParentCompositePodGroupName: new("nonexistent-cpg"),
				Priority:                    new(int32(50)),
			},
		}
		member := pendingPod("pg-member", 10, "")
		member.Spec.SchedulingGroup = &corev1.PodSchedulingGroup{PodGroupName: new("pg-with-parent")}
		standalone := pendingPod("standalone", 50, "20")

		fts := feature.Features{
			EnableGenericWorkload:   true,
			EnableCompositePodGroup: false,
		}
		plugin, handle, _ := newSyncedPluginWithObjects(t, nil, fts, pg, member, standalone)

		frags, status := plugin.SignPod(t.Context(), member)
		require.True(t, status.IsSuccess())
		assert.Equal(t, "5", frags[0].Value)

		_, status = plugin.PreFilter(t.Context(), nil, standalone, nil)
		require.Equal(t, fwk.UnschedulableAndUnresolvable, status.Code())
		require.Len(t, handle.activated, 1)
		assert.ElementsMatch(t, []string{"default/pg-member", "default/standalone"}, slices.Collect(maps.Keys(handle.activated[0])))
	})
}

func TestPreFilterAndSignPodInvalidPodGroupWorkloadOrder(t *testing.T) {
	// Invalid workload-order label on PodGroup is treated as unordered at PodGroup's priority (100).
	pg := &schedulingv1beta1.PodGroup{
		Name:      "pg-invalid-order",
		Namespace: "default",
		Labels:    map[string]string{scheduling.LabelKeyWorkloadOrder: "invalid"},
		Spec:      schedulingv1beta1.PodGroupSpec{Priority: new(int32(100))},
	}
	member := pendingPod("member-invalid-order", 10, "")
	member.Spec.SchedulingGroup = &corev1.PodSchedulingGroup{PodGroupName: new("pg-invalid-order")}
	lowerPriority := pendingPod("lower-prio", 50, "1")

	fts := feature.Features{EnableGenericWorkload: true}
	plugin, handle, _ := newSyncedPluginWithObjects(t, nil, fts, pg, member, lowerPriority)

	frags, status := plugin.SignPod(t.Context(), member)
	require.True(t, status.IsSuccess())
	assert.Equal(t, "", frags[0].Value)

	// Lower-priority pod (50, 1) still yields to member (100, unordered).
	_, status = plugin.PreFilter(t.Context(), nil, lowerPriority, nil)
	require.Equal(t, fwk.UnschedulableAndUnresolvable, status.Code())
	require.Len(t, handle.activated, 1)
	assert.ElementsMatch(t, []string{"default/member-invalid-order", "default/lower-prio"}, slices.Collect(maps.Keys(handle.activated[0])))
}
