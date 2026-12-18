//go:build unit

package queue_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/kaschnit/qsched/apis/scheduling"
	schedv1 "github.com/kaschnit/qsched/apis/scheduling/v1"
	schedfake "github.com/kaschnit/qsched/client/clientset/scheduling/fake"
	schedinformers "github.com/kaschnit/qsched/client/informers/externalversions"
	"github.com/kaschnit/qsched/internal/alloc"
	"github.com/kaschnit/qsched/internal/queue"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/informers"
	k8sfake "k8s.io/client-go/kubernetes/fake"
)

type recordingQueuePatcher struct {
	mu      sync.Mutex
	patches []schedv1.Queue
	errFn   func(call int) error
	calls   int
}

func (r *recordingQueuePatcher) Patch(
	_ context.Context,
	name string,
	_ types.PatchType,
	data []byte,
	_ metav1.PatchOptions,
	_ ...string,
) (*schedv1.Queue, error) {
	var q schedv1.Queue
	if err := json.Unmarshal(data, &q); err != nil {
		return nil, err
	}
	q.Name = name

	r.mu.Lock()
	r.calls++
	call := r.calls
	errFn := r.errFn
	r.mu.Unlock()

	if errFn != nil {
		if err := errFn(call); err != nil {
			return nil, err
		}
	}

	r.mu.Lock()
	r.patches = append(r.patches, q)
	r.mu.Unlock()

	return &q, nil
}

func (r *recordingQueuePatcher) callCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

func (r *recordingQueuePatcher) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.patches)
}

func (r *recordingQueuePatcher) last() schedv1.Queue {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.patches[len(r.patches)-1]
}

func TestStatusController(t *testing.T) {
	t.Run("rejects incomplete leader election config", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		k8sClient := k8sfake.NewClientset()
		schedClient := schedfake.NewSimpleClientset()
		infFactory := informers.NewSharedInformerFactory(k8sClient, 0)
		schedInfFactory := schedinformers.NewSharedInformerFactory(schedClient, 0)

		_, err := queue.NewStatusController(
			ctx,
			queue.StatusControllerConfig{
				LeaderElection: queue.StatusLeaderElectionConfig{Enabled: true},
			},
			infFactory,
			schedInfFactory,
			&recordingQueuePatcher{},
			k8sClient.CoordinationV1(),
		)
		assert.Error(t, err)
	})

	t.Run("coalesces burst of pod events into status patch", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		node := &corev1.Node{
			Name: "node-1",
			UID:  uuid.NewUUID(),
			Status: corev1.NodeStatus{
				Allocatable: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("4"),
					corev1.ResourceMemory: resource.MustParse("8Gi"),
				},
			},
		}
		qObj := &schedv1.Queue{
			Name:       "tenant-a",
			Generation: 1,
			Spec: schedv1.QueueSpec{
				Quota: schedv1.QuotaSpec{
					Max: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("10"),
						corev1.ResourceMemory: resource.MustParse("4Gi"),
					},
				},
			},
		}

		k8sClient := k8sfake.NewClientset(node)
		schedClient := schedfake.NewSimpleClientset(qObj)
		infFactory := informers.NewSharedInformerFactory(k8sClient, 0)
		schedInfFactory := schedinformers.NewSharedInformerFactory(schedClient, 0)

		patcher := &recordingQueuePatcher{}
		sc, err := queue.NewStatusController(
			ctx,
			queue.StatusControllerConfig{
				CoalesceWindow: 50 * time.Millisecond,
			},
			infFactory,
			schedInfFactory,
			patcher,
			nil,
		)
		require.NoError(t, err)

		go sc.Run(ctx)

		// Wait for initial status reconciliation (EffectiveMax = min(cluster, max) = 4 CPU, 4Gi mem).
		require.Eventually(t, func() bool {
			return patcher.count() >= 1
		}, 2*time.Second, 20*time.Millisecond)

		initial := patcher.last()
		assert.True(t, alloc.FromResourceList(initial.Status.Quota.EffectiveMax).Equal(alloc.FromResourceList(corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("4"),
			corev1.ResourceMemory: resource.MustParse("4Gi"),
		})))
		assert.True(t, alloc.FromResourceList(initial.Status.Quota.EffectiveGuaranteed).Equal(alloc.FromResourceList(corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("0"),
			corev1.ResourceMemory: resource.MustParse("0"),
		})))

		countBeforeBurst := patcher.count()

		// Create 3 bound pods in a burst; they should coalesce into 1 patch (or very few).
		for _, name := range []string{"pod-1", "pod-2", "pod-3"} {
			_, err := k8sClient.CoreV1().Pods("default").Create(ctx, &corev1.Pod{
				Name:      name,
				Namespace: "default",
				UID:       uuid.NewUUID(),
				Labels:    map[string]string{scheduling.LabelKeyQueue: "tenant-a"},
				Spec: corev1.PodSpec{
					NodeName: "node-1",
					Containers: []corev1.Container{{
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{
								corev1.ResourceCPU: resource.MustParse("1"),
							},
						},
					}},
				},
			}, metav1.CreateOptions{})
			require.NoError(t, err)
		}

		require.Eventually(t, func() bool {
			if patcher.count() <= countBeforeBurst {
				return false
			}
			used := patcher.last().Status.Quota.Used
			cpuQty := used[corev1.ResourceCPU]
			return cpuQty.Cmp(resource.MustParse("3")) == 0
		}, 2*time.Second, 20*time.Millisecond)

		// Burst of 3 pods should have been coalesced (fewer than 3 patches).
		assert.Less(t, patcher.count()-countBeforeBurst, 3)
	})

	t.Run("tracks pod terminal transition, deletion, and ignores unbound or already-terminal pods", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		node := &corev1.Node{
			Name: "node-1",
			UID:  uuid.NewUUID(),
			Status: corev1.NodeStatus{
				Allocatable: corev1.ResourceList{
					corev1.ResourceCPU: resource.MustParse("8"),
				},
			},
		}
		qObj := &schedv1.Queue{
			Name:       "tenant-a",
			Generation: 1,
			Spec: schedv1.QueueSpec{
				Quota: schedv1.QuotaSpec{
					Max: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("8")},
				},
			},
		}

		k8sClient := k8sfake.NewClientset(node)
		schedClient := schedfake.NewSimpleClientset(qObj)
		infFactory := informers.NewSharedInformerFactory(k8sClient, 0)
		schedInfFactory := schedinformers.NewSharedInformerFactory(schedClient, 0)

		patcher := &recordingQueuePatcher{}
		sc, err := queue.NewStatusController(
			ctx,
			queue.StatusControllerConfig{CoalesceWindow: 25 * time.Millisecond},
			infFactory,
			schedInfFactory,
			patcher,
			nil,
		)
		require.NoError(t, err)

		go sc.Run(ctx)

		require.Eventually(t, func() bool { return patcher.count() >= 1 }, 2*time.Second, 10*time.Millisecond)

		makePod := func(name, nodeName string, phase corev1.PodPhase, cpu string) *corev1.Pod {
			return &corev1.Pod{
				Name:      name,
				Namespace: "default",
				UID:       uuid.NewUUID(),
				Labels:    map[string]string{scheduling.LabelKeyQueue: "tenant-a"},
				Spec: corev1.PodSpec{
					NodeName: nodeName,
					Containers: []corev1.Container{{
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu)},
						},
					}},
				},
				Status: corev1.PodStatus{Phase: phase},
			}
		}

		// Create 2 bound running pods (2 CPU + 1 CPU = 3 CPU), 1 unbound pod (ignored), 1 already-succeeded pod (ignored).
		podA, err := k8sClient.CoreV1().Pods("default").Create(ctx, makePod("pod-a", "node-1", corev1.PodRunning, "2"), metav1.CreateOptions{})
		require.NoError(t, err)
		podB, err := k8sClient.CoreV1().Pods("default").Create(ctx, makePod("pod-b", "node-1", corev1.PodRunning, "1"), metav1.CreateOptions{})
		require.NoError(t, err)
		_, err = k8sClient.CoreV1().Pods("default").Create(ctx, makePod("pod-unbound", "", corev1.PodPending, "4"), metav1.CreateOptions{})
		require.NoError(t, err)
		_, err = k8sClient.CoreV1().Pods("default").Create(ctx, makePod("pod-done", "node-1", corev1.PodSucceeded, "4"), metav1.CreateOptions{})
		require.NoError(t, err)

		require.Eventually(t, func() bool {
			cpuQty := patcher.last().Status.Quota.Used[corev1.ResourceCPU]
			return cpuQty.Cmp(resource.MustParse("3")) == 0
		}, 2*time.Second, 15*time.Millisecond)

		// Transition podA to Succeeded -> Used drops to 1 CPU.
		podACopy := podA.DeepCopy()
		podACopy.Status.Phase = corev1.PodSucceeded
		_, err = k8sClient.CoreV1().Pods("default").Update(ctx, podACopy, metav1.UpdateOptions{})
		require.NoError(t, err)

		require.Eventually(t, func() bool {
			cpuQty := patcher.last().Status.Quota.Used[corev1.ResourceCPU]
			return cpuQty.Cmp(resource.MustParse("1")) == 0
		}, 2*time.Second, 15*time.Millisecond)

		// Delete podB -> Used drops to 0.
		err = k8sClient.CoreV1().Pods("default").Delete(ctx, podB.Name, metav1.DeleteOptions{})
		require.NoError(t, err)

		require.Eventually(t, func() bool {
			used := patcher.last().Status.Quota.Used
			cpuQty := used[corev1.ResourceCPU]
			return cpuQty.IsZero()
		}, 2*time.Second, 15*time.Millisecond)
	})

	t.Run("tracks bound pod resource resize updates and ignores non-resource updates", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		node := &corev1.Node{
			Name: "node-1",
			UID:  uuid.NewUUID(),
			Status: corev1.NodeStatus{
				Allocatable: corev1.ResourceList{
					corev1.ResourceCPU: resource.MustParse("8"),
				},
			},
		}
		qObj := &schedv1.Queue{
			Name:       "tenant-a",
			Generation: 1,
			Spec: schedv1.QueueSpec{
				Quota: schedv1.QuotaSpec{
					Max: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("8")},
				},
			},
		}

		k8sClient := k8sfake.NewClientset(node)
		schedClient := schedfake.NewSimpleClientset(qObj)
		infFactory := informers.NewSharedInformerFactory(k8sClient, 0)
		schedInfFactory := schedinformers.NewSharedInformerFactory(schedClient, 0)

		patcher := &recordingQueuePatcher{}
		sc, err := queue.NewStatusController(
			ctx,
			queue.StatusControllerConfig{CoalesceWindow: 25 * time.Millisecond},
			infFactory,
			schedInfFactory,
			patcher,
			nil,
		)
		require.NoError(t, err)

		go sc.Run(ctx)

		pod := &corev1.Pod{
			Name:      "pod-resize",
			Namespace: "default",
			UID:       uuid.NewUUID(),
			Labels:    map[string]string{scheduling.LabelKeyQueue: "tenant-a"},
			Spec: corev1.PodSpec{
				NodeName: "node-1",
				Containers: []corev1.Container{{
					Name: "app",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
					},
				}},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name: "app",
					AllocatedResources: corev1.ResourceList{
						corev1.ResourceCPU: resource.MustParse("2"),
					},
				}},
			},
		}
		pod, err = k8sClient.CoreV1().Pods("default").Create(ctx, pod, metav1.CreateOptions{})
		require.NoError(t, err)

		require.Eventually(t, func() bool {
			if patcher.count() == 0 {
				return false
			}
			cpuQty := patcher.last().Status.Quota.Used[corev1.ResourceCPU]
			return cpuQty.Cmp(resource.MustParse("2")) == 0
		}, 2*time.Second, 15*time.Millisecond)

		// Unrelated annotation update must not trigger a patch.
		callsBeforeNoop := patcher.callCount()
		annotated := pod.DeepCopy()
		annotated.Annotations = map[string]string{"note": "noop"}
		pod, err = k8sClient.CoreV1().Pods("default").Update(ctx, annotated, metav1.UpdateOptions{})
		require.NoError(t, err)
		assert.Never(t, func() bool {
			return patcher.callCount() > callsBeforeNoop
		}, 120*time.Millisecond, 15*time.Millisecond)

		// Scale up CPU from 2 to 4 -> Used increases to 4.
		scaledUp := pod.DeepCopy()
		scaledUp.Spec.Containers[0].Resources.Requests[corev1.ResourceCPU] = resource.MustParse("4")
		scaledUp.Status.ContainerStatuses[0].AllocatedResources[corev1.ResourceCPU] = resource.MustParse("4")
		pod, err = k8sClient.CoreV1().Pods("default").Update(ctx, scaledUp, metav1.UpdateOptions{})
		require.NoError(t, err)

		require.Eventually(t, func() bool {
			cpuQty := patcher.last().Status.Quota.Used[corev1.ResourceCPU]
			return cpuQty.Cmp(resource.MustParse("4")) == 0
		}, 2*time.Second, 15*time.Millisecond)

		// Scale down spec to 1 while AllocatedResources is still 4 -> Used stays 4.
		callsBeforePending := patcher.callCount()
		pendingShrink := pod.DeepCopy()
		pendingShrink.Spec.Containers[0].Resources.Requests[corev1.ResourceCPU] = resource.MustParse("1")
		pod, err = k8sClient.CoreV1().Pods("default").Update(ctx, pendingShrink, metav1.UpdateOptions{})
		require.NoError(t, err)
		assert.Never(t, func() bool {
			return patcher.callCount() > callsBeforePending
		}, 120*time.Millisecond, 15*time.Millisecond)

		// Actuate scale-down in status -> Used drops to 1.
		actuatedShrink := pod.DeepCopy()
		actuatedShrink.Status.ContainerStatuses[0].AllocatedResources[corev1.ResourceCPU] = resource.MustParse("1")
		_, err = k8sClient.CoreV1().Pods("default").Update(ctx, actuatedShrink, metav1.UpdateOptions{})
		require.NoError(t, err)

		require.Eventually(t, func() bool {
			cpuQty := patcher.last().Status.Quota.Used[corev1.ResourceCPU]
			return cpuQty.Cmp(resource.MustParse("1")) == 0
		}, 2*time.Second, 15*time.Millisecond)
	})

	t.Run("updates EffectiveMax and EffectiveGuaranteed on node/spec changes and ignores non-allocatable or status-only updates", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		node := &corev1.Node{
			Name: "node-1",
			UID:  uuid.NewUUID(),
			Status: corev1.NodeStatus{
				Allocatable: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("4"),
					corev1.ResourceMemory: resource.MustParse("8Gi"),
				},
			},
		}
		qObj := &schedv1.Queue{
			Name:       "tenant-a",
			Generation: 1,
			Spec: schedv1.QueueSpec{
				Quota: schedv1.QuotaSpec{
					Max:        corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("10")},
					Guaranteed: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("7")},
				},
			},
			// Pre-populate matching status so initial reconcile is skipped.
			Status: schedv1.QueueStatus{
				Quota: schedv1.QuotaStatus{
					EffectiveMax: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("4"),
						corev1.ResourceMemory: resource.MustParse("8Gi"),
					},
					EffectiveGuaranteed: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("4"),
						corev1.ResourceMemory: resource.MustParse("0"),
					},
				},
			},
		}

		k8sClient := k8sfake.NewClientset(node)
		schedClient := schedfake.NewSimpleClientset(qObj)
		infFactory := informers.NewSharedInformerFactory(k8sClient, 0)
		schedInfFactory := schedinformers.NewSharedInformerFactory(schedClient, 0)

		patcher := &recordingQueuePatcher{}
		sc, err := queue.NewStatusController(
			ctx,
			queue.StatusControllerConfig{CoalesceWindow: 25 * time.Millisecond},
			infFactory,
			schedInfFactory,
			patcher,
			nil,
		)
		require.NoError(t, err)

		go sc.Run(ctx)

		// Matching initial status + non-allocatable node update + status-only queue update must not patch.
		nodeHeartbeat := node.DeepCopy()
		nodeHeartbeat.Labels = map[string]string{"heartbeat": "1"}
		_, err = k8sClient.CoreV1().Nodes().Update(ctx, nodeHeartbeat, metav1.UpdateOptions{})
		require.NoError(t, err)

		statusOnlyQ := qObj.DeepCopy()
		statusOnlyQ.ResourceVersion = "2" // same Generation=1
		_, err = schedClient.SchedulingV1().Queues().Update(ctx, statusOnlyQ, metav1.UpdateOptions{})
		require.NoError(t, err)

		assert.Never(t, func() bool {
			return patcher.callCount() > 0
		}, 150*time.Millisecond, 15*time.Millisecond)

		// Adding a second node raises cluster total to 8 CPU -> EffectiveMax becomes 8 CPU,
		// and EffectiveGuaranteed unclamps from 4 CPU up to its configured 7 CPU (memory stays 0).
		_, err = k8sClient.CoreV1().Nodes().Create(ctx, &corev1.Node{
			Name: "node-2",
			UID:  uuid.NewUUID(),
			Status: corev1.NodeStatus{
				Allocatable: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("4"),
					corev1.ResourceMemory: resource.MustParse("8Gi"),
				},
			},
		}, metav1.CreateOptions{})
		require.NoError(t, err)

		require.Eventually(t, func() bool {
			if patcher.count() == 0 {
				return false
			}
			quota := patcher.last().Status.Quota
			effMaxCPU := quota.EffectiveMax[corev1.ResourceCPU]
			effGuarCPU := quota.EffectiveGuaranteed[corev1.ResourceCPU]
			effGuarMem := quota.EffectiveGuaranteed[corev1.ResourceMemory]
			return effMaxCPU.Cmp(resource.MustParse("8")) == 0 &&
				effGuarCPU.Cmp(resource.MustParse("7")) == 0 &&
				effGuarMem.IsZero()
		}, 2*time.Second, 15*time.Millisecond)

		// Lowering Queue.Spec.Quota.Max to 6 CPU clamps both EffectiveMax and EffectiveGuaranteed to 6 CPU.
		specUpdatedQ := statusOnlyQ.DeepCopy()
		specUpdatedQ.Generation = 2
		specUpdatedQ.Spec.Quota.Max[corev1.ResourceCPU] = resource.MustParse("6")
		_, err = schedClient.SchedulingV1().Queues().Update(ctx, specUpdatedQ, metav1.UpdateOptions{})
		require.NoError(t, err)

		require.Eventually(t, func() bool {
			quota := patcher.last().Status.Quota
			effMaxCPU := quota.EffectiveMax[corev1.ResourceCPU]
			effGuarCPU := quota.EffectiveGuaranteed[corev1.ResourceCPU]
			return effMaxCPU.Cmp(resource.MustParse("6")) == 0 &&
				effGuarCPU.Cmp(resource.MustParse("6")) == 0
		}, 2*time.Second, 15*time.Millisecond)
	})

	t.Run("retries transient patch errors and does not retry NotFound", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		qObj := &schedv1.Queue{
			Name:       "tenant-a",
			Generation: 1,
			Spec: schedv1.QueueSpec{
				Quota: schedv1.QuotaSpec{
					Max: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
				},
			},
		}

		// Case 1: transient error on first call succeeds on second call.
		k8sClient1 := k8sfake.NewClientset(&corev1.Node{
			Name:   "node-1",
			UID:    uuid.NewUUID(),
			Status: corev1.NodeStatus{Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")}},
		})
		schedClient1 := schedfake.NewSimpleClientset(qObj.DeepCopy())
		patcher1 := &recordingQueuePatcher{
			errFn: func(call int) error {
				if call == 1 {
					return errors.New("transient apiserver error")
				}
				return nil
			},
		}
		sc1, err := queue.NewStatusController(
			ctx,
			queue.StatusControllerConfig{CoalesceWindow: 20 * time.Millisecond},
			informers.NewSharedInformerFactory(k8sClient1, 0),
			schedinformers.NewSharedInformerFactory(schedClient1, 0),
			patcher1,
			nil,
		)
		require.NoError(t, err)
		go sc1.Run(ctx)

		require.Eventually(t, func() bool {
			return patcher1.callCount() >= 2 && patcher1.count() >= 1
		}, 2*time.Second, 15*time.Millisecond)

		// Case 2: NotFound error is ignored without retrying.
		k8sClient2 := k8sfake.NewClientset(&corev1.Node{
			Name:   "node-1",
			UID:    uuid.NewUUID(),
			Status: corev1.NodeStatus{Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")}},
		})
		schedClient2 := schedfake.NewSimpleClientset(qObj.DeepCopy())
		patcher2 := &recordingQueuePatcher{
			errFn: func(_ int) error {
				return apierrors.NewNotFound(schema.GroupResource{Group: scheduling.GroupName, Resource: "queues"}, "tenant-a")
			},
		}
		sc2, err := queue.NewStatusController(
			ctx,
			queue.StatusControllerConfig{CoalesceWindow: 20 * time.Millisecond},
			informers.NewSharedInformerFactory(k8sClient2, 0),
			schedinformers.NewSharedInformerFactory(schedClient2, 0),
			patcher2,
			nil,
		)
		require.NoError(t, err)
		go sc2.Run(ctx)

		require.Eventually(t, func() bool { return patcher2.callCount() == 1 }, 2*time.Second, 15*time.Millisecond)
		assert.Never(t, func() bool { return patcher2.callCount() > 1 }, 120*time.Millisecond, 15*time.Millisecond)
	})
}
