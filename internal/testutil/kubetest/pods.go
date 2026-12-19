package kubetest

import (
	"context"
	"encoding/json"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/tools/cache"
)

// CreatePod creates a pod in the harness namespace configured for the test scheduler.
func (h *Harness) CreatePod(tb testing.TB, opts ...PodOption) *corev1.Pod {
	tb.Helper()

	opts = append(
		[]PodOption{
			WithPodNamespace(h.Namespace),
			WithPodSchedulerName(SchedulerName),
		},
		opts...,
	)

	pod, err := h.k8sClient.CoreV1().Pods(h.Namespace).Create(
		tb.Context(),
		NewPod(string(uuid.NewUUID()), opts...),
		metav1.CreateOptions{},
	)
	require.NoError(tb, err, "failed to create pod")

	return pod
}

// GetPod fetches a pod by name from the harness namespace.
func (h *Harness) GetPod(ctx context.Context, name string) (*corev1.Pod, error) {
	return h.k8sClient.CoreV1().Pods(h.Namespace).Get(ctx, name, metav1.GetOptions{})
}

// WaitBoundPod waits until the pod is bound to a node.
func (h *Harness) WaitBoundPod(tb testing.TB, pod *corev1.Pod) {
	tb.Helper()

	require.EventuallyWithT(tb, func(c *assert.CollectT) {
		got, err := h.GetPod(tb.Context(), pod.Name)
		require.NoError(c, err)
		assert.NotEmpty(c, got.Spec.NodeName)
	}, 10*time.Second, 25*time.Millisecond)
}

// ListPods lists all pods in the harness namespace.
func (h *Harness) ListPods(ctx context.Context) (*corev1.PodList, error) {
	return h.k8sClient.CoreV1().Pods(h.Namespace).List(ctx, metav1.ListOptions{})
}

// UpdatePod updates a pod in the harness namespace.
func (h *Harness) UpdatePod(tb testing.TB, pod *corev1.Pod) *corev1.Pod {
	tb.Helper()

	updated, err := h.k8sClient.CoreV1().Pods(h.Namespace).Update(tb.Context(), pod, metav1.UpdateOptions{})
	require.NoError(tb, err, "failed to update pod %s", pod.Name)

	return updated
}

// UpdatePodStatus updates a pod's status subresource in the harness namespace.
func (h *Harness) UpdatePodStatus(tb testing.TB, pod *corev1.Pod) *corev1.Pod {
	tb.Helper()

	updated, err := h.k8sClient.CoreV1().Pods(h.Namespace).UpdateStatus(tb.Context(), pod, metav1.UpdateOptions{})
	require.NoError(tb, err, "failed to update pod status %s", pod.Name)

	return updated
}

// ResizePod patches the dummy container's resource requests and limits via the pods/resize subresource.
func (h *Harness) ResizePod(tb testing.TB, name string, requests corev1.ResourceList) *corev1.Pod {
	tb.Helper()

	resizePatch, err := json.Marshal(map[string]any{
		"spec": map[string]any{
			"containers": []map[string]any{{
				"name": dummyContainerName,
				"resources": corev1.ResourceRequirements{
					Requests: requests,
					Limits:   requests,
				},
			}},
		},
	})
	require.NoError(tb, err, "failed to marshal resize patch for pod %s", name)

	updated, err := h.k8sClient.CoreV1().Pods(h.Namespace).Patch(
		tb.Context(), name, types.StrategicMergePatchType, resizePatch, metav1.PatchOptions{}, "resize",
	)
	require.NoError(tb, err, "failed to resize pod %s", name)

	return updated
}

// DeletePod deletes a pod by name in the harness namespace.
func (h *Harness) DeletePod(tb testing.TB, name string) {
	tb.Helper()

	err := h.k8sClient.CoreV1().Pods(h.Namespace).Delete(tb.Context(), name, metav1.DeleteOptions{
		GracePeriodSeconds: new(int64(0)),
	})
	require.NoError(tb, err, "failed to delete pod %s", name)
}

// ClearPodFinalizers removes any finalizers from a pod by name in the harness namespace.
func (h *Harness) ClearPodFinalizers(ctx context.Context, name string) {
	pod, err := h.GetPod(ctx, name)
	if err != nil || len(pod.Finalizers) == 0 {
		return
	}
	pod.Finalizers = nil
	_, _ = h.k8sClient.CoreV1().Pods(h.Namespace).Update(ctx, pod, metav1.UpdateOptions{})
}

func (h *Harness) deleteAllPods(ctx context.Context) error {
	return h.k8sClient.CoreV1().Pods(h.Namespace).DeleteCollection(ctx,
		metav1.DeleteOptions{
			GracePeriodSeconds: new(int64(0)),
			PropagationPolicy:  new(metav1.DeletePropagationBackground),
		}, metav1.ListOptions{})
}

const dummyContainerName = "test-container"

func WithDummyContainer(requests corev1.ResourceList) PodOption {
	if requests == nil {
		requests = corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("1"),
			corev1.ResourceMemory: resource.MustParse("1Gi"),
		}
	}

	return func(p *corev1.Pod) {
		p.Spec.Containers = []corev1.Container{{
			Name:  dummyContainerName,
			Image: "fake-image",
			Resources: corev1.ResourceRequirements{
				Requests: requests,
				Limits:   requests,
			},
		}}
	}
}

// BoundPodTracker tracks bound pods in a [Harness] namespace via the pod informer.
type BoundPodTracker struct {
	mu      sync.Mutex
	bound   map[types.UID]struct{}
	count   atomic.Int64
	target  int64
	doneCh  chan struct{}
	waiting bool
}

// WatchBoundPods registers a pod informer handler that tracks bound pods in the harness namespace.
func (h *Harness) WatchBoundPods(tb testing.TB) *BoundPodTracker {
	tb.Helper()

	tracker := &BoundPodTracker{
		bound: make(map[types.UID]struct{}),
	}

	podInformer := h.informerFactory.Core().V1().Pods().TypedInformer()
	reg, err := podInformer.AddTypedEventHandler(cache.TypedResourceEventHandlerFuncs[*corev1.Pod]{
		AddFunc: func(pod *corev1.Pod) {
			if pod != nil && pod.Namespace == h.Namespace && pod.Spec.NodeName != "" {
				tracker.recordBound(pod.UID)
			}
		},
		UpdateFunc: func(_, pod *corev1.Pod) {
			if pod != nil && pod.Namespace == h.Namespace && pod.Spec.NodeName != "" {
				tracker.recordBound(pod.UID)
			}
		},
		DeleteFunc: func(obj cache.DeletedObject[*corev1.Pod]) {
			if pod := obj.OptionalObj; pod != nil && pod.Namespace == h.Namespace {
				tracker.recordDeleted(pod.UID)
			}
		},
	})
	require.NoError(tb, err, "failed to register bound pod tracker")
	tb.Cleanup(func() {
		_ = podInformer.RemoveEventHandler(reg)
	})

	return tracker
}

func (t *BoundPodTracker) recordBound(uid types.UID) {
	t.mu.Lock()
	if _, exists := t.bound[uid]; !exists {
		t.bound[uid] = struct{}{}
		n := t.count.Add(1)
		if t.waiting && n >= t.target {
			close(t.doneCh)
			t.waiting = false
		}
	}
	t.mu.Unlock()
}

func (t *BoundPodTracker) recordDeleted(uid types.UID) {
	t.mu.Lock()
	if _, exists := t.bound[uid]; exists {
		delete(t.bound, uid)
		t.count.Add(-1)
	}
	t.mu.Unlock()
}

// WaitForBound blocks until at least want pods in the harness namespace are bound.
func (t *BoundPodTracker) WaitForBound(tb testing.TB, want int) {
	tb.Helper()

	t.mu.Lock()
	if int(t.count.Load()) >= want {
		t.mu.Unlock()
		return
	}
	ch := make(chan struct{})
	t.target = int64(want)
	t.doneCh = ch
	t.waiting = true
	t.mu.Unlock()

	select {
	case <-ch:
	case <-time.After(120 * time.Second):
		tb.Fatalf("timed out waiting for %d bound pods (got %d)", want, t.count.Load())
	case <-tb.Context().Done():
		tb.Fatalf("context cancelled waiting for %d bound pods: %v", want, tb.Context().Err())
	}
}
