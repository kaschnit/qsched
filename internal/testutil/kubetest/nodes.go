package kubetest

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/klog/v2"
)

func NewKWOKNode(name string) *corev1.Node {
	return &corev1.Node{
		Name:        name,
		Annotations: map[string]string{"kwok.x-k8s.io/node": "fake"},
		Labels: map[string]string{
			"type":               "kwok",
			corev1.LabelHostname: name,
		},
		Spec: corev1.NodeSpec{
			ProviderID: "kwok://fake-node",
			Taints:     []corev1.Taint{},
		},
	}
}

// CreateNodes creates count fake KWOK nodes and waits until all of them are Ready.
func (h *Harness) CreateNodes(tb testing.TB, count int) []*corev1.Node {
	tb.Helper()

	ctx := tb.Context()
	nodeClient := h.k8sClient.CoreV1().Nodes()
	nodes := make([]*corev1.Node, 0, count)

	for i := range count {
		created, err := nodeClient.Create(ctx, NewKWOKNode(fmt.Sprintf("%s-worker-%d", h.Namespace, i)), metav1.CreateOptions{})
		require.NoError(tb, err, "failed to create KWOK node")
		nodes = append(nodes, created)
	}

	err := h.waitForNodesReady(ctx)
	require.NoError(tb, err, "KWOK nodes did not become ready")

	return nodes
}

// CreateReadyNodes creates count Ready nodes with the specified allocatable resources
// directly via the API (for envtest clusters without a KWOK/kubelet node controller).
func (h *Harness) CreateReadyNodes(tb testing.TB, count int, allocatable corev1.ResourceList) []*corev1.Node {
	tb.Helper()

	ctx := tb.Context()
	nodeClient := h.k8sClient.CoreV1().Nodes()
	nodes := make([]*corev1.Node, count)

	workers := min(16, max(1, count))
	idxCh := make(chan int, count)
	for i := range count {
		idxCh <- i
	}
	close(idxCh)

	errCh := make(chan error, count)
	doneCh := make(chan struct{})
	go func() {
		defer close(doneCh)
		var wg sync.WaitGroup
		for range workers {
			wg.Go(func() {
				for i := range idxCh {
					node, err := nodeClient.Create(ctx, &corev1.Node{
						Name:   fmt.Sprintf("%s-worker-%d", h.Namespace, i),
						Labels: map[string]string{"type": "kwok"},
					}, metav1.CreateOptions{})
					if err != nil {
						errCh <- err
						return
					}

					if len(node.Spec.Taints) > 0 {
						patch, err := json.Marshal(map[string]any{
							"spec": map[string]any{"taints": []corev1.Taint{}},
						})
						if err != nil {
							errCh <- err
							return
						}
						node, err = nodeClient.Patch(ctx, node.Name, types.MergePatchType, patch, metav1.PatchOptions{})
						if err != nil {
							errCh <- err
							return
						}
					}

					node.Status.Capacity = allocatable
					node.Status.Allocatable = allocatable
					node.Status.Conditions = []corev1.NodeCondition{{
						Type:   corev1.NodeReady,
						Status: corev1.ConditionTrue,
					}}
					node, err = nodeClient.UpdateStatus(ctx, node, metav1.UpdateOptions{})
					if err != nil {
						errCh <- err
						return
					}

					nodes[i] = node
				}
			})
		}
		wg.Wait()
	}()
	<-doneCh
	close(errCh)
	for err := range errCh {
		require.NoError(tb, err, "failed to create ready node")
	}

	return nodes
}

// GetNodeAllocatable returns each KWOK node's allocatable resources keyed by node name.
func (h *Harness) GetNodeAllocatable(tb testing.TB) map[string]corev1.ResourceList {
	tb.Helper()

	nodeList, err := h.k8sClient.CoreV1().Nodes().List(tb.Context(), metav1.ListOptions{LabelSelector: "type=kwok"})
	require.NoError(tb, err, "failed to list KWOK nodes")

	result := make(map[string]corev1.ResourceList, len(nodeList.Items))
	for _, node := range nodeList.Items {
		result[node.Name] = node.Status.Allocatable
	}

	return result
}

// AddNodeResources adds capacity and allocatable resources to the specified node's status.
func (h *Harness) AddNodeResources(tb testing.TB, nodeName string, resources corev1.ResourceList) {
	tb.Helper()

	ctx := tb.Context()
	nodeClient := h.k8sClient.CoreV1().Nodes()
	node, err := nodeClient.Get(ctx, nodeName, metav1.GetOptions{})
	require.NoError(tb, err, "failed to get node %s", nodeName)

	if node.Status.Capacity == nil {
		node.Status.Capacity = make(corev1.ResourceList)
	}
	if node.Status.Allocatable == nil {
		node.Status.Allocatable = make(corev1.ResourceList)
	}
	for name, qty := range resources {
		node.Status.Capacity[name] = qty.DeepCopy()
		node.Status.Allocatable[name] = qty.DeepCopy()
	}

	_, err = nodeClient.UpdateStatus(ctx, node, metav1.UpdateOptions{})
	require.NoError(tb, err, "failed to update node status %s", nodeName)
}

func (h *Harness) waitForNodesReady(ctx context.Context) error {
	logger := klog.FromContext(ctx)
	nodeClient := h.k8sClient.CoreV1().Nodes()

	return wait.PollUntilContextTimeout(ctx, 250*time.Millisecond, 15*time.Second, true,
		func(ctx context.Context) (bool, error) {
			nodes, err := nodeClient.List(ctx, metav1.ListOptions{LabelSelector: "type=kwok"})
			if err != nil {
				return false, err
			}

			readyCount := 0
			for _, node := range nodes.Items {
				for _, cond := range node.Status.Conditions {
					if cond.Type == corev1.NodeReady && cond.Status == corev1.ConditionTrue {
						updatedTaints := slices.DeleteFunc(slices.Clone(node.Spec.Taints),
							func(tnt corev1.Taint) bool {
								return tnt.Key == "node.kubernetes.io/not-ready"
							})

						if len(updatedTaints) < len(node.Spec.Taints) {
							patch, err := json.Marshal(map[string]any{
								"spec": map[string]any{
									"taints": updatedTaints,
								},
							})
							if err != nil {
								return false, err
							}

							if _, err := nodeClient.Patch(
								ctx,
								node.Name,
								types.MergePatchType,
								patch,
								metav1.PatchOptions{},
							); err != nil {
								return false, err
							}
						}

						readyCount++
						break
					}
				}
			}

			logger.V(5).Info("Checked nodes ready",
				"ready", readyCount,
				"total", len(nodes.Items))

			return readyCount == len(nodes.Items), nil
		})
}

func (h *Harness) deleteAllNodesWait(ctx context.Context) error {
	nodeClient := h.k8sClient.CoreV1().Nodes()

	if err := nodeClient.DeleteCollection(ctx,
		metav1.DeleteOptions{
			GracePeriodSeconds: new(int64(0)),
			PropagationPolicy:  new(metav1.DeletePropagationBackground),
		},
		metav1.ListOptions{LabelSelector: "type=kwok"},
	); err != nil {
		return err
	}

	return wait.PollUntilContextTimeout(ctx, 250*time.Millisecond, 30*time.Second, true,
		func(ctx context.Context) (bool, error) {
			nodeList, err := nodeClient.List(ctx, metav1.ListOptions{LabelSelector: "type=kwok"})
			if err != nil {
				return false, err
			}

			return len(nodeList.Items) == 0, nil
		})
}
