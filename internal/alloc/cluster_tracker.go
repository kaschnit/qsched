package alloc

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
)

// ClusterResourceTracker tracks the total available resources in the
// cluster by watching cluster nodes.
type ClusterResourceTracker struct {
	counter *NodeAggregator
}

// NewClusterResourceTracker creates a new [ClusterResourceTracker].
func NewClusterResourceTracker(
	ctx context.Context,
	informerFactory informers.SharedInformerFactory,
) (*ClusterResourceTracker, error) {
	counter := ClusterResourceTracker{
		counter: NewNodeAllocatableAggregator(),
	}

	nodeInformer := informerFactory.Core().V1().Nodes().TypedInformer()
	if _, err := nodeInformer.AddTypedEventHandler(cache.TypedResourceEventHandlerFuncs[*corev1.Node]{
		AddFunc:    counter.addNode,
		UpdateFunc: counter.updateNode,
		DeleteFunc: counter.deleteNode,
	}); err != nil {
		return nil, err
	}

	informerFactory.Start(ctx.Done())
	cache.WaitForCacheSync(ctx.Done(), nodeInformer.HasSynced)

	return &counter, nil
}

// GetTotal gets the total count of resources tracked in the cluster.
func (tracker *ClusterResourceTracker) GetTotal() Resources {
	return tracker.counter.GetTotal()
}

func (tracker *ClusterResourceTracker) addNode(node *corev1.Node) {
	if node == nil {
		return
	}
	ctx := context.Background()
	logger := klog.FromContext(ctx)

	logger.Info("handling node added",
		"node", klog.KObj(node))

	tracker.counter.Put(node)
}

func (tracker *ClusterResourceTracker) updateNode(oldNode, newNode *corev1.Node) {
	if oldNode == nil || newNode == nil {
		return
	}
	ctx := context.Background()
	logger := klog.FromContext(ctx)

	logger.Info("handling node updated",
		"oldNode", klog.KObj(oldNode),
		"newNode", klog.KObj(newNode))

	if !ResourceListsEqual(oldNode.Status.Allocatable, newNode.Status.Allocatable) {
		tracker.counter.Put(newNode)
	}
}

func (tracker *ClusterResourceTracker) deleteNode(obj cache.DeletedObject[*corev1.Node]) {
	node := obj.OptionalObj
	if node == nil {
		return
	}
	ctx := context.Background()
	logger := klog.FromContext(ctx)

	logger.Info("handling node deleted",
		"node", klog.KObj(node))

	tracker.counter.Delete(node)
}
