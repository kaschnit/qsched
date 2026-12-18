package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	schedv1 "github.com/kaschnit/qsched/apis/scheduling/v1"
	schedinformers "github.com/kaschnit/qsched/client/informers/externalversions"
	schedlisters "github.com/kaschnit/qsched/client/listers/scheduling/v1"
	"github.com/kaschnit/qsched/internal/alloc"
	"github.com/kaschnit/qsched/internal/podutil"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/informers"
	coordinationv1client "k8s.io/client-go/kubernetes/typed/coordination/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	"k8s.io/klog/v2"
)

const (
	defaultCoalesceWindow = 500 * time.Millisecond
	defaultLeaseDuration  = 15 * time.Second
	defaultRenewDeadline  = 10 * time.Second
	defaultRetryPeriod    = 2 * time.Second
)

// StatusLeaderElectionConfig configures leader election for [StatusController].
type StatusLeaderElectionConfig struct {
	Enabled        bool
	LeaseName      string
	LeaseNamespace string
	LeaseDuration  time.Duration
	RenewDeadline  time.Duration
	RetryPeriod    time.Duration
}

// StatusControllerConfig configures [StatusController].
type StatusControllerConfig struct {
	CoalesceWindow time.Duration
	LeaderElection StatusLeaderElectionConfig
}

// StatusController reconciles Queue.Status.Quota fields using event-driven coalescing
// and optional leader election so multiple scheduler replicas do not fight over status writes.
type StatusController struct {
	cfg          StatusControllerConfig
	queueMgr     *Manager
	resTracker   *alloc.ClusterResourceTracker
	queueUpdater schedv1QueueUpdater
	queueLister  schedlisters.QueueLister
	leaseClient  coordinationv1client.CoordinationV1Interface

	dirtyMu     sync.Mutex
	dirtyQueues map[string]struct{}
	dirtyAll    bool
	notifyCh    chan struct{}
}

// NewStatusController creates a new [StatusController] sharing the provided informer factories.
func NewStatusController(
	ctx context.Context,
	cfg StatusControllerConfig,
	informerFactory informers.SharedInformerFactory,
	schedInformerFactory schedinformers.SharedInformerFactory,
	queueUpdater schedv1QueueUpdater,
	leaseClient coordinationv1client.CoordinationV1Interface,
) (*StatusController, error) {
	if cfg.CoalesceWindow <= 0 {
		cfg.CoalesceWindow = defaultCoalesceWindow
	}
	if cfg.LeaderElection.Enabled {
		if cfg.LeaderElection.LeaseName == "" || cfg.LeaderElection.LeaseNamespace == "" {
			return nil, errors.New("status controller leader election requires leaseName and leaseNamespace")
		}
		if leaseClient == nil {
			return nil, errors.New("status controller leader election requires a coordination/v1 client")
		}
		if cfg.LeaderElection.LeaseDuration <= 0 {
			cfg.LeaderElection.LeaseDuration = defaultLeaseDuration
		}
		if cfg.LeaderElection.RenewDeadline <= 0 {
			cfg.LeaderElection.RenewDeadline = defaultRenewDeadline
		}
		if cfg.LeaderElection.RetryPeriod <= 0 {
			cfg.LeaderElection.RetryPeriod = defaultRetryPeriod
		}
	}

	queueMgr := NewManager()
	if _, err := NewSynchronizer(ctx, queueMgr, informerFactory, schedInformerFactory); err != nil {
		return nil, fmt.Errorf("creating status controller synchronizer: %w", err)
	}

	resTracker, err := alloc.NewClusterResourceTracker(ctx, informerFactory)
	if err != nil {
		return nil, fmt.Errorf("creating status controller cluster resource tracker: %w", err)
	}

	sc := &StatusController{
		cfg:          cfg,
		queueMgr:     queueMgr,
		resTracker:   resTracker,
		queueUpdater: queueUpdater,
		queueLister:  schedInformerFactory.Scheduling().V1().Queues().Lister(),
		leaseClient:  leaseClient,
		dirtyQueues:  make(map[string]struct{}),
		notifyCh:     make(chan struct{}, 1),
	}

	if err := sc.registerEventHandlers(informerFactory, schedInformerFactory); err != nil {
		return nil, fmt.Errorf("registering status controller event handlers: %w", err)
	}

	return sc, nil
}

func (sc *StatusController) registerEventHandlers(
	informerFactory informers.SharedInformerFactory,
	schedInformerFactory schedinformers.SharedInformerFactory,
) error {
	queueInformer := schedInformerFactory.Scheduling().V1().Queues().TypedInformer()
	if _, err := queueInformer.AddTypedEventHandler(cache.TypedResourceEventHandlerFuncs[*schedv1.Queue]{
		AddFunc: func(q *schedv1.Queue) {
			if q != nil {
				sc.markDirty(q.Name)
			}
		},
		UpdateFunc: func(oldQ, newQ *schedv1.Queue) {
			if oldQ == nil || newQ == nil {
				return
			}
			// Skip status-only updates to avoid self-triggering reconcile loops.
			if oldQ.Generation != 0 && oldQ.Generation == newQ.Generation {
				return
			}
			sc.markDirty(newQ.Name)
		},
	}); err != nil {
		return err
	}

	podInformer := informerFactory.Core().V1().Pods().TypedInformer()
	if _, err := podInformer.AddTypedEventHandler(cache.TypedFilteringResourceEventHandler[*corev1.Pod]{
		FilterFunc: isBoundPod,
		Handler: cache.TypedResourceEventHandlerFuncs[*corev1.Pod]{
			AddFunc: func(pod *corev1.Pod) {
				if pod != nil && !podutil.IsTerminal(pod) {
					if qName := podutil.GetQueueName(pod); qName != "" {
						sc.markDirty(qName)
					}
				}
			},
			UpdateFunc: func(oldPod, newPod *corev1.Pod) {
				if oldPod == nil || newPod == nil {
					return
				}
				if podutil.IsTerminal(oldPod) {
					// Pod was already terminal, no update to make.
					return
				}
				if podutil.IsNonTerminal(newPod) && alloc.PodRequest(oldPod).Equal(alloc.PodRequest(newPod)) {
					// Pod had some non-resource change while nonterminal.
					return
				}
				if qName := podutil.GetQueueName(newPod); qName != "" {
					// Pod changed in some way which impacts quota usage (terminated or in-place vertical scaling).
					sc.markDirty(qName)
				}
			},
			DeleteFunc: func(obj cache.DeletedObject[*corev1.Pod]) {
				if pod := obj.OptionalObj; pod != nil {
					if qName := podutil.GetQueueName(pod); qName != "" {
						sc.markDirty(qName)
					}
				}
			},
		},
	}); err != nil {
		return err
	}

	nodeInformer := informerFactory.Core().V1().Nodes().TypedInformer()
	if _, err := nodeInformer.AddTypedEventHandler(cache.TypedResourceEventHandlerFuncs[*corev1.Node]{
		AddFunc: func(_ *corev1.Node) {
			sc.markAllDirty()
		},
		UpdateFunc: func(oldNode, newNode *corev1.Node) {
			if oldNode == nil || newNode == nil {
				return
			}
			if alloc.ResourceListsEqual(oldNode.Status.Allocatable, newNode.Status.Allocatable) {
				return
			}
			sc.markAllDirty()
		},
		DeleteFunc: func(_ cache.DeletedObject[*corev1.Node]) {
			sc.markAllDirty()
		},
	}); err != nil {
		return err
	}

	return nil
}

// Run starts the status controller and blocks until ctx is cancelled.
func (sc *StatusController) Run(ctx context.Context) {
	if !sc.cfg.LeaderElection.Enabled {
		sc.runReconcileLoop(ctx)
		return
	}

	logger := klog.FromContext(ctx).WithValues("controller", "queue-status")
	identity := string(uuid.NewUUID())

	for ctx.Err() == nil {
		lock := &resourcelock.LeaseLock{
			LeaseMeta: metav1.ObjectMeta{
				Name:      sc.cfg.LeaderElection.LeaseName,
				Namespace: sc.cfg.LeaderElection.LeaseNamespace,
			},
			Client: sc.leaseClient,
			LockConfig: resourcelock.ResourceLockConfig{
				Identity: identity,
			},
		}

		le, err := leaderelection.NewLeaderElector(leaderelection.LeaderElectionConfig{
			Lock:            lock,
			ReleaseOnCancel: true,
			LeaseDuration:   sc.cfg.LeaderElection.LeaseDuration,
			RenewDeadline:   sc.cfg.LeaderElection.RenewDeadline,
			RetryPeriod:     sc.cfg.LeaderElection.RetryPeriod,
			Name:            sc.cfg.LeaderElection.LeaseName,
			Callbacks: leaderelection.LeaderCallbacks{
				OnStartedLeading: func(leaderCtx context.Context) {
					logger.Info("Acquired queue status controller leadership", "identity", identity)
					sc.runReconcileLoop(leaderCtx)
				},
				OnStoppedLeading: func() {
					logger.Info("Lost queue status controller leadership", "identity", identity)
				},
			},
		})
		if err != nil {
			logger.Error(err, "Failed to create queue status leader elector")
			return
		}

		le.Run(ctx)
	}
}

func (sc *StatusController) runReconcileLoop(ctx context.Context) {
	sc.markAllDirty()

	var (
		timer  *time.Timer
		timerC <-chan time.Time
	)

	for {
		select {
		case <-ctx.Done():
			if timer != nil {
				timer.Stop()
			}
			return
		case <-sc.notifyCh:
			if timer == nil {
				timer = time.NewTimer(sc.cfg.CoalesceWindow)
				timerC = timer.C
			}
		case <-timerC:
			timer = nil
			timerC = nil
			sc.reconcileDirty(ctx)
		}
	}
}

func (sc *StatusController) markDirty(queueName string) {
	sc.dirtyMu.Lock()
	if !sc.dirtyAll {
		sc.dirtyQueues[queueName] = struct{}{}
	}
	sc.dirtyMu.Unlock()
	sc.signalNotify()
}

func (sc *StatusController) markAllDirty() {
	sc.dirtyMu.Lock()
	sc.dirtyAll = true
	clear(sc.dirtyQueues)
	sc.dirtyMu.Unlock()
	sc.signalNotify()
}

func (sc *StatusController) signalNotify() {
	select {
	case sc.notifyCh <- struct{}{}:
	default:
	}
}

func (sc *StatusController) drainDirty() (bool, []string) {
	sc.dirtyMu.Lock()
	defer sc.dirtyMu.Unlock()

	if sc.dirtyAll {
		sc.dirtyAll = false
		clear(sc.dirtyQueues)
		return true, nil
	}

	if len(sc.dirtyQueues) == 0 {
		return false, nil
	}

	names := make([]string, 0, len(sc.dirtyQueues))
	for name := range sc.dirtyQueues {
		names = append(names, name)
	}
	clear(sc.dirtyQueues)
	return false, names
}

func (sc *StatusController) reconcileDirty(ctx context.Context) {
	all, names := sc.drainDirty()
	if !all && len(names) == 0 {
		return
	}

	clusterTotalRes := sc.resTracker.GetTotal()

	if all {
		for q := range sc.queueMgr.QueueIter() {
			sc.reconcileQueue(ctx, q, clusterTotalRes)
		}
		return
	}

	for _, name := range names {
		q := sc.queueMgr.GetByName(name)
		if q == nil {
			continue
		}
		sc.reconcileQueue(ctx, q, clusterTotalRes)
	}
}

func (sc *StatusController) reconcileQueue(ctx context.Context, q *Queue, clusterTotalRes alloc.Resources) {
	logger := klog.FromContext(ctx).WithValues("queue", q.Name())

	desiredEffectiveMax := clusterTotalRes.TakeMinExisting(q.Quota().Max())
	desiredEffectiveGuaranteed := desiredEffectiveMax.TakeMinOrZero(q.Quota().Guaranteed())
	desiredUsed := q.Quota().Used()

	if sc.queueLister != nil {
		if current, err := sc.queueLister.Get(q.Name()); err == nil {
			curEffectiveMax := alloc.FromResourceList(current.Status.Quota.EffectiveMax)
			curEffectiveGuaranteed := alloc.FromResourceList(current.Status.Quota.EffectiveGuaranteed)
			curUsed := alloc.FromResourceList(current.Status.Quota.Used)
			if curEffectiveMax.Equal(desiredEffectiveMax) &&
				curEffectiveGuaranteed.Equal(desiredEffectiveGuaranteed) &&
				curUsed.Equal(desiredUsed) {
				return
			}
		}
	}

	statusPatch := schedv1.Queue{
		Status: schedv1.QueueStatus{
			Quota: schedv1.QuotaStatus{
				EffectiveMax:        desiredEffectiveMax.ToResourceList(),
				EffectiveGuaranteed: desiredEffectiveGuaranteed.ToResourceList(),
				Used:                desiredUsed.ToResourceList(),
			},
		},
	}

	patchBytes, err := json.Marshal(statusPatch)
	if err != nil {
		logger.Error(err, "failed to marshal queue status patch", "statusPatch", statusPatch)
		return
	}

	if _, err := sc.queueUpdater.Patch(
		ctx,
		q.Name(),
		types.MergePatchType,
		patchBytes,
		metav1.PatchOptions{},
		"status",
	); err != nil {
		if apierrors.IsNotFound(err) {
			return
		}
		logger.Error(err, "failed to patch queue status", "statusPatch", statusPatch)
		sc.markDirty(q.Name())
	}
}

type schedv1QueueUpdater interface {
	Patch(
		ctx context.Context,
		name string,
		pt types.PatchType,
		data []byte,
		opts metav1.PatchOptions,
		subresources ...string,
	) (result *schedv1.Queue, err error)
}
