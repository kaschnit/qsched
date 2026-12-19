package quotaawarepreempt

import (
	"context"
	"sync"

	configv1 "github.com/kaschnit/qsched/apis/config/v1"
	schedclients "github.com/kaschnit/qsched/client/clientset/scheduling"
	schedinformers "github.com/kaschnit/qsched/client/informers/externalversions"
	"github.com/kaschnit/qsched/internal/queue"
	"github.com/kaschnit/qsched/internal/syncutil"
	"k8s.io/apimachinery/pkg/runtime"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/client-go/informers"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/cmd/kube-scheduler/app"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/feature"
	"k8s.io/kubernetes/pkg/scheduler/framework/preemption"
	schedruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"
)

// PluginName is the name of the scheduling plugin.
const PluginName = "QuotaAwarePreemption"

func Register(registry schedruntime.Registry) error {
	return registry.Register(PluginName, PluginFactory)
}

func WithPlugin() app.Option {
	return app.WithPlugin(PluginName, PluginFactory)
}

func PluginFactory(ctx context.Context, configuration runtime.Object, fh fwk.Handle) (fwk.Plugin, error) {
	logger := klog.FromContext(ctx).WithValues("plugin", PluginName)

	fts := feature.NewSchedulerFeaturesFromGates(utilfeature.DefaultFeatureGate)

	logger.Info("Starting plugin",
		"features", fts)

	factory := schedruntime.FactoryAdapter(fts, NewPlugin)
	return factory(ctx, configuration, fh)
}

// statusControllers is a registry of running [queue.StatusController] runs.
// It prevents multiple status controllers running if the plugin is initialized
// more than once with different informers, e.g. if there are multiple scheduling
// profiles.
var statusControllers syncutil.SingleRunner[informers.SharedInformerFactory]

// Plugin is a kube-scheduler framework plugin for quota-aware preemption.
type Plugin struct {
	sync.RWMutex
	queueMgr        *queue.Manager
	logger          klog.Logger
	fh              fwk.Handle
	fts             feature.Features
	preemptExecutor *preemption.Executor
	args            configv1.QuotaAwarePreemptionArgs
}

// NewPlugin initializes a new [Plugin] and returns it.
func NewPlugin(ctx context.Context, rawArgs runtime.Object, fh fwk.Handle, fts feature.Features) (fwk.Plugin, error) {
	logger := klog.FromContext(ctx).WithValues("plugin", PluginName)

	logger.Info("Parsing args for plugin")

	var args configv1.QuotaAwarePreemptionArgs
	if err := schedruntime.DecodeInto(rawArgs, &args); err != nil {
		return nil, err
	}
	configv1.SetDefaults_QuotaAwarePreemptionArgs(&args)

	logger.Info("Got args for plugin",
		"args", args)

	logger.Info("Setting up queue manager for plugin")
	queueMgr := queue.NewManager()

	logger.Info("Setting up queue synchronizer for plugin")
	schedClientset, err := schedclients.NewForConfig(fh.KubeConfig())
	if err != nil {
		return nil, err
	}

	schedInformerFactory := schedinformers.NewSharedInformerFactory(schedClientset, 0)

	if _, err := queue.NewSynchronizer(
		ctx,
		queueMgr,
		fh.SharedInformerFactory(),
		schedInformerFactory,
	); err != nil {
		return nil, err
	}

	// Eagerly register the PDB informer before SharedInformerFactory.Start() runs,
	// since preemption.NewEvaluator is created per-cycle in PostFilter.
	_ = fh.SharedInformerFactory().Policy().V1().PodDisruptionBudgets().Lister()

	started, err := statusControllers.Start(ctx, fh.SharedInformerFactory(), func() (func(context.Context), error) {
		logger.Info("Setting up queue status controller for plugin")
		leCfg := args.StatusController.LeaderElection
		statusController, err := queue.NewStatusController(
			ctx,
			queue.StatusControllerConfig{
				LeaderElection: queue.StatusLeaderElectionConfig{
					Enabled:        leCfg.LeaderElect != nil && *leCfg.LeaderElect,
					LeaseName:      leCfg.ResourceName,
					LeaseNamespace: leCfg.ResourceNamespace,
					LeaseDuration:  leCfg.LeaseDuration.Duration,
					RenewDeadline:  leCfg.RenewDeadline.Duration,
					RetryPeriod:    leCfg.RetryPeriod.Duration,
				},
			},
			fh.SharedInformerFactory(),
			schedInformerFactory,
			schedClientset.SchedulingV1().Queues(),
			fh.ClientSet().CoordinationV1(),
		)
		if err != nil {
			return nil, err
		}
		return statusController.Run, nil
	})
	if err != nil {
		return nil, err
	}
	if !started {
		logger.Info("Queue status controller already running for this scheduler instance; skipping duplicate initialization")
	}

	logger.Info("Initialized plugin")
	return &Plugin{
		queueMgr:        queueMgr,
		logger:          logger,
		fh:              fh,
		fts:             fts,
		preemptExecutor: preemption.NewExecutor(fh, fts),
		args:            args,
	}, nil
}

// Name returns name of the plugin.
func (plugin *Plugin) Name() string {
	return PluginName
}
