package workloadordersort

import (
	"context"
	"fmt"

	configv1 "github.com/kaschnit/qsched/apis/config/v1"
	"github.com/kaschnit/qsched/internal/precedence"
	"k8s.io/apimachinery/pkg/runtime"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/cmd/kube-scheduler/app"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/feature"
	schedruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"
)

// PluginName is the name of the scheduling plugin.
const PluginName = "WorkloadOrderSort"

// Plugin is a kube-scheduler framework plugin for workload-order sorting.
type Plugin struct {
	activator *preFilterActivator
	resolver  precedence.Resolver
}

func Register(registry schedruntime.Registry) error {
	return registry.Register(PluginName, PluginFactory)
}

func WithPlugin() app.Option {
	return app.WithPlugin(PluginName, PluginFactory)
}

func PluginFactory(ctx context.Context, rawArgs runtime.Object, handle fwk.Handle) (fwk.Plugin, error) {
	fts := feature.NewSchedulerFeaturesFromGates(utilfeature.DefaultFeatureGate)
	factory := schedruntime.FactoryAdapter(fts, NewPlugin)
	return factory(ctx, rawArgs, handle)
}

func NewPlugin(ctx context.Context, rawArgs runtime.Object, handle fwk.Handle, fts feature.Features) (fwk.Plugin, error) {
	var args configv1.WorkloadOrderSortArgs
	if err := schedruntime.DecodeInto(rawArgs, &args); err != nil {
		return nil, fmt.Errorf("decode %s args: %w", PluginName, err)
	}
	configv1.SetDefaults_WorkloadOrderSortArgs(&args)

	if *args.PreFilterActivate.MaxPodsToActivate <= 0 {
		return nil, fmt.Errorf("%s preFilterActivate.maxPodsToActivate must be positive, got %d",
			PluginName, *args.PreFilterActivate.MaxPodsToActivate)
	}

	informerFactory := handle.SharedInformerFactory()
	informer := informerFactory.Core().V1().Pods().TypedInformer()
	handler := newWarningHandler(ctx, handle.ProfileName(), handle.EventRecorder())
	if _, err := informer.AddTypedEventHandler(handler); err != nil {
		return nil, fmt.Errorf("register workload-order warning handler: %w", err)
	}

	var resolverOpts []precedence.ResolverOption
	if fts.EnableGenericWorkload {
		pgInformer := informerFactory.Scheduling().V1beta1().PodGroups()
		if _, err := pgInformer.TypedInformer().AddTypedEventHandler(newPodGroupWarningHandler(handle.EventRecorder())); err != nil {
			return nil, fmt.Errorf("register podgroup workload-order warning handler: %w", err)
		}
		resolverOpts = append(resolverOpts, precedence.WithPodGroupLister(pgInformer.Lister()))

		if fts.EnableCompositePodGroup {
			cpgInformer := informerFactory.Scheduling().V1alpha3().CompositePodGroups()
			if _, err := cpgInformer.TypedInformer().AddTypedEventHandler(newCompositePodGroupWarningHandler(handle.EventRecorder())); err != nil {
				return nil, fmt.Errorf("register composite podgroup workload-order warning handler: %w", err)
			}
			resolverOpts = append(resolverOpts, precedence.WithCompositePodGroupLister(cpgInformer.Lister()))
		}
	}

	plugin := &Plugin{
		resolver: precedence.NewResolver(resolverOpts...),
	}
	if *args.PreFilterActivate.Enabled {
		activator, err := newPreFilterActivator(handle, fts, int(*args.PreFilterActivate.MaxPodsToActivate), plugin.resolver)
		if err != nil {
			return nil, fmt.Errorf("initialize preFilter activator: %w", err)
		}
		plugin.activator = activator
	}

	return plugin, nil
}

func (plugin *Plugin) Name() string {
	return PluginName
}
