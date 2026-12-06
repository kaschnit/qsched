package workloadordersort

import (
	"context"
	"fmt"

	configv1 "github.com/kaschnit/qsched/apis/config/v1"
	"k8s.io/apimachinery/pkg/runtime"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/cmd/kube-scheduler/app"
	schedruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"
)

// PluginName is the name of the scheduling plugin.
const PluginName = "WorkloadOrderSort"

// Plugin is a kube-scheduler framework plugin for workload-order sorting.
type Plugin struct {
	activator *preFilterActivator
}

func Register(registry schedruntime.Registry) error {
	return registry.Register(PluginName, NewPlugin)
}

func WithPlugin() app.Option {
	return app.WithPlugin(PluginName, NewPlugin)
}

func NewPlugin(ctx context.Context, rawArgs runtime.Object, handle fwk.Handle) (fwk.Plugin, error) {
	var args configv1.WorkloadOrderSortArgs
	if err := schedruntime.DecodeInto(rawArgs, &args); err != nil {
		return nil, fmt.Errorf("decode %s args: %w", PluginName, err)
	}
	configv1.SetDefaults_WorkloadOrderSortArgs(&args)

	if *args.PreFilterActivate.MaxPodsToActivate <= 0 {
		return nil, fmt.Errorf("%s preFilterActivate.maxPodsToActivate must be positive, got %d",
			PluginName, *args.PreFilterActivate.MaxPodsToActivate)
	}

	informer := handle.SharedInformerFactory().Core().V1().Pods().TypedInformer()
	handler := newWarningHandler(ctx, handle.ProfileName(), handle.EventRecorder())
	if _, err := informer.AddTypedEventHandler(handler); err != nil {
		return nil, fmt.Errorf("register workload-order warning handler: %w", err)
	}

	plugin := &Plugin{}
	if *args.PreFilterActivate.Enabled {
		activator, err := newPreFilterActivator(handle, int(*args.PreFilterActivate.MaxPodsToActivate))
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
