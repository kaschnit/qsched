package precedence

import (
	"github.com/kaschnit/qsched/internal/podutil"
	corev1 "k8s.io/api/core/v1"
	schedulingv1alpha3 "k8s.io/api/scheduling/v1alpha3"
	schedulingv1alpha3listers "k8s.io/client-go/listers/scheduling/v1alpha3"
	schedulingv1beta1listers "k8s.io/client-go/listers/scheduling/v1beta1"
)

// maxCompositePodGroupDepth bounds parent traversal to prevent infinite loops on cyclic references.
const maxCompositePodGroupDepth = 8

type Resolver struct {
	podGroupLister          schedulingv1beta1listers.PodGroupLister
	compositePodGroupLister schedulingv1alpha3listers.CompositePodGroupLister
}

type ResolverOption func(r *Resolver)

func WithPodGroupLister(lister schedulingv1beta1listers.PodGroupLister) ResolverOption {
	return func(r *Resolver) {
		r.podGroupLister = lister
	}
}

func WithCompositePodGroupLister(lister schedulingv1alpha3listers.CompositePodGroupLister) ResolverOption {
	return func(r *Resolver) {
		r.compositePodGroupLister = lister
	}
}

func NewResolver(opts ...ResolverOption) Resolver {
	var r Resolver
	for _, opt := range opts {
		opt(&r)
	}
	return r
}

// Resolve computes the precedence value for pod.
// For PodGroup member pods (when GenericWorkload is enabled), it resolves priority and
// workload-order from the pod's PodGroup or root CompositePodGroup, matching QueueSort.
// Returns (_, false) if pod references a PodGroup (or ancestor CompositePodGroup) that
// cannot currently be resolved.
func (r Resolver) Resolve(pod *corev1.Pod) (Value, bool) {
	if pod == nil {
		return Value{}, false
	}
	pgName := podutil.GroupNameOf(pod)
	if pgName == "" || r.podGroupLister == nil {
		return PodValue(pod), true
	}

	return r.ResolvePodGroup(pod.Namespace, pgName)
}

// ResolvePodGroup computes the effective precedence value for the PodGroup identified by
// namespace and name, resolving its root CompositePodGroup when present.
// Returns (_, false) if the PodGroup (or an ancestor CompositePodGroup) cannot be resolved.
func (r Resolver) ResolvePodGroup(namespace, name string) (Value, bool) {
	if r.podGroupLister == nil || name == "" {
		return Value{}, false
	}

	pg, err := r.podGroupLister.PodGroups(namespace).Get(name)
	if err != nil || pg == nil {
		return Value{}, false
	}

	if r.compositePodGroupLister != nil &&
		pg.Spec.ParentCompositePodGroupName != nil &&
		*pg.Spec.ParentCompositePodGroupName != "" {
		root, ok := r.ResolveRootCompositePodGroup(namespace, *pg.Spec.ParentCompositePodGroupName)
		if !ok {
			return Value{}, false
		}

		return CompositePodGroupValue(root), true
	}

	return PodGroupValue(pg), true
}

func (r Resolver) ResolveRootCompositePodGroup(namespace, name string) (*schedulingv1alpha3.CompositePodGroup, bool) {
	if r.compositePodGroupLister == nil {
		return nil, false
	}
	visited := make(map[string]struct{}, 2)
	currName := name
	for range maxCompositePodGroupDepth {
		if _, seen := visited[currName]; seen {
			return nil, false
		}
		visited[currName] = struct{}{}

		cpg, err := r.compositePodGroupLister.CompositePodGroups(namespace).Get(currName)
		if err != nil || cpg == nil {
			return nil, false
		}
		if cpg.Spec.ParentCompositePodGroupName == nil || *cpg.Spec.ParentCompositePodGroupName == "" {
			return cpg, true
		}
		currName = *cpg.Spec.ParentCompositePodGroupName
	}
	return nil, false
}
