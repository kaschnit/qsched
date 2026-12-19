package kubetest

import (
	"maps"

	schedulingapi "github.com/kaschnit/qsched/apis/scheduling"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func NewPod(name string, opts ...PodOption) *corev1.Pod {
	p := &corev1.Pod{
		Name: name,
	}

	for _, opt := range opts {
		opt(p)
	}

	return p
}

type PodOption func(*corev1.Pod)

func WithPodName(name string) PodOption {
	return func(p *corev1.Pod) {
		p.Name = name
	}
}

func WithPodNamespace(namespace string) PodOption {
	return func(p *corev1.Pod) {
		p.Namespace = namespace
	}
}

func WithPodSchedulerName(schedulerName string) PodOption {
	return func(p *corev1.Pod) {
		p.Spec.SchedulerName = schedulerName
	}
}

func AddPodContainer(containers ...corev1.Container) PodOption {
	return func(p *corev1.Pod) {
		p.Spec.Containers = append(p.Spec.Containers, containers...)
	}
}

func WithQueue(queueName string) PodOption {
	return func(p *corev1.Pod) {
		if p.Labels == nil {
			p.Labels = make(map[string]string)
		}

		p.Labels[schedulingapi.LabelKeyQueue] = queueName
	}
}

func WithPriorityClass(priorityClassName string) PodOption {
	return func(p *corev1.Pod) {
		p.Spec.PriorityClassName = priorityClassName
	}
}

func WithLabels(labels map[string]string) PodOption {
	return func(p *corev1.Pod) {
		if p.Labels == nil {
			p.Labels = make(map[string]string, len(labels))
		}
		maps.Copy(p.Labels, labels)
	}
}

func WithFinalizer(finalizer string) PodOption {
	return func(p *corev1.Pod) {
		p.Finalizers = append(p.Finalizers, finalizer)
	}
}

func WithNodeSelector(selector map[string]string) PodOption {
	return func(p *corev1.Pod) {
		p.Spec.NodeSelector = maps.Clone(selector)
	}
}

func WithToleration(toleration corev1.Toleration) PodOption {
	return func(p *corev1.Pod) {
		p.Spec.Tolerations = append(p.Spec.Tolerations, toleration)
	}
}

func WithPodAntiAffinity(matchLabels map[string]string) PodOption {
	return func(p *corev1.Pod) {
		p.Spec.Affinity = &corev1.Affinity{
			PodAntiAffinity: &corev1.PodAntiAffinity{
				RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{
					LabelSelector: &metav1.LabelSelector{MatchLabels: matchLabels},
					TopologyKey:   corev1.LabelHostname,
				}},
			},
		}
	}
}
