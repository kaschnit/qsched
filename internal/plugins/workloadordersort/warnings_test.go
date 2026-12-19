//go:build unit

package workloadordersort

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/kaschnit/qsched/apis/scheduling"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	schedulingv1alpha3 "k8s.io/api/scheduling/v1alpha3"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/events"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/feature"
)

func warningPod(value *string) *corev1.Pod {
	pod := &corev1.Pod{
		Name:      "pod-a",
		Namespace: "tenant-a",
		UID:       types.UID("pod-a-uid"),
		Spec:      corev1.PodSpec{SchedulerName: "qsched"},
	}
	if value != nil {
		pod.Labels = map[string]string{scheduling.LabelKeyWorkloadOrder: *value}
	}
	return pod
}

func TestWarningHandler(t *testing.T) {
	tests := []struct {
		name        string
		oldPod      *corev1.Pod
		newPod      *corev1.Pod
		wantWarning bool
	}{
		{
			name:        "invalid on add",
			newPod:      warningPod(new("invalid")),
			wantWarning: true,
		},
		{
			name:   "missing on add",
			newPod: warningPod(nil),
		},
		{
			name:   "valid on add",
			newPod: warningPod(new("42")),
		},
		{
			name:   "unchanged invalid value",
			oldPod: warningPod(new("invalid")),
			newPod: warningPod(new("invalid")),
		},
		{
			name:        "missing changed to empty",
			oldPod:      warningPod(nil),
			newPod:      warningPod(new("")),
			wantWarning: true,
		},
		{
			name:        "invalid value changed",
			oldPod:      warningPod(new("invalid")),
			newPod:      warningPod(new("other")),
			wantWarning: true,
		},
		{
			name:   "invalid value corrected",
			oldPod: warningPod(new("invalid")),
			newPod: warningPod(new("42")),
		},
		{
			name:        "valid value becomes invalid",
			oldPod:      warningPod(new("42")),
			newPod:      warningPod(new("invalid")),
			wantWarning: true,
		},
		{
			name: "another scheduler profile",
			newPod: func() *corev1.Pod {
				pod := warningPod(new("invalid"))
				pod.Spec.SchedulerName = "other"
				return pod
			}(),
		},
		{
			name: "pod moves to this profile",
			oldPod: func() *corev1.Pod {
				pod := warningPod(new("invalid"))
				pod.Spec.SchedulerName = "other"
				return pod
			}(),
			newPod:      warningPod(new("invalid")),
			wantWarning: true,
		},
		{
			name: "already assigned",
			newPod: func() *corev1.Pod {
				pod := warningPod(new("invalid"))
				pod.Spec.NodeName = "node"
				return pod
			}(),
		},
		{
			name: "terminal pod",
			newPod: func() *corev1.Pod {
				pod := warningPod(new("invalid"))
				pod.Status.Phase = corev1.PodFailed
				return pod
			}(),
		},
		{
			name:   "different pod with same label",
			oldPod: warningPod(new("invalid")),
			newPod: func() *corev1.Pod {
				pod := warningPod(new("invalid"))
				pod.UID = "replacement-uid"
				return pod
			}(),
			wantWarning: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			recorder := events.NewFakeRecorder(2)
			handler := newWarningHandler(t.Context(), "qsched", recorder)
			if tt.oldPod == nil {
				handler.OnAdd(tt.newPod, false)
			} else {
				handler.OnUpdate(tt.oldPod, tt.newPod)
			}

			if tt.wantWarning {
				select {
				case event := <-recorder.Events:
					assert.Contains(t, event, "Warning InvalidWorkloadOrder")
					assert.Contains(t, event, "tenant-a/pod-a")
					assert.Contains(t, event, scheduling.LabelKeyWorkloadOrder)
					assert.Contains(t, event, fmt.Sprintf("%q", tt.newPod.Labels[scheduling.LabelKeyWorkloadOrder]))
				default:
					t.Fatal("expected a warning event")
				}
			}
			select {
			case event := <-recorder.Events:
				t.Fatalf("unexpected warning event: %s", event)
			default:
			}
		})
	}
}

type warningTestHandle struct {
	fwk.Handle
	factory  informers.SharedInformerFactory
	recorder events.EventRecorderLogger
}

func (h *warningTestHandle) SharedInformerFactory() informers.SharedInformerFactory {
	return h.factory
}

func (h *warningTestHandle) EventRecorder() events.EventRecorderLogger {
	return h.recorder
}

func (h *warningTestHandle) ProfileName() string {
	return "qsched"
}

func TestNewRegistersWarningHandler(t *testing.T) {
	recorder := events.NewFakeRecorder(2)
	client := fake.NewSimpleClientset(warningPod(new("invalid")))
	factory := informers.NewSharedInformerFactory(client, 0)
	handle := &warningTestHandle{factory: factory, recorder: recorder}

	_, err := NewPlugin(t.Context(), nil, handle, feature.Features{})
	require.NoError(t, err)
	factory.Start(t.Context().Done())
	t.Cleanup(factory.Shutdown)

	select {
	case event := <-recorder.Events:
		assert.Contains(t, event, "Warning InvalidWorkloadOrder")
		assert.Contains(t, event, "tenant-a/pod-a")
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for warning from pod informer")
	}
}

func TestNewReturnsHandlerRegistrationError(t *testing.T) {
	factory := informers.NewSharedInformerFactory(fake.NewSimpleClientset(), 0)
	informer := factory.Core().V1().Pods().Informer()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		informer.RunWithContext(ctx)
	}()
	cancel()
	<-done

	handle := &warningTestHandle{factory: factory, recorder: events.NewFakeRecorder(1)}
	_, err := NewPlugin(t.Context(), nil, handle, feature.Features{})
	require.ErrorContains(t, err, "register workload-order warning handler")
}

func warningPodGroup(value *string) *schedulingv1beta1.PodGroup {
	pg := &schedulingv1beta1.PodGroup{
		Name:      "pg-a",
		Namespace: "tenant-a",
		UID:       types.UID("pg-a-uid"),
	}
	if value != nil {
		pg.Labels = map[string]string{scheduling.LabelKeyWorkloadOrder: *value}
	}
	return pg
}

func TestPodGroupWarningHandler(t *testing.T) {
	tests := []struct {
		name        string
		oldPG       *schedulingv1beta1.PodGroup
		newPG       *schedulingv1beta1.PodGroup
		wantWarning bool
	}{
		{
			name:        "invalid on add",
			newPG:       warningPodGroup(new("invalid")),
			wantWarning: true,
		},
		{
			name:  "valid on add",
			newPG: warningPodGroup(new("42")),
		},
		{
			name:  "unchanged invalid value",
			oldPG: warningPodGroup(new("invalid")),
			newPG: warningPodGroup(new("invalid")),
		},
		{
			name:        "invalid value changed",
			oldPG:       warningPodGroup(new("invalid")),
			newPG:       warningPodGroup(new("other")),
			wantWarning: true,
		},
		{
			name: "already initially scheduled",
			newPG: func() *schedulingv1beta1.PodGroup {
				pg := warningPodGroup(new("invalid"))
				pg.Status.Conditions = []metav1.Condition{{
					Type:   schedulingv1beta1.PodGroupInitiallyScheduled,
					Status: metav1.ConditionTrue,
				}}
				return pg
			}(),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			recorder := events.NewFakeRecorder(2)
			handler := newPodGroupWarningHandler(recorder)
			if tt.oldPG == nil {
				handler.OnAdd(tt.newPG, false)
			} else {
				handler.OnUpdate(tt.oldPG, tt.newPG)
			}

			if tt.wantWarning {
				select {
				case event := <-recorder.Events:
					assert.Contains(t, event, "Warning InvalidWorkloadOrder")
					assert.Contains(t, event, "PodGroup tenant-a/pg-a")
					assert.Contains(t, event, scheduling.LabelKeyWorkloadOrder)
				default:
					t.Fatal("expected a warning event")
				}
			}
			select {
			case event := <-recorder.Events:
				t.Fatalf("unexpected warning event: %s", event)
			default:
			}
		})
	}
}

func TestNewRegistersPodGroupAndCompositePodGroupWarningHandlers(t *testing.T) {
	cpg := &schedulingv1alpha3.CompositePodGroup{
		Name:      "cpg-a",
		Namespace: "tenant-a",
		UID:       types.UID("cpg-a-uid"),
		Labels:    map[string]string{scheduling.LabelKeyWorkloadOrder: "bad"},
	}

	recorder := events.NewFakeRecorder(4)
	client := fake.NewSimpleClientset(warningPodGroup(new("invalid")), cpg)
	factory := informers.NewSharedInformerFactory(client, 0)
	handle := &warningTestHandle{factory: factory, recorder: recorder}

	fts := feature.Features{
		EnableGenericWorkload:   true,
		EnableCompositePodGroup: true,
	}
	_, err := NewPlugin(t.Context(), nil, handle, fts)
	require.NoError(t, err)
	factory.Start(t.Context().Done())
	t.Cleanup(factory.Shutdown)

	var seen []string
	for range 2 {
		select {
		case event := <-recorder.Events:
			seen = append(seen, event)
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for podgroup warnings; got %v", seen)
		}
	}
	assert.Contains(t, fmt.Sprint(seen), "PodGroup tenant-a/pg-a")
	assert.Contains(t, fmt.Sprint(seen), "CompositePodGroup tenant-a/cpg-a")
}
