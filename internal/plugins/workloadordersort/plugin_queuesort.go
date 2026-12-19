package workloadordersort

import (
	"github.com/kaschnit/qsched/internal/precedence"
	fwk "k8s.io/kube-scheduler/framework"
)

var _ fwk.QueueSortPlugin = (*Plugin)(nil)

func (plugin *Plugin) Less(a, b fwk.QueuedEntityInfo) bool {
	aPrecedence := precedence.QueuedEntityValue(a)
	bPrecedence := precedence.QueuedEntityValue(b)
	if c := aPrecedence.Compare(bPrecedence); c != 0 {
		return c < 0
	}

	// Break remaining ties by scheduler queue time.
	return a.GetTimestamp().Before(b.GetTimestamp())
}
