# Workload Ordering

## Motivation

Kubernetes normally orders pending pods by priority, then by their time in the
scheduling queue. This works well for individual pods, but does not preserve the
order of workloads that create replacement pods over time.

For example, consider two equally prioritized Jobs that each run many
short-lived pods. Even if the first Job was created much earlier, its
replacement pods enter the scheduling queue alongside the second Job's pods.
Under contention, both Jobs can continue making progress rather than the
earlier Job receiving most of the available capacity.

Workload ordering lets a pod carry a value shared with other pods from the same
workload. At equal priority, pods with earlier workload-order values are
favored, including replacement pods created after another workload started.
The mechanism is not tied to Jobs: it can also be used by RayClusters,
Deployments, or other controllers that create pods.

This design is inspired by YuniKorn's application-level ordering. Unlike an
application ID, workload order is a sortable value carried by each pod; the
scheduler does not discover or track applications.

## Pod interface

Set the `scheduling.qsched.io/workload-order` label on each pod in a workload:

```yaml
metadata:
  labels:
    scheduling.qsched.io/workload-order: "1735689600000"
```

The value is an unsigned 64-bit integer written as ASCII decimal digits, in
the range 0 through 18446744073709551615. Values are compared numerically, not
lexicographically; leading zeroes do not change their meaning. An epoch
timestamp in milliseconds is one possible convention, but the scheduler does
not interpret the number as a timestamp.

A missing label means the pod has no workload order. An empty value, a
non-decimal value, or a value outside the supported range is invalid. The
scheduler treats an invalid value as unspecified and emits a warning event on
the pod identifying the value. It reports pending pods for the configured
scheduler profile when first observed or when the value changes, rather than
on each queue comparison. Invalid values do not prevent scheduling.

A workload creator should put the same value on all its pods, including
replacements. The value is not a unique group ID: unrelated workloads with the
same value are simply tied at this level. Updating the label on a pending pod
changes its order for subsequent scheduling attempts; it does not interrupt an
attempt already in progress or affect a running pod.

## Ordering

The scheduler orders eligible pending pods using these keys, in order:

1. **Pod priority**, higher first.
2. **Workload order**, lower values first. Pods without a value sort after pods
   with one at the same priority.
3. **Scheduling queue timestamp**, earlier first.

The final tie-breaker preserves the default scheduler's behavior among pods with
the same workload order and among pods without a value. This is the timestamp
used by the scheduler's queue, not necessarily the pod's creation time; it can
change when a pod is requeued after a scheduling attempt.

The scheduler does not discover parent objects, assign group IDs, or maintain
group state. It compares values globally, including across qsched queues and
namespaces. Workloads that use the feature must therefore use a compatible
ordering convention. A pod template does not automatically inherit its parent's
creation time, so the creator or another controller must supply the value.
When both pods lack a valid value, the scheduler uses the queue timestamp
directly. The comparison must be consistent for every pair of pods.

## Scheduler architecture

Implement ordering as a scheduler framework `QueueSort` plugin,
`WorkloadOrderSort`, replacing the default `PrioritySort` plugin. It compares
the priority, workload-order value, and queue timestamp without needing a new
CRD or persistent scheduler state. Kubernetes uses one queue-sort plugin for
the scheduler process, so all profiles in that process must use the same
plugin and configuration.

The scheduler framework can also queue `PodGroup` and `CompositePodGroup`
scheduling entities. Matching Kubernetes's priority rules for pod groups,
`WorkloadOrderSort` reads `scheduling.qsched.io/workload-order` directly from
the `PodGroup` (or root `CompositePodGroup`) object's labels and ignores member
pods' labels. When `GenericWorkload` (or `CompositePodGroup`) is enabled, the
`PreFilter` activator, `SignPod`, and invalid-label warning handler also
resolve workload order and priority from the `PodGroup` (or root
`CompositePodGroup`).

Queue sorting determines which **eligible** pod is attempted next; it does not
make an unschedulable pod eligible. Plugins that reject pods should use
`EventsToRegister` and queueing hints to identify changes that may make those
pods schedulable again. For example, a pod completion can free node resources,
and a quota change can allow a previously rejected pod to fit. Accurate hints
help waiting pods return to scheduling promptly while avoiding retries on
unrelated events. Existing resource-fit and quota-aware plugins are responsible
for their respective hints; the queue-sort plugin does not replace them.

## Behavior under contention

The goal is to favor the earlier workload most of the time when equally
prioritized workloads contend for the same scarce resources, such as GPUs.
This is not strict FIFO scheduling. An earlier pod may be unschedulable, in
backoff, or not yet requeued when a later pod is attempted. Different resource
requirements and node constraints can also make a later pod fit when an earlier
one cannot. Queueing hints reduce delays but do not generally bypass backoff.

Workload order does not reserve capacity, override quota or placement
constraints, or cause equal-priority running pods to be preempted. Higher pod
priority still takes precedence. Continuously arriving pods with an order value
can starve pods without one at the same priority.

Validation should include sustained contention for a scarce resource, with
multiple priorities and workload-order values. It should measure how often
capacity goes to the favored workload, including when pods are retried after
backoff, rather than assuming that queue sorting alone guarantees the outcome.
Comparator tests should also cover missing and invalid values, numeric ordering,
equal values, label updates, and priority taking precedence over workload order.

## Implementation Plan

Each step includes implementation and tests and can be reviewed independently.

1. **Parse workload-order labels.** Add the label constant and a parser that
   distinguishes valid, missing, and invalid values. Test numeric boundaries,
   leading zeroes, malformed values, and overflow.
2. **Implement `WorkloadOrderSort`.** Add the QueueSort plugin and comparator,
   without enabling it yet. Test priority, workload order, queue timestamps,
   missing and invalid values, consistency, label changes, and pod groups.
3. **Report invalid labels.** Warn with the pod and invalid value without
   repeatedly logging during comparisons. Test repeated observations and
   corrected labels.
4. **Register and enable the plugin.** Register it in the scheduler, replace
   `PrioritySort` in the chart, and update the test harness and configuration
   documentation. Test scheduler configuration and startup, including multiple
   profiles and an explicit opt-out.
5. **Validate scheduling under contention.** Add integration tests for ordering
   across queues, priorities, and label updates. Add a sustained scarce-resource
   contention scenario that measures how often the favored workload gets
   capacity, including retries. Review the measurement and acceptance threshold
   before making it a pass/fail guarantee.
