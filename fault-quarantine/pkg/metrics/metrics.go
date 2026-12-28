// Copyright (c) 2025, NVIDIA CORPORATION.  All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Status constants for metrics
const (
	// labelNode is the node-name label shared by the metrics below.
	labelNode = "node"
	// labelGroup is the label that names a circuit breaker. ADR-073 gives each node group a
	// circuit breaker of its own, so each series of a breaker metric names its breaker.
	labelGroup = "group"

	StatusPassed = "passed"
	StatusFailed = "failed"
)

// ClusterBreakerGroup is the value of the group label for the cluster breaker, which
// covers the nodes that are in no node group. With no node groups, it is the only breaker.
const ClusterBreakerGroup = "default"

var (
	// Event Processing Metrics
	TotalEventsReceived = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "fault_quarantine_events_received_total",
			Help: "Total number of events received from the watcher.",
		},
	)
	TotalEventsSuccessfullyProcessed = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "fault_quarantine_events_successfully_processed_total",
			Help: "Total number of events successfully processed.",
		},
	)
	ProcessingErrors = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "fault_quarantine_processing_errors_total",
			Help: "Total number of errors encountered during event processing.",
		},
		[]string{"error_type"},
	)
	ColdStartEvents = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "fault_quarantine_cold_start_events_total",
			Help: "Health events examined during fault-quarantine cold start.",
		},
		[]string{"result"},
	)
	ColdStartDuration = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "fault_quarantine_cold_start_duration_seconds",
			Help:    "Time spent recovering unresolved events during fault-quarantine startup.",
			Buckets: prometheus.ExponentialBuckets(0.1, 2, 18),
		},
	)

	// Node Quarantine Metrics
	TotalNodesQuarantined = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "fault_quarantine_nodes_quarantined_total",
			Help: "Total number of nodes quarantined.",
		},
		[]string{labelNode},
	)
	TotalNodesUnquarantined = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "fault_quarantine_nodes_unquarantined_total",
			Help: "Total number of nodes unquarantined.",
		},
		[]string{labelNode},
	)
	TotalNodesManuallyUncordoned = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "fault_quarantine_nodes_manually_uncordoned_total",
			Help: "Total number of nodes manually uncordoned.",
		},
		[]string{labelNode},
	)

	TotalNodesManuallyUntainted = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "fault_quarantine_nodes_manually_untainted_total",
			Help: "Total number of nodes manually untainted",
		},
		[]string{labelNode},
	)
	NodesPendingCancellation = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "fault_quarantine_nodes_pending_cancellation",
			Help: "Nodes waiting for their health events to be marked Cancelled after a manual uncordon, " +
				"a manual untaint or a dry-run switch.",
		},
	)
	CurrentQuarantinedNodes = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "fault_quarantine_current_quarantined_nodes",
			Help: "Nodes which are currently quarantined and undergoing breakfix",
		},
		[]string{labelNode},
	)

	// Taint and Cordon Metrics
	TaintsApplied = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "fault_quarantine_taints_applied_total",
			Help: "Total number of taints applied to nodes.",
		},
		[]string{"taint_key", "taint_effect"},
	)
	TaintsRemoved = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "fault_quarantine_taints_removed_total",
			Help: "Total number of taints removed from nodes.",
		},
		[]string{"taint_key", "taint_effect"},
	)
	LabelsApplied = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "fault_quarantine_labels_applied_total",
			Help: "Total number of quarantine labels applied to nodes.",
		},
		[]string{"label_key"},
	)
	LabelsRemoved = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "fault_quarantine_labels_removed_total",
			Help: "Total number of quarantine labels removed from nodes.",
		},
		[]string{"label_key"},
	)
	CordonsApplied = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "fault_quarantine_cordons_applied_total",
			Help: "Total number of cordons applied to nodes.",
		},
	)
	CordonsRemoved = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "fault_quarantine_cordons_removed_total",
			Help: "Total number of cordons removed from nodes.",
		},
	)
	// DryRunActions counts what dry run would have done. The quarantine metrics above
	// count only actions actually applied.
	DryRunActions = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "fault_quarantine_dry_run_actions_total",
			Help: "Total number of quarantine and unquarantine actions skipped by dry run.",
		},
		[]string{"action"},
	)

	// Ruleset Evaluation Metrics
	RulesetEvaluations = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "fault_quarantine_ruleset_evaluations_total",
			Help: "Total number of ruleset evaluations.",
		},
		[]string{"ruleset", "status"},
	)

	// Performance Metrics
	EventHandlingDuration = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "fault_quarantine_event_handling_duration_seconds",
			Help:    "Histogram of event handling durations.",
			Buckets: prometheus.DefBuckets,
		},
	)

	// Node Quarantine Duration Metrics
	NodeQuarantineDuration = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "fault_quarantine_node_quarantine_duration_seconds",
			Help:    "Time from health event generation to node quarantine completion.",
			Buckets: prometheus.DefBuckets,
		},
	)

	// Node Remediation Duration (end-to-end) Metrics
	NodeRemediationDurationSeconds = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "fault_quarantine_node_remediation_duration_seconds",
			Help:    "Node remediation time from health event generation to node unquarantine.",
			Buckets: prometheus.ExponentialBuckets(10, 1.5, 27),
		},
		[]string{"recommended_action"},
	)

	// Node Remediation Duration (excluding node-drainer time) Metrics
	NodeRemediationDurationExcludingDrainSeconds = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "fault_quarantine_node_remediation_duration_excluding_drain_seconds",
			Help:    "Node Remediation time excluding node-drainer duration.",
			Buckets: prometheus.ExponentialBuckets(10, 1.5, 19),
		},
		[]string{"recommended_action"},
	)

	// Event Processing Metrics
	EventBacklogSize = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "fault_quarantine_event_backlog_count",
			Help: "Number of health events which fault quarantine is yet to process.",
		},
	)

	// Circuit Breaker Metrics
	FaultQuarantineBreakerState = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "fault_quarantine_breaker_state",
			Help: "State of the fault quarantine breaker, by breaker.",
		},
		[]string{labelGroup, "state"},
	)
	FaultQuarantineBreakerUtilization = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "fault_quarantine_breaker_utilization",
			Help: "Utilization of the fault quarantine breaker, by breaker.",
		},
		[]string{labelGroup},
	)
	// FaultQuarantineBreakerNodes is the node count that each breaker measures its percentages
	// against.
	FaultQuarantineBreakerNodes = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "fault_quarantine_breaker_nodes",
			Help: "Number of nodes that the fault quarantine breaker measures its percentages against, by breaker.",
		},
		[]string{labelGroup},
	)
	FaultQuarantineBreakerThresholdNodes = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "fault_quarantine_breaker_threshold_nodes",
			Help: "Effective trip threshold of the fault quarantine breaker in nodes, by breaker and binding bound.",
		},
		[]string{labelGroup, "bound"},
	)
	// FaultQuarantineBreakerCordonedNodes is the standing count of each breaker that has
	// a standing bound: the nodes of the breaker that NVSentinel holds quarantined.
	FaultQuarantineBreakerCordonedNodes = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "fault_quarantine_breaker_cordoned_nodes",
			Help: "Number of nodes that NVSentinel held quarantined when the fault quarantine breaker last read that number, " +
				"by breaker. Reported for a breaker that has a standing bound.",
		},
		[]string{labelGroup},
	)
	// FaultQuarantineBreakerCordonedThresholdNodes is the standing threshold of each
	// breaker that has a standing bound.
	FaultQuarantineBreakerCordonedThresholdNodes = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "fault_quarantine_breaker_cordoned_threshold_nodes",
			Help: "Standing trip threshold of the fault quarantine breaker in nodes, by breaker and binding bound. " +
				"Reported for a breaker that has a standing bound.",
		},
		[]string{labelGroup, "bound"},
	)
	FaultQuarantineGetTotalNodesDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "fault_quarantine_get_total_nodes_duration_seconds",
			Help:    "Duration of getTotalNodes calls in seconds.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"result"},
	)
	FaultQuarantineGetTotalNodesErrors = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "fault_quarantine_get_total_nodes_errors_total",
			Help: "Total number of errors from getTotalNodes.",
		},
		[]string{"error_type"},
	)
)

const (
	DryRunActionQuarantine   = "quarantine"
	DryRunActionUnquarantine = "unquarantine"
)

func init() {
	// The count is unknown until an update cycle reports it, and the first
	// cycle only runs on the updater's first tick. Until then the gauge must
	// not sit at its registration value, 0, which reads as an empty backlog.
	EventBacklogSize.Set(-1)
}

// Present at zero from startup, so absence means the exporter is down rather than
// that dry run has not acted yet.
func init() {
	DryRunActions.WithLabelValues(DryRunActionQuarantine)
	DryRunActions.WithLabelValues(DryRunActionUnquarantine)
}

// The utilization of the cluster breaker is present at zero from startup. It was one gauge
// with no label before the breaker metrics had the group label, so it had a series from
// the start of the process, also with the circuit breaker off. A dashboard or an absent()
// alert can read that series.
func init() {
	FaultQuarantineBreakerUtilization.WithLabelValues(ClusterBreakerGroup)
}

// The setters below take the name of the breaker, which is the value of the group label.
// Each breaker sets and deletes only its own series. A setter that deletes before it sets
// is not atomic. Thus, do not call such a setter for one name from two goroutines at the
// same time.

func SetFaultQuarantineBreakerUtilization(group string, utilization float64) {
	FaultQuarantineBreakerUtilization.WithLabelValues(group).Set(utilization)
}

// SetFaultQuarantineBreakerNodes reports the node count that the breaker measures its
// percentages against.
func SetFaultQuarantineBreakerNodes(group string, nodes float64) {
	FaultQuarantineBreakerNodes.WithLabelValues(group).Set(nodes)
}

// SetFaultQuarantineBreakerThresholdNodes reports the effective threshold and which bound
// produced it. The series of this breaker are deleted first, so a change of binding bound
// leaves no stale series behind.
func SetFaultQuarantineBreakerThresholdNodes(group string, threshold float64, bound string) {
	FaultQuarantineBreakerThresholdNodes.DeletePartialMatch(prometheus.Labels{labelGroup: group})
	FaultQuarantineBreakerThresholdNodes.WithLabelValues(group, bound).Set(threshold)
}

// SetFaultQuarantineBreakerCordonedNodes reports the standing count of the breaker.
func SetFaultQuarantineBreakerCordonedNodes(group string, nodes float64) {
	FaultQuarantineBreakerCordonedNodes.WithLabelValues(group).Set(nodes)
}

// SetFaultQuarantineBreakerCordonedThresholdNodes reports the standing threshold and which
// bound produced it. The series of this breaker are deleted first, so a change of binding
// bound leaves no stale series behind.
func SetFaultQuarantineBreakerCordonedThresholdNodes(group string, threshold float64, bound string) {
	FaultQuarantineBreakerCordonedThresholdNodes.DeletePartialMatch(prometheus.Labels{labelGroup: group})
	FaultQuarantineBreakerCordonedThresholdNodes.WithLabelValues(group, bound).Set(threshold)
}

// DeleteFaultQuarantineBreakerCordonedThresholdNodes removes the standing threshold of a
// breaker to which no standing threshold applies now.
func DeleteFaultQuarantineBreakerCordonedThresholdNodes(group string) {
	FaultQuarantineBreakerCordonedThresholdNodes.DeletePartialMatch(prometheus.Labels{labelGroup: group})
}

func SetFaultQuarantineBreakerState(group, state string) {
	FaultQuarantineBreakerState.DeletePartialMatch(prometheus.Labels{labelGroup: group})
	FaultQuarantineBreakerState.WithLabelValues(group, state).Set(1)
}
