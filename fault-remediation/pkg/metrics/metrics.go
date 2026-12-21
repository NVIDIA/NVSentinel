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
	crmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/nvidia/nvsentinel/commons/pkg/ruleset"
)

// CR Status constants for event processing metrics
const (
	// labelNodeName is the node-name label shared by the metrics below.
	labelNodeName = "node_name"
	// labelAction is the action label shared by the metrics below.
	labelAction = "action"

	CRStatusCreated = "created"
	CRStatusSkipped = "skipped"
	CRStatusWaiting = "waiting"
	// CRStatusStopped counts events that a stop rule set matched. They get no CR.
	CRStatusStopped = "stopped"

	// EscalationHeldNarrowDrain is a next tier that the drain of the fault does not cover. The fault repeats its tier.
	EscalationHeldNarrowDrain = "narrow_drain"
	// EscalationHeldLastTier is a fault whose last tier failed or came back. The node stays with the operator.
	EscalationHeldLastTier = "last_tier"
	// EscalationHeldHandoff is a fault whose tier handed the node to the operator.
	EscalationHeldHandoff = "handoff"
	// EscalationHeldFleetLimit is a next tier that would add a node past escalation.maxConcurrentNodes. The fault
	// repeats its tier.
	EscalationHeldFleetLimit = "fleet_limit"
)

var (
	//TODO: evaluate and remove redundant metrics with ctrl-runtime defaults

	// Event Processing Metrics
	TotalEventsReceived = promauto.With(crmetrics.Registry).NewCounter(
		prometheus.CounterOpts{
			Name: "fault_remediation_events_received_total",
			Help: "Total number of events received from the Watcher.",
		},
	)
	EventsProcessed = promauto.With(crmetrics.Registry).NewCounterVec(
		prometheus.CounterOpts{
			Name: "fault_remediation_events_processed_total",
			Help: "Total number of remediation events processed by CR creation status.",
		},
		[]string{"cr_status", labelNodeName},
	)
	ProcessingErrors = promauto.With(crmetrics.Registry).NewCounterVec(
		prometheus.CounterOpts{
			Name: "fault_remediation_processing_errors_total",
			Help: "Total number of errors encountered during event processing.",
		},
		[]string{"error_type", labelNodeName},
	)
	TotalUnsupportedRemediationActions = promauto.With(crmetrics.Registry).NewCounterVec(
		prometheus.CounterOpts{
			Name: "fault_remediation_unsupported_actions_total",
			Help: "Total number of health events with currently unsupported remediation actions.",
		},
		[]string{labelAction, labelNodeName},
	)

	// CurrentRemediationStoppedNodes is 1 while a node's state label is remediation-stopped.
	// RemediationStoppedNodesGauge sets it from the live label and deletes the series when the
	// label changes or the node is deleted, so a restart rebuilds it.
	CurrentRemediationStoppedNodes = promauto.With(crmetrics.Registry).NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "fault_remediation_current_remediation_stopped_nodes",
			Help: "Nodes whose state label is remediation-stopped. The series is absent for every other state.",
		},
		[]string{labelNodeName},
	)

	// Performance Metrics
	EventHandlingDuration = promauto.With(crmetrics.Registry).NewHistogram(
		prometheus.HistogramOpts{
			Name:    "fault_remediation_event_handling_duration_seconds",
			Help:    "Histogram of event handling durations.",
			Buckets: prometheus.DefBuckets,
		},
	)

	// CR Generation Duration Metrics
	CRGenerationDuration = promauto.With(crmetrics.Registry).NewHistogram(
		prometheus.HistogramOpts{
			Name:    "fault_remediation_cr_generate_duration_seconds",
			Help:    "Time from drain completion to maintenance CR creation.",
			Buckets: prometheus.DefBuckets,
		},
	)

	// Log Collection Job Metrics
	LogCollectorJobs = promauto.With(crmetrics.Registry).NewCounterVec(
		prometheus.CounterOpts{
			Name: "fault_remediation_log_collector_jobs_total",
			Help: "Total number of log collector jobs.",
		},
		[]string{labelNodeName, "status"},
	)
	LogCollectorJobDuration = promauto.With(crmetrics.Registry).NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "fault_remediation_log_collector_job_duration_seconds",
			Help:    "Duration of log collector jobs in seconds.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{labelNodeName, "status"},
	)
	LogCollectorErrors = promauto.With(crmetrics.Registry).NewCounterVec(
		prometheus.CounterOpts{
			Name: "fault_remediation_log_collector_errors_total",
			Help: "Total number of errors encountered in log collector operations.",
		},
		[]string{"error_type", labelNodeName},
	)

	// EscalationTiersDropped counts the tiers of escalation ladders that fault-remediation cannot run, by action and
	// reason.
	EscalationTiersDropped = promauto.With(crmetrics.Registry).NewCounterVec(
		prometheus.CounterOpts{
			Name: "fault_remediation_escalation_tiers_dropped_total",
			Help: "Tiers of escalation ladders that fault-remediation dropped because it cannot run them.",
		},
		[]string{labelAction, "reason"},
	)
	// EscalationTiersStarted counts the tiers past the first that fault-remediation started, by action.
	EscalationTiersStarted = promauto.With(crmetrics.Registry).NewCounterVec(
		prometheus.CounterOpts{
			Name: "fault_remediation_escalation_tiers_started_total",
			Help: "Tiers past the first of escalation ladders that fault-remediation started.",
		},
		[]string{labelAction},
	)
	// EscalationsHeld counts the faults that did not move to their next tier, by reason.
	EscalationsHeld = promauto.With(crmetrics.Registry).NewCounterVec(
		prometheus.CounterOpts{
			Name: "fault_remediation_escalations_held_total",
			Help: "Faults on an escalation ladder that did not move to their next tier.",
		},
		[]string{"reason"},
	)

	// RuleSets counts the wins and the evaluation errors of each stop rule set.
	// fault-remediation serves only the controller-runtime registry.
	RuleSets = ruleset.NewMetrics("fault-remediation", ruleset.WithRegisterer(crmetrics.Registry))
)
