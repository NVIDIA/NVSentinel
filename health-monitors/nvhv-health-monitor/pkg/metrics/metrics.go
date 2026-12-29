// Copyright (c) 2026, NVIDIA CORPORATION.  All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package metrics holds the Prometheus metrics of nvhv-health-monitor.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

const (
	labelNode      = "node"
	labelCode      = "code"
	labelCheckName = "check_name"
	labelFatal     = "is_fatal"
	labelHealthy   = "is_healthy"
	labelReason    = "reason"
	labelGPUUUID   = "gpu_uuid"
	labelErrorCode = "error_code"
	labelStrategy  = "processing_strategy"
	labelCategory  = "category"
)

// Reasons of XidProcessingErrors.
const (
	// ReasonEventsUnreadable: a result's observed events could not be read.
	ReasonEventsUnreadable = "events_unreadable"
	// ReasonInsufficientData: a CRITICAL or WARNING Xid result has no Xid lines to
	// build its events from, so its fault is not sent.
	ReasonInsufficientData = "insufficient_data"
	// ReasonResetLinesUnreadable: the GPU reset lines could not be read.
	ReasonResetLinesUnreadable = "reset_lines_unreadable"
	// ReasonResetGPUUnknown: a reset GPU is not in the metadata file; no event sent.
	ReasonResetGPUUnknown = "reset_gpu_unknown"
)

var (
	// Unreachable is 1 while the monitor's calls to NVHV are failing and 0
	// once NVHV answers.
	Unreachable = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "nvhv_health_monitor_unreachable",
		Help: "1 while calls to NVHV are failing, 0 while NVHV answers",
	}, []string{labelNode})

	// EvaluateFailures counts failed calls to NVHV by gRPC status code.
	EvaluateFailures = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "nvhv_health_monitor_evaluate_failures_total",
		Help: "Total number of failed NVHV Evaluate calls, by gRPC status code",
	}, []string{labelNode, labelCode})

	// EventsPublished counts health events delivered to the platform connector.
	EventsPublished = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "nvhv_health_monitor_events_published_total",
		Help: "Total number of health events delivered to the platform connector",
	}, []string{labelNode, labelCheckName, labelFatal, labelHealthy})

	// XIDEvents counts XID health events delivered to the platform connector. A
	// code with an NVLink5 sub-component has it as a suffix, such as 149.NETIR.
	// error_code is empty for a healthy event, and gpu_uuid when the event names
	// no GPU.
	XIDEvents = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "nvhv_health_monitor_xid_events_total",
		Help: "Total number of XID health events delivered to the platform connector",
	}, []string{labelNode, labelErrorCode, labelGPUUUID, labelFatal, labelHealthy, labelStrategy})

	// XidProcessingErrors counts Xid results and GPU resets that produced no event.
	XidProcessingErrors = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "nvhv_health_monitor_xid_processing_errors_total",
		Help: "Total number of Xid results and GPU resets the monitor could not turn into an event, by reason",
	}, []string{labelNode, labelReason})

	// PublishFailures counts batches the platform connector did not accept.
	PublishFailures = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "nvhv_health_monitor_publish_failures_total",
		Help: "Total number of event batches that failed to publish",
	}, []string{labelNode})

	// DCGMActiveFaults tracks active DCGM watch and outage faults (1 active, 0 cleared).
	DCGMActiveFaults = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "nvhv_health_monitor_dcgm_active_faults",
		Help: "Active DCGM watch and outage faults (1 active, 0 cleared)",
	}, []string{labelNode, labelCheckName, labelGPUUUID, labelErrorCode, labelFatal, labelStrategy})

	// EvaluateDuration is how long each NVHV Evaluate call took, whether it
	// succeeded or failed.
	EvaluateDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "nvhv_health_monitor_evaluate_duration_seconds",
		Help:    "Duration of NVHV Evaluate calls in seconds, successful or not",
		Buckets: []float64{0.1, 0.5, 1, 2, 5, 10, 30, 60, 120},
	}, []string{labelNode})

	// SkippedChecks counts the checks that NVHV's latest verdict skipped. reason
	// is NVHV's skip reason, such as SIGNAL_UNAVAILABLE_ARCHITECTURE or
	// CHECK_DISABLED. The monitor logs the names of the checks.
	SkippedChecks = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "nvhv_health_monitor_skipped_checks",
		Help: "Number of checks that NVHV skipped in its latest verdict, by category and skip reason",
	}, []string{labelNode, labelCategory, labelReason})

	// DCGMSuppressedIncidents counts DCGM error codes dropped by suppression.
	DCGMSuppressedIncidents = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "nvhv_health_monitor_dcgm_suppressed_incidents_total",
		Help: "Total number of DCGM error codes dropped by suppression",
	}, []string{labelNode, labelErrorCode})

	// DCGMGPUCollectionErrors counts polls where NVHV failed to read DCGM health
	// for one GPU (or "unknown" when the GPU UUID is unavailable or the error is unowned).
	DCGMGPUCollectionErrors = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "nvhv_health_monitor_dcgm_gpu_collection_errors_total",
		Help: "Total polls where NVHV failed to read DCGM health for a GPU",
	}, []string{labelNode, labelGPUUUID})
)
