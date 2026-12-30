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

package reconciler

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

const (
	labelRuleName = "rule_name"
	labelNodeName = "node_name"
)

var (
	totalEventsReceived = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "health_event_analyzer_events_received_total",
			Help: "Total number of events received from the watcher.",
		},
		[]string{labelNodeName},
	)
	totalEventsSuccessfullyProcessed = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "health_event_analyzer_events_successfully_processed_total",
			Help: "Total number of events successfully processed.",
		},
	)
	totalEventProcessingError = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "health_event_analyzer_event_processing_errors",
			Help: "Total number of errors encountered during event processing.",
		},
		[]string{"error_type"},
	)

	fatalEventsPublishedTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "fatal_events_published_total",
			Help: "Total number of times a fatal event is published for an entity.",
		},
		[]string{"entity_value"},
	)

	recoveryEventsPublishedTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "recovery_events_published_total",
			Help: "Total number of recovery health events accepted by the platform connector, " +
				"including republishes awaiting storage.",
		},
		[]string{labelRuleName, labelNodeName},
	)

	ruleMatchedTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "rule_matched_total",
			Help: "Total number of times a rule matched for a node",
		},
		[]string{labelRuleName, labelNodeName},
	)

	// ruleMatchedEntityTotal counts matches by impacted entity. Series are
	// recorded only when ruleMatchedEntityMetricEnabled is set.
	ruleMatchedEntityTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "rule_matched_entity_total",
			Help: "Total number of times a rule matched, labeled by the entity it selected on.",
		},
		[]string{labelRuleName, labelNodeName, "entity_type", "entity_value"},
	)

	mongoQueryExecutionDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "mongo_query_execution_duration_seconds",
			Help:    "Histogram of MongoDB pipeline execution durations.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{labelRuleName},
	)

	// ruleQueryDuration times the history query of a portable rule.
	ruleQueryDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "health_event_analyzer_rule_query_duration_seconds",
			Help:    "Histogram of the durations of the history queries of portable rules.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{labelRuleName, "datastore"},
	)

	// ruleSkippedTotal counts events for which a rule ran no query because its when
	// expression or the gate of its match was false.
	ruleSkippedTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "health_event_analyzer_rule_skipped_total",
			Help: "Total number of rule evaluations skipped because the rule's when expression, " +
				"or the gate of its match, was false.",
		},
		[]string{labelRuleName},
	)

	// ruleMatchErrorsTotal counts failed evaluations of the match of a portable rule, or of its gate. The rule
	// does not match the event.
	ruleMatchErrorsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "health_event_analyzer_rule_match_errors_total",
			Help: "Total number of times the match of a portable rule, or its gate, failed to evaluate. " +
				"The rule did not match.",
		},
		[]string{labelRuleName},
	)

	// ruleWhenErrorsTotal counts failed when evaluations. The rule's query runs anyway, so a
	// non-zero rate means a when expression needs fixing, not that a match was missed.
	ruleWhenErrorsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "health_event_analyzer_rule_when_errors_total",
			Help: "Total number of times a rule's when expression failed to evaluate. The rule was evaluated anyway.",
		},
		[]string{labelRuleName},
	)

	// performance metrics
	eventHandlingDuration = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "health_event_analyzer_event_handling_duration_seconds",
			Help:    "Histogram of event handling durations.",
			Buckets: prometheus.DefBuckets,
		},
	)
)
