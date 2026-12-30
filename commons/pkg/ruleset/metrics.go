// Copyright (c) 2026, NVIDIA CORPORATION.  All rights reserved.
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

package ruleset

import (
	"errors"
	"log/slog"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

const (
	labelService = "service"
	labelRuleSet = "rule_set"

	matchesMetricName = "nvsentinel_rule_set_matches_total"
	errorsMetricName  = "nvsentinel_rule_set_errors_total"
)

// Metrics counts the wins and the evaluation errors of each rule set.
// Both counters use the labels service and rule_set, so every component reports them the same way.
type Metrics struct {
	service string
	matches *prometheus.CounterVec
	errors  *prometheus.CounterVec
}

// MetricsOption configures how Metrics registers its counters.
type MetricsOption func(*metricsConfig)

type metricsConfig struct {
	registerer prometheus.Registerer
}

// WithRegisterer sets the Prometheus registerer for the counters.
// The default is prometheus.DefaultRegisterer. A controller-runtime binary
// passes its own registry, because that is the registry its metrics page reads.
func WithRegisterer(registerer prometheus.Registerer) MetricsOption {
	return func(cfg *metricsConfig) {
		cfg.registerer = registerer
	}
}

// NewMetrics registers the rule set counters for one component.
// Call it once for a registerer. A second registration of the same metric name panics.
func NewMetrics(service string, opts ...MetricsOption) *Metrics {
	cfg := &metricsConfig{
		registerer: prometheus.DefaultRegisterer,
	}

	for _, opt := range opts {
		opt(cfg)
	}

	factory := promauto.With(cfg.registerer)

	return &Metrics{
		service: service,
		matches: factory.NewCounterVec(
			prometheus.CounterOpts{
				Name: matchesMetricName,
				Help: "Total number of decisions that a rule set won.",
			},
			[]string{labelService, labelRuleSet},
		),
		errors: factory.NewCounterVec(
			prometheus.CounterOpts{
				Name: errorsMetricName,
				Help: "Total number of rule set evaluations that returned an error.",
			},
			[]string{labelService, labelRuleSet},
		),
	}
}

// Init creates a zero series for each rule set, on both counters.
// Call it at startup with the names from Names of each Evaluator. A count that exists is not reset.
// A series that is never created is absent, so a rule set that never wins would not show zero.
func (m *Metrics) Init(ruleSets ...string) {
	for _, name := range ruleSets {
		m.matches.WithLabelValues(m.service, name)
		m.errors.WithLabelValues(m.service, name)
	}
}

// Observe records one decision. The caller chooses when a decision counts.
//
// An *EvaluationError adds one to the error counter for that rule set.
// Observe checks the error first, so a matched winner is not also counted.
// A match with no error adds one to the match counter for the winner.
// No match and no error changes nothing: the caller uses its default.
// Any other error is unexpected. Observe logs it and does not count it.
func Observe[T Entry](metrics *Metrics, winner T, matched bool, err error) {
	var evalErr *EvaluationError
	if errors.As(err, &evalErr) {
		metrics.errors.WithLabelValues(metrics.service, evalErr.RuleSet).Inc()

		return
	}

	if err != nil {
		slog.Warn("rule set evaluation returned an unexpected error",
			"service", metrics.service, "error", err)

		return
	}

	if !matched {
		return
	}

	metrics.matches.WithLabelValues(metrics.service, winner.Common().Name).Inc()
}
