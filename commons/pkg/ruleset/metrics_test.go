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

package ruleset_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/commons/pkg/ruleset"
)

const (
	matchesMetric = "nvsentinel_rule_set_matches_total"
	errorsMetric  = "nvsentinel_rule_set_errors_total"

	labelService = "service"
	labelRuleSet = "rule_set"

	serviceNodeDrainer      = "node-drainer"
	serviceFaultRemediation = "fault-remediation"
	ruleSetSkipLegacyPool   = "skip-legacy-pool"
	ruleSetBroken           = "broken"
	ruleSetLater            = "later"
)

// counts is the expected value of both counters for one rule set.
type counts struct {
	matches float64
	errors  float64
}

func TestObserve_Result_UpdatesAtMostOneCounter(t *testing.T) {
	t.Parallel()

	missingLabel := errors.New("missing label")
	bothZero := map[string]counts{
		ruleSetSkipLegacyPool: {},
		ruleSetBroken:         {},
	}

	tests := []struct {
		name    string
		winner  string
		matched bool
		err     error
		want    map[string]counts
	}{
		{
			name:    "Winner",
			winner:  ruleSetSkipLegacyPool,
			matched: true,
			want: map[string]counts{
				ruleSetSkipLegacyPool: {matches: 1},
				ruleSetBroken:         {},
			},
		},
		{
			name: "NoMatch",
			want: bothZero,
		},
		{
			name: "EvaluationError",
			err:  &ruleset.EvaluationError{RuleSet: ruleSetBroken, Err: missingLabel},
			want: map[string]counts{
				ruleSetSkipLegacyPool: {},
				ruleSetBroken:         {errors: 1},
			},
		},
		{
			name: "WrappedEvaluationError",
			err: fmt.Errorf("evaluate rule sets: %w",
				&ruleset.EvaluationError{RuleSet: ruleSetBroken, Err: missingLabel}),
			want: map[string]counts{
				ruleSetSkipLegacyPool: {},
				ruleSetBroken:         {errors: 1},
			},
		},
		{
			// The error is checked first, so a winner in the same result is not a win.
			name:    "ErrorBeforeAMatch",
			winner:  ruleSetSkipLegacyPool,
			matched: true,
			err:     &ruleset.EvaluationError{RuleSet: ruleSetBroken, Err: missingLabel},
			want: map[string]counts{
				ruleSetSkipLegacyPool: {},
				ruleSetBroken:         {errors: 1},
			},
		},
		{
			name: "UnexpectedError",
			err:  missingLabel,
			want: bothZero,
		},
		{
			// An unexpected error is checked before the match, so it is not a win either.
			name:    "UnexpectedErrorWithMatch",
			winner:  ruleSetSkipLegacyPool,
			matched: true,
			err:     missingLabel,
			want:    bothZero,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			registry := prometheus.NewRegistry()
			metrics := ruleset.NewMetrics(serviceNodeDrainer, ruleset.WithRegisterer(registry))
			metrics.Init(ruleSetNames(tt.want)...)

			ruleset.Observe(metrics, ruleSetAll(tt.winner, 0), tt.matched, tt.err)

			requireCounts(t, registry, serviceNodeDrainer, tt.want)
		})
	}
}

func TestObserve_NoMatch_DoesNotReadANilWinner(t *testing.T) {
	t.Parallel()

	registry := prometheus.NewRegistry()
	metrics := ruleset.NewMetrics(serviceNodeDrainer, ruleset.WithRegisterer(registry))

	var winner *testRuleSet

	ruleset.Observe(metrics, winner, false, nil)

	count, err := testutil.GatherAndCount(registry, matchesMetric, errorsMetric)
	require.NoError(t, err)
	require.Zero(t, count)
}

func TestObserve_EvaluateResult_CountsThatDecision(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		ruleSets  []testRuleSet
		wantMatch string
		wantError string
	}{
		{
			name:      "Winner",
			ruleSets:  []testRuleSet{ruleSetAll(ruleSetSkipLegacyPool, 1, nodeMatches)},
			wantMatch: ruleSetSkipLegacyPool,
		},
		{
			name:     "NoMatch",
			ruleSets: []testRuleSet{ruleSetAll(ruleSetSkipLegacyPool, 1, nodeMisses)},
		},
		{
			name: "ErrorBeforeWinner",
			ruleSets: []testRuleSet{
				ruleSetAll(ruleSetBroken, 10, nodeFails),
				ruleSetAll(ruleSetLater, 1, nodeMatches),
			},
			wantError: ruleSetBroken,
		},
		{
			// Evaluate stops at the winner, so the rule set after it is not evaluated and counts no error.
			name: "ErrorAfterWinner",
			ruleSets: []testRuleSet{
				ruleSetAll(ruleSetSkipLegacyPool, 10, nodeMatches),
				ruleSetAll(ruleSetBroken, 1, nodeFails),
			},
			wantMatch: ruleSetSkipLegacyPool,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			evaluator := compile(t, tt.ruleSets)
			registry := prometheus.NewRegistry()
			metrics := ruleset.NewMetrics(serviceFaultRemediation, ruleset.WithRegisterer(registry))
			metrics.Init(evaluator.Names()...)

			winner, matched, err := evaluator.Evaluate(fullInput())
			ruleset.Observe(metrics, winner, matched, err)

			want := make(map[string]counts)

			for _, name := range evaluator.Names() {
				var c counts
				if name == tt.wantMatch {
					c.matches = 1
				}

				if name == tt.wantError {
					c.errors = 1
				}

				want[name] = c
			}

			requireCounts(t, registry, serviceFaultRemediation, want)
		})
	}
}

func TestObserve_RepeatedError_AddsOneEachTime(t *testing.T) {
	t.Parallel()

	registry := prometheus.NewRegistry()
	metrics := ruleset.NewMetrics(serviceNodeDrainer, ruleset.WithRegisterer(registry))
	metrics.Init(ruleSetBroken)

	evalErr := &ruleset.EvaluationError{RuleSet: ruleSetBroken, Err: errors.New("missing label")}
	ruleset.Observe(metrics, testRuleSet{}, false, evalErr)
	ruleset.Observe(metrics, testRuleSet{}, false, evalErr)

	// A second Init, such as for the second evaluator of node-drainer, keeps the count.
	metrics.Init(ruleSetBroken)

	requireCounts(t, registry, serviceNodeDrainer, map[string]counts{ruleSetBroken: {errors: 2}})
}

func TestInit_Names_CreatesZeroSeries(t *testing.T) {
	t.Parallel()

	registry := prometheus.NewRegistry()
	metrics := ruleset.NewMetrics(serviceNodeDrainer, ruleset.WithRegisterer(registry))
	metrics.Init(ruleSetSkipLegacyPool, "custom-for-lpu")

	requireCounts(t, registry, serviceNodeDrainer, map[string]counts{
		ruleSetSkipLegacyPool: {},
		"custom-for-lpu":      {},
	})
}

func TestNewMetrics_WithRegisterer_UsesThatRegistry(t *testing.T) {
	t.Parallel()

	registry := prometheus.NewRegistry()
	metrics := ruleset.NewMetrics(serviceNodeDrainer, ruleset.WithRegisterer(registry))
	metrics.Init(ruleSetSkipLegacyPool)
	ruleset.Observe(metrics, ruleSetAll(ruleSetSkipLegacyPool, 0), true, nil)

	requireSeries(t, registry, matchesMetric, serviceNodeDrainer, ruleSetSkipLegacyPool, 1)

	_, found := seriesValue(t, prometheus.DefaultGatherer, matchesMetric, serviceNodeDrainer, ruleSetSkipLegacyPool)
	require.False(t, found)

	_, found = seriesValue(t, prometheus.DefaultGatherer, errorsMetric, serviceNodeDrainer, ruleSetSkipLegacyPool)
	require.False(t, found)
}

func TestNames_Order_EnabledRuleSetsByPriorityThenConfig(t *testing.T) {
	t.Parallel()

	disabled := false
	evaluator := compile(t, []testRuleSet{
		ruleSetAll("low", 1, nodeMatches),
		withEnabled(ruleSetAll("off", 100, nodeMatches), &disabled),
		ruleSetAll("high", 10, nodeMatches),
		ruleSetAll("tie", 10, nodeMisses),
	})

	require.Equal(t, []string{"high", "tie", "low"}, evaluator.Names())
}

func TestNames_NoRuleSets_Empty(t *testing.T) {
	t.Parallel()

	evaluator := compile(t, nil)

	require.Empty(t, evaluator.Names())
}

// requireCounts also checks that no other series exists, such as one with an empty rule_set.
func requireCounts(t *testing.T, gatherer prometheus.Gatherer, service string, want map[string]counts) {
	t.Helper()

	total, err := testutil.GatherAndCount(gatherer, matchesMetric, errorsMetric)
	require.NoError(t, err)
	require.Equal(t, 2*len(want), total)

	for name, wantCounts := range want {
		requireSeries(t, gatherer, matchesMetric, service, name, wantCounts.matches)
		requireSeries(t, gatherer, errorsMetric, service, name, wantCounts.errors)
	}
}

func requireSeries(t *testing.T, gatherer prometheus.Gatherer, metric, service, ruleSet string, want float64) {
	t.Helper()

	got, ok := seriesValue(t, gatherer, metric, service, ruleSet)
	require.Truef(t, ok, "series %s{service=%q,rule_set=%q} is absent", metric, service, ruleSet)
	require.InDelta(t, want, got, 0)
}

func seriesValue(t *testing.T, gatherer prometheus.Gatherer, metric, service, ruleSet string) (float64, bool) {
	t.Helper()

	families, err := gatherer.Gather()
	require.NoError(t, err)

	for _, family := range families {
		if family.GetName() != metric {
			continue
		}

		for _, sample := range family.GetMetric() {
			var gotService, gotRuleSet string

			for _, label := range sample.GetLabel() {
				switch label.GetName() {
				case labelService:
					gotService = label.GetValue()
				case labelRuleSet:
					gotRuleSet = label.GetValue()
				}
			}

			if gotService == service && gotRuleSet == ruleSet {
				return sample.GetCounter().GetValue(), true
			}
		}
	}

	return 0, false
}

func ruleSetNames(want map[string]counts) []string {
	names := make([]string, 0, len(want))

	for name := range want {
		names = append(names, name)
	}

	return names
}
