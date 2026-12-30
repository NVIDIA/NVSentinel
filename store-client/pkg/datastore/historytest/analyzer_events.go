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

//go:build integration

package historytest

import (
	"errors"
	"sort"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

// The rule, the messages and the metadata keys of the derived events that RunAnalyzerEvents stores.
const (
	analyzerRule = "RepeatedXID"
	recovery1    = "recovery-1"
	recovery2    = "recovery-2"
	keyRequest   = "request"
	keyUID       = "uid"
)

// RunAnalyzerEvents stores derived events of health-events-analyzer and other events with store, then checks the
// events that ScanAnalyzerHealthEvents of hs selects. The check name of each stored event is its rule, so Store
// must not rely on unique check names.
func RunAnalyzerEvents(t *testing.T, hs datastore.HealthEventStore, store Store) {
	t.Helper()

	node := nodePrefix + "analyzer-events"
	at := Trigger.Add(-time.Minute).Add(123 * time.Millisecond)

	derived := func(rule, message string, isHealthy bool, metadata map[string]string) Event {
		e := withAgent(event("analyzer-events", at, 0), datastore.HealthEventsAnalyzerAgent)
		e.Check, e.ErrorCode, e.Healthy, e.Metadata = rule, message, isHealthy, metadata
		e.Entities = []*protos.Entity{gpu("A")}

		return e
	}

	other := derived(analyzerRule, "other-node", false, nil)
	other.Node = nodePrefix + "analyzer-events-other"

	monitor := derived(analyzerRule, "monitor", false, nil)
	monitor.Agent = "syslog-health-monitor"

	store(t, []Event{
		derived(analyzerRule, "fault", false, nil),
		derived(analyzerRule, recovery1, true, map[string]string{keyRequest: "1", keyUID: "u"}),
		derived(analyzerRule, recovery2, true, map[string]string{keyRequest: "2", keyUID: "u"}),
		derived("OtherRule", "other-rule", false, nil),
		other, monitor,
	})

	tests := []struct {
		name string
		q    datastore.AnalyzerEventQuery
		want []string
	}{
		{"every event of the rule", datastore.AnalyzerEventQuery{NodeName: node, CheckName: analyzerRule},
			[]string{"fault", recovery1, recovery2}},
		{"healthy events", datastore.AnalyzerEventQuery{NodeName: node, CheckName: analyzerRule, HealthyOnly: true},
			[]string{recovery1, recovery2}},
		{"one metadata value", datastore.AnalyzerEventQuery{NodeName: node, CheckName: analyzerRule, HealthyOnly: true,
			Metadata: map[string]string{keyRequest: "1"}}, []string{recovery1}},
		{"two metadata values", datastore.AnalyzerEventQuery{NodeName: node, CheckName: analyzerRule,
			Metadata: map[string]string{keyRequest: "2", keyUID: "u"}}, []string{recovery2}},
		{"a metadata value that no event holds", datastore.AnalyzerEventQuery{NodeName: node, CheckName: analyzerRule,
			Metadata: map[string]string{keyRequest: "3"}}, nil},
		{"another rule", datastore.AnalyzerEventQuery{NodeName: node, CheckName: "OtherRule"}, []string{"other-rule"}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var got []string

			require.NoError(t, hs.ScanAnalyzerHealthEvents(t.Context(), tc.q, func(e datastore.AnalyzerHealthEvent) error {
				require.NotNil(t, e.HealthEvent)
				assert.False(t, e.CreatedAt.IsZero(), "the time when the event was stored")
				assert.Equal(t, datastore.HealthEventsAnalyzerAgent, e.HealthEvent.Agent)
				assert.True(t, e.HealthEvent.GeneratedTimestamp.AsTime().Equal(at), "generatedTimestamp to the nanosecond")
				assert.Equal(t, "GPU-A", e.HealthEvent.EntitiesImpacted[0].EntityValue)

				got = append(got, e.HealthEvent.ErrorCode[0])

				return nil
			}))

			sort.Strings(got)
			assert.Equal(t, tc.want, got)
		})
	}

	t.Run("an error of fn stops the scan", func(t *testing.T) {
		stop := errors.New("stop")
		calls := 0

		q := datastore.AnalyzerEventQuery{NodeName: node, CheckName: analyzerRule}

		err := hs.ScanAnalyzerHealthEvents(t.Context(), q, func(datastore.AnalyzerHealthEvent) error {
			calls++

			return stop
		})

		require.ErrorIs(t, err, stop)
		assert.Equal(t, 1, calls)
	})

	t.Run("a query without a node fails", func(t *testing.T) {
		err := hs.ScanAnalyzerHealthEvents(t.Context(), datastore.AnalyzerEventQuery{CheckName: analyzerRule},
			func(datastore.AnalyzerHealthEvent) error { return nil })
		require.Error(t, err)
	})
}
