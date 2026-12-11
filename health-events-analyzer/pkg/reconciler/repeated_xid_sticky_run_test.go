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

package reconciler

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	datamodels "github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/health-events-analyzer/pkg/analyzer"
)

// stickyRunCase is one stream of XID events on a single GPU. The events are every seconds apart,
// count of them, and the last one is the incoming event.
type stickyRunCase struct {
	name  string
	xid   string
	every int64
	count int
	fires bool
}

// TestRepeatedXIDErrorOnSameGPU_StickyRuns runs RepeatedXIDErrorOnSameGPU, as shipped in the chart
// values.yaml and in values-tilt.yaml, against a real MongoDB, and the same events through the Go
// XID burst detector that replaces the rule on PostgreSQL. Both must agree.
//
// A sticky XID that recurs within the sticky window continues the current burst, so before issue
// #2720 a GPU that raised Xid 109 every 90 minutes all day formed one burst and never fired. A
// sticky run now counts as one burst per sticky window, from its first event.
func TestRepeatedXIDErrorOnSameGPU_StickyRuns(t *testing.T) {
	r := &Reconciler{databaseClient: newRuleTestMongoDBClient(t)}

	sources := map[string]struct {
		detector analyzer.XidBurstDetectorConfig
		cases    []stickyRunCase
	}{
		// Burst window 3 min, sticky window 3 h, lookback 24 h, 5 bursts.
		"values.yaml": {
			detector: analyzer.DefaultXidBurstDetectorConfig(),
			cases: []stickyRunCase{
				// 16 events over 22.5 h span 8 sticky windows.
				{name: "Xid 109 every 90 minutes for a day fires", xid: "109", every: 5400, count: 16, fires: true},
				// 7 events over 9 h span 4 sticky windows, one short of 5.
				{name: "Xid 109 every 90 minutes for 9 hours does not fire", xid: "109", every: 5400, count: 7},
				// Gaps over the sticky window: each event is its own burst, as before.
				{name: "Xid 109 every 4 hours fires", xid: "109", every: 14400, count: 6, fires: true},
				// A non-sticky XID within the burst window forms one burst, however long it runs.
				{name: "Xid 48 every 2 minutes for 13 hours does not fire", xid: "48", every: 120, count: 391},
				// A sticky XID within the burst window never needs the sticky window to continue.
				{name: "Xid 79 every 2 minutes for 13 hours does not fire", xid: "79", every: 120, count: 391},
				// A non-sticky XID past the burst window is never joined into a run.
				{name: "Xid 48 every 90 minutes fires", xid: "48", every: 5400, count: 5, fires: true},
			},
		},
		// Burst window 15 s, sticky window 30 s, lookback 120 s, 2 bursts.
		"values-tilt.yaml": {
			detector: analyzer.XidBurstDetectorConfig{
				BurstWindow:    15 * time.Second,
				StickyWindow:   30 * time.Second,
				LookbackWindow: 120 * time.Second,
				BurstThreshold: 2,
			},
			cases: []stickyRunCase{
				// 0, 20 and 40 s from the first event: two sticky windows.
				{name: "Xid 109 every 20 seconds for 40 seconds fires", xid: "109", every: 20, count: 3, fires: true},
				// 0 and 20 s: one sticky window.
				{name: "Xid 109 twice 20 seconds apart does not fire", xid: "109", every: 20, count: 2},
				{name: "Xid 48 every 10 seconds for 100 seconds does not fire", xid: "48", every: 10, count: 11},
				{name: "Xid 109 every 10 seconds for 100 seconds does not fire", xid: "109", every: 10, count: 11},
			},
		},
	}

	for _, source := range shippedRuleSources(t) {
		t.Run(source.name, func(t *testing.T) {
			rule, ok := loadShippedRules(t, source.path)["RepeatedXIDErrorOnSameGPU"]
			require.True(t, ok)

			spec, ok := sources[source.name]
			require.True(t, ok, "no cases for %s", source.name)

			for _, tc := range spec.cases {
				t.Run(tc.name, func(t *testing.T) {
					node := "sticky-run-" + strconv.FormatInt(time.Now().UnixNano(), 36)
					now := time.Now().Unix()
					detector := analyzer.NewXidBurstDetectorWithConfig(spec.detector)

					docs := make([]any, 0, tc.count)

					var (
						incoming      datamodels.HealthEventWithStatus
						detectorFired bool
					)

					// Oldest first, as the analyzer receives them. The last event is the incoming one.
					for i := range tc.count {
						age := int64(tc.count-1-i) * tc.every
						incoming = newXIDEvent(node, xidEventSpec{gpu: xid74GPUA, xid: tc.xid, age: age}, now)
						docs = append(docs, incoming)

						detectorFired, _ = detector.ProcessEvent(incoming.HealthEvent)
					}

					_, err := r.databaseClient.InsertManyIdempotent(context.Background(), docs)
					require.NoError(t, err)

					fired, err := r.validateAllSequenceCriteria(context.Background(), rule, incoming)
					require.NoError(t, err)

					require.Equal(t, tc.fires, fired, "MongoDB rule")
					require.Equal(t, tc.fires, detectorFired, "Go detector")
				})
			}
		})
	}
}
