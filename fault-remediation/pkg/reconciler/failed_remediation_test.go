// Copyright (c) 2027, NVIDIA CORPORATION.  All rights reserved.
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
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

// TestFailedRemediation_ColdStart_SelectsOnlyFailedAttempts checks which events a restart picks up again. The documents are encoded
// with the codec of the store, because the stored form of faultRemediated is a wrapper and not a plain bool.
func TestFailedRemediation_ColdStart_SelectsOnlyFailedAttempts(t *testing.T) {
	remediated, failed := true, false
	attempted := &datastore.RemediationDecision{Action: "RESTART_BM"}
	stopped := &datastore.RemediationDecision{RuleSet: "hold", Stopped: true}

	tests := []struct {
		name       string
		quarantine model.Status
		drain      model.Status
		result     *bool
		decision   *datastore.RemediationDecision
		want       bool
	}{
		{"never attempted", model.Quarantined, model.StatusSucceeded, nil, nil, true},
		{"attempt failed", model.Quarantined, model.StatusSucceeded, &failed, attempted, true},
		{"attempt failed, node already quarantined and drained", model.AlreadyQuarantined, model.AlreadyDrained,
			&failed, attempted, true},
		{"remediated", model.Quarantined, model.StatusSucceeded, &remediated, attempted, false},
		{"unsupported action", model.Quarantined, model.StatusSucceeded, &failed, nil, false},
		{"stopped by a rule set", model.Quarantined, model.StatusSucceeded, &failed, stopped, false},
		{"attempt failed, quarantine ended", model.UnQuarantined, model.StatusSucceeded, &failed, attempted, false},
		{"attempt failed, quarantine cancelled", model.Cancelled, model.StatusSucceeded, &failed, attempted, false},
		{"drain not finished", model.Quarantined, model.StatusInProgress, nil, nil, false},
	}

	var coldStartQuery datastore.QueryBuilder

	store := &MockHealthEventStore{
		FindHealthEventsByQueryBatchedFn: func(_ context.Context, builder datastore.QueryBuilder, _ int,
			_ func([]datastore.HealthEventWithStatus) error) error {
			coldStartQuery = builder

			return nil
		},
	}
	r := &FaultRemediationReconciler{healthEventStore: store}
	r.HandleColdStart(context.Background())
	require.NotNil(t, coldStartQuery)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			quarantine := datastore.Status(tt.quarantine)
			encoded, err := json.Marshal(map[string]any{"healtheventstatus": datastore.HealthEventStatus{
				NodeQuarantined:        &quarantine,
				UserPodsEvictionStatus: datastore.OperationStatus{Status: datastore.Status(tt.drain)},
				FaultRemediated:        tt.result,
				RemediationDecision:    tt.decision,
			}})
			require.NoError(t, err)

			var document map[string]any
			require.NoError(t, json.Unmarshal(encoded, &document))

			assert.Equal(t, tt.want, matchesMongoFilter(t, document, coldStartQuery.ToMongo()))
		})
	}

	sql, args := coldStartQuery.ToSQL()
	assert.Contains(t, sql, "document->'healtheventstatus'->'faultremediated'->>'value' = ")
	assert.Contains(t, sql, "document->'healtheventstatus'->'remediationdecision'->>'action' IS NOT NULL")
	assert.Contains(t, args, "false")
}

// TestFailedRemediation_LaterQuarantine_CreatesNoCR reconciles an event whose last attempt failed, as the cold start
// queues it. The live quarantine lists the fault of the event in each case. When a quarantine opened or ended after the
// event was stored, the node may still be draining, so the event gets a maintenance CR only if it is listed itself.
func TestFailedRemediation_LaterQuarantine_CreatesNoCR(t *testing.T) {
	const ownID = "failed-event"

	stored := time.Now().UTC().Truncate(time.Millisecond).Add(-time.Hour)
	before, after := stored.Add(-time.Minute), stored.Add(time.Minute)

	for _, tt := range []struct {
		name     string
		listedID string
		latest   model.Status
		latestAt time.Time
		wantCR   bool
	}{
		{"opened-the-quarantine", ownID, model.Quarantined, stored, true},
		{"repeat-of-the-listed-event", "first-event", model.Quarantined, before, true},
		{"replaced-in-the-same-quarantine", "later-event", model.Quarantined, before, true},
		{"opened-the-quarantine-and-replaced", "later-event", model.Quarantined, stored, true},
		{"listed-in-a-later-quarantine", ownID, model.Quarantined, after, true},
		{"later-quarantine-of-the-fault", "later-event", model.Quarantined, after, false},
		{"later-quarantine-without-its-first-event", "later-event", model.UnQuarantined, after, false},
		{"later-quarantine-after-a-cancellation", "later-event", model.Cancelled, after, false},
		{"stored-with-the-end-of-its-quarantine", "later-event", model.UnQuarantined, stored, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			nodeName := "failed-" + tt.name
			r, _, store := newCappedReconciler(t, 0)
			prepareLadderNodeFor(ctx, t, r, &protos.HealthEvent{Id: tt.listedID, NodeName: nodeName, IsFatal: true})

			quarantined, failed := datastore.Quarantined, false
			store.FindHealthEventsByQueryFn = func(context.Context,
				datastore.QueryBuilder) ([]datastore.HealthEventWithStatus, error) {
				return []datastore.HealthEventWithStatus{{HealthEventStatus: datastore.HealthEventStatus{
					NodeQuarantined: &quarantined, FaultRemediated: &failed}}}, nil
			}
			store.FindLatestHealthEventByQueryFn = func(_ context.Context,
				builder datastore.QueryBuilder) (*datastore.HealthEventWithStatus, error) {
				filter := builder.ToMongo()
				if filter["_id"] == ownID {
					return &datastore.HealthEventWithStatus{CreatedAt: stored}, nil
				}

				matches := func(status model.Status) bool {
					return matchesMongoFilter(t, map[string]any{
						"healthevent":       map[string]any{"nodename": nodeName},
						"healtheventstatus": map[string]any{"nodequarantined": string(status)},
					}, filter)
				}
				require.False(t, matches(model.AlreadyQuarantined))

				if !matches(tt.latest) {
					return nil, nil
				}

				status := datastore.Status(tt.latest)

				return &datastore.HealthEventWithStatus{CreatedAt: tt.latestAt,
					HealthEventStatus: datastore.HealthEventStatus{NodeQuarantined: &status}}, nil
			}

			// PostgreSQL stores the event after the createdAt of its document.
			_, err := r.reconcileEvent(ctx, &datastore.EventWithToken{Event: createQuarantineEventCreatedAt(ownID,
				nodeName, protos.RecommendedAction_RESTART_BM, stored.Add(-time.Millisecond))})
			require.NoError(t, err)

			assert.Len(t, rebootNodesOf(ctx, t, nodeName), map[bool]int{true: 1, false: 0}[tt.wantCR])
		})
	}
}

// matchesMongoFilter evaluates the operators that the cold start query uses, and fails the test on any other one.
func matchesMongoFilter(t *testing.T, document map[string]any, filter map[string]any) bool {
	t.Helper()

	for key, want := range filter {
		var matched bool

		switch key {
		case "$or", "$and":
			branches, ok := want.([]any)
			require.True(t, ok, "unexpected operand %T of %s", want, key)

			matches := func(branch any) bool { return matchesMongoFilter(t, document, branch.(map[string]any)) }
			if key == "$or" {
				matched = slices.ContainsFunc(branches, matches)
			} else {
				matched = !slices.ContainsFunc(branches, func(branch any) bool { return !matches(branch) })
			}
		default:
			var got any = document
			for field := range strings.SplitSeq(key, ".") {
				parent, _ := got.(map[string]any)
				got = parent[field]
			}

			switch operator := want.(type) {
			case map[string]any:
				require.Len(t, operator, 1)

				if values, ok := operator["$in"].([]any); ok {
					matched = slices.Contains(values, got)
				} else {
					require.Contains(t, operator, "$ne")
					matched = got != operator["$ne"]
				}
			default:
				matched = got == want
			}
		}

		if !matched {
			return false
		}
	}

	return true
}
