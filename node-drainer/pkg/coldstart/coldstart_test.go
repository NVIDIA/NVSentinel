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

package coldstart

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/store-client/pkg/client"
)

// tombstoneRecorder is a DatabaseClient that records the documents that cold start tombstones.
type tombstoneRecorder struct {
	client.DatabaseClient
	tombstoned []any
}

func (r *tombstoneRecorder) UpdateDocument(_ context.Context, filter any, _ any) (*client.UpdateResult, error) {
	r.tombstoned = append(r.tombstoned, filter.(map[string]any)["_id"])

	return &client.UpdateResult{}, nil
}

// TestSkipStaleColdStartEvent checks what cold start does with a quarantine record. For a record whose session has
// ended, it deletes the DrainRequest of the record and then tombstones the record. A record that is tombstoned does
// not match the cold start query again, so a record whose DrainRequest could not be deleted is not tombstoned.
func TestSkipStaleColdStartEvent(t *testing.T) {
	created := time.Date(2026, 7, 10, 12, 0, 0, 0, time.UTC)

	tests := []struct {
		name string
		// sessionEnd is the time of the UnQuarantined event of the node. The zero time means that there is none.
		sessionEnd     time.Time
		deleteErr      error
		wantSkip       bool
		wantDeletes    int
		wantTombstoned []any
	}{
		{
			name:           "session ended: the DrainRequest is deleted and the record is tombstoned",
			sessionEnd:     created.Add(time.Minute),
			wantSkip:       true,
			wantDeletes:    1,
			wantTombstoned: []any{"record-1"},
		},
		{
			name:        "session ended and the deletion fails: the record is not tombstoned",
			sessionEnd:  created.Add(time.Minute),
			deleteErr:   errors.New("the server is currently unable to handle the request"),
			wantSkip:    true,
			wantDeletes: 1,
		},
		{
			name: "session still open: the record is queued again and nothing is deleted",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			finder := &fakeSessionEndFinder{}
			if !tt.sessionEnd.IsZero() {
				finder.events = append(finder.events, sessionEndEvent(model.UnQuarantined, tt.sessionEnd))
			}

			database := &tombstoneRecorder{}
			deletes := 0
			parsed := model.HealthEventWithStatus{
				HealthEvent:       &protos.HealthEvent{NodeName: "node-1"},
				HealthEventStatus: &protos.HealthEventStatus{NodeQuarantined: string(model.Quarantined)},
			}

			skip := skipStaleColdStartEvent(t.Context(), newQuarantineSessionResolver(finder),
				&dataStoreAdapter{DatabaseClient: database}, parsed, "node-1", "record-1", created,
				func(context.Context) error {
					deletes++

					return tt.deleteErr
				})

			assert.Equal(t, tt.wantSkip, skip)
			assert.Equal(t, tt.wantDeletes, deletes)
			assert.Equal(t, tt.wantTombstoned, database.tombstoned)
		})
	}
}

func TestIsActiveQuarantineStatus(t *testing.T) {
	assert.True(t, isActiveQuarantineStatus(string(model.Quarantined)))
	assert.True(t, isActiveQuarantineStatus(string(model.AlreadyQuarantined)))
	assert.False(t, isActiveQuarantineStatus(string(model.UnQuarantined)))
	assert.False(t, isActiveQuarantineStatus(string(model.Cancelled)))
	assert.False(t, isActiveQuarantineStatus(string(model.StatusNotStarted)))
	assert.False(t, isActiveQuarantineStatus(""))
}

func TestColdStartQuery_StoppedIsNotReplayed(t *testing.T) {
	encoded, err := json.Marshal(coldStartQuery(time.Time{}).ToMongo())
	require.NoError(t, err)

	assert.NotContains(t, string(encoded), string(model.Stopped))
	assert.Contains(t, string(encoded), string(model.StatusInProgress))
}

func TestColdStartQuery_WithCutoff(t *testing.T) {
	cutoff := time.Date(2026, 7, 10, 12, 0, 0, 0, time.UTC)

	filter := coldStartQuery(cutoff).ToMongo()
	assert.Equal(t, map[string]any{"$gt": cutoff}, filter["createdAt"])
	assert.Contains(t, filter, "$or")
}
