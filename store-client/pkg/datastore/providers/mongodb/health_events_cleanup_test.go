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

package mongodb

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/nvidia/nvsentinel/store-client/pkg/client"
)

// The read hook can change the mounted setting after a batch was selected.
type deletingClient struct {
	client.DatabaseClient
	find    func(any, *client.FindOptions) (client.Cursor, error)
	deletes []any
	// Each query takes this long, or fails when its context ends first.
	latency time.Duration
}

func (c *deletingClient) wait(ctx context.Context) error {
	select {
	case <-time.After(c.latency):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *deletingClient) Find(ctx context.Context, filter any, opts *client.FindOptions) (client.Cursor, error) {
	if err := c.wait(ctx); err != nil {
		return nil, err
	}

	return c.find(filter, opts)
}

func (c *deletingClient) DeleteManyDocuments(ctx context.Context, filter any) (int64, error) {
	if err := c.wait(ctx); err != nil {
		return 0, err
	}

	c.deletes = append(c.deletes, filter)
	return 1, nil
}

func TestHealthEventsCleaner_RequiresManagedOwner(t *testing.T) {
	path := filepath.Join(t.TempDir(), "retention-seconds")
	require.NoError(t, os.WriteFile(path, []byte("604800"), 0600))
	t.Setenv("MONGODB_COLLECTION_EXPIRY_SECONDS", "604800")
	db := &deletingClient{}

	for _, disabled := range []string{"", "false", "1"} {
		t.Setenv(envCleanupEnabled, disabled)
		require.Nil(t, startHealthEventsCleaner(t.Context(), db, path))
	}

	t.Setenv(envCleanupEnabled, "true")
	require.Nil(t, startHealthEventsCleaner(t.Context(), &MockDatabaseClient{}, path))
	require.NoError(t, (*healthEventsCleaner)(nil).stop(t.Context()))
}

func TestHealthEventsCleaner_RunsAtStartAndStops(t *testing.T) {
	path := filepath.Join(t.TempDir(), "retention-seconds")
	require.NoError(t, os.WriteFile(path, []byte("604800"), 0600))
	t.Setenv(envCleanupEnabled, "true")
	found := make(chan struct{}, 1)
	db := &deletingClient{find: func(any, *client.FindOptions) (client.Cursor, error) {
		found <- struct{}{}
		return nil, errors.New("store unavailable")
	}}

	cleaner := startHealthEventsCleaner(t.Context(), db, path)
	require.NotNil(t, cleaner)
	t.Cleanup(func() { require.NoError(t, cleaner.stop(context.Background())) })

	select {
	case <-found:
	case <-time.After(5 * time.Second):
		t.Fatal("the cleaner did not run at start")
	}

	require.NoError(t, cleaner.stop(t.Context()))
	require.Equal(t, 168*time.Hour, cleaner.retention)
	require.Empty(t, db.deletes)
}

func TestHealthEventsCleaner_RereadsRetentionBeforeDeleting(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Millisecond)
	path := filepath.Join(t.TempDir(), "retention-seconds")
	t.Setenv("MONGODB_COLLECTION_EXPIRY_SECONDS", "0")
	db := &deletingClient{}
	cleaner := &healthEventsCleaner{db: db, deleter: db, expiryFile: path}

	_, err := cleaner.run(t.Context(), now)
	require.Error(t, err)

	for _, invalid := range []string{"", "-1", "7d", "1.5", "2147483648"} {
		require.NoError(t, os.WriteFile(path, []byte(invalid), 0600))
		_, err = cleaner.run(t.Context(), now)
		require.Error(t, err)
	}

	require.NoError(t, os.WriteFile(path, []byte("604800"), 0600))
	var cutoffs []time.Time
	db.find = func(filter any, _ *client.FindOptions) (client.Cursor, error) {
		cutoff := filter.(map[string]any)[fieldCreatedAt].(map[string]any)["$lt"].(time.Time)
		cutoffs = append(cutoffs, cutoff)
		if len(cutoffs) == 1 {
			require.NoError(t, os.WriteFile(path, []byte("2592000"), 0600))
			row := bson.M{"_id": bson.NewObjectID(), "createdAt": now.Add(-8 * 24 * time.Hour)}
			return mongo.NewCursorFromDocuments([]any{row}, nil, nil)
		}
		return mongo.NewCursorFromDocuments(nil, nil, nil)
	}

	_, err = cleaner.run(t.Context(), now)
	require.ErrorContains(t, err, "retention changed")
	_, err = cleaner.run(t.Context(), now)
	require.NoError(t, err)
	require.Equal(t, []time.Time{now.Add(-7 * 24 * time.Hour), now.Add(-30 * 24 * time.Hour)}, cutoffs)
	require.Empty(t, db.deletes)
}

func TestHealthEventsCleaner_PendingHandoffBSON(t *testing.T) {
	cutoff := time.Date(2026, time.December, 5, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name       string
		drain      string
		finish     *timestamppb.Timestamp
		remediated any
		keep       bool
	}{
		{"drain finished at cutoff", "Succeeded", timestamppb.New(cutoff), nil, true},
		{"already drained", "AlreadyDrained", timestamppb.New(cutoff.Add(time.Minute)), nil, true},
		{"grace expired", "Succeeded", timestamppb.New(cutoff.Add(-time.Millisecond)), nil, false},
		{"no finish timestamp", "Succeeded", nil, nil, false},
		{"failed remediation is final", "Succeeded", timestamppb.New(cutoff), bson.M{"value": false}, false},
		{"cancelled", "Cancelled", timestamppb.New(cutoff), nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := bson.Marshal(bson.M{"healtheventstatus": bson.M{
				"nodequarantined": "Quarantined", "userpodsevictionstatus": bson.M{"status": tc.drain},
				"drainfinishtimestamp": tc.finish, "faultremediated": tc.remediated,
			}})
			require.NoError(t, err)

			var event expiredHealthEvent
			require.NoError(t, bson.Unmarshal(raw, &event))
			require.Equal(t, tc.keep, event.pendingHandoff(cutoff))
		})
	}
}

// A batch of slow queries must not fail as a whole: every retry would repeat the same batch.
func TestHealthEventsCleaner_LimitsEachQueryNotTheBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		now := time.Now()
		db := &deletingClient{latency: 40 * time.Second}
		db.find = func(any, *client.FindOptions) (client.Cursor, error) {
			row := bson.M{"_id": 1, "createdAt": now.Add(-2 * time.Hour)}
			return mongo.NewCursorFromDocuments([]any{row}, nil, nil)
		}
		cleaner := &healthEventsCleaner{db: db, deleter: db, retention: time.Hour}

		deleted, err := cleaner.run(t.Context(), now)
		require.NoError(t, err)
		require.EqualValues(t, 1, deleted)

		db.latency = cleanupQueryTimeout + time.Second
		_, err = cleaner.run(t.Context(), now)
		require.ErrorIs(t, err, context.DeadlineExceeded)
	})
}

func TestHealthEventsCleaner_KeepsUndecodableEventAndBoundsTheDelete(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Millisecond)
	old := now.Add(-48 * time.Hour)
	db := &deletingClient{}
	db.find = func(any, *client.FindOptions) (client.Cursor, error) {
		return mongo.NewCursorFromDocuments([]any{
			// The handoff rule reads this timestamp.
			bson.M{"_id": 1, "createdAt": old, "healtheventstatus": bson.M{"drainfinishtimestamp": "bad"}},
			// No rule reads this one.
			bson.M{"_id": 2, "createdAt": old.Add(time.Minute),
				"healtheventstatus": bson.M{"quarantinefinishtimestamp": "bad"}},
			bson.M{"_id": 3, "createdAt": old.Add(time.Hour)},
		}, nil, nil)
	}
	cleaner := &healthEventsCleaner{db: db, deleter: db, retention: 24 * time.Hour}

	_, err := cleaner.run(t.Context(), now)
	require.NoError(t, err)
	require.Equal(t, []any{map[string]any{
		fieldCreatedAt: map[string]any{"$gte": old.Add(time.Minute), "$lte": old.Add(time.Hour)},
		operatorOr: []any{map[string]any{
			fieldDocumentID:      map[string]any{operatorIn: []any{int32(2), int32(3)}},
			fieldNodeQuarantined: storedStatus(""),
			fieldDrainStatus:     storedStatus(""),
		}},
	}}, db.deletes)
}

func TestHealthEventsCleaner_ResumesAfterFullPassOfProtectedDrains(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Millisecond)
	old := now.Add(-48 * time.Hour)
	draining := bson.M{"userpodsevictionstatus": bson.M{"status": "InProgress"}}

	db := &deletingClient{}
	cleaner := &healthEventsCleaner{db: db, deleter: db, retention: 24 * time.Hour}
	reads := 0
	db.find = func(filter any, opts *client.FindOptions) (client.Cursor, error) {
		require.EqualValues(t, cleanupBatchSize, *opts.Limit)
		require.Equal(t, bson.D{{Key: "createdAt", Value: 1}, {Key: "_id", Value: 1}}, opts.Sort)
		if reads > 0 {
			pos := batchedQueryPosition{set: true, createdAt: old, id: int32(reads*cleanupBatchSize - 1)}
			require.Equal(t, pos.filter(map[string]any{"createdAt": map[string]any{"$lt": now.Add(-cleaner.retention)}}), filter)
		}

		reads++
		if reads > cleanupMaxBatches {
			row := bson.M{"_id": cleanupMaxBatches * cleanupBatchSize, "createdAt": old}
			return mongo.NewCursorFromDocuments([]any{row}, nil, nil)
		}

		page := make([]any, cleanupBatchSize)
		for i := range page {
			page[i] = bson.M{"_id": (reads-1)*cleanupBatchSize + i, "createdAt": old, "healtheventstatus": draining}
		}
		// The position also moves past a last event that cannot be decoded.
		page[cleanupBatchSize-1].(bson.M)["healtheventstatus"] = "bad"

		return mongo.NewCursorFromDocuments(page, nil, nil)
	}

	deleted, err := cleaner.run(t.Context(), now)
	require.NoError(t, err)
	require.Zero(t, deleted)
	require.Equal(t, cleanupMaxBatches, reads)
	require.True(t, cleaner.next.set)
	require.Empty(t, db.deletes)

	deleted, err = cleaner.run(t.Context(), now)
	require.NoError(t, err)
	require.EqualValues(t, 1, deleted)
	require.Equal(t, cleanupMaxBatches+1, reads)
	require.False(t, cleaner.next.set)
	require.Len(t, db.deletes, 1)
}
