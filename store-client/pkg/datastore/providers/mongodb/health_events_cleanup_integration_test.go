//go:build integration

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
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/nvidia/nvsentinel/store-client/pkg/client"
	"github.com/nvidia/nvsentinel/store-client/pkg/config"
)

// hookedDeleter runs beforeDelete once, then deletes through the MongoDB client.
type hookedDeleter struct {
	client.DocumentDeleter
	beforeDelete func(context.Context)
}

func (d *hookedDeleter) DeleteManyDocuments(ctx context.Context, filter any) (int64, error) {
	if d.beforeDelete != nil {
		d.beforeDelete(ctx)
		d.beforeDelete = nil
	}

	return d.DocumentDeleter.DeleteManyDocuments(ctx, filter)
}

// newIntegrationClient returns the client that the adapter gives the store in production, and its
// collection for the test's own reads and writes. NVSENTINEL_TEST_MONGODB_URI must point to a
// disposable MongoDB. The test uses its own database and drops it.
func newIntegrationClient(t *testing.T) (*client.MongoDBClient, *mongo.Collection) {
	t.Helper()

	uri := os.Getenv("NVSENTINEL_TEST_MONGODB_URI")
	if uri == "" {
		t.Skip("set NVSENTINEL_TEST_MONGODB_URI to run the MongoDB integration tests")
	}

	mongoClient, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)

	database := mongoClient.Database("nvsentinel_cleanup_" + bson.NewObjectID().Hex())

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		require.NoError(t, database.Drop(ctx))
		require.NoError(t, mongoClient.Disconnect(ctx))
	})

	// The client connects only to a collection that exists.
	require.NoError(t, database.CreateCollection(t.Context(), "HealthEvents"))

	t.Setenv("DATASTORE_PROVIDER", "")
	t.Setenv(config.EnvMongoDBURI, uri)
	t.Setenv(config.EnvMongoDBDatabaseName, database.Name())
	t.Setenv(config.EnvMongoDBCollectionName, "HealthEvents")
	t.Setenv(config.EnvMongoDBPingTimeoutTotalSeconds, "30")
	t.Setenv(config.EnvMongoDBPingIntervalSeconds, "1")

	dbConfig, err := config.NewDatabaseConfigFromEnvWithDefaults("")
	require.NoError(t, err)

	db, err := client.NewMongoDBClient(t.Context(), dbConfig)
	require.NoError(t, err)

	t.Cleanup(func() { require.NoError(t, db.Close(context.Background())) })

	return db, database.Collection("HealthEvents")
}

// The adapter starts the cleaner with the same call.
func TestHealthEventsCleaner_Integration_StartedCleanerDeletesExpiredEvents(t *testing.T) {
	db, collection := newIntegrationClient(t)
	ctx := t.Context()

	_, err := collection.InsertMany(ctx, []any{
		bson.M{"_id": "expired", "createdAt": time.Now().Add(-2 * time.Hour)},
		bson.M{"_id": "recent", "createdAt": time.Now()},
	})
	require.NoError(t, err)

	path := filepath.Join(t.TempDir(), "retention-seconds")
	require.NoError(t, os.WriteFile(path, []byte("3600"), 0600))
	t.Setenv(envCleanupEnabled, "true")

	cleaner := startHealthEventsCleaner(ctx, db, path)
	require.NotNil(t, cleaner)
	t.Cleanup(func() { require.NoError(t, cleaner.stop(context.Background())) })

	require.Eventually(t, func() bool {
		return errors.Is(collection.FindOne(ctx, bson.M{"_id": "expired"}).Err(), mongo.ErrNoDocuments)
	}, 30*time.Second, 100*time.Millisecond)
	require.NoError(t, collection.FindOne(ctx, bson.M{"_id": "recent"}).Err())
}

func TestHealthEventsCleaner_Integration_KeepsDrainsInProgressAndOpenQuarantines(t *testing.T) {
	db, collection := newIntegrationClient(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	const day = 24 * time.Hour

	now := time.Now().UTC().Truncate(time.Millisecond)

	// The expiry is 7 days. An age below is the time since the event was stored.
	events := []struct {
		name        string
		node        string
		age         time.Duration
		quarantined any
		drain       string
		finishedAgo time.Duration
		remediated  bson.M
		kept        bool
	}{
		{name: "expired", node: "plain", age: 8 * day},
		{name: "expired, drain finished", node: "plain", age: 8 * day, drain: "Succeeded"},
		{name: "expired, drain stopped", node: "plain", age: 8 * day, drain: "Stopped"},
		{name: "not expired", node: "plain", age: 6 * day, kept: true},

		// A drain in progress, and the event that ended its quarantine.
		{name: "ended before the drain", node: "draining", age: 11 * day, quarantined: "UnQuarantined"},
		{name: "drain in progress", node: "draining", age: 10 * day, quarantined: "Quarantined", drain: "InProgress", kept: true},
		{name: "ended after the drain", node: "draining", age: 9 * day, quarantined: "UnQuarantined", kept: true},
		{name: "cancelled after the drain", node: "draining", age: 8 * day, quarantined: "Cancelled", kept: true},
		{name: "ended, another node", node: "plain", age: 9 * day, quarantined: "UnQuarantined"},

		// A quarantine that has not ended, on a node that still reports.
		{name: "earlier session", node: "open", age: 12 * day, quarantined: "Quarantined", drain: "Succeeded"},
		{name: "earlier session ended", node: "open", age: 11 * day, quarantined: "UnQuarantined"},
		{name: "open session", node: "open", age: 9 * day, quarantined: "Quarantined", drain: "Succeeded", kept: true},
		{name: "open session, second fault", node: "open", age: 8 * day, quarantined: "AlreadyQuarantined", drain: "AlreadyDrained", kept: true},
		{name: "open session, not fatal", node: "open", age: 8 * day},
		{name: "open session, node reports", node: "open", age: day, kept: true},

		{name: "never ended", node: "never-ended", age: 9 * day, quarantined: "Quarantined", drain: "Succeeded", kept: true},
		{name: "never ended, node reports", node: "never-ended", age: day, kept: true},

		// A quiet node and a deleted node can both stop reporting. Only a recent,
		// successful drain still awaiting remediation gets another retention.
		{name: "quiet, just drained", node: "quiet", age: 9 * day, quarantined: "Quarantined",
			drain: "Succeeded", finishedAgo: time.Minute, kept: true},
		{name: "quiet, at cutoff", node: "quiet", age: 9 * day, quarantined: "AlreadyQuarantined",
			drain: "AlreadyDrained", finishedAgo: 7 * day, kept: true},
		{name: "quiet, past cutoff", node: "quiet", age: 9 * day, quarantined: "Quarantined",
			drain: "Succeeded", finishedAgo: 7*day + time.Millisecond},
		{name: "quiet, remediation failed", node: "quiet", age: 9 * day, quarantined: "Quarantined",
			drain: "Succeeded", finishedAgo: time.Minute, remediated: bson.M{"value": false}},
		{name: "quiet, closed", node: "closed", age: 9 * day, quarantined: "Quarantined",
			drain: "Succeeded", finishedAgo: 2 * day},
		{name: "quiet, end", node: "closed", age: day, quarantined: "UnQuarantined", kept: true},
		{name: "deleted node", node: "deleted", age: 9 * day, quarantined: "Quarantined", drain: "Succeeded"},

		// Quarantines that ended, by an event that has not expired or by a cancellation.
		{name: "ended later", node: "ended", age: 9 * day, quarantined: "Quarantined", drain: "Succeeded"},
		{name: "ended later, end", node: "ended", age: 2 * day, quarantined: "UnQuarantined", kept: true},
		{name: "cancelled", node: "cancelled", age: 9 * day, quarantined: "Quarantined"},
		{name: "cancelled, end", node: "cancelled", age: 8 * day, quarantined: "Cancelled"},
		{name: "cancelled, node reports", node: "cancelled", age: day, kept: true},
	}

	var want []string

	for _, event := range events {
		status := bson.M{
			"nodequarantined":        event.quarantined,
			"userpodsevictionstatus": bson.M{"status": event.drain},
		}
		if event.finishedAgo > 0 {
			status["drainfinishtimestamp"] = timestamppb.New(now.Add(-event.finishedAgo))
		}

		if event.remediated != nil {
			status["faultremediated"] = event.remediated
		}

		_, err := collection.InsertOne(ctx, bson.M{
			"name":              event.name,
			"createdAt":         now.Add(-event.age),
			"healthevent":       bson.M{"nodename": event.node},
			"healtheventstatus": status,
		})
		require.NoError(t, err)

		if event.kept {
			want = append(want, event.name)
		}
	}

	cleaner := &healthEventsCleaner{db: db, deleter: db, retention: 7 * day}

	deleted, err := cleaner.run(ctx, now)
	require.NoError(t, err)
	require.EqualValues(t, len(events)-len(want), deleted)

	cursor, err := collection.Find(ctx, bson.M{}, options.Find().SetSort(bson.M{"_id": 1}))
	require.NoError(t, err)

	var left []struct {
		Name string `bson:"name"`
	}
	require.NoError(t, cursor.All(ctx, &left))

	got := make([]string, 0, len(left))
	for _, event := range left {
		got = append(got, event.Name)
	}

	require.Equal(t, want, got)

	// Repeating the pass at the same cutoff is idempotent.
	deleted, err = cleaner.run(ctx, now)
	require.NoError(t, err)
	require.Zero(t, deleted)
}

func TestHealthEventsCleaner_Integration_StateChangesKeepTheEventAndItsEnd(t *testing.T) {
	db, collection := newIntegrationClient(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	now := time.Now().UTC().Truncate(time.Millisecond)
	old := now.Add(-3 * time.Hour)
	_, err := collection.InsertMany(ctx, []any{
		bson.M{"_id": "pending", "createdAt": old, "healthevent": bson.M{"nodename": "live"}},
		bson.M{"_id": "report", "createdAt": now, "healthevent": bson.M{"nodename": "live"}},
		bson.M{"_id": "fault", "createdAt": old, "healthevent": bson.M{"nodename": "closed"},
			"healtheventstatus": bson.M{"nodequarantined": "Quarantined"}},
		bson.M{"_id": "end", "createdAt": old.Add(time.Minute), "healthevent": bson.M{"nodename": "closed"},
			"healtheventstatus": bson.M{"nodequarantined": "Cancelled"}},
		bson.M{"_id": "ordinary", "createdAt": old},
	})
	require.NoError(t, err)

	update := func(ctx context.Context, id, field, value string) {
		t.Helper()
		res, err := collection.UpdateOne(ctx, bson.M{"_id": id}, bson.M{"$set": bson.M{field: value}})
		require.NoError(t, err)
		require.EqualValues(t, 1, res.ModifiedCount)
	}

	deleter := &hookedDeleter{DocumentDeleter: db, beforeDelete: func(ctx context.Context) {
		update(ctx, "pending", "healtheventstatus.nodequarantined", "Quarantined")
		update(ctx, "fault", "healtheventstatus.userpodsevictionstatus.status", "InProgress")
	}}
	cleaner := healthEventsCleaner{db: db, deleter: deleter, retention: time.Hour}
	deleted, err := cleaner.run(ctx, now)
	require.NoError(t, err)
	require.EqualValues(t, 1, deleted)
	require.ErrorIs(t, collection.FindOne(ctx, bson.M{"_id": "ordinary"}).Err(), mongo.ErrNoDocuments)

	// A cold start can still see the cancellation. Once the drain stops, both records expire.
	require.NoError(t, collection.FindOne(ctx, bson.M{"_id": "end"}).Err())
	update(ctx, "fault", "healtheventstatus.userpodsevictionstatus.status", "Cancelled")
	deleted, err = cleaner.run(ctx, now)
	require.NoError(t, err)
	require.EqualValues(t, 2, deleted)
	require.NoError(t, collection.FindOne(ctx, bson.M{"_id": "pending"}).Err())
}

func TestHealthEventsCleaner_Integration_PagesPastProtectedEventsWithEqualTimestamps(t *testing.T) {
	db, collection := newIntegrationClient(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	cutoff := time.Now().UTC().Truncate(time.Millisecond)
	old := cutoff.Add(-time.Hour)
	docs := make([]any, 0, cleanupBatchSize+1)
	for i := range cleanupBatchSize {
		docs = append(docs, bson.M{"_id": i, "createdAt": old,
			"healtheventstatus": bson.M{"userpodsevictionstatus": bson.M{"status": "InProgress"}}})
	}

	docs = append(docs, bson.M{"_id": cleanupBatchSize, "createdAt": old})
	_, err := collection.InsertMany(ctx, docs)
	require.NoError(t, err)
	cleaner := healthEventsCleaner{db: db, deleter: db}
	n, err := cleaner.deleteBatch(ctx, cutoff)
	require.NoError(t, err)
	require.Zero(t, n)
	require.True(t, cleaner.next.set)

	n, err = cleaner.deleteBatch(ctx, cutoff)
	require.NoError(t, err)
	require.EqualValues(t, 1, n)
	require.False(t, cleaner.next.set)
	require.ErrorIs(t, collection.FindOne(ctx, bson.M{"_id": cleanupBatchSize}).Err(), mongo.ErrNoDocuments)
}
