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
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/nvidia/nvsentinel/store-client/pkg/client"
)

// cleanupTestClient runs the cleaner's filters on a real collection.
type cleanupTestClient struct {
	client.DatabaseClient
	collection *mongo.Collection
}

func (c cleanupTestClient) Find(ctx context.Context, filter any, _ *client.FindOptions) (client.Cursor, error) {
	return c.collection.Find(ctx, filter)
}

func (c cleanupTestClient) FindOne(
	ctx context.Context, filter any, opts *client.FindOneOptions,
) (client.SingleResult, error) {
	findOptions := options.FindOne()
	if opts != nil && opts.Sort != nil {
		findOptions.SetSort(opts.Sort)
	}

	return c.collection.FindOne(ctx, filter, findOptions), nil
}

func (c cleanupTestClient) DeleteManyDocuments(ctx context.Context, filter any) (int64, error) {
	result, err := c.collection.DeleteMany(ctx, filter)
	if err != nil {
		return 0, err
	}

	return result.DeletedCount, nil
}

// NVSENTINEL_TEST_MONGODB_URI must point to a disposable MongoDB. The test uses its own database
// and drops it.
func TestHealthEventsCleaner_Integration_KeepsDrainsInProgressAndOpenQuarantines(t *testing.T) {
	uri := os.Getenv("NVSENTINEL_TEST_MONGODB_URI")
	if uri == "" {
		t.Skip("set NVSENTINEL_TEST_MONGODB_URI to run the MongoDB health events cleanup test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	mongoClient, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)

	database := mongoClient.Database("nvsentinel_cleanup_" + bson.NewObjectID().Hex())

	t.Cleanup(func() {
		require.NoError(t, database.Drop(context.Background()))
		require.NoError(t, mongoClient.Disconnect(context.Background()))
	})

	const day = 24 * time.Hour

	now := time.Now().UTC().Truncate(time.Millisecond)

	// The expiry is 7 days. An age below is the time since the event was stored.
	events := []struct {
		name        string
		node        string
		age         time.Duration
		quarantined any
		drain       string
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

		// The same quarantine on a node whose last event has expired: the node is gone.
		{name: "deleted node", node: "deleted", age: 9 * day, quarantined: "Quarantined", drain: "Succeeded"},

		// Quarantines that ended, by an event that has not expired or by a cancellation.
		{name: "ended later", node: "ended", age: 9 * day, quarantined: "Quarantined", drain: "Succeeded"},
		{name: "ended later, end", node: "ended", age: 2 * day, quarantined: "UnQuarantined", kept: true},
		{name: "cancelled", node: "cancelled", age: 9 * day, quarantined: "Quarantined"},
		{name: "cancelled, end", node: "cancelled", age: 8 * day, quarantined: "Cancelled"},
		{name: "cancelled, node reports", node: "cancelled", age: day, kept: true},
	}

	collection := database.Collection("HealthEvents")

	var want []string

	for _, event := range events {
		_, err := collection.InsertOne(ctx, bson.M{
			"name":        event.name,
			"createdAt":   now.Add(-event.age),
			"healthevent": bson.M{"nodename": event.node},
			"healtheventstatus": bson.M{
				"nodequarantined":        event.quarantined,
				"userpodsevictionstatus": bson.M{"status": event.drain},
			},
		})
		require.NoError(t, err)

		if event.kept {
			want = append(want, event.name)
		}
	}

	db := cleanupTestClient{collection: collection}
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

	// A second run, as from another component, finds nothing to delete.
	deleted, err = cleaner.run(ctx, now)
	require.NoError(t, err)
	require.Zero(t, deleted)
}
