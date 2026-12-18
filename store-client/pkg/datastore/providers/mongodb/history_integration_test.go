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

package mongodb

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/store-client/pkg/client"
	"github.com/nvidia/nvsentinel/store-client/pkg/config"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore/historytest"
)

// CountHealthEvents on a real MongoDB: the base predicate, the window ends, and the conditions in the form that
// the analyzer compiles, on events stored as platform-connectors and fault-remediation store them.
func TestCountHealthEvents_Integration_CountsTheHistory(t *testing.T) {
	dbClient := openHistoryIntegrationDB(t)
	store := NewMongoHealthEventStore(dbClient, nil)

	historytest.Run(t, store, func(t *testing.T, events []historytest.Event) []string {
		return saveHistoryEvents(t, dbClient, store, events)
	})
}

// openHistoryIntegrationDB connects to the MongoDB of NVSENTINEL_TEST_MONGODB_URI, in a database of its own that
// it drops at the end of the test. It creates the collection first, as the chart's init script does: the client
// refuses a collection that does not exist.
func openHistoryIntegrationDB(t *testing.T) *client.MongoDBClient {
	t.Helper()

	uri := os.Getenv("NVSENTINEL_TEST_MONGODB_URI")
	if uri == "" {
		t.Skip("set NVSENTINEL_TEST_MONGODB_URI to run MongoDB integration tests")
	}

	database := fmt.Sprintf("history_%d", time.Now().UnixNano())

	admin, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		require.NoError(t, admin.Database(database).Drop(ctx))
		require.NoError(t, admin.Disconnect(ctx))
	})

	cfg := testDatabaseConfig{uri: uri, database: database}
	require.NoError(t, admin.Database(database).CreateCollection(t.Context(), cfg.GetCollectionName()))

	dbClient, err := client.NewMongoDBClient(t.Context(), cfg)
	require.NoError(t, err)

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		require.NoError(t, dbClient.Close(ctx))
	})

	return dbClient
}

// saveHistoryEvents stores each event as platform-connectors does, and writes faultRemediated as
// fault-remediation does. It returns the record IDs.
func saveHistoryEvents(
	t *testing.T, dbClient *client.MongoDBClient, store datastore.HealthEventStore, events []historytest.Event,
) []string {
	t.Helper()

	ctx := t.Context()

	documents := make([]any, 0, len(events))
	for _, event := range events {
		documents = append(documents, model.HealthEventWithStatus{
			CreatedAt:   time.Now().UTC(),
			HealthEvent: event.HealthEvent(),
			HealthEventStatus: &protos.HealthEventStatus{
				UserPodsEvictionStatus: &protos.OperationStatus{},
			},
		})
	}

	result, err := dbClient.InsertManyIdempotent(ctx, documents)
	require.NoError(t, err)
	require.Len(t, result.InsertedIDs, len(events))

	ids := make([]string, len(events))

	for i, event := range events {
		ids[i] = documentID(t, result.InsertedIDs[i])
		if !event.Remediated {
			continue
		}

		remediated := true
		require.NoError(t, store.UpdateHealthEventStatus(ctx, ids[i],
			datastore.HealthEventStatus{FaultRemediated: &remediated}))
	}

	return ids
}

func documentID(t *testing.T, id any) string {
	t.Helper()

	switch v := id.(type) {
	case bson.ObjectID:
		return v.Hex()
	case string:
		return v
	}

	require.Failf(t, "unexpected inserted ID type", "%T", id)

	return ""
}

// testDatabaseConfig connects without TLS: no CA certificate path turns TLS off.
type testDatabaseConfig struct {
	uri      string
	database string
}

func (c testDatabaseConfig) GetConnectionURI() string                { return c.uri }
func (c testDatabaseConfig) GetDatabaseName() string                 { return c.database }
func (c testDatabaseConfig) GetCollectionName() string               { return "HealthEvents" }
func (c testDatabaseConfig) GetCertConfig() config.CertificateConfig { return testCertConfig{} }
func (c testDatabaseConfig) GetTimeoutConfig() config.TimeoutConfig  { return testTimeoutConfig{} }
func (c testDatabaseConfig) GetAppName() string                      { return "store-client-integration-test" }

type testCertConfig struct{}

func (testCertConfig) GetCertPath() string   { return "" }
func (testCertConfig) GetKeyPath() string    { return "" }
func (testCertConfig) GetCACertPath() string { return "" }

type testTimeoutConfig struct{}

func (testTimeoutConfig) GetPingTimeoutSeconds() int               { return 30 }
func (testTimeoutConfig) GetPingIntervalSeconds() int              { return 1 }
func (testTimeoutConfig) GetCACertTimeoutSeconds() int             { return 1 }
func (testTimeoutConfig) GetCACertIntervalSeconds() int            { return 1 }
func (testTimeoutConfig) GetChangeStreamRetryDeadlineSeconds() int { return 1 }
func (testTimeoutConfig) GetChangeStreamRetryIntervalSeconds() int { return 1 }
