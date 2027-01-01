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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/store-client/pkg/client"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore/historytest"
)

// CountHealthEvents on a real MongoDB: the base predicate, the window ends, and the conditions in the form that
// the analyzer compiles, on events stored as platform-connectors and fault-remediation store them.
func TestCountHealthEvents_Integration_CountsTheHistory(t *testing.T) {
	dbClient, _ := newIntegrationClient(t)
	store := NewMongoHealthEventStore(dbClient, nil)

	historytest.Run(t, store, func(t *testing.T, events []historytest.Event) []string {
		return saveHistoryEvents(t, dbClient, store, events)
	})
}

// ScanAnalyzerHealthEvents on a real MongoDB, on events stored as platform-connectors stores them.
func TestScanAnalyzerHealthEvents_Integration_SelectsTheDerivedEvents(t *testing.T) {
	dbClient, _ := newIntegrationClient(t)
	store := NewMongoHealthEventStore(dbClient, nil)

	historytest.RunAnalyzerEvents(t, store, func(t *testing.T, events []historytest.Event) []string {
		return saveHistoryEvents(t, dbClient, store, events)
	})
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
