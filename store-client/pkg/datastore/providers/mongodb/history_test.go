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

package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/store-client/pkg/client"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	"github.com/nvidia/nvsentinel/store-client/pkg/query"
)

var historyAt = time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)

const historyBase = `{"$or":[{"healthevent.processingstrategy":1},{"healthevent.processingstrategy":3},` +
	`{"healthevent.processingstrategy":{"$exists":false}}],` +
	`"healthevent.agent":{"$ne":"health-events-analyzer"},` +
	`"healthevent.generatedtimestamp.seconds":{"$gte":1797584400,"$lte":1797588000},` +
	`"healthevent.nodename":"node-1"}`

func TestHistoryFilter(t *testing.T) {
	tests := []struct {
		name      string
		condition query.Condition
		want      string
	}{
		{name: "base predicate only", want: historyBase},
		{
			name:      "base predicate and condition",
			condition: query.Eq("healthevent.checkname", "SysLogsNICDriverError"),
			want:      `{"$and":[` + historyBase + `,{"healthevent.checkname":"SysLogsNICDriverError"}]}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			filter := historyFilter(datastore.HealthEventHistoryQuery{
				NodeName: "node-1", From: historyAt.Add(-time.Hour), To: historyAt, Condition: tt.condition,
			})

			got, err := json.Marshal(filter)
			require.NoError(t, err)
			assert.JSONEq(t, tt.want, string(got))
		})
	}
}

func TestMongoHealthEventStore_CountHealthEvents(t *testing.T) {
	q := datastore.HealthEventHistoryQuery{NodeName: "node-1", From: historyAt.Add(-time.Hour), To: historyAt}

	t.Run("counts with the history filter", func(t *testing.T) {
		db := &MockDatabaseClient{}
		db.On("CountDocuments", mock.Anything, historyFilter(q), (*client.CountOptions)(nil)).Return(int64(3), nil)

		count, err := (&MongoHealthEventStore{databaseClient: db}).CountHealthEvents(context.Background(), q)
		require.NoError(t, err)
		assert.Equal(t, int64(3), count)
		db.AssertExpectations(t)
	})

	t.Run("a datastore error is returned", func(t *testing.T) {
		db := &MockDatabaseClient{}
		db.On("CountDocuments", mock.Anything, mock.Anything, mock.Anything).Return(int64(0), errors.New("timeout"))

		_, err := (&MongoHealthEventStore{databaseClient: db}).CountHealthEvents(context.Background(), q)
		require.ErrorContains(t, err, "timeout")
	})

	t.Run("an invalid query does not reach the datastore", func(t *testing.T) {
		db := &MockDatabaseClient{}

		_, err := (&MongoHealthEventStore{databaseClient: db}).CountHealthEvents(context.Background(),
			datastore.HealthEventHistoryQuery{From: historyAt, To: historyAt})
		require.ErrorContains(t, err, "the node name is empty")
		db.AssertNotCalled(t, "CountDocuments", mock.Anything, mock.Anything, mock.Anything)
	})
}
