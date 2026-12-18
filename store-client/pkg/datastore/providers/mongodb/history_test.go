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
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

// The integration tests check the filter and the counts on a real MongoDB. These tests cover what they cannot: a
// datastore error and an invalid query.
func TestMongoHealthEventStore_CountHealthEvents(t *testing.T) {
	at := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)

	t.Run("a datastore error is returned", func(t *testing.T) {
		db := &MockDatabaseClient{}
		db.On("CountDocuments", mock.Anything, mock.Anything, mock.Anything).Return(int64(0), errors.New("timeout"))

		_, err := (&MongoHealthEventStore{databaseClient: db}).CountHealthEvents(context.Background(),
			datastore.HealthEventHistoryQuery{NodeName: "node-1", From: at.Add(-time.Hour), To: at})
		require.ErrorContains(t, err, "timeout")
		db.AssertExpectations(t)
	})

	t.Run("an invalid query does not reach the datastore", func(t *testing.T) {
		db := &MockDatabaseClient{}

		_, err := (&MongoHealthEventStore{databaseClient: db}).CountHealthEvents(context.Background(),
			datastore.HealthEventHistoryQuery{From: at, To: at})
		require.ErrorContains(t, err, "the node name is empty")
		db.AssertNotCalled(t, "CountDocuments", mock.Anything, mock.Anything, mock.Anything)
	})
}
