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

package postgresql

import (
	"context"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

func TestAggregate_PostgreSQL_ReturnsErrorWithoutQuery(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)

	defer db.Close()

	c := &PostgreSQLDatabaseClient{db: db, tableName: healthEventsTable}
	pipeline := []map[string]any{{"$match": map[string]any{"healthevent.nodename": "node-1"}}}

	cursor, err := c.Aggregate(context.Background(), pipeline)
	require.Error(t, err)
	require.Nil(t, cursor)

	var dsErr *datastore.DatastoreError
	require.ErrorAs(t, err, &dsErr)
	require.Equal(t, datastore.ProviderPostgreSQL, dsErr.Provider)

	// No expectations are set, so a query would fail this check.
	require.NoError(t, mock.ExpectationsWereMet())
}
