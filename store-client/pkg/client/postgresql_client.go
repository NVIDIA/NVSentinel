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

package client

import (
	"database/sql"

	_ "github.com/lib/pq" // PostgreSQL driver
)

const (
	// MongoDB query operators
	opLTE = "$lte"
	opGT  = "$gt"
	opNE  = "$ne"
	opIn  = "$in"

	// MongoDB aggregation stages and update operators
	opMatch = "$match"
	opSet   = "$set"

	// Change-stream and document field names
	fieldID             = "_id"
	fieldOperationType  = "operationType"
	fieldUpdatedFields  = "updateDescription.updatedFields"
	opTypeInsert        = "insert"
	fieldTimestampSecs  = "seconds"
	fieldTimestampNanos = "nanos"
)

// PostgreSQLClient checks the health_events table of a PostgreSQL datastore, such as its idempotency index.
type PostgreSQLClient struct {
	db    *sql.DB
	table string // PostgreSQL uses tables instead of collections
}

// NewPostgreSQLClientFromDB creates a PostgreSQL client from an existing database connection.
func NewPostgreSQLClientFromDB(db *sql.DB, tableName string) *PostgreSQLClient {
	return &PostgreSQLClient{
		db:    db,
		table: tableName,
	}
}
