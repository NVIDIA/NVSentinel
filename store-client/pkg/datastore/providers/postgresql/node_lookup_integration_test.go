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

package postgresql

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lib/pq"
	"github.com/lib/pq/pqerror"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	"github.com/nvidia/nvsentinel/store-client/pkg/query"
)

// nodeLookupDocumentName is how the document stores a health event's node name. Eq on
// healthevent.nodename compares this expression, and the per-node lookups did before they used
// query.HealthEventNodeName.
const nodeLookupDocumentName = "COALESCE(document->'healthevent'->>'nodename', document->'healthevent'->>'nodeName')"

// NVSENTINEL_TEST_POSTGRES_DSN must point to a disposable PostgreSQL database. The test owns a
// unique schema and drops it at the end.
//
// A lookup with query.HealthEventNodeName must return the rows the document comparison selects,
// for every node name the store can hold, and PostgreSQL must read them through the node_name index.
func TestHealthEventNodeLookups_Integration_UseNodeNameIndexWithSameRows(t *testing.T) {
	ctx, db := nodeLookupTestSchema(t)

	names := []string{"node.with.dots", "node-with-dashes", "Node-Upper", "node-upper", "node-1", "node-10",
		"node-trailing-space ", "node-trailing-space", `node"quote<&>`, "nöde-unicode", ""}

	var docs []any

	for i, name := range names {
		docs = append(docs, nodeLookupEvents(name, fmt.Sprintf("edge-%02d", i))...)
	}

	for i := range 40 {
		docs = append(docs, nodeLookupEvents(fmt.Sprintf("filler-%02d", i), fmt.Sprintf("filler-%02d", i))...)
	}

	// The insert path of the platform connector fills node_name and the document.
	_, err := NewPostgreSQLDatabaseClient(db, "HealthEvents").InsertManyIdempotent(ctx, docs)
	require.NoError(t, err)

	_, err = db.ExecContext(ctx, "ANALYZE health_events")
	require.NoError(t, err)

	store := NewPostgreSQLHealthEventStore(db)
	dbc := NewPostgreSQLDatabaseClient(db, "HealthEvents")
	quarantined := []any{string(model.Quarantined), string(model.UnQuarantined)}
	quarantinedSQL, _, _ := query.In("healtheventstatus.nodequarantined", quarantined).ToSQL(2)

	// "node" is a prefix of stored names and "node-missing" has no events.
	for _, name := range append(names, "node", "node-missing") {
		t.Run(fmt.Sprintf("%q", name), func(t *testing.T) {
			lookup := query.New().Build(query.And(
				query.HealthEventNodeName(name),
				query.In("healtheventstatus.nodequarantined", quarantined),
			))
			want := nodeLookupIDs(ctx, t, db, nodeLookupDocumentName+" = $1 AND "+quarantinedSQL+
				" ORDER BY created_at, id", name, quarantined[0], quarantined[1])

			// A batch of two walks the keyset cursor across batches.
			var got []string

			require.NoError(t, store.FindHealthEventsByQueryBatched(ctx, lookup, 2,
				func(batch []datastore.HealthEventWithStatus) error {
					for _, event := range batch {
						got = append(got, event.RawEvent["id"].(string))
					}

					return nil
				}))
			require.Equal(t, want, got)

			latest, err := store.FindLatestHealthEventByQuery(ctx, lookup)
			require.NoError(t, err)

			if len(want) == 0 {
				require.Nil(t, latest)
			} else {
				require.NotNil(t, latest)
				require.Equal(t, nodeLookupKey(ctx, t, db, want[len(want)-1]), nodeLookupRawKey(latest.RawEvent))
			}

			count, err := dbc.CountDocuments(ctx, query.New().Build(query.HealthEventNodeName(name)), nil)
			require.NoError(t, err)
			require.Len(t, nodeLookupIDs(ctx, t, db, nodeLookupDocumentName+" = $1", name), int(count))

			// fault-quarantine's cancel updates the node's events with the same filter.
			cancel := query.New().Build(query.And(
				query.HealthEventNodeName(name),
				query.Eq("healtheventstatus.nodequarantined", string(model.AlreadyQuarantined)),
			))
			toCancel := nodeLookupIDs(ctx, t, db, nodeLookupDocumentName+
				" = $1 AND document->'healtheventstatus'->>'nodequarantined' = $2 ORDER BY id",
				name, string(model.AlreadyQuarantined))

			result, err := dbc.UpdateManyDocuments(ctx, cancel, map[string]any{"$set": map[string]any{
				"healtheventstatus.nodequarantined": string(model.Cancelled),
			}})
			require.NoError(t, err)
			require.Equal(t, int64(len(toCancel)), result.ModifiedCount)
			require.Equal(t, toCancel, nodeLookupIDs(ctx, t, db, nodeLookupDocumentName+
				" = $1 AND document->'healtheventstatus'->>'nodequarantined' = $2 ORDER BY id",
				name, string(model.Cancelled)))
		})
	}

	t.Run("node lookups read the node_name index", func(t *testing.T) {
		where, args := query.New().Build(query.And(
			query.HealthEventNodeName("node-10"),
			query.In("healtheventstatus.nodequarantined", quarantined),
		)).ToSQL()

		for _, statement := range []string{
			"SELECT id, document FROM health_events WHERE " + where,
			"SELECT COUNT(*) FROM health_events WHERE " + where,
		} {
			indexes := nodeLookupIndexes(ctx, t, db, statement, args...)
			require.True(t, slices.ContainsFunc(indexes, func(index string) bool {
				return index == "idx_health_events_node_name" || index == "idx_health_events_node_type"
			}), "a per-node lookup must read a node_name index, not the whole table: %s uses %v", statement, indexes)
		}
	})

	t.Run("node_name cannot be NULL", func(t *testing.T) {
		_, err := db.ExecContext(ctx, `INSERT INTO health_events (node_name, document)
			VALUES (NULL, '{"healthevent": {"nodeName": "node-null"}}')`)

		var pqErr *pq.Error

		require.True(t, errors.As(err, &pqErr), "insert error: %v", err)
		require.Equal(t, pqerror.NotNullViolation, pqErr.Code)
	})
}

// nodeLookupTestSchema returns a connection whose search_path is a fresh schema with the tables
// of the store.
func nodeLookupTestSchema(t *testing.T) (context.Context, *sql.DB) {
	t.Helper()

	dsn := os.Getenv("NVSENTINEL_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set NVSENTINEL_TEST_POSTGRES_DSN to run PostgreSQL node lookup tests")
	}

	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		var err error

		dsn, err = pq.ParseURL(dsn)
		require.NoError(t, err)
	}

	admin, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { admin.Close() })

	var publicTables bool

	require.NoError(t, admin.QueryRowContext(t.Context(), `SELECT to_regclass('public.health_events') IS NOT NULL OR
 to_regclass('public.datastore_changelog') IS NOT NULL`).Scan(&publicTables))
	require.False(t, publicTables, "use a fresh disposable database: public contains NVSentinel tables")

	schema := fmt.Sprintf("node_lookup_%d", time.Now().UnixNano())
	_, err = admin.ExecContext(t.Context(), "CREATE SCHEMA "+pq.QuoteIdentifier(schema))
	require.NoError(t, err)
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		_, err := admin.ExecContext(cleanupCtx, "DROP SCHEMA "+pq.QuoteIdentifier(schema)+" CASCADE")
		require.NoError(t, err)
	})

	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	t.Cleanup(cancel)

	// Keep public in search_path: createTables uses uuid-ossp functions that can live there.
	db, err := sql.Open("postgres", dsn+" search_path="+schema+",public")
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })

	require.NoError(t, createTables(ctx, db))

	return ctx, db
}

// nodeLookupEvents returns a quarantine, its second fault and its end for one node, as the
// platform connector stores them.
func nodeLookupEvents(name, key string) []any {
	at := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	event := func(suffix string, status model.Status, offset time.Duration) any {
		return model.HealthEventWithStatus{
			CreatedAt: at.Add(offset),
			HealthEvent: &protos.HealthEvent{
				Version: 1, Agent: "syslog-health-monitor", ComponentClass: "GPU", CheckName: "SysLogsXIDError",
				NodeName: name, IsFatal: true, ErrorCode: []string{"79"}, GeneratedTimestamp: timestamppb.New(at),
				Metadata: map[string]string{datastore.HealthEventIdempotencyKeyMetadataField: key + "-" + suffix},
			},
			HealthEventStatus: &protos.HealthEventStatus{
				NodeQuarantined:        string(status),
				UserPodsEvictionStatus: &protos.OperationStatus{},
			},
		}
	}

	return []any{
		event("quarantined", model.Quarantined, 0),
		event("already", model.AlreadyQuarantined, time.Second),
		event("unquarantined", model.UnQuarantined, 2*time.Second),
	}
}

func nodeLookupIDs(ctx context.Context, t *testing.T, db *sql.DB, where string, args ...any) []string {
	t.Helper()

	rows, err := db.QueryContext(ctx, "SELECT id::text FROM health_events WHERE "+where, args...)
	require.NoError(t, err)

	defer rows.Close()

	var ids []string

	for rows.Next() {
		var id string

		require.NoError(t, rows.Scan(&id))

		ids = append(ids, id)
	}

	require.NoError(t, rows.Err())

	return ids
}

func nodeLookupKey(ctx context.Context, t *testing.T, db *sql.DB, id string) string {
	t.Helper()

	var key string

	require.NoError(t, db.QueryRowContext(ctx, "SELECT document #>> $1 FROM health_events WHERE id = $2",
		idempotencyKeyJSONPath, id).Scan(&key))

	return key
}

func nodeLookupRawKey(raw datastore.Event) string {
	event, _ := raw["healthevent"].(map[string]any)
	metadata, _ := event["metadata"].(map[string]any)
	key, _ := metadata[datastore.HealthEventIdempotencyKeyMetadataField].(string)

	return key
}

// nodeLookupIndexes returns the indexes in the plan of statement. Sequential scans are turned off
// for the plan, so that a table this small is read through an index whenever the filter allows it.
func nodeLookupIndexes(ctx context.Context, t *testing.T, db *sql.DB, statement string, args ...any) []string {
	t.Helper()

	tx, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)

	defer func() { require.NoError(t, tx.Rollback()) }()

	_, err = tx.ExecContext(ctx, "SET LOCAL enable_seqscan = off")
	require.NoError(t, err)

	var planJSON []byte

	require.NoError(t, tx.QueryRowContext(ctx, "EXPLAIN (FORMAT JSON) "+statement, args...).Scan(&planJSON))

	var plans []struct {
		Plan map[string]any `json:"Plan"`
	}

	require.NoError(t, json.Unmarshal(planJSON, &plans))
	require.Len(t, plans, 1)

	var indexes []string

	var walk func(node map[string]any)

	walk = func(node map[string]any) {
		if name, ok := node["Index Name"].(string); ok {
			indexes = append(indexes, name)
		}

		children, _ := node["Plans"].([]any)
		for _, child := range children {
			if childNode, ok := child.(map[string]any); ok {
				walk(childNode)
			}
		}
	}

	walk(plans[0].Plan)

	return indexes
}
