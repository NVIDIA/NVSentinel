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
	"fmt"
	"strings"

	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

// The expressions of the history query that the analyzer indexes hold. PostgreSQL uses an expression index only
// for a query that spells the expression in the same way, so the index definitions in docs/postgresql-schema.sql
// spell these in the same way. An integration test builds the indexes from that file and checks that the query
// uses them.
// isHealthy and isFatal are spelled as the health-events-analyzer celquery package compiles them. The writer
// omits a false boolean, which reads as 'false'.
//
// An index expression runs on every insert, so the event time must not fail on any document that the table takes:
// a failing cast would reject the insert. Seconds that are a JSON number convert to numeric, which holds any JSON
// number; bigint does not, and the writer stores seconds near the int64 limit as a float above its range. Seconds
// of any other JSON type, which only a writer outside platform-connectors can store, read as null, so the event is
// in no window, as a non-numeric value matches no time range on MongoDB.
const (
	sqlEventTime = "(CASE WHEN jsonb_typeof(document->'healthevent'->'generatedTimestamp'->'seconds') = 'number' " +
		"THEN (document->'healthevent'->'generatedTimestamp'->>'seconds')::numeric END)"
	sqlIsHealthy  = "(COALESCE(document->'healthevent'->>'isHealthy', 'false'))"
	sqlIsFatal    = "(COALESCE(document->'healthevent'->>'isFatal', 'false'))"
	sqlRemediated = "(COALESCE(fault_remediated, false))"

	sqlEventAgent    = "document->'healthevent'->>'agent'"
	sqlEventStrategy = "document->'healthevent'->>'processingStrategy'"
)

// CountHealthEvents counts the history that q selects. The node is the node_name column, which every analyzer
// index starts with, and the window is a range on the event time, which every analyzer index ends with.
func (p *PostgreSQLHealthEventStore) CountHealthEvents(
	ctx context.Context, q datastore.HealthEventHistoryQuery,
) (int64, error) {
	if err := q.Validate(); err != nil {
		return 0, err
	}

	where, args := historyWhere(q)

	var count int64

	//nolint:gosec // G202 false positive - the values are parameters, the SQL text is built from constants
	if err := p.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM health_events WHERE "+where, args...).
		Scan(&count); err != nil {
		return 0, fmt.Errorf("failed to count health event history: %w", err)
	}

	return count, nil
}

// historyWhere is the WHERE clause of q: the base predicate, and q.Condition when there is one. An event without
// an agent or a strategy reads as NULL, so the agent test keeps it and the strategy test reads it as missing.
func historyWhere(q datastore.HealthEventHistoryQuery) (string, []any) {
	args := []any{q.NodeName, datastore.HealthEventsAnalyzerAgent, q.From.Unix(), q.To.Unix()}

	strategies := make([]string, 0, len(datastore.HistoryProcessingStrategies))
	for _, s := range datastore.HistoryProcessingStrategies {
		args = append(args, fmt.Sprint(int32(s)))
		strategies = append(strategies, fmt.Sprintf("$%d", len(args)))
	}

	terms := []string{
		"node_name = $1",
		fmt.Sprintf("COALESCE(%s, '') <> $2", sqlEventAgent),
		fmt.Sprintf("%s BETWEEN $3 AND $4", sqlEventTime),
		fmt.Sprintf("(%s IS NULL OR %s IN (%s))", sqlEventStrategy, sqlEventStrategy, strings.Join(strategies, ", ")),
	}

	if q.Condition != nil {
		sql, condArgs, _ := q.Condition.ToSQL(len(args) + 1)
		terms = append(terms, "("+sql+")")
		args = append(args, condArgs...)
	}

	return strings.Join(terms, " AND "), args
}

// analyzerHistoryIndexes serve the history queries of health-events-analyzer. Each starts with the node and ends
// with the event time, as the MongoDB analyzer indexes do. The expressions are the ones that the queries spell,
// because PostgreSQL uses an expression index only for the same expression. docs/postgresql-schema.sql holds the
// same definitions.
var analyzerHistoryIndexes = []concurrentIndex{
	analyzerHistoryIndex("idx_health_events_analyzer_healthy", "node_name", sqlIsHealthy, sqlEventTime),
	analyzerHistoryIndex("idx_health_events_analyzer_remediated", "node_name", sqlRemediated, sqlIsFatal, sqlEventTime),
	analyzerHistoryIndex("idx_health_events_analyzer_time", "node_name", sqlEventTime),
}

func analyzerHistoryIndex(name string, columns ...string) concurrentIndex {
	return concurrentIndex{
		name: name, table: healthEventsTable, what: "analyzer history index " + name,
		create: fmt.Sprintf("CREATE INDEX CONCURRENTLY IF NOT EXISTS %s ON %s (%s)", name, healthEventsTable,
			strings.Join(columns, ", ")),
		drop: "DROP INDEX CONCURRENTLY IF EXISTS " + name,
	}
}

// EnsureAnalyzerHistoryIndexes builds the indexes of the history queries of health-events-analyzer, or repairs
// them. It builds each CONCURRENTLY and outside the setup lock that every component takes at start, so health
// event inserts continue and no other component waits for it. The analyzer calls it after it starts, and its
// queries work without the indexes until the build ends. It returns an error while another session builds an
// index, so that the caller checks again: if that build fails, it leaves an invalid index.
func (p *PostgreSQLDataStore) EnsureAnalyzerHistoryIndexes(ctx context.Context) error {
	for _, index := range analyzerHistoryIndexes {
		if err := ensureConcurrentIndex(ctx, p.db, index); err != nil {
			return err
		}
	}

	return nil
}
