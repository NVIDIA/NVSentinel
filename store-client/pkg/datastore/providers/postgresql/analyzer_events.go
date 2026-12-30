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
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

// The keys of the health event that the analyzer event query reads. A document holds the check name in lowercase
// or in camelCase, as the recovery identity index reads it.
const (
	sqlEventCheckName = "COALESCE(document->'healthevent'->>'checkname', document->'healthevent'->>'checkName')"
	sqlEventMetadata  = "document->'healthevent'->'metadata'"
)

// ScanAnalyzerHealthEvents calls fn for each health event that q selects.
func (p *PostgreSQLHealthEventStore) ScanAnalyzerHealthEvents(
	ctx context.Context, q datastore.AnalyzerEventQuery, fn func(datastore.AnalyzerHealthEvent) error,
) error {
	if err := q.Validate(); err != nil {
		return err
	}

	where, args := analyzerEventWhere(q)

	//nolint:gosec // G202 false positive - the values are parameters, the SQL text is built from constants
	rows, err := p.db.QueryContext(ctx, "SELECT created_at, document FROM health_events WHERE "+where, args...)
	if err != nil {
		return fmt.Errorf("failed to find analyzer health events: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var (
			createdAt time.Time
			document  []byte
		)

		if err := rows.Scan(&createdAt, &document); err != nil {
			return fmt.Errorf("failed to scan analyzer health event: %w", err)
		}

		var stored struct {
			HealthEvent *protos.HealthEvent `json:"healthevent"`
		}

		if err := json.Unmarshal(document, &stored); err != nil {
			return fmt.Errorf("decode analyzer health event: %w", err)
		}

		if err := fn(datastore.AnalyzerHealthEvent{HealthEvent: stored.HealthEvent, CreatedAt: createdAt}); err != nil {
			return err
		}
	}

	if err := rows.Err(); err != nil {
		return fmt.Errorf("failed to read analyzer health events: %w", err)
	}

	return nil
}

// analyzerEventWhere is the WHERE clause of q. The node is the node_name column, which an index starts with.
func analyzerEventWhere(q datastore.AnalyzerEventQuery) (string, []any) {
	args := []any{q.NodeName, datastore.HealthEventsAnalyzerAgent, q.CheckName}
	terms := []string{
		"node_name = $1",
		sqlEventAgent + " = $2",
		sqlEventCheckName + " = $3",
	}

	if q.HealthyOnly {
		terms = append(terms, sqlIsHealthy+" = 'true'")
	}

	// Sorted, so that the same query gives the same SQL.
	keys := make([]string, 0, len(q.Metadata))
	for key := range q.Metadata {
		keys = append(keys, key)
	}

	sort.Strings(keys)

	for _, key := range keys {
		args = append(args, key, q.Metadata[key])
		terms = append(terms, fmt.Sprintf("%s->>$%d = $%d", sqlEventMetadata, len(args)-1, len(args)))
	}

	return strings.Join(terms, " AND "), args
}
