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
	"time"

	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

// analyzerEventsSQL selects the health events of an analyzer event query. A document holds the check name in
// lowercase or in camelCase, as the recovery identity index reads it. $4 selects only healthy events, and $5 is a
// JSON object of the metadata that each event must hold. The node is the node_name column, which an index starts
// with.
const analyzerEventsSQL = "SELECT created_at, document FROM health_events" +
	" WHERE node_name = $1" +
	" AND " + sqlEventAgent + " = $2" +
	" AND COALESCE(document->'healthevent'->>'checkname', document->'healthevent'->>'checkName') = $3" +
	" AND (NOT $4::boolean OR " + sqlIsHealthy + " = 'true')" +
	" AND COALESCE(document->'healthevent'->'metadata', '{}'::jsonb) @> $5::jsonb"

// ScanAnalyzerHealthEvents calls fn for each health event that q selects.
func (p *PostgreSQLHealthEventStore) ScanAnalyzerHealthEvents(
	ctx context.Context, q datastore.AnalyzerEventQuery, fn func(datastore.AnalyzerHealthEvent) error,
) error {
	if err := q.Validate(); err != nil {
		return err
	}

	metadata := q.Metadata
	if metadata == nil {
		metadata = map[string]string{}
	}

	metadataJSON, err := json.Marshal(metadata)
	if err != nil {
		return fmt.Errorf("encode analyzer event metadata: %w", err)
	}

	rows, err := p.db.QueryContext(ctx, analyzerEventsSQL,
		q.NodeName, datastore.HealthEventsAnalyzerAgent, q.CheckName, q.HealthyOnly, string(metadataJSON))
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
