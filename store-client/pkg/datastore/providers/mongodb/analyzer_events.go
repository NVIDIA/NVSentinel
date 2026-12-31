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
	"fmt"
	"log/slog"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

const (
	fieldEventCheckName = "healthevent.checkname"
	fieldEventIsHealthy = "healthevent.ishealthy"
	fieldEventMetadata  = "healthevent.metadata."
)

// ScanAnalyzerHealthEvents calls fn for each health event that q selects.
func (h *MongoHealthEventStore) ScanAnalyzerHealthEvents(
	ctx context.Context, q datastore.AnalyzerEventQuery, fn func(datastore.AnalyzerHealthEvent) error,
) error {
	if err := q.Validate(); err != nil {
		return err
	}

	cursor, err := h.databaseClient.Find(ctx, analyzerEventFilter(q), nil)
	if err != nil {
		return datastore.NewQueryError(datastore.ProviderMongoDB, "failed to find analyzer health events", err)
	}

	defer func() {
		if err := cursor.Close(ctx); err != nil {
			slog.WarnContext(ctx, "Failed to close the cursor of analyzer health events", "error", err)
		}
	}()

	for cursor.Next(ctx) {
		var event model.HealthEventWithStatus
		if err := cursor.Decode(&event); err != nil {
			return fmt.Errorf("decode analyzer health event: %w", err)
		}

		if err := fn(datastore.AnalyzerHealthEvent{HealthEvent: event.HealthEvent, CreatedAt: event.CreatedAt}); err != nil {
			return err
		}
	}

	if err := cursor.Err(); err != nil {
		return datastore.NewQueryError(datastore.ProviderMongoDB, "failed to read analyzer health events", err)
	}

	return nil
}

func analyzerEventFilter(q datastore.AnalyzerEventQuery) map[string]any {
	filter := map[string]any{
		fieldEventAgent:          datastore.HealthEventsAnalyzerAgent,
		fieldEventCheckName:      q.CheckName,
		fieldHealthEventNodeName: q.NodeName,
	}

	if q.HealthyOnly {
		filter[fieldEventIsHealthy] = true
	}

	for key, value := range q.Metadata {
		filter[fieldEventMetadata+key] = value
	}

	return filter
}
