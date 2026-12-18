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

	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

const (
	fieldEventAgent              = "healthevent.agent"
	fieldEventProcessingStrategy = "healthevent.processingstrategy"
	// fieldEventTime is the event time that the analyzer indexes of the chart end with.
	fieldEventTime = "healthevent.generatedtimestamp.seconds"
)

// CountHealthEvents counts the history that q selects. The base predicate comes first and has the node as an
// equality, so the analyzer indexes, which start with the node, serve it together with the rule's condition.
func (h *MongoHealthEventStore) CountHealthEvents(
	ctx context.Context, q datastore.HealthEventHistoryQuery,
) (int64, error) {
	if err := q.Validate(); err != nil {
		return 0, err
	}

	count, err := h.databaseClient.CountDocuments(ctx, historyFilter(q), nil)
	if err != nil {
		return 0, datastore.NewQueryError(datastore.ProviderMongoDB, "failed to count health event history", err)
	}

	return count, nil
}

// historyFilter is the MongoDB filter of q: the base predicate, and q.Condition when there is one.
func historyFilter(q datastore.HealthEventHistoryQuery) map[string]any {
	strategies := make([]any, 0, len(datastore.HistoryProcessingStrategies)+1)
	for _, s := range datastore.HistoryProcessingStrategies {
		strategies = append(strategies, map[string]any{fieldEventProcessingStrategy: int32(s)})
	}

	strategies = append(strategies, map[string]any{fieldEventProcessingStrategy: map[string]any{"$exists": false}})

	base := map[string]any{
		fieldHealthEventNodeName: q.NodeName,
		fieldEventAgent:          map[string]any{"$ne": datastore.HealthEventsAnalyzerAgent},
		fieldEventTime:           map[string]any{"$gte": q.From.Unix(), "$lte": q.To.Unix()},
		"$or":                    strategies,
	}

	if q.Condition == nil {
		return base
	}

	return map[string]any{"$and": []any{base, q.Condition.ToMongo()}}
}
