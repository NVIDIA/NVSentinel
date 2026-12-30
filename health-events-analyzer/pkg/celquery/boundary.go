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

package celquery

import (
	"fmt"
	"time"

	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/store-client/pkg/query"
)

// The fields that the recovery boundary reads, on each datastore.
const (
	mgCreatedAt    = "createdAt"
	mgEventSeconds = "healthevent.generatedtimestamp.seconds"
	mgEventNanos   = "healthevent.generatedtimestamp.nanos"

	pgCreatedAt = "created_at"
	pgEventTime = pgEvent + "->'generatedTimestamp'"
)

// RecoveryBoundary is the history boundary of an annotation recovery: the events that have every entity of
// entities and, when after is not zero, that were stored and generated after it. It is the same boundary as the
// one that a stage rule gets in its first $match. It is nil when it keeps every event.
func RecoveryBoundary(entities []*protos.Entity, after time.Time) query.Condition {
	conditions := make([]query.Condition, 0, len(entities)+2)

	for _, entity := range entities {
		conditions = append(conditions, entityCondition{
			entityType: entity.GetEntityType(), values: []string{entity.GetEntityValue()},
		})
	}

	if !after.IsZero() {
		conditions = append(conditions, storedAfter{at: after}, generatedAfter{at: after})
	}

	switch len(conditions) {
	case 0:
		return nil
	case 1:
		return conditions[0]
	}

	return query.And(conditions...)
}

// storedAfter is true when the event was stored after at.
type storedAfter struct {
	at time.Time
}

func (c storedAfter) ToMongo() map[string]any {
	return map[string]any{mgCreatedAt: map[string]any{opGt: c.at}}
}

// ToSQL compares the created_at column, which is never NULL.
func (c storedAfter) ToSQL(paramNum int) (string, []any, int) {
	return fmt.Sprintf("%s > $%d", pgCreatedAt, paramNum), []any{c.at}, paramNum + 1
}

// generatedAfter is true when the generatedTimestamp of the event is after at, to the nanosecond. An event without
// a numeric time is not after it.
type generatedAfter struct {
	at time.Time
}

func (c generatedAfter) ToMongo() map[string]any {
	seconds, nanos := c.at.Unix(), c.at.Nanosecond()

	return map[string]any{"$or": []any{
		map[string]any{mgEventSeconds: map[string]any{opGt: seconds}},
		map[string]any{mgEventSeconds: seconds, mgEventNanos: map[string]any{opGt: nanos}},
	}}
}

// ToSQL reads seconds and nanos only when they are JSON numbers, so that the cast never fails. The writer omits
// zero nanos, which read as 0.
func (c generatedAfter) ToSQL(paramNum int) (string, []any, int) {
	seconds := pgNumber(pgEventTime, "seconds")
	nanos := fmt.Sprintf("COALESCE(%s, 0)", pgNumber(pgEventTime, "nanos"))

	sql := fmt.Sprintf("COALESCE(%s > $%d OR (%s = $%d AND %s > $%d), false)",
		seconds, paramNum, seconds, paramNum, nanos, paramNum+1)

	return sql, []any{c.at.Unix(), c.at.Nanosecond()}, paramNum + 2
}

// pgNumber reads a key of a JSON object as numeric, or NULL when it is not a JSON number.
func pgNumber(object, key string) string {
	return fmt.Sprintf("(CASE WHEN jsonb_typeof(%s->'%s') = 'number' THEN (%s->>'%s')::numeric END)",
		object, key, object, key)
}
