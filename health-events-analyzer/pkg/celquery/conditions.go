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
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/nvidia/nvsentinel/store-client/pkg/query"
)

// The conditions below are the leaves of a bound filter. Each one is two-valued on both datastores: a missing
// value gives false or true, never an unknown. In SQL, each comparison of a value that can be NULL sits in
// COALESCE(…, false), so NOT and OR keep two values. MongoDB query operators are two-valued already, and $eq
// and $in with a value never match a missing field (ADR-066, "CEL vocabulary").

// MongoDB operators.
const (
	opExpr = "$expr"
	opEq   = "$eq"
	opIn   = "$in"
	opNor  = "$nor"
)

// constCondition is true or false for every event.
type constCondition bool

func (c constCondition) ToMongo() map[string]any {
	if c {
		return map[string]any{}
	}

	return map[string]any{opExpr: false}
}

func (c constCondition) ToSQL(paramNum int) (string, []any, int) {
	if c {
		return "TRUE", nil, paramNum
	}

	return "FALSE", nil, paramNum
}

// notCondition negates a condition.
type notCondition struct {
	inner query.Condition
}

func (c notCondition) ToMongo() map[string]any {
	return map[string]any{opNor: []any{c.inner.ToMongo()}}
}

func (c notCondition) ToSQL(paramNum int) (string, []any, int) {
	sql, args, next := c.inner.ToSQL(paramNum)

	return fmt.Sprintf("NOT (%s)", sql), args, next
}

// valueCondition is true when the field has one of values. values holds strings, bools or enum numbers,
// following the kind of the field, and is never empty.
type valueCondition struct {
	field  *storedField
	values []any
}

func (c valueCondition) ToMongo() map[string]any {
	f := c.field

	switch f.kind {
	case kindString, kindEnum:
		return mongoIn(f.mongo, withMissingZero(c.values))
	case kindErrorCode0:
		return mongoIn(f.mongo, c.values)
	case kindBool, kindStatusBool:
		return mongoBool(f, c.values[0] == true)
	case kindEntityFirst:
		return mongoEntityIn(f, c.values)
	}

	panic(fmt.Sprintf("celquery: no MongoDB form for field kind %d", f.kind))
}

// withMissingZero adds null to values that hold a proto3 zero value, because MongoDB can hold such a value or
// no field at all.
func withMissingZero(values []any) []any {
	if slices.Contains(values, any("")) || slices.Contains(values, any(int32(0))) {
		return append(slices.Clone(values), nil)
	}

	return values
}

// mongoBool matches false as false or missing, two exact values, so that an index on the field seeks them.
func mongoBool(f *storedField, want bool) map[string]any {
	if want {
		return map[string]any{f.mongo: true}
	}

	return map[string]any{f.mongo: map[string]any{opIn: []any{false, nil}}}
}

// mongoEntityIn wraps the values in $literal, so that a value that starts with $ is not read as a field path.
func mongoEntityIn(f *storedField, values []any) map[string]any {
	value := mongoEntityValue(f)
	if len(values) == 1 {
		return map[string]any{opExpr: map[string]any{opEq: []any{value, mongoLiteral(values[0])}}}
	}

	return map[string]any{opExpr: map[string]any{opIn: []any{value, mongoLiteral(values)}}}
}

func mongoLiteral(v any) map[string]any {
	return map[string]any{"$literal": v}
}

func mongoIn(path string, values []any) map[string]any {
	if len(values) == 1 {
		return map[string]any{path: values[0]}
	}

	return map[string]any{path: map[string]any{opIn: values}}
}

// mongoEntityValue is the aggregation expression of the first value of an entity type. It is missing when the
// event has no such entity, and $eq or $in then gives false.
func mongoEntityValue(f *storedField) map[string]any {
	return map[string]any{"$arrayElemAt": []any{
		map[string]any{"$map": map[string]any{"input": mongoEntitiesOfType(f.entityType), "in": "$$this.entityvalue"}},
		0,
	}}
}

func mongoEntitiesOfType(entityType string) map[string]any {
	return map[string]any{"$filter": map[string]any{
		"input": map[string]any{"$ifNull": []any{"$" + mgEntities, []any{}}},
		"cond":  map[string]any{opEq: []any{"$$this.entitytype", mongoLiteral(entityType)}},
	}}
}

func (c valueCondition) ToSQL(paramNum int) (string, []any, int) {
	f := c.field

	switch f.kind {
	case kindString:
		return sqlIn(fmt.Sprintf("COALESCE(%s, '')", f.sql), c.values, paramNum)
	case kindEnum:
		// Compared as text, so a value that is not a number cannot fail the query.
		values := make([]any, len(c.values))
		for i, v := range c.values {
			values[i] = fmt.Sprint(v)
		}

		return sqlIn(fmt.Sprintf("COALESCE(%s, '0')", f.sql), values, paramNum)
	case kindBool:
		return sqlIn(fmt.Sprintf("COALESCE(%s, 'false')", f.sql), []any{fmt.Sprint(c.values[0])}, paramNum)
	case kindStatusBool:
		return sqlIn(fmt.Sprintf("COALESCE(%s, false)", f.sql), c.values, paramNum)
	case kindErrorCode0:
		sql, args, next := sqlIn(f.sql, c.values, paramNum)

		return fmt.Sprintf("COALESCE(%s, false)", sql), args, next
	case kindEntityFirst:
		value, typeParam := sqlEntityValue(f, paramNum)
		sql, args, next := sqlIn(value, c.values, paramNum+1)

		return fmt.Sprintf("COALESCE(%s, false)", sql), append([]any{typeParam}, args...), next
	}

	panic(fmt.Sprintf("celquery: no SQL form for field kind %d", f.kind))
}

func sqlIn(expr string, values []any, paramNum int) (string, []any, int) {
	if len(values) == 1 {
		return fmt.Sprintf("%s = $%d", expr, paramNum), values, paramNum + 1
	}

	placeholders := make([]string, len(values))
	for i := range values {
		placeholders[i] = fmt.Sprintf("$%d", paramNum+i)
	}

	return fmt.Sprintf("%s IN (%s)", expr, strings.Join(placeholders, ", ")), values, paramNum + len(values)
}

// sqlEntities is the entitiesImpacted array of the document, or an empty array when it is missing.
const sqlEntities = "CASE WHEN jsonb_typeof(" + pgEntities + ") = 'array' THEN " + pgEntities +
	" ELSE '[]'::jsonb END"

// sqlEntityValue is the SQL expression of the first value of an entity type. It is NULL when the event has no
// such entity. The writer omits an empty entityValue, which reads as an empty string. The entity type is
// parameter paramNum.
func sqlEntityValue(f *storedField, paramNum int) (string, any) {
	return fmt.Sprintf("(SELECT COALESCE(x->>'entityValue', '') FROM jsonb_array_elements(%s) WITH ORDINALITY AS t(x, i) "+
		"WHERE x->>'entityType' = $%d ORDER BY i LIMIT 1)", sqlEntities, paramNum), f.entityType
}

// nullCondition is true when a nullable field is null (missing). A filter tests for a present value with
// != null, which negates it.
type nullCondition struct {
	field *storedField
}

func (c nullCondition) ToMongo() map[string]any {
	f := c.field

	if f.kind == kindErrorCode0 {
		return map[string]any{f.mongo: map[string]any{"$exists": false}}
	}

	return map[string]any{opExpr: map[string]any{opEq: []any{
		map[string]any{"$size": mongoEntitiesOfType(f.entityType)}, 0,
	}}}
}

func (c nullCondition) ToSQL(paramNum int) (string, []any, int) {
	f := c.field

	if f.kind == kindErrorCode0 {
		return fmt.Sprintf("%s IS NULL", f.sql), nil, paramNum
	}

	return fmt.Sprintf("NOT EXISTS (SELECT 1 FROM jsonb_array_elements(%s) AS t(x) WHERE x->>'entityType' = $%d)",
		sqlEntities, paramNum), []any{f.entityType}, paramNum + 1
}

// errorCodeCondition is true when errorCode holds one of values, as in e.errorCode.exists(c, c == '31').
type errorCodeCondition struct {
	values []string
}

func (c errorCodeCondition) ToMongo() map[string]any {
	values := make([]any, len(c.values))
	for i, v := range c.values {
		values[i] = v
	}

	return mongoIn(mgErrors, values)
}

// ToSQL tests document containment, which the GIN index on the document can serve.
func (c errorCodeCondition) ToSQL(paramNum int) (string, []any, int) {
	parts := make([]string, len(c.values))
	args := make([]any, len(c.values))

	for i, v := range c.values {
		parts[i] = fmt.Sprintf("document @> $%d::jsonb", paramNum+i)
		args[i] = documentContaining(pgKeyErrorCode, v)
	}

	return joinOr(parts), args, paramNum + len(c.values)
}

// documentContaining is the JSON of a health event document whose array key holds element, for a containment
// test with @>. The document column is NOT NULL, so the test is never NULL.
func documentContaining(key string, element any) string {
	doc, err := json.Marshal(map[string]any{pgKeyEvent: map[string]any{key: []any{element}}})
	if err != nil {
		panic(fmt.Sprintf("celquery: marshal a containment document: %v", err))
	}

	return string(doc)
}

// entityCondition is true when the event has an entity of the type with one of values, as in
// `v in e.entities(T)` and sets.intersects(e.entities(T), event.entities(T)). values is never empty.
type entityCondition struct {
	entityType string
	values     []string
}

func (c entityCondition) ToMongo() map[string]any {
	var value any = c.values[0]

	if len(c.values) > 1 {
		values := make([]any, len(c.values))
		for i, v := range c.values {
			values[i] = v
		}

		value = map[string]any{opIn: values}
	}

	return map[string]any{mgEntities: map[string]any{"$elemMatch": map[string]any{
		"entitytype": c.entityType, "entityvalue": value,
	}}}
}

// ToSQL tests document containment, which the GIN index on the document can serve. The writer omits an empty
// entityValue, so an empty value has no containment form and reads the entities instead.
func (c entityCondition) ToSQL(paramNum int) (string, []any, int) {
	parts := make([]string, len(c.values))
	args := make([]any, 0, len(c.values))
	p := paramNum

	for i, v := range c.values {
		if v == "" {
			parts[i] = fmt.Sprintf("EXISTS (SELECT 1 FROM jsonb_array_elements(%s) AS t(x) "+
				"WHERE x->>'entityType' = $%d AND COALESCE(x->>'entityValue', '') = '')", sqlEntities, p)

			args = append(args, c.entityType)
		} else {
			parts[i] = fmt.Sprintf("document @> $%d::jsonb", p)

			args = append(args, documentContaining(pgKeyEntities,
				map[string]string{"entityType": c.entityType, "entityValue": v}))
		}

		p++
	}

	return joinOr(parts), args, p
}

func joinOr(parts []string) string {
	if len(parts) == 1 {
		return parts[0]
	}

	return "(" + strings.Join(parts, " OR ") + ")"
}
