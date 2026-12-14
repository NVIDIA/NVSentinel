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
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
)

// sqlEntities in the expected SQL below.
const ents = "CASE WHEN jsonb_typeof(document->'healthevent'->'entitiesImpacted') = 'array' THEN document->'healthevent'->'entitiesImpacted' ELSE '[]'::jsonb END"

func xid74Trigger() *protos.HealthEvent {
	return &protos.HealthEvent{
		ErrorCode: []string{"74"},
		EntitiesImpacted: []*protos.Entity{
			{EntityType: "GPU_UUID", EntityValue: "GPU-A"},
			{EntityType: "NVLINK", EntityValue: "3"},
			{EntityType: "REG0", EntityValue: "x"},
		},
	}
}

func bindFilter(t *testing.T, filter string, trigger *protos.HealthEvent) (mongo, sql string, args []any) {
	t.Helper()

	f, err := Compile(filter)
	require.NoError(t, err)

	cond := f.Bind(trigger)

	m, err := json.Marshal(cond.ToMongo())
	require.NoError(t, err)

	sql, args, next := cond.ToSQL(1)
	assert.Equal(t, len(args)+1, next, "the next parameter follows the last argument")

	return string(m), sql, args
}

func TestBind_SupportedConstructs_RenderMongoAndSQL(t *testing.T) {
	tests := []struct {
		name, filter, mongo, sql string
		args                     []any
	}{
		{
			name:   "string field and a negated boolean",
			filter: `e.checkName == 'SysLogsXIDError' && !e.isHealthy`,
			mongo:  `{"$nor":[{"healthevent.ishealthy":true}],"healthevent.checkname":"SysLogsXIDError"}`,
			sql: "(COALESCE(COALESCE(document->'healthevent'->>'checkName', document->'healthevent'->>'checkname'), '') = $1) " +
				"AND (NOT (COALESCE(document->'healthevent'->>'isHealthy', 'false') = $2))",
			args: []any{"SysLogsXIDError", "true"},
		},
		{
			name:   "first error code equals the trigger's",
			filter: `e.errorCode[0] == event.errorCode[0]`,
			mongo:  `{"healthevent.errorcode.0":"74"}`,
			sql:    "COALESCE(document->'healthevent'->'errorCode'->>0 = $1, false)",
			args:   []any{"74"},
		},
		{
			name:   "first error code not in a list",
			filter: `!(e.errorCode[0] in ['31', '45'])`,
			mongo:  `{"$nor":[{"healthevent.errorcode.0":{"$in":["31","45"]}}]}`,
			sql:    "NOT (COALESCE(document->'healthevent'->'errorCode'->>0 IN ($1, $2), false))",
			args:   []any{"31", "45"},
		},
		{
			name:   "entity lists intersect",
			filter: `sets.intersects(e.entities('GPU_UUID'), event.entities('GPU_UUID'))`,
			mongo:  `{"healthevent.entitiesimpacted":{"$elemMatch":{"entitytype":"GPU_UUID","entityvalue":"GPU-A"}}}`,
			sql: "COALESCE(document->'healthevent'->'entitiesImpacted' @> jsonb_build_array(jsonb_build_object(" +
				"'entityType', $1::text, 'entityValue', $2::text)), false)",
			args: []any{"GPU_UUID", "GPU-A"},
		},
		{
			name:   "a constant in an entity list",
			filter: `'GPU-A' in e.entities('GPU_UUID')`,
			mongo:  `{"healthevent.entitiesimpacted":{"$elemMatch":{"entitytype":"GPU_UUID","entityvalue":"GPU-A"}}}`,
			sql: "COALESCE(document->'healthevent'->'entitiesImpacted' @> jsonb_build_array(jsonb_build_object(" +
				"'entityType', $1::text, 'entityValue', $2::text)), false)",
			args: []any{"GPU_UUID", "GPU-A"},
		},
		{
			name:   "first entity value equals the trigger's",
			filter: `e.entity('NVLINK') == event.entity('NVLINK')`,
			mongo: `{"$expr":{"$eq":[{"$arrayElemAt":[{"$map":{"in":"$$this.entityvalue","input":{"$filter":{"cond":` +
				`{"$eq":["$$this.entitytype",{"$literal":"NVLINK"}]},"input":{"$ifNull":["$healthevent.entitiesimpacted",[]]}}}}},0]},{"$literal":"3"}]}}`,
			sql: "COALESCE((SELECT COALESCE(x->>'entityValue', '') FROM jsonb_array_elements(" + ents + ") WITH ORDINALITY AS t(x, i) " +
				"WHERE x->>'entityType' = $1 ORDER BY i LIMIT 1) = $2, false)",
			args: []any{"NVLINK", "3"},
		},
		{
			name:   "last register value in a list",
			filter: `e.register('REG2') in ['01', '10']`,
			mongo: `{"$expr":{"$in":[{"$arrayElemAt":[{"$map":{"in":"$$this.entityvalue","input":{"$filter":{"cond":` +
				`{"$eq":["$$this.entitytype",{"$literal":"REG2"}]},"input":{"$ifNull":["$healthevent.entitiesimpacted",[]]}}}}},-1]},{"$literal":["01","10"]}]}}`,
			sql: "COALESCE((SELECT COALESCE(x->>'entityValue', '') FROM jsonb_array_elements(" + ents + ") WITH ORDINALITY AS t(x, i) " +
				"WHERE x->>'entityType' = $1 ORDER BY i DESC LIMIT 1) IN ($2, $3), false)",
			args: []any{"REG2", "01", "10"},
		},
		{
			name:   "all() over a list literal unrolls",
			filter: `['REG1', 'REG3'].all(r, e.register(r) == '00')`,
			mongo: `{"$and":[{"$expr":{"$eq":[{"$arrayElemAt":[{"$map":{"in":"$$this.entityvalue","input":{"$filter":{"cond":` +
				`{"$eq":["$$this.entitytype",{"$literal":"REG1"}]},"input":{"$ifNull":["$healthevent.entitiesimpacted",[]]}}}}},-1]},{"$literal":"00"}]}},` +
				`{"$expr":{"$eq":[{"$arrayElemAt":[{"$map":{"in":"$$this.entityvalue","input":{"$filter":{"cond":` +
				`{"$eq":["$$this.entitytype",{"$literal":"REG3"}]},"input":{"$ifNull":["$healthevent.entitiesimpacted",[]]}}}}},-1]},{"$literal":"00"}]}}]}`,
			sql: "(COALESCE((SELECT COALESCE(x->>'entityValue', '') FROM jsonb_array_elements(" + ents + ") WITH ORDINALITY AS t(x, i) " +
				"WHERE x->>'entityType' = $1 ORDER BY i DESC LIMIT 1) = $2, false)) AND " +
				"(COALESCE((SELECT COALESCE(x->>'entityValue', '') FROM jsonb_array_elements(" + ents + ") WITH ORDINALITY AS t(x, i) " +
				"WHERE x->>'entityType' = $3 ORDER BY i DESC LIMIT 1) = $4, false))",
			args: []any{"REG1", "00", "REG3", "00"},
		},
		{
			name:   "an error code anywhere in the list",
			filter: `e.errorCode.exists(c, c == '31')`,
			mongo:  `{"healthevent.errorcode":"31"}`,
			sql:    "COALESCE(document->'healthevent'->'errorCode' @> jsonb_build_array($1::text), false)",
			args:   []any{"31"},
		},
		{
			name:   "an entity type is missing",
			filter: `e.entity('NVLINK') == null`,
			mongo: `{"$expr":{"$eq":[{"$size":{"$filter":{"cond":{"$eq":["$$this.entitytype",{"$literal":"NVLINK"}]},` +
				`"input":{"$ifNull":["$healthevent.entitiesimpacted",[]]}}}},0]}}`,
			sql:  "NOT EXISTS (SELECT 1 FROM jsonb_array_elements(" + ents + ") AS t(x) WHERE x->>'entityType' = $1)",
			args: []any{"NVLINK"},
		},
		{
			name:   "enums compare as numbers, and zero also matches a missing value",
			filter: `e.processingStrategy == 'STORE_AND_ANALYSE' && e.recommendedAction in ['RESTART_BM', 'NONE']`,
			mongo:  `{"healthevent.processingstrategy":3,"healthevent.recommendedaction":{"$in":[24,0,null]}}`,
			sql: "(COALESCE(document->'healthevent'->>'processingStrategy', '0') = $1) AND " +
				"(COALESCE(document->'healthevent'->>'recommendedAction', '0') IN ($2, $3))",
			args: []any{"3", "24", "0"},
		},
		{
			name:   "fault remediated status",
			filter: `e.status.faultRemediated == true`,
			mongo:  `{"$or":[{"healtheventstatus.faultremediated.value":true},{"healtheventstatus.faultremediated":true}]}`,
			sql:    "COALESCE(fault_remediated, false) = $1",
			args:   []any{true},
		},
		{
			name:   "an empty string also matches a missing value",
			filter: `e.agent == ''`,
			mongo:  `{"healthevent.agent":{"$in":["",null]}}`,
			sql:    "COALESCE(document->'healthevent'->>'agent', '') = $1",
			args:   []any{""},
		},
		{
			name:   "a false boolean also matches a missing value",
			filter: `e.isFatal == false`,
			mongo:  `{"healthevent.isfatal":{"$ne":true}}`,
			sql:    "COALESCE(document->'healthevent'->>'isFatal', 'false') = $1",
			args:   []any{"false"},
		},
		{
			name:   "fault not remediated",
			filter: `e.status.faultRemediated == false`,
			mongo: `{"$nor":[{"$or":[{"healtheventstatus.faultremediated.value":true},` +
				`{"healtheventstatus.faultremediated":true}]}]}`,
			sql:  "COALESCE(fault_remediated, false) = $1",
			args: []any{false},
		},
		{
			name:   "any error code in a list",
			filter: `e.errorCode.exists(c, c in ['31', '45'])`,
			mongo:  `{"healthevent.errorcode":{"$in":["31","45"]}}`,
			sql: "(COALESCE(document->'healthevent'->'errorCode' @> jsonb_build_array($1::text), false) OR " +
				"COALESCE(document->'healthevent'->'errorCode' @> jsonb_build_array($2::text), false))",
			args: []any{"31", "45"},
		},
		{
			name:   "a constant in the error codes",
			filter: `'31' in e.errorCode`,
			mongo:  `{"healthevent.errorcode":"31"}`,
			sql:    "COALESCE(document->'healthevent'->'errorCode' @> jsonb_build_array($1::text), false)",
			args:   []any{"31"},
		},
		{
			name:   "the trigger's error code anywhere in the list",
			filter: `e.errorCode.exists(c, event.errorCode[0] == c)`,
			mongo:  `{"healthevent.errorcode":"74"}`,
			sql:    "COALESCE(document->'healthevent'->'errorCode' @> jsonb_build_array($1::text), false)",
			args:   []any{"74"},
		},
		{
			name:   "an entity type is present",
			filter: `e.entity('NVLINK') != null`,
			mongo: `{"$nor":[{"$expr":{"$eq":[{"$size":{"$filter":{"cond":{"$eq":["$$this.entitytype",{"$literal":"NVLINK"}]},` +
				`"input":{"$ifNull":["$healthevent.entitiesimpacted",[]]}}}},0]}}]}`,
			sql:  "NOT (NOT EXISTS (SELECT 1 FROM jsonb_array_elements(" + ents + ") AS t(x) WHERE x->>'entityType' = $1))",
			args: []any{"NVLINK"},
		},
		{
			name:   "no error code",
			filter: `e.errorCode[0] == null`,
			mongo:  `{"healthevent.errorcode.0":{"$exists":false}}`,
			sql:    "document->'healthevent'->'errorCode'->>0 IS NULL",
		},
		{
			name:   "a literal true filter matches every event",
			filter: `true`,
			mongo:  `{}`,
			sql:    "TRUE",
		},
		{
			name:   "a trigger boolean folds",
			filter: `event.isFatal`,
			mongo:  `{"$expr":false}`,
			sql:    "FALSE",
		},
		{
			name:   "a trigger in-list term folds away",
			filter: `event.errorCode[0] in ['74', '79'] && e.isFatal`,
			mongo:  `{"healthevent.isfatal":true}`,
			sql:    "COALESCE(document->'healthevent'->>'isFatal', 'false') = $1",
			args:   []any{"true"},
		},
		{
			name:   "a term on the trigger alone folds away",
			filter: `event.errorCode[0] == '74' && e.isFatal`,
			mongo:  `{"healthevent.isfatal":true}`,
			sql:    "COALESCE(document->'healthevent'->>'isFatal', 'false') = $1",
			args:   []any{"true"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mongo, sql, args := bindFilter(t, tc.filter, xid74Trigger())

			assert.JSONEq(t, tc.mongo, mongo)
			assert.Equal(t, tc.sql, sql)
			assert.Equal(t, tc.args, args)
		})
	}
}

func TestBind_TriggerWithTwoGPUs_MatchesEitherValue(t *testing.T) {
	trigger := xid74Trigger()
	trigger.EntitiesImpacted = append(trigger.EntitiesImpacted, &protos.Entity{EntityType: "GPU_UUID", EntityValue: "GPU-B"})

	mongo, sql, args := bindFilter(t, `sets.intersects(event.entities('GPU_UUID'), e.entities('GPU_UUID'))`, trigger)

	assert.JSONEq(t,
		`{"healthevent.entitiesimpacted":{"$elemMatch":{"entitytype":"GPU_UUID","entityvalue":{"$in":["GPU-A","GPU-B"]}}}}`,
		mongo)
	assert.Equal(t, "(COALESCE(document->'healthevent'->'entitiesImpacted' @> jsonb_build_array(jsonb_build_object("+
		"'entityType', $1::text, 'entityValue', $2::text)), false) OR "+
		"COALESCE(document->'healthevent'->'entitiesImpacted' @> jsonb_build_array(jsonb_build_object("+
		"'entityType', $3::text, 'entityValue', $4::text)), false))", sql)
	assert.Equal(t, []any{"GPU_UUID", "GPU-A", "GPU_UUID", "GPU-B"}, args)

	mongo, sql, args = bindFilter(t, `e.errorCode[0] in event.entities('GPU_UUID')`, trigger)

	assert.JSONEq(t, `{"healthevent.errorcode.0":{"$in":["GPU-A","GPU-B"]}}`, mongo)
	assert.Equal(t, "COALESCE(document->'healthevent'->'errorCode'->>0 IN ($1, $2), false)", sql)
	assert.Equal(t, []any{"GPU-A", "GPU-B"}, args)
}

func TestBind_NullFromTheTrigger_EqualsNothing(t *testing.T) {
	noCode := &protos.HealthEvent{}

	tests := []struct {
		name, filter, mongo, sql string
	}{
		{"== with a missing error code is false", `e.errorCode[0] == event.errorCode[0]`, `{"$expr":false}`, "FALSE"},
		{"!= with a missing error code is true", `e.errorCode[0] != event.errorCode[0]`, `{}`, "TRUE"},
		{"a missing entity matches no stored entity", `e.entity('NVLINK') == event.entity('NVLINK')`, `{"$expr":false}`, "FALSE"},
		{"no trigger entities intersect nothing", `sets.intersects(e.entities('GPU_UUID'), event.entities('GPU_UUID'))`,
			`{"$expr":false}`, "FALSE"},
		{"null on both sides of a trigger term is false", `event.errorCode[0] == event.entity('PCI')`, `{"$expr":false}`, "FALSE"},
		{"a false part keeps the rest out", `e.isFatal && e.errorCode[0] == event.errorCode[0]`, `{"$expr":false}`, "FALSE"},
		{"a true part drops out", `e.isFatal || e.errorCode[0] != event.errorCode[0]`, `{}`, "TRUE"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mongo, sql, args := bindFilter(t, tc.filter, noCode)

			assert.JSONEq(t, tc.mongo, mongo)
			assert.Equal(t, tc.sql, sql)
			assert.Empty(t, args)
		})
	}
}

func TestBind_NullLiteralOnTheTrigger_TestsForAMissingValue(t *testing.T) {
	tests := []struct {
		name, filter string
		trigger      *protos.HealthEvent
		want         string
	}{
		{"a missing error code equals null", `event.errorCode[0] == null && e.isFatal`, &protos.HealthEvent{}, "COND"},
		{"a present error code does not equal null", `event.errorCode[0] == null && e.isFatal`, xid74Trigger(), "FALSE"},
		{"null on the left", `null != event.entity('PCI') || e.isFatal`, &protos.HealthEvent{}, "COND"},
		{"a present entity is not null", `null != event.entity('NVLINK') || e.isFatal`, xid74Trigger(), "TRUE"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, sql, _ := bindFilter(t, tc.filter, tc.trigger)

			if tc.want == "COND" {
				assert.Equal(t, "COALESCE(document->'healthevent'->>'isFatal', 'false') = $1", sql)
			} else {
				assert.Equal(t, tc.want, sql)
			}
		})
	}
}

func TestBind_UnknownTriggerEnumValue_ComparesAsItsNumber(t *testing.T) {
	trigger := &protos.HealthEvent{ProcessingStrategy: protos.ProcessingStrategy(99)}

	mongo, sql, args := bindFilter(t, `e.processingStrategy == event.processingStrategy`, trigger)

	assert.JSONEq(t, `{"healthevent.processingstrategy":99}`, mongo)
	assert.Equal(t, "COALESCE(document->'healthevent'->>'processingStrategy', '0') = $1", sql)
	assert.Equal(t, []any{"99"}, args)
}

func TestBind_DollarValues_StayLiteralInMongo(t *testing.T) {
	trigger := &protos.HealthEvent{EntitiesImpacted: []*protos.Entity{{EntityType: "LABEL", EntityValue: "$label"}}}

	mongo, _, _ := bindFilter(t, `e.entity('LABEL') == event.entity('LABEL')`, trigger)

	assert.Contains(t, mongo, `{"$literal":"$label"}`)
	assert.Contains(t, mongo, `{"$literal":"LABEL"}`)
}

func TestBind_EmptyEntityValue_MatchesAnOmittedValueInSQL(t *testing.T) {
	_, sql, args := bindFilter(t, `'' in e.entities('LABEL') || 'a' in e.entities('LABEL')`, xid74Trigger())

	assert.Equal(t, "(EXISTS (SELECT 1 FROM jsonb_array_elements("+ents+") AS t(x) "+
		"WHERE x->>'entityType' = $1 AND COALESCE(x->>'entityValue', '') = $2)) OR "+
		"(COALESCE(document->'healthevent'->'entitiesImpacted' @> jsonb_build_array(jsonb_build_object("+
		"'entityType', $3::text, 'entityValue', $4::text)), false))", sql)
	assert.Equal(t, []any{"LABEL", "", "LABEL", "a"}, args)
}

func TestCompile_NestedMacros_UseTheCheckedBody(t *testing.T) {
	mongo, sql, args := bindFilter(t,
		`['31', '45'].all(x, e.errorCode.exists(c, c == x)) && `+
			`['GPU_UUID'].all(t, sets.intersects(e.entities('GPU_UUID'), event.entities('GPU_UUID')))`,
		xid74Trigger())

	assert.JSONEq(t, `{"$and":[{"healthevent.errorcode":"31"},{"healthevent.errorcode":"45"}],`+
		`"healthevent.entitiesimpacted":{"$elemMatch":{"entitytype":"GPU_UUID","entityvalue":"GPU-A"}}}`, mongo)
	assert.Len(t, args, 4)
	assert.Contains(t, sql, "@> jsonb_build_array($1::text)")
}

func TestCompile_UnsupportedConstructs_FailAtLoad(t *testing.T) {
	tests := []struct {
		name, filter, wantErr string
	}{
		{"a field with no storage in the table", `e.message == 'x'`, "field e.message"},
		{"the node is the implicit scope", `e.nodeName == 'n'`, "field e.nodeName"},
		{"an error code other than the first", `e.errorCode[1] == '1'`, "only errorCode[0]"},
		{"an entity type that is not a literal", `e.entity(event.agent) == 'x'`, "literal string argument"},
		{"an unknown register", `e.register('REG9') == 'x'`, "REG0 to REG6"},
		{"two stored fields", `e.agent == e.checkName`, "two fields of e"},
		{"a boolean compared with a string", `e.isFatal == 'true'`, "compare it with true or false"},
		{"an unknown enum value", `e.recommendedAction == 'BOGUS'`, "not a value of e.recommendedAction"},
		{"an enum compared with another enum", `e.recommendedAction == event.processingStrategy`, "value name of its enum"},
		{"a string function", `e.agent.startsWith('x')`, "function startsWith"},
		{"size()", `size(e.errorCode) > 0`, "function"},
		{"an ordering comparison", `e.errorCode[0] < '5'`, "function _<_"},
		{"equality of an entity list", `e.entities('GPU_UUID') == ['a']`, "use in or sets.intersects"},
		{"a conditional", `e.isFatal ? true : false`, "function _?_:_"},
		{"a non-nullable field compared with null", `e.agent == null`, "never null"},
		{"all() over a stored list", `e.entities('GPU_UUID').all(x, x == 'a')`, "use a list literal"},
		{"exists() on entities", `e.entities('GPU_UUID').exists(x, x == 'a')`, "only e.errorCode.exists"},
		{"a list of non-literals", `e.agent in [event.agent]`, "literal list of strings"},
		{"a non-boolean filter", `e.agent`, "not a condition"},
		{"a stored field in an entity list", `e.agent in e.entities('GPU_UUID')`, "string constant"},
		{"in a stored scalar", `'a' in e.agent`, `"a" in e.agent`},
		{"an enum in a list from the trigger", `e.recommendedAction in event.entities('X')`, "list literal of value names"},
		{"an unknown enum value in a list", `e.recommendedAction in ['NONE', 'BOGUS']`, "not a value of e.recommendedAction"},
		{"a boolean in a list", `e.isFatal in ['true']`, "e.isFatal in a list"},
		{"exists() with another body", `e.errorCode.exists(c, c != '31')`, "exists() body"},
		{"a map literal", `e.agent == {'a': 'b'}`, "a map"},
		{"in a trigger scalar", `'a' in event.agent`, "the right side must be a list"},
		{"comparing lists", `event.entities('GPU_UUID') == ['a']`, "comparing lists"},
		{"a trigger boolean in a list", `event.isFatal in ['true']`, "the left side must be a string"},
		{"a presence test on the trigger", `has(event.isFatal)`, "has(event.isFatal)"},
		{"a presence test on e", `has(e.agent)`, "has(e.agent)"},
		{"exists_one", `e.errorCode.exists_one(c, c == '31')`, "macro exists_one"},
		{"all() over an empty list", `[].all(x, e.message == 'x')`, "empty list"},
		{"an empty entity type", `'x' in e.entities('')`, "empty entity type"},
		{"an empty entity type on the trigger", `e.agent == event.entity('')`, "empty entity type"},
		{"nested all() past the size bound", nestedAll(3), "more than 256 terms"},
		{"exists() shadows the all() variable", `['31'].all(c, e.errorCode.exists(c, c == c))`, "exists() variable c shadows"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Compile(tc.filter)

			require.Error(t, err)
			assert.True(t, errors.Is(err, ErrUnsupported), "error %q is not ErrUnsupported", err)
			assert.Contains(t, err.Error(), tc.wantErr)
		})
	}
}

// nestedAll nests depth all() calls over a 16-element list, so the body unrolls 16^depth times.
func nestedAll(depth int) string {
	list := "['a','b','c','d','e','f','g','h','i','j','k','l','m','n','o','p']"
	vars := []string{"v0", "v1", "v2", "v3"}[:depth]

	filter := "v0 in e.entities('X')"
	for i := depth - 1; i >= 0; i-- {
		filter = list + ".all(" + vars[i] + ", " + filter + ")"
	}

	return filter
}

func TestCompile_NestedAllWithinTheBound_Compiles(t *testing.T) {
	_, err := Compile(nestedAll(1))

	require.NoError(t, err)
}

func TestCompile_InvalidCEL_FailsAtLoad(t *testing.T) {
	_, err := Compile(`e.agent == `)

	require.Error(t, err)
	assert.False(t, errors.Is(err, ErrUnsupported))
	assert.True(t, strings.Contains(err.Error(), "CEL compilation failed"))
}
