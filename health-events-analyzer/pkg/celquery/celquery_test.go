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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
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

// errorCodeDoc and entityDoc are the PostgreSQL containment documents of an error code and of an entity.
func errorCodeDoc(code string) string {
	return `{"healthevent":{"errorCode":["` + code + `"]}}`
}

func entityDoc(entityType, value string) string {
	return `{"healthevent":{"entitiesImpacted":[{"entityType":"` + entityType + `","entityValue":"` + value + `"}]}}`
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
	noEvent := &protos.HealthEvent{}
	twoGPUs := xid74Trigger()
	twoGPUs.EntitiesImpacted = append(twoGPUs.EntitiesImpacted, &protos.Entity{EntityType: "GPU_UUID", EntityValue: "GPU-B"})

	tests := []struct {
		name, filter, mongo, sql string
		args                     []any
		trigger                  *protos.HealthEvent // xid74Trigger() when nil
	}{
		{
			name:   "string field and a negated boolean",
			filter: `e.checkName == 'SysLogsXIDError' && !e.isHealthy`,
			mongo:  `{"healthevent.checkname":"SysLogsXIDError","healthevent.ishealthy":{"$in":[false,null]}}`,
			sql: "(COALESCE(COALESCE(document->'healthevent'->>'checkname', document->'healthevent'->>'checkName'), '') = $1) " +
				"AND (COALESCE(document->'healthevent'->>'isHealthy', 'false') = $2)",
			args: []any{"SysLogsXIDError", "false"},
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
			sql:    "document @> $1::jsonb",
			args:   []any{entityDoc("GPU_UUID", "GPU-A")},
		},
		{
			name:   "a constant in an entity list",
			filter: `'GPU-A' in e.entities('GPU_UUID')`,
			mongo:  `{"healthevent.entitiesimpacted":{"$elemMatch":{"entitytype":"GPU_UUID","entityvalue":"GPU-A"}}}`,
			sql:    "document @> $1::jsonb",
			args:   []any{entityDoc("GPU_UUID", "GPU-A")},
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
			name:   "first entity value in a list",
			filter: `e.entity('REG2') in ['01', '10']`,
			mongo: `{"$expr":{"$in":[{"$arrayElemAt":[{"$map":{"in":"$$this.entityvalue","input":{"$filter":{"cond":` +
				`{"$eq":["$$this.entitytype",{"$literal":"REG2"}]},"input":{"$ifNull":["$healthevent.entitiesimpacted",[]]}}}}},0]},{"$literal":["01","10"]}]}}`,
			sql: "COALESCE((SELECT COALESCE(x->>'entityValue', '') FROM jsonb_array_elements(" + ents + ") WITH ORDINALITY AS t(x, i) " +
				"WHERE x->>'entityType' = $1 ORDER BY i LIMIT 1) IN ($2, $3), false)",
			args: []any{"REG2", "01", "10"},
		},
		{
			name:   "a register is the last value of its type",
			filter: `e.register('REG0') in ['01', '10']`,
			mongo: `{"$expr":{"$in":[{"$arrayElemAt":[{"$map":{"in":"$$this.entityvalue","input":{"$filter":{"cond":` +
				`{"$eq":["$$this.entitytype",{"$literal":"REG0"}]},"input":{"$ifNull":["$healthevent.entitiesimpacted",[]]}}}}},-1]},{"$literal":["01","10"]}]}}`,
			sql: "COALESCE((SELECT COALESCE(x->>'entityValue', '') FROM jsonb_array_elements(" + ents + ") WITH ORDINALITY AS t(x, i) " +
				"WHERE x->>'entityType' = $1 ORDER BY i DESC LIMIT 1) IN ($2, $3), false)",
			args: []any{"REG0", "01", "10"},
		},
		{
			name: "a missing register is null", filter: `e.register('REG1') == null`,
			mongo: `{"$expr":{"$eq":[{"$size":{"$filter":{"cond":{"$eq":["$$this.entitytype",{"$literal":"REG1"}]},` +
				`"input":{"$ifNull":["$healthevent.entitiesimpacted",[]]}}}},0]}}`,
			sql:  "NOT EXISTS (SELECT 1 FROM jsonb_array_elements(" + ents + ") AS t(x) WHERE x->>'entityType' = $1)",
			args: []any{"REG1"},
		},
		{
			name: "the trigger's register is its last value", filter: `event.register('REG0') == 'y' && e.isFatal`,
			trigger: func() *protos.HealthEvent {
				ev := xid74Trigger()
				ev.EntitiesImpacted = append(ev.EntitiesImpacted, &protos.Entity{EntityType: "REG0", EntityValue: "y"})

				return ev
			}(),
			mongo: `{"healthevent.isfatal":true}`,
			sql:   "COALESCE(document->'healthevent'->>'isFatal', 'false') = $1", args: []any{"true"},
		},
		{
			name:   "all() over a list literal unrolls",
			filter: `['REG1', 'REG3'].all(r, e.entity(r) == '00')`,
			mongo: `{"$and":[{"$expr":{"$eq":[{"$arrayElemAt":[{"$map":{"in":"$$this.entityvalue","input":{"$filter":{"cond":` +
				`{"$eq":["$$this.entitytype",{"$literal":"REG1"}]},"input":{"$ifNull":["$healthevent.entitiesimpacted",[]]}}}}},0]},{"$literal":"00"}]}},` +
				`{"$expr":{"$eq":[{"$arrayElemAt":[{"$map":{"in":"$$this.entityvalue","input":{"$filter":{"cond":` +
				`{"$eq":["$$this.entitytype",{"$literal":"REG3"}]},"input":{"$ifNull":["$healthevent.entitiesimpacted",[]]}}}}},0]},{"$literal":"00"}]}}]}`,
			sql: "(COALESCE((SELECT COALESCE(x->>'entityValue', '') FROM jsonb_array_elements(" + ents + ") WITH ORDINALITY AS t(x, i) " +
				"WHERE x->>'entityType' = $1 ORDER BY i LIMIT 1) = $2, false)) AND " +
				"(COALESCE((SELECT COALESCE(x->>'entityValue', '') FROM jsonb_array_elements(" + ents + ") WITH ORDINALITY AS t(x, i) " +
				"WHERE x->>'entityType' = $3 ORDER BY i LIMIT 1) = $4, false))",
			args: []any{"REG1", "00", "REG3", "00"},
		},
		{
			name:   "an error code anywhere in the list",
			filter: `e.errorCode.exists(c, c == '31')`,
			mongo:  `{"healthevent.errorcode":"31"}`,
			sql:    "document @> $1::jsonb",
			args:   []any{errorCodeDoc("31")},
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
			name:   "fault remediated status",
			filter: `e.status.faultRemediated == true`,
			mongo:  `{"healtheventstatus.faultremediated.value":true}`,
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
			mongo:  `{"healthevent.isfatal":{"$in":[false,null]}}`,
			sql:    "COALESCE(document->'healthevent'->>'isFatal', 'false') = $1",
			args:   []any{"false"},
		},
		{
			name:   "fault not remediated",
			filter: `e.status.faultRemediated == false`,
			mongo:  `{"healtheventstatus.faultremediated.value":{"$in":[false,null]}}`,
			sql:    "COALESCE(fault_remediated, false) = $1",
			args:   []any{false},
		},
		{
			name:   "any error code in a list",
			filter: `e.errorCode.exists(c, c in ['31', '45'])`,
			mongo:  `{"healthevent.errorcode":{"$in":["31","45"]}}`,
			sql:    "(document @> $1::jsonb OR document @> $2::jsonb)",
			args:   []any{errorCodeDoc("31"), errorCodeDoc("45")},
		},
		{
			name:   "a constant in the error codes",
			filter: `'31' in e.errorCode`,
			mongo:  `{"healthevent.errorcode":"31"}`,
			sql:    "document @> $1::jsonb",
			args:   []any{errorCodeDoc("31")},
		},
		{
			name:   "the trigger's error code anywhere in the list",
			filter: `e.errorCode.exists(c, event.errorCode[0] == c)`,
			mongo:  `{"healthevent.errorcode":"74"}`,
			sql:    "document @> $1::jsonb",
			args:   []any{errorCodeDoc("74")},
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
		{
			name:    "a trigger with two GPUs intersects either value",
			filter:  `sets.intersects(event.entities('GPU_UUID'), e.entities('GPU_UUID'))`,
			trigger: twoGPUs,
			mongo:   `{"healthevent.entitiesimpacted":{"$elemMatch":{"entitytype":"GPU_UUID","entityvalue":{"$in":["GPU-A","GPU-B"]}}}}`,
			sql:     "(document @> $1::jsonb OR document @> $2::jsonb)",
			args:    []any{entityDoc("GPU_UUID", "GPU-A"), entityDoc("GPU_UUID", "GPU-B")},
		},
		{
			name:    "a field in a trigger list",
			filter:  `e.errorCode[0] in event.entities('GPU_UUID')`,
			trigger: twoGPUs,
			mongo:   `{"healthevent.errorcode.0":{"$in":["GPU-A","GPU-B"]}}`,
			sql:     "COALESCE(document->'healthevent'->'errorCode'->>0 IN ($1, $2), false)",
			args:    []any{"GPU-A", "GPU-B"},
		},
		{
			name:   "an empty entity value also matches an omitted value in SQL",
			filter: `'' in e.entities('LABEL') || 'a' in e.entities('LABEL')`,
			mongo: `{"$or":[{"healthevent.entitiesimpacted":{"$elemMatch":{"entitytype":"LABEL","entityvalue":""}}},` +
				`{"healthevent.entitiesimpacted":{"$elemMatch":{"entitytype":"LABEL","entityvalue":"a"}}}]}`,
			sql: "(EXISTS (SELECT 1 FROM jsonb_array_elements(" + ents + ") AS t(x) " +
				"WHERE x->>'entityType' = $1 AND COALESCE(x->>'entityValue', '') = '')) OR (document @> $2::jsonb)",
			args: []any{"LABEL", entityDoc("LABEL", "a")},
		},
		{
			name:    "a $ value stays a literal in MongoDB",
			filter:  `e.entity('LABEL') == event.entity('LABEL')`,
			trigger: &protos.HealthEvent{EntitiesImpacted: []*protos.Entity{{EntityType: "LABEL", EntityValue: "$label"}}},
			mongo: `{"$expr":{"$eq":[{"$arrayElemAt":[{"$map":{"in":"$$this.entityvalue","input":{"$filter":{"cond":` +
				`{"$eq":["$$this.entitytype",{"$literal":"LABEL"}]},"input":{"$ifNull":["$healthevent.entitiesimpacted",[]]}}}}},0]},` +
				`{"$literal":"$label"}]}}`,
			sql: "COALESCE((SELECT COALESCE(x->>'entityValue', '') FROM jsonb_array_elements(" + ents + ") WITH ORDINALITY AS t(x, i) " +
				"WHERE x->>'entityType' = $1 ORDER BY i LIMIT 1) = $2, false)",
			args: []any{"LABEL", "$label"},
		},
		{
			name: "nested macros and sets.intersects inside all()",
			filter: `['31', '45'].all(x, e.errorCode.exists(c, c == x)) && ` +
				`['GPU_UUID'].all(t, sets.intersects(e.entities('GPU_UUID'), event.entities('GPU_UUID')))`,
			mongo: `{"$and":[{"healthevent.errorcode":"31"},{"healthevent.errorcode":"45"}],` +
				`"healthevent.entitiesimpacted":{"$elemMatch":{"entitytype":"GPU_UUID","entityvalue":"GPU-A"}}}`,
			sql:  "((document @> $1::jsonb) AND (document @> $2::jsonb)) AND (document @> $3::jsonb)",
			args: []any{errorCodeDoc("31"), errorCodeDoc("45"), entityDoc("GPU_UUID", "GPU-A")},
		},
		{
			name: "== with a null from the trigger is false", filter: `e.errorCode[0] == event.errorCode[0]`,
			trigger: noEvent, mongo: `{"$expr":false}`, sql: "FALSE",
		},
		{
			name: "!= with a null from the trigger is true", filter: `e.errorCode[0] != event.errorCode[0]`,
			trigger: noEvent, mongo: `{}`, sql: "TRUE",
		},
		{
			name: "a missing trigger entity matches no stored entity", filter: `e.entity('NVLINK') == event.entity('NVLINK')`,
			trigger: noEvent, mongo: `{"$expr":false}`, sql: "FALSE",
		},
		{
			name:    "no trigger entities intersect nothing",
			filter:  `sets.intersects(e.entities('GPU_UUID'), event.entities('GPU_UUID'))`,
			trigger: noEvent, mongo: `{"$expr":false}`, sql: "FALSE",
		},
		{
			name: "two nulls from the trigger are not equal", filter: `event.errorCode[0] == event.entity('PCI')`,
			trigger: noEvent, mongo: `{"$expr":false}`, sql: "FALSE",
		},
		{
			name: "a missing trigger value equals the null literal", filter: `event.errorCode[0] == null && e.isFatal`,
			trigger: noEvent, mongo: `{"healthevent.isfatal":true}`,
			sql: "COALESCE(document->'healthevent'->>'isFatal', 'false') = $1", args: []any{"true"},
		},
		{
			name: "a present trigger value does not equal the null literal", filter: `event.errorCode[0] == null && e.isFatal`,
			mongo: `{"$expr":false}`, sql: "FALSE",
		},
		{
			name: "a present trigger value is not the null literal", filter: `null != event.entity('NVLINK') || e.isFatal`,
			mongo: `{}`, sql: "TRUE",
		},
		{
			name: "a missing trigger value is the null literal", filter: `null != event.entity('PCI') || e.isFatal`,
			trigger: noEvent, mongo: `{"healthevent.isfatal":true}`,
			sql: "COALESCE(document->'healthevent'->>'isFatal', 'false') = $1", args: []any{"true"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			trigger := tc.trigger
			if trigger == nil {
				trigger = xid74Trigger()
			}

			mongo, sql, args := bindFilter(t, tc.filter, trigger)

			assert.JSONEq(t, tc.mongo, mongo)
			assert.Equal(t, tc.sql, sql)
			assert.Equal(t, tc.args, args)
		})
	}
}

func TestCompile_UnsupportedConstructs_FailAtLoad(t *testing.T) {
	tests := []struct {
		name, filter, wantErr string
	}{
		{"a field with no storage in the table", `e.message == 'x'`, "field e.message"},
		{"the node is the implicit scope", `e.nodeName == 'n'`, "field e.nodeName"},
		{"an error code other than the first", `e.errorCode[1] == '1'`, "only errorCode[0]"},
		{"an entity type that is not a literal", `e.entity(event.agent) == 'x'`, "literal string argument"},
		{"two stored fields", `e.agent == e.checkName`, "two fields of e"},
		{"a boolean compared with a string", `e.isFatal == 'true'`, "compare it with true or false"},
		{"a field that no rule reads yet", `e.recommendedAction == 'NONE'`, "field e.recommendedAction"},
		{"an enum field of the trigger", `event.processingStrategy == 'STORE_AND_ANALYSE'`, "field event.processingStrategy"},
		{"componentClass", `e.componentClass == event.componentClass`, "field e.componentClass"},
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
		{"a boolean in a list", `e.isFatal in ['true']`, "e.isFatal in a list"},
		{"exists() with another body", `e.errorCode.exists(c, c != '31')`, "exists() body"},
		{"a map literal", `e.agent == {'a': 'b'}`, "a map"},
		{"in a trigger scalar", `'a' in event.agent`, "the right side must be a list"},
		{"comparing lists", `event.entities('GPU_UUID') == ['a']`, "comparing lists"},
		{"a trigger boolean in a list", `event.isFatal in ['true']`, "the left side must be a string"},
		{"a trigger boolean compared with a string", `event.isFatal == 'true'`, "the types differ"},
		{"a trigger string that is never null", `event.agent == null`, "event.agent compared with null; it is never null"},
		{"a presence test on the trigger", `has(event.isFatal)`, "has(event.isFatal)"},
		{"a presence test on e", `has(e.agent)`, "has(e.agent)"},
		{"exists_one", `e.errorCode.exists_one(c, c == '31')`, "macro exists_one"},
		{"all() over an empty list", `[].all(x, e.message == 'x')`, "empty list"},
		{"an empty entity type", `'x' in e.entities('')`, "empty entity type"},
		{"an empty entity type on the trigger", `e.agent == event.entity('')`, "empty entity type"},
		{"nested all() past the size bound", nestedAll(), "more than 256 terms"},
		{"exists() shadows the all() variable", `['31'].all(c, e.errorCode.exists(c, c == c))`, "exists() variable c shadows"},
		{"a register compared with a stored field", `e.register('REG0') == e.agent`, "two fields of e"},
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

// nestedAll nests three all() calls over a 16-element list, so the body unrolls 4096 times.
func nestedAll() string {
	list := "['a','b','c','d','e','f','g','h','i','j','k','l','m','n','o','p']"

	return list + ".all(x, " + list + ".all(y, " + list + ".all(z, x in e.entities('X'))))"
}

func TestCompile_InvalidCEL_FailsAtLoad(t *testing.T) {
	_, err := Compile(`e.agent == `)

	require.Error(t, err)
	assert.False(t, errors.Is(err, ErrUnsupported))
	assert.Contains(t, err.Error(), "CEL compilation failed")
}

func TestCompile_GroupOutsideOthers_FailsAtLoad(t *testing.T) {
	_, err := Compile(`group in e.entities('GPU_UUID')`)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "undeclared reference to 'group'")
}

func TestBindGroup_Others_BindsTheKeyOfTheGroup(t *testing.T) {
	f, err := CompileOthers(`e.errorCode[0] != '74' && group in e.entities('GPU_UUID')`)
	require.NoError(t, err)

	cond := f.BindGroup(xid74Trigger(), "GPU-B")

	m, err := json.Marshal(cond.ToMongo())
	require.NoError(t, err)
	assert.JSONEq(t, `{"$nor":[{"healthevent.errorcode.0":"74"}],`+
		`"healthevent.entitiesimpacted":{"$elemMatch":{"entitytype":"GPU_UUID","entityvalue":"GPU-B"}}}`, string(m))

	sql, args, _ := cond.ToSQL(1)
	assert.Equal(t, "(NOT (COALESCE(document->'healthevent'->'errorCode'->>0 = $1, false))) AND (document @> $2::jsonb)", sql)
	assert.Equal(t, []any{"74", entityDoc("GPU_UUID", "GPU-B")}, args)
}

func TestCompileOthers_GroupAsAMacroVariable_FailsAtLoad(t *testing.T) {
	for _, others := range []string{"e.errorCode.exists(group, group == '74')", "['a'].all(group, group in e.entities('X'))"} {
		_, err := CompileOthers(others)

		require.Error(t, err, others)
		assert.Contains(t, err.Error(), "variable group shadows")
	}

	_, err := CompileOthers("e.errorCode.exists(c, c == group)")
	require.NoError(t, err)
}

func TestCompileKey_ReadsTheKeyOfAnAggregate(t *testing.T) {
	key, err := CompileKey(`e.errorCode[0]`)
	require.NoError(t, err)
	assert.Equal(t, datastore.HistoryKey{Kind: datastore.KeyErrorCode0}, key)

	key, err = CompileKey(` e.entity('GPU_UUID') `)
	require.NoError(t, err)
	assert.Equal(t, datastore.HistoryKey{Kind: datastore.KeyEntity, EntityType: "GPU_UUID"}, key)

	for _, expression := range []string{`e.agent`, `e.register('REG0')`, `event.errorCode[0]`, `e.entities('GPU_UUID')`} {
		_, err := CompileKey(expression)

		require.Error(t, err, expression)
		assert.True(t, errors.Is(err, ErrUnsupported), "error %q is not ErrUnsupported", err)
	}
}
