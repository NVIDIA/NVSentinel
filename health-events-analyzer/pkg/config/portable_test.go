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

package config_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	protos "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/health-events-analyzer/pkg/config"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

var triggerTime = time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)

func xid(code string, gpus ...string) *protos.HealthEvent {
	ev := &protos.HealthEvent{
		NodeName: "node-a", CheckName: "SysLogsXIDError", ErrorCode: []string{code},
		GeneratedTimestamp: timestamppb.New(triggerTime),
	}
	for _, gpu := range gpus {
		ev.EntitiesImpacted = append(ev.EntitiesImpacted, &protos.Entity{EntityType: "GPU_UUID", EntityValue: gpu})
	}

	return ev
}

func loadRule(t *testing.T, rule string) config.HealthEventsAnalyzerRule {
	t.Helper()

	cfg, err := config.LoadTomlConfig(writeTOML(t, "[[rules]]\nname = \"portable\"\nevaluate_rule = true\n"+rule))
	require.NoError(t, err)
	require.Len(t, cfg.Rules, 1)

	return cfg.Rules[0]
}

// recordingStore is a HealthEventStore that records the history queries and returns fixed results.
type recordingStore struct {
	datastore.HealthEventStore

	query  datastore.HealthEventHistoryQuery
	keys   []datastore.HistoryKey
	bursts datastore.BurstsQuery
	solo   datastore.SoloQuery
	n      int64
	err    error
}

func (s *recordingStore) CountHealthEvents(_ context.Context, q datastore.HealthEventHistoryQuery) (int64, error) {
	s.query = q

	return s.n, s.err
}

func (s *recordingStore) CountDistinctHealthEvents(
	_ context.Context, q datastore.HealthEventHistoryQuery, keys []datastore.HistoryKey,
) (int64, error) {
	s.query, s.keys = q, keys

	return s.n, s.err
}

func (s *recordingStore) CountHealthEventBursts(
	_ context.Context, q datastore.HealthEventHistoryQuery, b datastore.BurstsQuery,
) (datastore.BurstsResult, error) {
	s.query, s.bursts = q, b

	return datastore.BurstsResult{Bursts: s.n, LatestTargets: 1}, s.err
}

func (s *recordingStore) CountSoloGroups(
	_ context.Context, q datastore.HealthEventHistoryQuery, solo datastore.SoloQuery,
) (int64, error) {
	s.query, s.solo = q, solo

	return s.n, s.err
}

func mongoJSON(t *testing.T, c interface{ ToMongo() map[string]any }) string {
	t.Helper()

	b, err := json.Marshal(c.ToMongo())
	require.NoError(t, err)

	return string(b)
}

// TestPortableRule_Count_GatesQueriesAndMatches checks that the gate skips the query for a trigger that cannot
// match, that the query covers the window before the trigger with the filter bound to it, and that match reads
// the count.
func TestPortableRule_Count_GatesQueriesAndMatches(t *testing.T) {
	rule := loadRule(t, `
match = "size(event.errorCode) > 0 && event.errorCode[0] in ['48', '94'] && count >= 3"

[rules.history]
window = "1h"
filter = "e.checkName == 'SysLogsXIDError' && e.errorCode[0] == event.errorCode[0]"
aggregate = "count"
`)
	require.True(t, rule.IsPortable())
	require.True(t, rule.HasHistory())

	for code, want := range map[string]bool{"48": true, "31": false} {
		open, err := rule.Gate(config.NewTrigger(xid(code)))
		require.NoError(t, err)
		assert.Equal(t, want, open, code)
	}

	open, err := rule.Gate(config.NewTrigger(&protos.HealthEvent{}))
	require.NoError(t, err)
	assert.False(t, open, "the size guard closes the gate for a trigger without an error code")

	store := &recordingStore{n: 3}
	results, err := rule.QueryHistory(t.Context(), store, xid("48"), "record-1", nil)
	require.NoError(t, err)

	assert.Equal(t, datastore.HealthEventHistoryQuery{
		NodeName: "node-a", From: triggerTime.Add(-time.Hour), To: triggerTime, TriggerID: "record-1",
		Condition: store.query.Condition,
	}, store.query)
	assert.JSONEq(t, `{"healthevent.checkname":"SysLogsXIDError","healthevent.errorcode.0":"48"}`,
		mongoJSON(t, store.query.Condition))
	assert.Equal(t, config.Results{"count": 3}, results)

	for n, want := range map[int64]bool{3: true, 2: false} {
		matched, err := rule.Matches(config.NewTrigger(xid("48")), config.Results{"count": n})
		require.NoError(t, err)
		assert.Equal(t, want, matched, n)
	}
}

// TestPortableRule_Aggregates_PassTheirParameters checks that each aggregate passes its compiled parameters to
// the store, and that match reads its results.
func TestPortableRule_Aggregates_PassTheirParameters(t *testing.T) {
	t.Run("distinct", func(t *testing.T) {
		rule := loadRule(t, `
match = "distinct >= 2"
[rules.history]
window = "24h"
aggregate = "distinct"
keys = ["e.entity('GPC')", "e.errorCode[0]"]
`)
		store := &recordingStore{n: 2}
		results, err := rule.QueryHistory(t.Context(), store, xid("13"), "", nil)
		require.NoError(t, err)

		assert.Nil(t, store.query.Condition, "a rule without a filter counts every candidate")
		assert.Equal(t, []datastore.HistoryKey{
			{Kind: datastore.KeyEntity, EntityType: "GPC"}, {Kind: datastore.KeyErrorCode0},
		}, store.keys)
		assert.Equal(t, config.Results{"distinct": 2}, results)
	})

	t.Run("bursts", func(t *testing.T) {
		rule := loadRule(t, `
match = "bursts - (latestTargets > 1 ? 1 : 0) >= 5"
[rules.history]
window = "24h"
aggregate = "bursts"
gap = "180s"
sticky_codes = ["74", "79"]
sticky_window = "3h"
split_sticky_runs = true
target = "e.errorCode[0] == event.errorCode[0]"
`)
		store := &recordingStore{n: 5}
		results, err := rule.QueryHistory(t.Context(), store, xid("109"), "", nil)
		require.NoError(t, err)

		assert.Equal(t, 180*time.Second, store.bursts.Gap)
		assert.Equal(t, []string{"74", "79"}, store.bursts.StickyCodes)
		assert.Equal(t, 3*time.Hour, store.bursts.StickyWindow)
		assert.True(t, store.bursts.SplitStickyRuns)
		assert.JSONEq(t, `{"healthevent.errorcode.0":"109"}`, mongoJSON(t, store.bursts.Target))
		assert.Equal(t, config.Results{"bursts": 5, "latestTargets": 1}, results)

		matched, err := rule.Matches(config.NewTrigger(xid("109")), results)
		require.NoError(t, err)
		assert.True(t, matched)
	})

	t.Run("solo", func(t *testing.T) {
		rule := loadRule(t, `
match = "size(event.errorCode) > 0 && event.errorCode[0] == '74' && soloGroups >= 1"
[rules.history]
window = "24h"
filter = "e.register('REG0') in ['00000000000000000000000000000010']"
aggregate = "solo"
group_by = "e.entity('GPU_UUID')"
others = "e.errorCode[0] != '74' && group in e.entities('GPU_UUID')"
state_key = "e.errorCode[0]"
active = "!e.isHealthy"
`)
		store := &recordingStore{n: 1}
		results, err := rule.QueryHistory(t.Context(), store, xid("74", "GPU-A"), "record-7", nil)
		require.NoError(t, err)

		assert.Equal(t, "record-7", store.query.TriggerID)
		assert.Equal(t, datastore.HistoryKey{Kind: datastore.KeyEntity, EntityType: "GPU_UUID"}, store.solo.GroupBy)
		assert.Equal(t, datastore.HistoryKey{Kind: datastore.KeyErrorCode0}, store.solo.StateKey)
		assert.JSONEq(t, `{"healthevent.ishealthy":{"$in":[false,null]}}`, mongoJSON(t, store.solo.Active))
		assert.JSONEq(t, `{"$nor":[{"healthevent.errorcode.0":"74"}],`+
			`"healthevent.entitiesimpacted":{"$elemMatch":{"entitytype":"GPU_UUID","entityvalue":"GPU-B"}}}`,
			mongoJSON(t, store.solo.Others("GPU-B")))
		assert.Equal(t, config.Results{"soloGroups": 1}, results)
	})
}

// TestPortableRule_WithoutHistory_DecidesOnTheTrigger checks that a rule without [rules.history] runs no query,
// and that its gate is all of match.
func TestPortableRule_WithoutHistory_DecidesOnTheTrigger(t *testing.T) {
	rule := loadRule(t, `match = "event.isFatal == true && event.register('REG2') == '1'"`)
	require.True(t, rule.IsPortable())
	require.False(t, rule.HasHistory())

	ev := &protos.HealthEvent{IsFatal: true, EntitiesImpacted: []*protos.Entity{{EntityType: "REG2", EntityValue: "1"}}}

	open, err := rule.Gate(config.NewTrigger(ev))
	require.NoError(t, err)
	assert.True(t, open)

	results, err := rule.QueryHistory(t.Context(), &recordingStore{err: errors.New("no query expected")}, ev, "", nil)
	require.NoError(t, err)

	matched, err := rule.Matches(config.NewTrigger(ev), results)
	require.NoError(t, err)
	assert.True(t, matched)
}

// TestPortableRule_GateAndMatchErrors_MeanNoMatch checks that an expression that fails on an event reports the
// error, so that the caller treats it as no match.
func TestPortableRule_GateAndMatchErrors_MeanNoMatch(t *testing.T) {
	rule := loadRule(t, `
match = "event.errorCode[0] == '48' && count >= 1"
[rules.history]
window = "1h"
aggregate = "count"
`)

	_, err := rule.Gate(config.NewTrigger(&protos.HealthEvent{}))
	require.Error(t, err, "errorCode[0] of an empty list fails in match, which is plain CEL")

	matched, err := rule.Matches(config.NewTrigger(&protos.HealthEvent{}), config.Results{"count": 1})
	require.Error(t, err)
	assert.False(t, matched)
}

// TestStageRules_ListsOnlyEnabledStageRules checks the rules that the deprecation warning names.
func TestStageRules_ListsOnlyEnabledStageRules(t *testing.T) {
	cfg, err := config.LoadTomlConfig(writeTOML(t, `
[[rules]]
name = "stage-enabled"
evaluate_rule = true
stage = ['{"$match": {}}']

[[rules]]
name = "stage-disabled"
evaluate_rule = false
stage = ['{"$match": {}}']

[[rules]]
name = "portable"
evaluate_rule = true
match = "true"
`))
	require.NoError(t, err)

	assert.Equal(t, []string{"stage-enabled"}, cfg.StageRules())
	require.ErrorContains(t, cfg.RequirePortable(), `rule "stage-enabled" is a stage rule`)
}

// TestPortableRule_WithRecovery_Loads checks that a portable rule takes [rules.recovery], as a stage rule does.
func TestPortableRule_WithRecovery_Loads(t *testing.T) {
	rule := loadRule(t, "match = \"count >= 2\"\n[rules.history]\nwindow = \"1h\"\naggregate = \"count\"\n"+
		"[rules.recovery]\nannotation_key = \"recovery.example.com/repeated\"\nscope = \"entity\"\n"+
		"entity_types = [\"GPU_UUID\"]")

	require.True(t, rule.IsPortable())
	require.NotNil(t, rule.Recovery)
	assert.Equal(t, []string{"GPU_UUID"}, rule.Recovery.EntityTypes)
}

// TestPortableRule_InvalidRules_FailAtLoad checks that every check of a portable rule runs at load, and that the
// error names the rule and the problem.
func TestPortableRule_InvalidRules_FailAtLoad(t *testing.T) {
	tests := []struct {
		name, rule, wantErr string
	}{
		{"stage and match", "stage = ['{}']\nmatch = \"true\"", "either stage or match"},
		{"when and match", "when = \"true\"\nmatch = \"true\"", "no when"},
		{"history without match", "[rules.history]\nwindow = \"1h\"\naggregate = \"count\"", "needs match"},
		{"match is not boolean", `match = "1"`, "must return boolean"},
		{"a result without history", `match = "count > 1"`, "undeclared reference to 'count'"},
		{"a result of another aggregate", "match = \"bursts > 1\"\n[rules.history]\nwindow = \"1h\"\naggregate = \"count\"",
			"undeclared reference to 'bursts'"},
		{"unknown aggregate", "match = \"true\"\n[rules.history]\nwindow = \"1h\"\naggregate = \"sum\"", `aggregate "sum"`},
		{"no window", "match = \"true\"\n[rules.history]\naggregate = \"count\"", "window"},
		{"window under a second", "match = \"true\"\n[rules.history]\nwindow = \"500ms\"\naggregate = \"count\"", "at least 1s"},
		{"unsupported filter", "match = \"true\"\n[rules.history]\nwindow = \"1h\"\naggregate = \"count\"\nfilter = \"e.message == 'x'\"",
			"field e.message"},
		{"a parameter of another aggregate", "match = \"true\"\n[rules.history]\nwindow = \"1h\"\naggregate = \"count\"\ngap = \"1m\"",
			`gap is not a parameter of aggregate "count"`},
		{"distinct without keys", "match = \"true\"\n[rules.history]\nwindow = \"1h\"\naggregate = \"distinct\"", "one or two keys"},
		{"distinct with a bad key", "match = \"true\"\n[rules.history]\nwindow = \"1h\"\naggregate = \"distinct\"\nkeys = [\"e.agent\"]",
			"use e.errorCode[0] or e.entity(T)"},
		{"bursts gap under a second", "match = \"true\"\n[rules.history]\nwindow = \"1h\"\naggregate = \"bursts\"\ngap = \"0s\"",
			"gap must be at least 1s"},
		{"sticky window under a second",
			"match = \"true\"\n[rules.history]\nwindow = \"1h\"\naggregate = \"bursts\"\ngap = \"1m\"\nsticky_codes = [\"74\"]\nsticky_window = \"500ms\"",
			"sticky_window must be at least 1s"},
		{"split without sticky codes",
			"match = \"true\"\n[rules.history]\nwindow = \"1h\"\naggregate = \"bursts\"\ngap = \"1m\"\nsplit_sticky_runs = true",
			"need sticky_codes"},
		{"solo without others", "match = \"true\"\n[rules.history]\nwindow = \"1h\"\naggregate = \"solo\"\n" +
			"group_by = \"e.entity('GPU_UUID')\"\nstate_key = \"e.errorCode[0]\"\nactive = \"!e.isHealthy\"", "needs others and active"},
		{"group outside others", "match = \"true\"\n[rules.history]\nwindow = \"1h\"\naggregate = \"solo\"\n" +
			"group_by = \"e.entity('GPU_UUID')\"\nstate_key = \"e.errorCode[0]\"\nothers = \"e.isFatal\"\n" +
			"active = \"group in e.entities('GPU_UUID')\"", "undeclared reference to 'group'"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := config.LoadTomlConfig(writeTOML(t, "[[rules]]\nname = \"broken\"\nevaluate_rule = true\n"+tc.rule+"\n"))

			require.Error(t, err)
			assert.Contains(t, err.Error(), `rule "broken"`)
			assert.Contains(t, err.Error(), tc.wantErr)
		})
	}
}

// TestLoadTomlConfig_UnknownKey_FailsWithAPortableRule checks that a misspelt key fails the load when the
// configuration has a portable rule. Without the check, fliter leaves the rule without a filter, so it counts every
// health event in its window. A configuration of stage rules still loads.
func TestLoadTomlConfig_UnknownKey_FailsWithAPortableRule(t *testing.T) {
	const (
		stage      = "[[rules]]\nname = \"stage\"\nevaluate_rule = true\nstage = ['{}']\n"
		stageTypo  = "[[rules]]\nname = \"stage\"\nevaluate_rule = true\nstage = ['{}']\nstages = ['{}']\n"
		portable   = "[[rules]]\nname = \"portable\"\nevaluate_rule = true\nmatch = \"count >= 2\"\n"
		history    = "[rules.history]\nwindow = \"1h\"\naggregate = \"count\"\n"
		filterTypo = "fliter = \"e.isFatal\"\n"
	)

	tests := []struct {
		name, toml, wantErr string
	}{
		{"misspelt filter", portable + history + filterTypo, "rules.history.fliter"},
		{"misspelt rule key", portable + "recommended_actoin = \"NONE\"\n" + history, "rules.recommended_actoin"},
		{"a stage rule next to a portable rule", stageTypo + portable + history, "rules.stages"},
		{"stage rules only", stageTypo, ""},
		{"no unknown key", stage + portable + history, ""},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := config.LoadTomlConfig(writeTOML(t, tc.toml))

			if tc.wantErr == "" {
				require.NoError(t, err)

				return
			}

			require.Error(t, err)
			assert.Contains(t, err.Error(), "unknown analyzer configuration keys")
			assert.Contains(t, err.Error(), tc.wantErr)
		})
	}
}
