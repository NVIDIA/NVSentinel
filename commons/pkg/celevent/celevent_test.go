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

package celevent

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
)

func testEvent() *pb.HealthEvent {
	return &pb.HealthEvent{
		Agent:             "syslog-health-monitor",
		CheckName:         "SysLogsXIDError",
		ComponentClass:    "GPU",
		NodeName:          "node-1",
		ErrorCode:         []string{"45", "145.RLW_SRC_TRACK"},
		IsFatal:           true,
		IsHealthy:         false,
		RecommendedAction: pb.RecommendedAction_CONTACT_SUPPORT,
		Message:           "GPU 3 fell off the bus",
		Metadata:          map[string]string{"chassis_serial": "CHASSIS-1"},
	}
}

func evaluate(t *testing.T, expression string, event *pb.HealthEvent) bool {
	t.Helper()

	filter, err := Compile(expression)
	require.NoError(t, err)

	matched, err := filter.Matches(event)
	require.NoError(t, err)

	return matched
}

func TestEvaluateBool_FieldExpressions_MatchTheEventsValues(t *testing.T) {
	tests := []struct {
		name       string
		expression string
		want       bool
	}{
		{"agent matches", `event.agent == 'syslog-health-monitor'`, true},
		{"agent does not match", `event.agent == 'gpu-health-monitor'`, false},
		{"checkName matches", `event.checkName == 'SysLogsXIDError'`, true},
		{"componentClass matches", `event.componentClass == 'GPU'`, true},
		{"nodeName matches", `event.nodeName == 'node-1'`, true},
		{"isFatal compared explicitly", `event.isFatal == true`, true},
		{"isHealthy compared explicitly", `event.isHealthy == false`, true},
		{"recommendedAction is the enum name", `event.recommendedAction == 'CONTACT_SUPPORT'`, true},
		{"recommendedAction not NONE", `event.recommendedAction != 'NONE'`, true},
		{"customRecommendedAction empty when not sent", `event.customRecommendedAction == ''`, true},
		{"message is readable", `event.message.contains('fell off the bus')`, true},
		{"metadata is a map", `event.metadata['chassis_serial'] == 'CHASSIS-1'`, true},
		{"absent metadata key", `!('trace_id' in event.metadata)`, true},
		// The motivating filter from #1702.
		{
			"actionable and not XID 45",
			`event.recommendedAction != 'NONE' && !('45' in event.errorCode)`,
			false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, evaluate(t, tc.expression, testEvent()))
		})
	}
}

func TestEvaluateBool_ErrorCode_BindsAsAListNotAString(t *testing.T) {
	// errorCode is a repeated proto field. Documenting this in a test because the obvious
	// expression, event.errorCode == '45', is a type error rather than a false match.
	event := testEvent()

	assert.True(t, evaluate(t, `'45' in event.errorCode`, event))
	assert.True(t, evaluate(t, `event.errorCode[0] == '45'`, event))
	assert.True(t, evaluate(t, `event.errorCode.size() == 2`, event))
	assert.False(t, evaluate(t, `'31' in event.errorCode`, event))

	// A suffixed XID is why errorCode is unsuitable as a metric label, but fine here.
	filter, err := Compile(`'145.RLW_SRC_TRACK' in event.errorCode`)
	require.NoError(t, err)

	matched, err := filter.Matches(event)
	require.NoError(t, err)
	assert.True(t, matched)
}

func TestCompileBool_ConcreteNonBooleanType_IsRejectedAtCompileTime(t *testing.T) {
	_, err := Compile(`1 + 1`)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "must return boolean")
}

func TestCompile_BareFieldRead_IsRejectedWithGuidance(t *testing.T) {
	// "event" is map[string]dyn, so a bare read is untyped and rejected even when the field
	// is semantically boolean. The error has to say how to fix it, because `event.isFatal`
	// is the obvious thing for an operator to write.
	for _, expression := range []string{`event.agent`, `event.isFatal`} {
		_, err := Compile(expression)

		require.Error(t, err, expression)
		assert.Contains(t, err.Error(), "must return boolean")
		assert.Contains(t, err.Error(), "event.isFatal == true",
			"the error should show the working form")
	}
}

func TestCompileBool_MalformedExpression_IsRejected(t *testing.T) {
	_, err := Compile(`event.agent ==`)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "compilation failed")
}

func TestCompileBool_UnknownField_IsRejectedAtCompileTime(t *testing.T) {
	// Fields resolve dynamically, so an unknown one cannot be caught at compile time and
	// fails at evaluation instead. Asserted so the boundary is explicit rather than assumed.
	filter, err := Compile(`event.notAField == 'x'`)
	require.NoError(t, err, "dynamic map access compiles")

	_, err = filter.Matches(testEvent())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "evaluation failed")
}

func TestBuildEventMap_ZeroValueEvent_DoesNotPanic(t *testing.T) {
	assert.NotPanics(t, func() { BuildEventMap(&pb.HealthEvent{}) })
	assert.NotPanics(t, func() { BuildEventMap(nil) })
}

func TestBuildEventMap_ErrorCodeIsCloned_SoCallersCannotMutateTheEvent(t *testing.T) {
	event := testEvent()

	eventMap := BuildEventMap(event)
	codes, ok := eventMap["errorCode"].([]string)
	require.True(t, ok)
	require.NotEmpty(t, codes)

	codes[0] = "MUTATED"

	assert.Equal(t, "45", event.GetErrorCode()[0],
		"the event's own errorCode slice must be unaffected")
}

func TestBuildEventMap_MetadataIsCloned_SoCallersCannotMutateTheEvent(t *testing.T) {
	event := testEvent()

	eventMap := BuildEventMap(event)
	metadata, ok := eventMap["metadata"].(map[string]string)
	require.True(t, ok)

	metadata["chassis_serial"] = "MUTATED"

	assert.Equal(t, "CHASSIS-1", event.GetMetadata()["chassis_serial"],
		"the event's own metadata must be unaffected")
}

func TestEvaluateBool_EntityHelpersAndNewFields_ReadTheEvent(t *testing.T) {
	event := testEvent()
	event.ProcessingStrategy = pb.ProcessingStrategy_STORE_AND_ANALYSE
	event.GeneratedTimestamp = timestamppb.New(time.Unix(1700000000, 0))
	event.EntitiesImpacted = []*pb.Entity{
		{EntityType: "GPU_UUID", EntityValue: "GPU-A"},
		{EntityType: "PCI", EntityValue: "0000:18:00"},
		{EntityType: "GPU_UUID", EntityValue: "GPU-B"},
		{EntityType: "REG0", EntityValue: "00000000000000000000000000000001"},
		{EntityType: "REG0", EntityValue: "00000000000000000000000000000010"},
	}

	tests := []struct {
		name       string
		expression string
	}{
		{"register is the last value of the type", `event.register('REG0') == '00000000000000000000000000000010'`},
		{"register of a missing type is null", `event.register('REG1') == null`},
		{"entities lists every value of the type in order", `event.entities('GPU_UUID') == ['GPU-A', 'GPU-B']`},
		{"entities of a missing type is empty", `size(event.entities('NVLINK')) == 0`},
		{"entity is the first value", `event.entity('GPU_UUID') == 'GPU-A'`},
		{"entity of a missing type is null", `event.entity('NVLINK') == null`},
		{"sets.intersects works on entity lists", `sets.intersects(event.entities('GPU_UUID'), ['GPU-B'])`},
		{"processingStrategy is the enum name", `event.processingStrategy == 'STORE_AND_ANALYSE'`},
		{"generatedTimestamp is a timestamp", `event.generatedTimestamp == timestamp('2023-11-14T22:13:20Z')`},
		{"entitiesImpacted is a list of maps", `event.entitiesImpacted[1].entityType == 'PCI'`},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.True(t, evaluate(t, tc.expression, event))
		})
	}
}

func TestEvaluateBool_EscalationLadder_ShowsTheFirstTierAsTheAction(t *testing.T) {
	ladder := func(entries ...string) *pb.HealthEvent {
		event := testEvent()
		event.RecommendedAction = pb.RecommendedAction_USE_ESCALATION_LADDER
		event.EscalationActions = entries

		return event
	}

	tests := []struct {
		name       string
		expression string
		event      *pb.HealthEvent
		want       bool
	}{
		{"built-in first tier", `event.recommendedAction == 'COMPONENT_RESET'`, ladder("COMPONENT_RESET", "RESTART_BM"), true},
		{
			"custom first tier",
			`event.recommendedAction == 'CUSTOM' && event.customRecommendedAction == 'reimage'`,
			ladder("reimage", "CONTACT_SUPPORT"),
			true,
		},
		{"no ladder", `size(event.escalationActions) == 0`, testEvent(), true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, evaluate(t, tc.expression, tc.event))
		})
	}
}
