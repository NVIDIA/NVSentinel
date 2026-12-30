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

// Package celevent provides the shared CEL vocabulary for HealthEvent expressions.
//
// It exists so every component that lets an operator write CEL over a health event binds
// the same field names to the same types. The platform connector's override transformer
// and the event exporter's filter both use it, so an expression learned for one works in
// the other.
package celevent

import (
	"fmt"
	"maps"
	"slices"

	"cel.dev/cel-go/cel"
	"cel.dev/cel-go/common/types"
	"cel.dev/cel-go/common/types/ref"
	"cel.dev/cel-go/common/types/traits"
	"cel.dev/cel-go/ext"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
)

// Filter is a compiled boolean CEL expression over a health event.
//
// It deliberately hides the cel-go types, so a caller filtering health events depends on
// this package rather than on cel-go directly. cel-go moves its module path to
// cel.dev/cel-go in v0.32.0, and this keeps that migration out of the health-event filter
// path.
//
// It does not remove the dependency repo-wide: celrule evaluates the rule set rules with
// its own event vocabulary (every field, enums as numbers), and labeler, preflight and
// kubernetes-object-monitor build their own CEL environments over different inputs and
// still import cel-go directly. Those are separate vocabularies, so they are deliberately
// not routed through here.
type Filter struct {
	program cel.Program
}

// Compile compiles an expression that must statically evaluate to a boolean.
//
// "event" is bound as map[string]dyn, so a bare field read is typed dyn and is rejected
// here, including a semantically boolean one: write `event.isFatal == true`, not
// `event.isFatal`. That is stricter than it needs to be for the boolean fields, and it is
// the right trade: an expression is validated at startup rather than failing on the first
// event, which for a filter that legitimately drops most events is the difference between
// a clear error and silently exporting nothing. It also matches the behaviour the override
// transformer has always had.
func Compile(expression string) (*Filter, error) {
	env, err := cel.NewEnv(append(EnvOptions(),
		cel.Variable("event", EventType),
	)...)
	if err != nil {
		return nil, fmt.Errorf("failed to create CEL environment: %w", err)
	}

	ast, issues := env.Compile(expression)
	if issues != nil && issues.Err() != nil {
		return nil, fmt.Errorf("CEL compilation failed: %w", issues.Err())
	}

	if outputType := ast.OutputType(); outputType != cel.BoolType {
		return nil, fmt.Errorf(
			"expression must return boolean, got %v (a bare field read is untyped; "+
				"compare it, for example `event.isFatal == true`)", outputType)
	}

	program, err := env.Program(ast)
	if err != nil {
		return nil, fmt.Errorf("failed to create CEL program: %w", err)
	}

	return &Filter{program: program}, nil
}

// Matches evaluates the compiled expression against one health event.
func (f *Filter) Matches(event *pb.HealthEvent) (bool, error) {
	result, _, err := f.program.Eval(map[string]any{
		"event": BuildEventMap(event),
	})
	if err != nil {
		return false, fmt.Errorf("evaluation failed: %w", err)
	}

	switch result {
	case types.False:
		return false, nil
	case types.True:
		return true, nil
	}

	if boolVal, ok := result.Value().(bool); ok {
		return boolVal, nil
	}

	return false, fmt.Errorf("expression returned non-boolean: %T", result.Value())
}

// BuildEventMap binds a health event's fields for CEL evaluation.
//
// Note errorCode is a repeated field, so it binds as a list: match it with
// `'45' in event.errorCode`, not `event.errorCode == '45'`.
//
// errorCode and metadata are both cloned. CEL evaluation cannot mutate them, but this is
// exported, and handing a caller the event's own slice and map would let it mutate the
// event through the returned map.
//
// For an escalation ladder, recommendedAction and customRecommendedAction show the first tier, as every component
// that reads the action does, and escalationActions holds the whole ladder.
func BuildEventMap(event *pb.HealthEvent) map[string]any {
	return map[string]any{
		"agent":             event.GetAgent(),
		"checkName":         event.GetCheckName(),
		"componentClass":    event.GetComponentClass(),
		"errorCode":         slices.Clone(event.GetErrorCode()),
		"isFatal":           event.GetIsFatal(),
		"isHealthy":         event.GetIsHealthy(),
		"recommendedAction": model.GetEffectiveAction(event).String(),
		"nodeName":          event.GetNodeName(),
		"metadata":          maps.Clone(event.GetMetadata()),
		"message":           event.GetMessage(),
		// Bound as sent. Ingress does not clear it for a built-in action, so match it
		// together with recommendedAction == 'CUSTOM'.
		"customRecommendedAction": model.GetEffectiveCustomAction(event),
		"escalationActions":       slices.Clone(event.GetEscalationActions()),
		"generatedTimestamp":      event.GetGeneratedTimestamp().AsTime(),
		"processingStrategy":      event.GetProcessingStrategy().String(),
		"entitiesImpacted":        entityMaps(event.GetEntitiesImpacted()),
	}
}

// EventType is the CEL type of a bound health event: a map from field name to value.
var EventType = cel.MapType(cel.StringType, cel.DynType)

// Field names of an entity in the entitiesImpacted list of a bound event.
const (
	EntityTypeKey  = "entityType"
	EntityValueKey = "entityValue"
)

// EnvOptions returns the CEL declarations of the vocabulary that every variable of EventType can use: the
// entity helpers below and the sets extension. A caller adds its own variables.
//
//   - x.entities(type) returns all values of the entities of type, in event order, or an empty list.
//   - x.entity(type) returns the first value of type, or null.
//   - x.register(name) returns the value of the register entity name, such as REG0, or null. When an event holds
//     the register more than once, the last value wins.
func EnvOptions() []cel.EnvOption {
	return []cel.EnvOption{
		ext.Sets(),
		cel.Function("entities",
			cel.MemberOverload("event_entities_string", []*cel.Type{EventType, cel.StringType},
				cel.ListType(cel.StringType), cel.BinaryBinding(entitiesBinding))),
		cel.Function("entity",
			cel.MemberOverload("event_entity_string", []*cel.Type{EventType, cel.StringType},
				cel.DynType, cel.BinaryBinding(firstValue))),
		cel.Function("register",
			cel.MemberOverload("event_register_string", []*cel.Type{EventType, cel.StringType},
				cel.DynType, cel.BinaryBinding(lastValue))),
	}
}

func entityMaps(entities []*pb.Entity) []map[string]any {
	out := make([]map[string]any, 0, len(entities))
	for _, e := range entities {
		out = append(out, map[string]any{EntityTypeKey: e.GetEntityType(), EntityValueKey: e.GetEntityValue()})
	}

	return out
}

func entitiesBinding(recv, entityType ref.Val) ref.Val {
	values, err := entityValues(recv, entityType)
	if err != nil {
		return types.WrapErr(err)
	}

	return types.DefaultTypeAdapter.NativeToValue(values)
}

// firstValue returns the first value of the entities of the type, or null.
func firstValue(recv, entityType ref.Val) ref.Val {
	values, err := entityValues(recv, entityType)
	if err != nil {
		return types.WrapErr(err)
	}

	if len(values) == 0 {
		return types.NullValue
	}

	return types.String(values[0])
}

// lastValue returns the last value of the entities of the type, or null.
func lastValue(recv, entityType ref.Val) ref.Val {
	values, err := entityValues(recv, entityType)
	if err != nil {
		return types.WrapErr(err)
	}

	if len(values) == 0 {
		return types.NullValue
	}

	return types.String(values[len(values)-1])
}

// entityValues reads the values of the entities of a type from the entitiesImpacted list of a bound event. A
// missing list, or an element that is not an entity map, reads as no entity.
func entityValues(recv, entityType ref.Val) ([]string, error) {
	want, ok := entityType.(types.String)
	if !ok {
		return nil, fmt.Errorf("entity type must be a string, got %s", entityType.Type())
	}

	event, ok := recv.(traits.Mapper)
	if !ok {
		return nil, fmt.Errorf("entity helpers need an event map, got %s", recv.Type())
	}

	list, found := event.Find(types.String("entitiesImpacted"))
	if !found {
		return nil, nil
	}

	lister, ok := list.(traits.Lister)
	if !ok {
		return nil, nil
	}

	var values []string

	for it := lister.Iterator(); it.HasNext() == types.True; {
		entity, ok := it.Next().(traits.Mapper)
		if !ok {
			continue
		}

		typ, _ := entity.Find(types.String(EntityTypeKey))
		if typ != want {
			continue
		}

		if value, found := entity.Find(types.String(EntityValueKey)); found {
			if s, ok := value.(types.String); ok {
				values = append(values, string(s))
			}
		}
	}

	return values, nil
}
