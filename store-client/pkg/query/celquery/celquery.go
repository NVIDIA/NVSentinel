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

// Package celquery compiles the history filter of a portable health-events-analyzer rule into a query
// condition that MongoDB and PostgreSQL both run (ADR-066, "Compiling the filter").
//
// A filter is CEL over two variables. e is a stored event, and the database evaluates every part that reads
// it. event is the trigger, and every part that reads it is a constant for one evaluation, as the this.
// values of a stage rule are today. Compile checks the filter when the configuration loads: its syntax,
// field names and types, and that it stays in the subset that has an exact query form on every datastore.
// Bind then gives the condition for one trigger.
//
// The subset is: ==, != and in; &&, || and !; list literals; all() over a non-empty list literal, unrolled into
// one condition for each element; e.errorCode[0]; e.errorCode.exists(c, c == v); sets.intersects(e.entities(T),
// event.entities(T)); v in e.entities(T); e.entity(T) and e.register(R) compared with a value or with null;
// and the scalar fields of the field table. In a filter, a null equals nothing, not even another null, and
// only a comparison with the null literal tests for a missing value.
package celquery

import (
	"errors"
	"fmt"

	"cel.dev/cel-go/cel"
	"cel.dev/cel-go/common/ast"

	"github.com/nvidia/nvsentinel/commons/pkg/celevent"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/store-client/pkg/query"
)

// Variable names of a filter.
const (
	StoredVar  = "e"
	TriggerVar = "event"
)

// ErrUnsupported marks a filter that is valid CEL but has no exact query form on every datastore.
var ErrUnsupported = errors.New("not supported in a history filter")

// Filter is a compiled history filter.
type Filter struct {
	root node
}

// Compile checks a history filter and compiles it. The error names the construct that is not supported.
func Compile(expression string) (*Filter, error) {
	env, err := cel.NewEnv(append(celevent.EnvOptions(),
		cel.Variable(StoredVar, celevent.EventType),
		cel.Variable(TriggerVar, celevent.EventType),
		cel.EnableMacroCallTracking(),
	)...)
	if err != nil {
		return nil, fmt.Errorf("failed to create CEL environment: %w", err)
	}

	checked, issues := env.Compile(expression)
	if issues != nil && issues.Err() != nil {
		return nil, fmt.Errorf("CEL compilation failed: %w", issues.Err())
	}

	if t := checked.OutputType(); t != cel.BoolType && t != cel.DynType {
		return nil, fmt.Errorf("filter must return boolean, got %v", t)
	}

	c := &compiler{info: checked.NativeRep().SourceInfo(), vars: map[string]string{}}

	root, err := c.condition(checked.NativeRep().Expr())
	if err != nil {
		return nil, err
	}

	return &Filter{root: root}, nil
}

// Bind returns the condition of the filter for the trigger event.
func (f *Filter) Bind(trigger *protos.HealthEvent) query.Condition {
	b := f.root(trigger)
	if b.cond == nil {
		return constCondition(b.value)
	}

	return b.cond
}

func unsupported(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrUnsupported, fmt.Sprintf(format, args...))
}

// maxTerms bounds the size of a compiled filter: the conditions after all() is unrolled, plus the elements of
// its list literals. A term binds at most two query parameters for each value it compares, and a list of the
// trigger, such as event.entities(T), has as many values as the event has entities of the type. The bound keeps
// a query under the PostgreSQL limit of 65535 parameters for an event with up to about 100 entities of a type.
const maxTerms = 256

// compiler walks the checked AST. vars binds the iteration variable of an unrolled all() to the list element
// of the current copy of its body. terms counts the size of the filter against maxTerms.
type compiler struct {
	info  *ast.SourceInfo
	vars  map[string]string
	terms int
}

// grow adds n terms and fails when the filter gets larger than maxTerms.
func (c *compiler) grow(n int) error {
	c.terms += n
	if c.terms > maxTerms {
		return unsupported("a filter of more than %d terms after all() is unrolled", maxTerms)
	}

	return nil
}
