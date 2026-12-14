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
	"maps"
	"reflect"
	"slices"
	"strconv"

	"cel.dev/cel-go/common/ast"
	"cel.dev/cel-go/common/operators"
	"cel.dev/cel-go/common/types"

	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/store-client/pkg/query"
)

// bound is a node bound to a trigger: a condition, or a constant when cond is nil.
type bound struct {
	cond  query.Condition
	value bool
}

// node is a compiled part of a filter.
type node func(trigger *protos.HealthEvent) bound

func constant(v bool) node {
	return func(*protos.HealthEvent) bound { return bound{value: v} }
}

func leaf(make func(trigger *protos.HealthEvent) query.Condition) node {
	return func(trigger *protos.HealthEvent) bound {
		if c := make(trigger); c != nil {
			return bound{cond: c}
		}

		return bound{value: false}
	}
}

// and folds constants: a false part makes the whole false, and a true part drops out.
func and(parts []node) node {
	return func(trigger *protos.HealthEvent) bound {
		var conds []query.Condition

		for _, part := range parts {
			b := part(trigger)
			if b.cond == nil {
				if !b.value {
					return bound{value: false}
				}

				continue
			}

			conds = append(conds, b.cond)
		}

		return combine(conds, true, query.And)
	}
}

// or folds constants: a true part makes the whole true, and a false part drops out.
func or(parts []node) node {
	return func(trigger *protos.HealthEvent) bound {
		var conds []query.Condition

		for _, part := range parts {
			b := part(trigger)
			if b.cond == nil {
				if b.value {
					return bound{value: true}
				}

				continue
			}

			conds = append(conds, b.cond)
		}

		return combine(conds, false, query.Or)
	}
}

func combine(conds []query.Condition, empty bool, join func(...query.Condition) query.Condition) bound {
	switch len(conds) {
	case 0:
		return bound{value: empty}
	case 1:
		return bound{cond: conds[0]}
	default:
		return bound{cond: join(conds...)}
	}
}

func not(inner node) node {
	return func(trigger *protos.HealthEvent) bound {
		b := inner(trigger)
		if b.cond == nil {
			return bound{value: !b.value}
		}

		return bound{cond: notCondition{inner: b.cond}}
	}
}

// valueKind is the type of a constant operand.
type valueKind int

const (
	valString valueKind = iota // a string, which can be null for the nullable reads of event
	valBool
	valEnum // an enum name, of the enum in operand.enum
	valList // a list of strings
	valNull // the null literal
)

// operand is one side of a comparison: a field of the stored event, an entity list of the stored event, or a
// constant that a literal or the trigger gives.
type operand struct {
	field    *storedField // a field of e
	entities string       // with isEntities, the entity type of e.entities(T)
	isEntity bool
	isErrors bool // e.errorCode as a list

	kind      valueKind
	enum      map[string]int32 // for valEnum
	isLiteral bool             // the value is a literal, not a read of event
	value     func(trigger *protos.HealthEvent) any
	text      string // the source, for errors
}

func (o operand) stored() bool {
	return o.field != nil || o.isEntity || o.isErrors
}

func literal(v any, kind valueKind, text string) operand {
	return operand{kind: kind, text: text, isLiteral: true, value: func(*protos.HealthEvent) any { return v }}
}

// condition compiles a boolean expression.
func (c *compiler) condition(e ast.Expr) (node, error) {
	if err := c.grow(1); err != nil {
		return nil, err
	}

	kind := e.Kind()

	if kind == ast.CallKind {
		return c.call(e.AsCall())
	}

	if kind == ast.ComprehensionKind {
		return c.macro(e)
	}

	if b, ok := literalBool(e); ok {
		return constant(b), nil
	}

	if kind == ast.SelectKind {
		return c.boolField(e)
	}

	return nil, unsupported("%s is not a condition", describe(e))
}

func literalBool(e ast.Expr) (bool, bool) {
	if e.Kind() != ast.LiteralKind {
		return false, false
	}

	b, ok := e.AsLiteral().(types.Bool)

	return bool(b), ok
}

// boolField compiles a bare boolean field, as in e.isFatal or !e.isHealthy.
func (c *compiler) boolField(e ast.Expr) (node, error) {
	o, err := c.operand(e)
	if err != nil {
		return nil, err
	}

	if o.field != nil && (o.field.kind == kindBool || o.field.kind == kindStatusBool) {
		return c.compare(o, literal(true, valBool, "true"))
	}

	if !o.stored() && o.kind == valBool {
		return func(trigger *protos.HealthEvent) bound { return bound{value: o.value(trigger) == true} }, nil
	}

	return nil, unsupported("%s is not a condition", describe(e))
}

func (c *compiler) call(call ast.CallExpr) (node, error) {
	args := call.Args()

	switch name := call.FunctionName(); name {
	case operators.LogicalAnd, operators.LogicalOr:
		return c.logical(name, args)
	case operators.LogicalNot:
		inner, err := c.condition(args[0])
		if err != nil {
			return nil, err
		}

		return not(inner), nil
	case operators.Equals, operators.NotEquals:
		return c.equality(name, args)
	case operators.In:
		return c.binary(args, c.in)
	case "sets.intersects":
		return c.binary(args, c.intersects)
	default:
		return nil, unsupported("function %s", name)
	}
}

func (c *compiler) logical(name string, args []ast.Expr) (node, error) {
	parts := make([]node, len(args))

	for i, arg := range args {
		part, err := c.condition(arg)
		if err != nil {
			return nil, err
		}

		parts[i] = part
	}

	if name == operators.LogicalAnd {
		return and(parts), nil
	}

	return or(parts), nil
}

func (c *compiler) equality(name string, args []ast.Expr) (node, error) {
	n, err := c.binary(args, c.compare)
	if err != nil || name == operators.Equals {
		return n, err
	}

	return not(n), nil
}

// binary reads both operands of a call and compiles them with build.
func (c *compiler) binary(args []ast.Expr, build func(l, r operand) (node, error)) (node, error) {
	l, err := c.operand(args[0])
	if err != nil {
		return nil, err
	}

	r, err := c.operand(args[1])
	if err != nil {
		return nil, err
	}

	return build(l, r)
}

// compare compiles l == r.
func (c *compiler) compare(l, r operand) (node, error) {
	if r.stored() && !l.stored() {
		l, r = r, l
	}

	switch {
	case !l.stored():
		return constantCompare(l, r)
	case r.stored():
		return nil, unsupported("comparing two fields of e: %s and %s", l.text, r.text)
	case l.field == nil:
		return nil, unsupported("%s compared with ==; use in or sets.intersects", l.text)
	case r.kind == valNull:
		return nullCompare(l.field)
	}

	f := l.field
	if err := checkType(f, r); err != nil {
		return nil, err
	}

	return leaf(func(trigger *protos.HealthEvent) query.Condition {
		v := r.value(trigger)
		if v == nil {
			return nil // a null equals nothing
		}

		return valueCondition{field: f, values: []any{storedValue(f, v)}}
	}), nil
}

func nullCompare(f *storedField) (node, error) {
	if !f.kind.nullable() {
		return nil, unsupported("e.%s compared with null; it is never null", f.cel)
	}

	return leaf(func(*protos.HealthEvent) query.Condition { return nullCondition{field: f} }), nil
}

// in compiles l in r.
func (c *compiler) in(l, r operand) (node, error) {
	switch {
	case r.isEntity || r.isErrors:
		return inStoredList(l, r)
	case r.stored():
		return nil, unsupported("%s in %s", l.text, r.text)
	case r.kind != valList:
		return nil, unsupported("%s in %s; the right side must be a list", l.text, r.text)
	case !l.stored():
		return constantIn(l, r)
	case l.field == nil:
		return nil, unsupported("%s in a list", l.text)
	}

	return inList(l.field, r)
}

// constantIn compiles l in r where neither side reads e, so the trigger decides it.
func constantIn(l, r operand) (node, error) {
	if l.kind != valString && l.kind != valEnum {
		return nil, unsupported("%s in %s; the left side must be a string", l.text, r.text)
	}

	return func(trigger *protos.HealthEvent) bound {
		v, ok := l.value(trigger).(string)
		list, _ := r.value(trigger).([]string)

		return bound{value: ok && slices.Contains(list, v)}
	}, nil
}

// inStoredList compiles `v in e.entities(T)` and `v in e.errorCode` for a constant v.
func inStoredList(l, r operand) (node, error) {
	if l.stored() || l.kind != valString {
		return nil, unsupported("%s in %s; the left side must be a string constant", l.text, r.text)
	}

	return leaf(func(trigger *protos.HealthEvent) query.Condition {
		v, ok := l.value(trigger).(string)
		if !ok {
			return nil
		}

		if r.isErrors {
			return errorCodeCondition{values: []string{v}}
		}

		return entityCondition{entityType: r.entities, values: []string{v}}
	}), nil
}

// inList compiles `e.f in list` for a constant list.
func inList(f *storedField, r operand) (node, error) {
	if f.kind == kindBool || f.kind == kindStatusBool {
		return nil, unsupported("e.%s in a list", f.cel)
	}

	if f.kind == kindEnum {
		if err := checkEnumList(f, r); err != nil {
			return nil, err
		}
	}

	return leaf(func(trigger *protos.HealthEvent) query.Condition {
		list, _ := r.value(trigger).([]string)
		if len(list) == 0 {
			return nil
		}

		values := make([]any, len(list))
		for i, v := range list {
			values[i] = storedValue(f, v)
		}

		return valueCondition{field: f, values: values}
	}), nil
}

// intersects compiles sets.intersects(e.entities(T), list), in either order.
func (c *compiler) intersects(l, r operand) (node, error) {
	if !l.isEntity {
		l, r = r, l
	}

	if !l.isEntity || r.stored() || r.kind != valList {
		return nil, unsupported("sets.intersects(%s, %s); use sets.intersects(e.entities(T), event.entities(T))",
			l.text, r.text)
	}

	return leaf(func(trigger *protos.HealthEvent) query.Condition {
		list, _ := r.value(trigger).([]string)
		if len(list) == 0 {
			return nil
		}

		return entityCondition{entityType: l.entities, values: slices.Clone(list)}
	}), nil
}

// constantCompare compiles l == r where neither side reads e, so the trigger decides it. A comparison with the
// null literal tests for a missing value; otherwise a null equals nothing.
func constantCompare(l, r operand) (node, error) {
	if l.kind == valList || r.kind == valList {
		return nil, unsupported("comparing lists: %s == %s", l.text, r.text)
	}

	if l.kind == valNull {
		l, r = r, l
	}

	if r.kind == valNull {
		return func(trigger *protos.HealthEvent) bound { return bound{value: l.value(trigger) == nil} }, nil
	}

	return func(trigger *protos.HealthEvent) bound {
		lv, rv := l.value(trigger), r.value(trigger)

		return bound{value: lv != nil && rv != nil && reflect.DeepEqual(lv, rv)}
	}, nil
}

// checkType reports an error when the constant r cannot compare with the field f.
func checkType(f *storedField, r operand) error {
	if f.kind == kindBool || f.kind == kindStatusBool {
		if r.kind != valBool {
			return unsupported("e.%s compared with %s; compare it with true or false", f.cel, r.text)
		}

		return nil
	}

	if f.kind == kindEnum {
		return checkEnum(f, r)
	}

	if r.kind != valString {
		return unsupported("e.%s compared with %s; compare it with a string", f.cel, r.text)
	}

	return nil
}

func checkEnum(f *storedField, r operand) error {
	if r.kind == valEnum && maps.Equal(r.enum, f.enum) {
		return nil
	}

	if r.kind != valString || !r.isLiteral {
		return unsupported("e.%s compared with %s; compare it with a value name of its enum", f.cel, r.text)
	}

	if _, ok := f.enum[r.value(nil).(string)]; !ok {
		return unsupported("%s is not a value of e.%s", r.text, f.cel)
	}

	return nil
}

func checkEnumList(f *storedField, r operand) error {
	if !r.isLiteral {
		return unsupported("e.%s in %s; use a list literal of value names", f.cel, r.text)
	}

	list, _ := r.value(nil).([]string)
	for _, name := range list {
		if _, ok := f.enum[name]; !ok {
			return unsupported("%q is not a value of e.%s", name, f.cel)
		}
	}

	return nil
}

// storedValue converts a constant to the value that the datastore holds for the field. An enum value of the
// trigger that this build does not know reads as its number, as the generated String method gives it.
func storedValue(f *storedField, v any) any {
	name, ok := v.(string)
	if f.kind != kindEnum || !ok {
		return v
	}

	if n, known := f.enum[name]; known {
		return n
	}

	if n, err := strconv.ParseInt(name, 10, 32); err == nil {
		return int32(n)
	}

	return v
}
