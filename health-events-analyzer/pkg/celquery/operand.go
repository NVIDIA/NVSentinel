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

	"cel.dev/cel-go/common/ast"
	"cel.dev/cel-go/common/operators"
	"cel.dev/cel-go/common/types"

	"github.com/nvidia/nvsentinel/store-client/pkg/query"
)

// operand reads one side of a comparison.
func (c *compiler) operand(e ast.Expr) (operand, error) {
	switch e.Kind() {
	case ast.LiteralKind:
		return literalOperand(e)
	case ast.IdentKind:
		if v, ok := c.vars[e.AsIdent()]; ok {
			return literal(v, valString, fmt.Sprintf("%q", v)), nil
		}

		if c.group && e.AsIdent() == GroupVar {
			return operand{kind: valString, text: GroupVar, value: func(trigger *input) any { return trigger.group }}, nil
		}
	case ast.ListKind:
		return c.listLiteral(e)
	case ast.SelectKind:
		return c.selectOperand(e)
	case ast.CallKind:
		return c.callOperand(e)
	case ast.UnspecifiedExprKind, ast.ComprehensionKind, ast.MapKind, ast.StructKind:
	}

	return operand{}, unsupported("%s", describe(e))
}

func literalOperand(e ast.Expr) (operand, error) {
	switch v := e.AsLiteral().(type) {
	case types.String:
		return literal(string(v), valString, fmt.Sprintf("%q", string(v))), nil
	case types.Bool:
		return literal(bool(v), valBool, fmt.Sprint(bool(v))), nil
	case types.Null:
		return literal(nil, valNull, "null"), nil
	}

	return operand{}, unsupported("literal %s", describe(e))
}

func (c *compiler) listLiteral(e ast.Expr) (operand, error) {
	if err := c.grow(len(e.AsList().Elements())); err != nil {
		return operand{}, err
	}

	var values []string

	for _, elem := range e.AsList().Elements() {
		o, err := c.operand(elem)
		if err != nil || !o.isLiteral || o.kind != valString {
			return operand{}, unsupported("a list that is not a literal list of strings")
		}

		values = append(values, o.value(nil).(string))
	}

	return literal(values, valList, fmt.Sprintf("%q", values)), nil
}

// selectOperand reads e.<field>, e.status.faultRemediated and event.<field>.
func (c *compiler) selectOperand(e ast.Expr) (operand, error) {
	sel := e.AsSelect()
	name, base := sel.FieldName(), sel.Operand()

	if sel.IsTestOnly() {
		return operand{}, unsupported("has(%s)", describe(e))
	}

	switch {
	case isStatusOfStored(base) && name == "faultRemediated":
		return operand{field: statusFaultRemediated, text: "e.status.faultRemediated"}, nil
	case isIdent(base, StoredVar):
		return storedSelect(name)
	case isIdent(base, TriggerVar):
		return triggerSelect(name)
	}

	return operand{}, unsupported("%s", describe(e))
}

func isStatusOfStored(e ast.Expr) bool {
	return e.Kind() == ast.SelectKind && e.AsSelect().FieldName() == "status" &&
		isIdent(e.AsSelect().Operand(), StoredVar)
}

func storedSelect(name string) (operand, error) {
	if name == fieldErrorCode {
		return operand{isErrors: true, text: "e.errorCode"}, nil
	}

	f, ok := scalarFields[name]
	if !ok {
		return operand{}, unsupported("field e.%s", name)
	}

	return operand{field: f, text: "e." + name}, nil
}

func triggerSelect(name string) (operand, error) {
	ef, ok := eventFields[name]
	if !ok {
		return operand{}, unsupported("field event.%s", name)
	}

	return operand{kind: ef.kind, text: "event." + name, value: func(trigger *input) any {
		return ef.read(trigger.HealthEvent)
	}}, nil
}

// Entity helpers of the vocabulary (see celevent.EnvOptions).
const (
	fnEntities = "entities"
	fnEntity   = "entity"
	fnRegister = "register"
)

var helpers = map[string]bool{fnEntities: true, fnEntity: true, fnRegister: true}

// callOperand reads errorCode[0], and the entity helpers of e and event.
func (c *compiler) callOperand(e ast.Expr) (operand, error) {
	call := e.AsCall()
	fn := call.FunctionName()

	if fn == operators.Index {
		return c.indexOperand(call)
	}

	name, err := c.helperArg(call)
	if err != nil {
		return operand{}, err
	}

	target := call.Target()
	text := fmt.Sprintf("%s.%s('%s')", describe(target), fn, name)

	switch {
	case isIdent(target, StoredVar):
		return storedEntityOperand(fn, name, text), nil
	case isIdent(target, TriggerVar):
		return triggerEntityOperand(fn, name, text), nil
	}

	return operand{}, unsupported("%s() on %s", fn, describe(target))
}

// helperArg returns the literal entity type of an entity helper call.
func (c *compiler) helperArg(call ast.CallExpr) (string, error) {
	fn := call.FunctionName()
	if !call.IsMemberFunction() || len(call.Args()) != 1 || !helpers[fn] {
		return "", unsupported("function %s", fn)
	}

	arg, err := c.operand(call.Args()[0])
	if err != nil || !arg.isLiteral || arg.kind != valString {
		return "", unsupported("%s() needs a literal string argument", fn)
	}

	name := arg.value(nil).(string)
	if name == "" {
		// PostgreSQL documents omit an empty entityType, so it has no query form there.
		return "", unsupported("%s() with an empty entity type", fn)
	}

	return name, nil
}

func storedEntityOperand(fn, name, text string) operand {
	switch fn {
	case fnEntities:
		return operand{isEntity: true, entities: name, text: text}
	case fnRegister:
		return operand{field: registerField(name), text: text}
	}

	return operand{field: entityField(name), text: text}
}

func triggerEntityOperand(fn, name, text string) operand {
	if fn == fnEntities {
		return operand{kind: valList, text: text, value: func(trigger *input) any {
			return entityValues(trigger.HealthEvent, name)
		}}
	}

	return operand{kind: valString, nullable: true, text: text, value: func(trigger *input) any {
		values := entityValues(trigger.HealthEvent, name)

		switch {
		case len(values) == 0:
			return nil
		case fn == fnRegister:
			return values[len(values)-1]
		}

		return values[0]
	}}
}

// indexOperand reads errorCode[0] of e or event. It is null when errorCode is missing or empty.
func (c *compiler) indexOperand(call ast.CallExpr) (operand, error) {
	list, index := call.Args()[0], call.Args()[1]

	if index.Kind() != ast.LiteralKind || index.AsLiteral() != types.Int(0) || list.Kind() != ast.SelectKind ||
		list.AsSelect().FieldName() != fieldErrorCode {
		return operand{}, unsupported("index %s; only errorCode[0] is supported", describe(call.Args()[0]))
	}

	switch base := list.AsSelect().Operand(); {
	case isIdent(base, StoredVar):
		return operand{field: errorCode0, text: "e.errorCode[0]"}, nil
	case isIdent(base, TriggerVar):
		return operand{kind: valString, nullable: true, text: "event.errorCode[0]", value: triggerErrorCode0}, nil
	}

	return operand{}, unsupported("index of %s", describe(list))
}

func triggerErrorCode0(trigger *input) any {
	if codes := trigger.GetErrorCode(); len(codes) > 0 {
		return codes[0]
	}

	return nil
}

// macro compiles all() over a list literal, unrolled, and e.errorCode.exists(c, …). The tracked macro call
// names the macro; the checked comprehension gives the range and the body, which hold nested macros and the
// names that the checker resolves, such as sets.intersects.
func (c *compiler) macro(e ast.Expr) (node, error) {
	call, ok := c.info.GetMacroCall(e.ID())
	if !ok || call.Kind() != ast.CallKind {
		return nil, unsupported("a comprehension")
	}

	fn := call.AsCall().FunctionName()
	comp := e.AsComprehension()

	step := comp.LoopStep()
	if step.Kind() != ast.CallKind || len(step.AsCall().Args()) != 2 || !isIdent(step.AsCall().Args()[0], comp.AccuVar()) {
		return nil, unsupported("macro %s", fn)
	}

	op, body := step.AsCall().FunctionName(), step.AsCall().Args()[1]

	switch {
	case fn == "all" && op == operators.LogicalAnd:
		return c.unrollAll(comp.IterRange(), comp.IterVar(), body)
	case fn == "exists" && op == operators.LogicalOr:
		return c.errorCodeExists(comp.IterRange(), comp.IterVar(), body)
	}

	return nil, unsupported("macro %s", fn)
}

// unrollAll compiles the body once for each element of the list. An empty list is rejected: its all() is always
// true, and its body would go unchecked.
func (c *compiler) unrollAll(target ast.Expr, iterVar string, body ast.Expr) (node, error) {
	if target.Kind() != ast.ListKind {
		return nil, unsupported("all() over %s; use a list literal", describe(target))
	}

	list, err := c.listLiteral(target)
	if err != nil {
		return nil, err
	}

	if c.shadows(iterVar) {
		return nil, unsupported("all() variable %s shadows another name", iterVar)
	}

	defer delete(c.vars, iterVar)

	values := list.value(nil).([]string)
	if len(values) == 0 {
		return nil, unsupported("all() over an empty list")
	}

	var parts []node

	for _, v := range values {
		c.vars[iterVar] = v

		part, err := c.condition(body)
		if err != nil {
			return nil, err
		}

		parts = append(parts, part)
	}

	return and(parts), nil
}

// errorCodeExists compiles e.errorCode.exists(c, c == v) and e.errorCode.exists(c, c in [...]).
func (c *compiler) errorCodeExists(target ast.Expr, iterVar string, body ast.Expr) (node, error) {
	if target.Kind() != ast.SelectKind || target.AsSelect().FieldName() != fieldErrorCode ||
		!isIdent(target.AsSelect().Operand(), StoredVar) {
		return nil, unsupported("exists() on %s; only e.errorCode.exists(c, c == v) is supported", describe(target))
	}

	if c.shadows(iterVar) {
		return nil, unsupported("exists() variable %s shadows another name", iterVar)
	}

	if value, list, ok := existsValue(iterVar, body); ok {
		return c.errorCodeIn(value, list)
	}

	return nil, unsupported("exists() body %s; use c == v or c in [...]", describe(body))
}

// existsValue returns v of the body c == v, v == c or c in v.
func existsValue(iterVar string, body ast.Expr) (value ast.Expr, list, ok bool) {
	if body.Kind() != ast.CallKind {
		return nil, false, false
	}

	call := body.AsCall()
	args := call.Args()

	switch {
	case call.FunctionName() == operators.Equals && isIdent(args[0], iterVar):
		return args[1], false, true
	case call.FunctionName() == operators.Equals && isIdent(args[1], iterVar):
		return args[0], false, true
	case call.FunctionName() == operators.In && isIdent(args[0], iterVar):
		return args[1], true, true
	}

	return nil, false, false
}

func (c *compiler) errorCodeIn(e ast.Expr, list bool) (node, error) {
	o, err := c.operand(e)
	if err != nil {
		return nil, err
	}

	if o.stored() || (list && o.kind != valList) || (!list && o.kind != valString) {
		return nil, unsupported("e.errorCode.exists() with %s", o.text)
	}

	return leaf(func(trigger *input) query.Condition {
		switch v := o.value(trigger).(type) {
		case string:
			return errorCodeCondition{values: []string{v}}
		case []string:
			if len(v) > 0 {
				return errorCodeCondition{values: v}
			}
		}

		return nil
	}), nil
}

// shadows reports whether a macro variable hides another name of the expression.
func (c *compiler) shadows(iterVar string) bool {
	_, bound := c.vars[iterVar]

	return bound || iterVar == StoredVar || iterVar == TriggerVar || (c.group && iterVar == GroupVar)
}

func isIdent(e ast.Expr, name string) bool {
	return e != nil && e.Kind() == ast.IdentKind && e.AsIdent() == name
}

// describe names an expression for an error.
func describe(e ast.Expr) string {
	switch e.Kind() {
	case ast.IdentKind:
		return e.AsIdent()
	case ast.SelectKind:
		return describe(e.AsSelect().Operand()) + "." + e.AsSelect().FieldName()
	case ast.CallKind:
		return "a call of " + e.AsCall().FunctionName()
	case ast.LiteralKind:
		return fmt.Sprint(e.AsLiteral().Value())
	case ast.ListKind:
		return "a list"
	case ast.MapKind:
		return "a map"
	case ast.ComprehensionKind:
		return "a comprehension"
	case ast.UnspecifiedExprKind, ast.StructKind:
	}

	return "an expression"
}
