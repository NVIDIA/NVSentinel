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

package nodegroup

import (
	"fmt"
	"slices"
	"strings"

	"cel.dev/cel-go/cel"
	"cel.dev/cel-go/common/ast"
	"cel.dev/cel-go/common/operators"
	"cel.dev/cel-go/common/types"

	"github.com/nvidia/nvsentinel/commons/pkg/celrule"
)

const (
	metadataField    = "metadata"
	labelsField      = "labels"
	annotationsField = "annotations"

	// mapKeyDepth is the length of the path of one label or annotation key:
	// metadata, then labels or annotations, then the key.
	mapKeyDepth = 3

	// conditionalParts is the number of the parts of `condition ? whenTrue : whenFalse`.
	conditionalParts = 3
)

// keyRead is one label or annotation key of the node that a rule reads.
type keyRead struct {
	// field is "labels" or "annotations".
	field string
	key   string
	// computed is true for a read with a key that is not a string literal. key is then empty.
	computed bool
}

// kind returns the name of the field for an error message.
func (r keyRead) kind() string {
	return strings.TrimSuffix(r.field, "s")
}

// article returns the name of the field with its article for an error message.
func (r keyRead) article() string {
	if r.field == annotationsField {
		return "an annotation"
	}

	return "a label"
}

// keySet is a set of label and annotation keys.
type keySet map[keyRead]struct{}

func (s keySet) has(key keyRead) bool {
	_, ok := s[key]

	return ok
}

// with returns a new set that has the keys of s and of each other set.
func (s keySet) with(others ...keySet) keySet {
	union := make(keySet, len(s))

	for _, set := range append([]keySet{s}, others...) {
		for key := range set {
			union[key] = struct{}{}
		}
	}

	return union
}

// common returns a new set that has the keys that are in s and in other.
func (s keySet) common(other keySet) keySet {
	both := keySet{}

	for key := range s {
		if other.has(key) {
			both[key] = struct{}{}
		}
	}

	return both
}

// unguardedKeys returns the label and annotation keys that the expression reads with no
// test that protects the read.
//
// A read of a key that the node does not have is an evaluation error, not false. A test is
// `"key" in node.metadata.labels` or `has(node.metadata.labels.key)`. A test protects a
// read when the error of the read cannot decide the result of the expression while the
// node does not have the key:
//
//   - In `A && B`, CEL ignores an error of one operand when the other operand is false. A
//     test protects a read in the other operand when the test holds while its operand is
//     true: `test && read`, and also `read && test`.
//   - In `A || B`, CEL ignores an error of one operand when the other operand is true. A
//     test protects a read in the other operand when the test holds while its operand is
//     false: `!test || read`. `test || read` has no protection.
//   - In `c ? x : y`, a test in c that holds while c is true protects x, and one that holds
//     while c is false protects y.
//
// The check knows only a key that is a string literal. A read with a key that the rule
// computes, such as node.metadata.labels[node.metadata.name], is returned as a read that
// the check cannot protect.
//
// The check is conservative. It refuses some rules that are safe: each key needs its own
// test on the path to its read, and a read with the variable of a macro as the key is
// refused also when the variable comes from the same map. It does not find a read through
// a value that holds node.metadata or one of its maps, such as a macro variable, a list or
// map literal, a conditional, or dyn(), and it does not find a read after a computed part
// of the path.
func unguardedKeys(expression string) ([]keyRead, error) {
	// The environment must have the macros of the environment that evaluates the rules, so
	// that the two parse a rule in the same way.
	env, err := cel.NewEnv(cel.Variable(celrule.NodeVar, cel.AnyType))
	if err != nil {
		return nil, fmt.Errorf("create the CEL environment: %w", err)
	}

	parsed, issues := env.Parse(expression)
	if issues != nil && issues.Err() != nil {
		return nil, fmt.Errorf("parse the expression: %w", issues.Err())
	}

	found := keySet{}
	root := ast.NavigateAST(parsed.NativeRep())
	collectUnguarded(root, keySet{}, found)

	for _, e := range ast.MatchDescendants(root, func(e ast.NavigableExpr) bool { return computedKeyField(e) != "" }) {
		found[keyRead{field: computedKeyField(e), computed: true}] = struct{}{}
	}

	unguarded := make([]keyRead, 0, len(found))
	for read := range found {
		unguarded = append(unguarded, read)
	}

	slices.SortFunc(unguarded, func(a, b keyRead) int {
		return strings.Compare(a.field+"/"+a.key, b.field+"/"+b.key)
	})

	return unguarded, nil
}

// collectUnguarded adds to unguarded each key that e reads and that is not in known. known
// has the keys that the node has for sure at the place of e in the expression.
func collectUnguarded(e ast.NavigableExpr, known, unguarded keySet) {
	if key, isTest, ok := keyAccess(e); ok {
		if !isTest && !known.has(key) {
			unguarded[key] = struct{}{}
		}

		return
	}

	if e.Kind() == ast.CallKind {
		switch e.AsCall().FunctionName() {
		case operators.LogicalAnd:
			collectLogical(e, true, known, unguarded)

			return
		case operators.LogicalOr:
			collectLogical(e, false, known, unguarded)

			return
		case operators.Conditional:
			collectConditional(e, known, unguarded)

			return
		}
	}

	for _, child := range e.Children() {
		collectUnguarded(child, known, unguarded)
	}
}

// collectLogical checks the operands of `&&` (isAnd) or `||`. The error of an operand
// decides the result only while each other operand is true for `&&`, or false for `||`. So
// each operand also knows the keys that hold in that case.
func collectLogical(e ast.NavigableExpr, isAnd bool, known, unguarded keySet) {
	operands := e.Children()

	for index, operand := range operands {
		operandKnown := known

		for other, otherOperand := range operands {
			if other != index {
				operandKnown = operandKnown.with(keysWhen(otherOperand, isAnd))
			}
		}

		collectUnguarded(operand, operandKnown, unguarded)
	}
}

// collectConditional checks `condition ? whenTrue : whenFalse`. CEL evaluates only the
// branch that the condition selects.
func collectConditional(e ast.NavigableExpr, known, unguarded keySet) {
	parts := e.Children()
	if len(parts) != conditionalParts {
		for _, part := range parts {
			collectUnguarded(part, known, unguarded)
		}

		return
	}

	condition, whenTrue, whenFalse := parts[0], parts[1], parts[2]

	collectUnguarded(condition, known, unguarded)
	collectUnguarded(whenTrue, known.with(keysWhen(condition, true)), unguarded)
	collectUnguarded(whenFalse, known.with(keysWhen(condition, false)), unguarded)
}

// keysWhen returns the keys that the node has for sure when e evaluates to want.
func keysWhen(e ast.Expr, want bool) keySet {
	if key, isTest, ok := keyAccess(e); ok {
		if isTest && want {
			return keySet{key: {}}
		}

		return keySet{}
	}

	if e.Kind() != ast.CallKind {
		return keySet{}
	}

	call := e.AsCall()

	switch call.FunctionName() {
	case operators.LogicalNot:
		if len(call.Args()) == 1 {
			return keysWhen(call.Args()[0], !want)
		}
	case operators.LogicalAnd:
		// Each operand of a true `&&` is true. One operand of a false `&&` is false, and
		// the check does not know which one.
		return operandKeys(call.Args(), want, want)
	case operators.LogicalOr:
		return operandKeys(call.Args(), want, !want)
	}

	return keySet{}
}

// operandKeys returns the keys of the operands of `&&` or `||` when each operand evaluates
// to want. If all is true, each operand has that value, so the result has the keys of each
// operand. If not, only one operand has that value for sure, so the result has only the
// keys that each operand gives.
func operandKeys(operands []ast.Expr, want, all bool) keySet {
	if len(operands) == 0 {
		return keySet{}
	}

	keys := keysWhen(operands[0], want)

	for _, operand := range operands[1:] {
		if all {
			keys = keys.with(keysWhen(operand, want))
		} else {
			keys = keys.common(keysWhen(operand, want))
		}
	}

	return keys
}

// keyAccess reports whether e reads or tests one label or annotation key of the node.
func keyAccess(e ast.Expr) (key keyRead, isTest, ok bool) {
	switch e.Kind() {
	case ast.SelectKind:
		// node.metadata.labels.key reads the key. has(node.metadata.labels.key) tests it.
		key, ok = mapKey(nodePath(e))

		return key, e.AsSelect().IsTestOnly(), ok
	case ast.CallKind:
		call := e.AsCall()
		if call.IsMemberFunction() || len(call.Args()) != 2 {
			return keyRead{}, false, false
		}

		switch call.FunctionName() {
		case operators.Index:
			// node.metadata.labels["key"] reads the key.
			key, ok = mapKey(nodePath(e))

			return key, false, ok
		case operators.In, operators.OldIn:
			// "key" in node.metadata.labels tests the key.
			name, isLiteral := stringLiteral(call.Args()[0])
			if !isLiteral {
				return keyRead{}, false, false
			}

			key, ok = mapKey(append(nodePath(call.Args()[1]), name))

			return key, true, ok
		}
	case ast.ComprehensionKind, ast.IdentKind, ast.ListKind, ast.LiteralKind,
		ast.MapKind, ast.StructKind, ast.UnspecifiedExprKind:
	}

	return keyRead{}, false, false
}

// computedKeyField returns labels or annotations when e is an index of that map of the node
// with a key that is not a string literal. If not, it returns an empty string.
func computedKeyField(e ast.Expr) string {
	if e.Kind() != ast.CallKind || e.AsCall().FunctionName() != operators.Index {
		return ""
	}

	// An index has two arguments: the map and the key.
	args := e.AsCall().Args()
	if _, isLiteral := stringLiteral(args[1]); isLiteral {
		return ""
	}

	key, _ := mapKey(append(nodePath(args[0]), ""))

	return key.field
}

// mapKey returns the label or annotation key that a path from the node names.
func mapKey(path []string) (keyRead, bool) {
	if len(path) != mapKeyDepth || path[0] != metadataField {
		return keyRead{}, false
	}

	if path[1] != labelsField && path[1] != annotationsField {
		return keyRead{}, false
	}

	return keyRead{field: path[1], key: path[2]}, true
}

// nodePath returns the field path that e reads from the node variable. It returns nil when
// e is not a chain of field reads and literal keys from the node.
func nodePath(e ast.Expr) []string {
	switch e.Kind() {
	case ast.IdentKind:
		if e.AsIdent() == celrule.NodeVar {
			return []string{}
		}
	case ast.SelectKind:
		if path := nodePath(e.AsSelect().Operand()); path != nil {
			return append(path, e.AsSelect().FieldName())
		}
	case ast.CallKind:
		return indexPath(e.AsCall())
	case ast.ComprehensionKind, ast.ListKind, ast.LiteralKind,
		ast.MapKind, ast.StructKind, ast.UnspecifiedExprKind:
	}

	return nil
}

// indexPath returns the field path of an index with a literal key, such as
// node.metadata.labels["key"]. It returns nil for each other call.
func indexPath(call ast.CallExpr) []string {
	if call.FunctionName() != operators.Index || call.IsMemberFunction() || len(call.Args()) != 2 {
		return nil
	}

	key, isLiteral := stringLiteral(call.Args()[1])
	if !isLiteral {
		return nil
	}

	if path := nodePath(call.Args()[0]); path != nil {
		return append(path, key)
	}

	return nil
}

func stringLiteral(e ast.Expr) (string, bool) {
	if e.Kind() != ast.LiteralKind {
		return "", false
	}

	value, ok := e.AsLiteral().(types.String)

	return string(value), ok
}
