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

// Package nodegroup places nodes in node groups (ADR-073). A node group is a set of nodes
// with its own circuit breaker limits. Node groups are for the circuit breaker only.
//
// fault-quarantine does not use node groups yet: the initializer rejects a configuration
// that has the nodeGroups key, and it calls only Warnings.
package nodegroup

import (
	"errors"
	"fmt"

	corev1 "k8s.io/api/core/v1"

	"github.com/nvidia/nvsentinel/commons/pkg/ruleset"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/breaker"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/config"
)

const (
	// DefaultGroup is the name of the cluster breaker, and the result of Place for a node
	// that is in no node group. A node group cannot have this name.
	DefaultGroup = breaker.DefaultGroup
	// UnplacedGroup is the reserved name of the fallback breaker of ADR-073, which is for
	// the nodes with a placement error. A node group cannot have this name.
	UnplacedGroup = "unplaced"
)

// PlacementError reports that a rule of Group failed for Node, so the node is in no group.
type PlacementError struct {
	Group string
	Node  string
	Err   error
}

// Error leaves out the node group or the node when the error has none.
func (e *PlacementError) Error() string {
	text := e.Err.Error()

	if e.Node != "" {
		text = fmt.Sprintf("node %q: %s", e.Node, text)
	}

	if e.Group != "" {
		text = fmt.Sprintf("node group %q: %s", e.Group, text)
	}

	return text
}

func (e *PlacementError) Unwrap() error { return e.Err }

// Set holds the enabled node groups in the order in which Place evaluates them: the
// highest priority first, and the order of the configuration for equal priorities. Use New
// to make a Set: the zero value is not valid. A nil *Set is a set with no node groups.
type Set struct {
	// evaluator is the shared evaluator of the ADR-064 rule sets, so a match list has the
	// same meaning in a node group as in a rule set of a different component.
	evaluator *ruleset.Evaluator[entry]
	// configured is true when the configuration has one node group or more, enabled or
	// not. The rules of ADR-073 for the breakers then apply.
	configured bool
}

// New validates the node groups and compiles the rules of the enabled groups.
func New(groups []config.NodeGroup) (*Set, error) {
	if err := Validate(groups); err != nil {
		return nil, err
	}

	evaluator, err := ruleset.Compile(entriesOf(groups))
	if err != nil {
		return nil, fmt.Errorf("compile node groups: %w", err)
	}

	return &Set{evaluator: evaluator, configured: len(groups) > 0}, nil
}

// Empty reports whether the set has no enabled node group. A nil set is empty.
func (s *Set) Empty() bool {
	return s == nil || len(s.evaluator.Names()) == 0
}

// Configured reports whether node groups are set: the configuration has one node group or
// more, enabled or not. A set with only disabled groups is configured and empty.
func (s *Set) Configured() bool {
	return s != nil && s.configured
}

// Names returns the names of the enabled node groups in the order of evaluation.
func (s *Set) Names() []string {
	if s == nil {
		return nil
	}

	return s.evaluator.Names()
}

// Place returns the name of the node group of node: the first enabled group that matches.
// It returns DefaultGroup when no group matches.
//
// If a group cannot be evaluated for the node before a winner is found, Place returns a
// *PlacementError and no group. The node does not fall through to a later group or to the
// cluster breaker, because those can have weaker limits.
//
// The rules of one match list combine as in each ADR-064 rule set. A rule of an all list
// that does not match decides the result, and so does a rule of an any list that matches,
// also when a different rule of the list fails. The group then has a result, and it is not
// an error.
//
// A node with no labels map, or with no annotations map, has no key of that map. Place
// gives the rules an empty map for it, so a rule that tests for a key before it reads the
// key gives no match, and not a rule error.
func (s *Set) Place(node *corev1.Node) (string, error) {
	if s == nil {
		return DefaultGroup, nil
	}

	if node == nil {
		return "", &PlacementError{Err: fmt.Errorf("%w: the node is nil", ruleset.ErrMissingInput)}
	}

	winner, matched, err := s.evaluator.Evaluate(ruleset.Input{Node: withMetadataMaps(node)})
	if err != nil {
		var evaluationErr *ruleset.EvaluationError
		if errors.As(err, &evaluationErr) {
			return "", &PlacementError{Group: evaluationErr.RuleSet, Node: node.Name, Err: evaluationErr.Err}
		}

		return "", &PlacementError{Node: node.Name, Err: err}
	}

	if !matched {
		return DefaultGroup, nil
	}

	return winner.group.Name, nil
}

// withMetadataMaps returns node when it has a labels map and an annotations map. If not,
// it returns a copy that has an empty map in place of each one that is nil. It does not
// change node, which can be an object of the informer cache.
//
// The rule evaluation gives a node that has a nil map no field for it, and a test for a key
// of a field that is not there is a CEL error.
func withMetadataMaps(node *corev1.Node) *corev1.Node {
	if node.Labels != nil && node.Annotations != nil {
		return node
	}

	withMaps := *node

	if withMaps.Labels == nil {
		withMaps.Labels = map[string]string{}
	}

	if withMaps.Annotations == nil {
		withMaps.Annotations = map[string]string{}
	}

	return &withMaps
}
