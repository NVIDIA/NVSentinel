// Copyright (c) 2026, NVIDIA CORPORATION. All rights reserved.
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

package config

import (
	"errors"
	"fmt"
	"slices"

	"github.com/nvidia/nvsentinel/commons/pkg/ruleset"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
)

// drainOutcomeKey is the only outcome key node-drainer accepts.
const drainOutcomeKey = "drain"

// DrainRuleSet is one entry of ruleSets. The shared fields come from ruleset.RuleSet.
// Drain is a pointer so a missing drain key stays nil. A nil pointer stored in an
// interface is not nil, so Outcome returns a nil interface when the key is absent.
type DrainRuleSet struct {
	ruleset.RuleSet

	Drain *DrainOutcome `toml:"drain" json:"drain,omitempty"`
}

// DrainOutcome is the drain result of a rule set. It sets stop, or method.
// method is BuiltIn or Custom. Startup still rejects method after it validates
// the field, until a later change turns that outcome on.
type DrainOutcome struct {
	ruleset.Stop

	Method string `toml:"method" json:"method,omitempty"`
}

var (
	_ ruleset.Entry   = DrainRuleSet{}
	_ ruleset.Outcome = DrainOutcome{}
)

var (
	// ErrDrainOutcome means the drain outcome is not exactly one of stop and a known method.
	ErrDrainOutcome = errors.New("invalid drain outcome")
	// ErrStopWithHealthEventRule means a stop rule set has a HealthEvent rule.
	// Every event of a quarantine session reads the same Node, so only a Node rule
	// gives those events the same stop decision. A method rule set can use a HealthEvent rule.
	ErrStopWithHealthEventRule = errors.New("stop rule set must use only Node rules")
	// ErrCustomMethodWithoutCustomDrain means a rule set selects Custom while custom drain is off.
	ErrCustomMethodWithoutCustomDrain = errors.New("drain method Custom requires customDrain.enabled")
	// ErrDrainMethodNotSupported means a rule set selects a method. The field is validated,
	// then refused, so a method rule set cannot be ignored. A later change removes this gate.
	ErrDrainMethodNotSupported = errors.New("drain method is not supported in this release")
)

// Outcome returns the drain outcome. ok is false when the drain key is absent.
func (r DrainRuleSet) Outcome() (ruleset.Outcome, bool) {
	if r.Drain == nil {
		return nil, false
	}

	return r.Drain, true
}

// Validate accepts exactly one of stop and a known method.
func (o DrainOutcome) Validate() error {
	switch {
	case o.Stopped() && o.IsMethod():
		return fmt.Errorf("%w: drain sets both stop and method", ErrDrainOutcome)
	case o.Stopped():
		return nil
	case o.Method == model.DrainMethodBuiltIn || o.Method == model.DrainMethodCustom:
		return nil
	case o.IsMethod():
		return fmt.Errorf("%w: drain.method must be %s or %s", ErrDrainOutcome,
			model.DrainMethodBuiltIn, model.DrainMethodCustom)
	default:
		return fmt.Errorf("%w: drain must set stop or method", ErrDrainOutcome)
	}
}

// IsMethod reports whether the outcome selects a drain method.
// An unknown value still counts, so startup reports that value instead of treating
// the rule set as a stop.
func (o DrainOutcome) IsMethod() bool {
	return o.Method != ""
}

// validateRuleSets checks the shared rule set fields and the drain outcome.
// A rule set with enabled set to false is checked too, so it fails at startup
// rather than when an operator enables it.
func validateRuleSets(ruleSets []DrainRuleSet) error {
	return ruleset.Validate(ruleSets, drainOutcomeKey, checkDrainRuleSet)
}

// checkDrainRuleSet rejects a HealthEvent rule in a rule set that does not select a method.
// A stop rule set can use only Node rules. A method rule set can select by fault type.
// The check runs even when the outcome is invalid, so one startup reports both problems.
func checkDrainRuleSet(ruleSet DrainRuleSet) error {
	if ruleSet.Drain != nil && ruleSet.Drain.IsMethod() && !ruleSet.Drain.Stopped() {
		return nil
	}

	if len(rulesOfKind(ruleSet.Match, ruleset.KindHealthEvent)) > 0 {
		return ErrStopWithHealthEventRule
	}

	return nil
}

// NodeRuleExpressions lists the Node rule expressions in configuration order.
// The node cache keeps the fields these rules read.
func NodeRuleExpressions(ruleSets []DrainRuleSet) []string {
	expressions := make([]string, 0)

	for _, ruleSet := range ruleSets {
		for _, rule := range rulesOfKind(ruleSet.Match, ruleset.KindNode) {
			expressions = append(expressions, rule.Expression)
		}
	}

	return expressions
}

// rulesOfKind returns the rules of one kind, all before any, in configuration order.
func rulesOfKind(match ruleset.Match, kind string) []ruleset.Rule {
	var rules []ruleset.Rule

	for _, rule := range slices.Concat(match.All, match.Any) {
		if rule.Kind == kind {
			rules = append(rules, rule)
		}
	}

	return rules
}
