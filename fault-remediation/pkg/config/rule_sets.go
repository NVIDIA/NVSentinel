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

	"github.com/BurntSushi/toml"

	"github.com/nvidia/nvsentinel/commons/pkg/configmanager"
	"github.com/nvidia/nvsentinel/commons/pkg/ruleset"
)

// remediationOutcomeKey is the only outcome key fault-remediation accepts.
const remediationOutcomeKey = "remediation"

// RemediationRuleSet is one entry of ruleSets. The shared fields come from ruleset.RuleSet.
// Remediation is a pointer so a missing remediation key stays nil. A nil pointer stored in an
// interface is not nil, so Outcome returns a nil interface when the key is absent.
type RemediationRuleSet struct {
	ruleset.RuleSet

	Remediation *RemediationOutcome `toml:"remediation" json:"remediation,omitempty"`
}

// RemediationOutcome is the remediation result of a rule set: a stop, or the entry of
// remediationActions that replaces the action of the event.
type RemediationOutcome struct {
	ruleset.Stop

	Action string `toml:"action" json:"action,omitempty"`
}

var (
	_ ruleset.Entry   = RemediationRuleSet{}
	_ ruleset.Outcome = RemediationOutcome{}
)

var (
	// ErrRemediationOutcome means the remediation outcome does not set exactly one of stop: true and action.
	ErrRemediationOutcome = errors.New("invalid remediation outcome")
	// ErrUnknownAction means a remediation action is not an entry of remediationActions.
	ErrUnknownAction = errors.New("unknown remediation action")
)

// Outcome returns the remediation outcome. ok is false when the remediation key is absent.
func (r RemediationRuleSet) Outcome() (ruleset.Outcome, bool) {
	if r.Remediation == nil {
		return nil, false
	}

	return r.Remediation, true
}

// Validate accepts exactly one of stop: true and action.
func (o RemediationOutcome) Validate() error {
	if o.Stopped() == (o.Action != "") {
		return fmt.Errorf("%w: remediation must set exactly one of stop: true or action", ErrRemediationOutcome)
	}

	return nil
}

// Load reads the TOML configuration at path and validates it: Validate first, then
// ValidateRuleSets.
func Load(path string) (*TomlConfig, error) {
	var cfg TomlConfig

	md, err := configmanager.LoadTOMLConfigWithMetadata(path, &cfg)
	if err != nil {
		return nil, fmt.Errorf("error while loading the toml Config: %w", err)
	}

	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("configuration validation failed: %w", err)
	}

	if err := cfg.ValidateRuleSets(md); err != nil {
		return nil, fmt.Errorf("configuration validation failed: %w", err)
	}

	return &cfg, nil
}

// ValidateRuleSets rejects a ruleSets key this config does not decode, such as drain or a
// misspelled field, and checks the decoded rule sets. Both checks always run, so one startup
// reports every problem. md is the metadata of the decode that filled c.
//
// A rule set with enabled set to false is checked too, so it fails at startup rather than when
// an operator enables it. A HealthEvent rule is allowed: fault-remediation decides for each
// event, so a stop or an action can depend on the fault. An action must be an entry of
// remediationActions.
func (c *TomlConfig) ValidateRuleSets(md toml.MetaData) error {
	return errors.Join(
		ruleset.CheckUndecoded(md, remediationOutcomeKey),
		ruleset.Validate(c.RuleSets, remediationOutcomeKey, c.checkAction),
	)
}

// checkAction rejects an action that is not an entry of remediationActions.
func (c *TomlConfig) checkAction(r RemediationRuleSet) error {
	action := r.Remediation.Action
	if action == "" {
		return nil
	}

	if _, ok := c.RemediationActions[action]; !ok {
		return fmt.Errorf("%w: remediation.action %q is not an entry of remediationActions", ErrUnknownAction, action)
	}

	return nil
}
