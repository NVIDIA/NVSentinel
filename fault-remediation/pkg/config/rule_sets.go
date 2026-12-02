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

// RemediationOutcome is the remediation result of a rule set. This release accepts only stop.
// action is absent on purpose: an action key stays undecoded, and startup rejects it until a
// later change adds the field.
type RemediationOutcome struct {
	ruleset.Stop
}

var (
	_ ruleset.Entry   = RemediationRuleSet{}
	_ ruleset.Outcome = RemediationOutcome{}
)

var (
	// ErrRemediationOutcome means the remediation outcome is not stop: true.
	ErrRemediationOutcome = errors.New("invalid remediation outcome")
	// ErrRuleSetsNotSupported means ruleSets is configured. This release validates
	// the field and then refuses it, so a rule set cannot be ignored silently.
	ErrRuleSetsNotSupported = errors.New("ruleSets is not supported in this release")
)

// Outcome returns the remediation outcome. ok is false when the remediation key is absent.
func (r RemediationRuleSet) Outcome() (ruleset.Outcome, bool) {
	if r.Remediation == nil {
		return nil, false
	}

	return r.Remediation, true
}

// Validate accepts only a stop. There is no other remediation outcome in this release.
func (o RemediationOutcome) Validate() error {
	if o.Stopped() {
		return nil
	}

	return fmt.Errorf("%w: remediation.stop must be true", ErrRemediationOutcome)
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
// event, so a stop can depend on the fault.
//
// The remediation decision does not read the list yet, so a valid, non-empty list fails
// with ErrRuleSetsNotSupported instead of being ignored.
func (c *TomlConfig) ValidateRuleSets(md toml.MetaData) error {
	if err := errors.Join(
		ruleset.CheckUndecoded(md, remediationOutcomeKey),
		ruleset.Validate(c.RuleSets, remediationOutcomeKey, nil),
	); err != nil {
		return err
	}

	if len(c.RuleSets) > 0 {
		return ErrRuleSetsNotSupported
	}

	return nil
}
