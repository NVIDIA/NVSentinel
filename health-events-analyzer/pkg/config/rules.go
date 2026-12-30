// Copyright (c) 2025, NVIDIA CORPORATION.  All rights reserved.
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
	"fmt"
	"log/slog"
	"strings"

	"github.com/BurntSushi/toml"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/nvidia/nvsentinel/commons/pkg/celevent"
	protos "github.com/nvidia/nvsentinel/data-models/pkg/protos"
)

type RecoveryScope string

const (
	RecoveryScopeNode   RecoveryScope = "node"
	RecoveryScopeEntity RecoveryScope = "entity"
)

type RecoveryMapping struct {
	AnnotationKey string        `toml:"annotation_key"`
	Scope         RecoveryScope `toml:"scope"`
	EntityTypes   []string      `toml:"entity_types"`
}

type HealthEventsAnalyzerRule struct {
	Recovery          *RecoveryMapping `toml:"recovery"`
	Name              string           `toml:"name"`
	Description       string           `toml:"description"`
	Stage             []string         `toml:"stage"`
	RecommendedAction string           `toml:"recommended_action"`
	Message           string           `toml:"message"`
	EvaluateRule      bool             `toml:"evaluate_rule"`
	// Optional: override the module-level processing strategy for events published by this rule.
	ProcessingStrategy string `toml:"processing_strategy"`
	// Optional: a CEL expression over the incoming health event. The analyzer runs the rule's
	// stages only for events on which it is true, so it must be true for every event the stages
	// can match. See commons/pkg/celevent for the fields it can read.
	When string `toml:"when"`
	// Match and History give a portable rule, which runs on every datastore (ADR-066). Match is a CEL expression
	// over the trigger and the result of the aggregate that History runs. A rule has either Stage or Match.
	Match   string         `toml:"match"`
	History *HistoryConfig `toml:"history"`

	when     *celevent.Filter
	portable *portableRule
}

// Applies reports whether the rule's stages must run for event. A rule without a when
// expression always applies.
//
// If the expression cannot be evaluated, or was never compiled, Applies returns true with the
// error. The when expression only saves a query that cannot match, so a failure must fall back
// to running the stages, which remain the only judge of a match.
func (r HealthEventsAnalyzerRule) Applies(event *protos.HealthEvent) (bool, error) {
	if r.when == nil {
		if strings.TrimSpace(r.When) != "" {
			return true, fmt.Errorf("when expression of rule %q is not compiled", r.Name)
		}

		return true, nil
	}

	applies, err := r.when.Matches(event)
	if err != nil {
		return true, fmt.Errorf("when expression of rule %q: %w", r.Name, err)
	}

	return applies, nil
}

func (r *HealthEventsAnalyzerRule) compileWhen() error {
	r.when = nil

	if strings.TrimSpace(r.When) == "" {
		return nil
	}

	filter, err := celevent.Compile(r.When)
	if err != nil {
		return fmt.Errorf("when expression %q: %w", r.When, err)
	}

	r.when = filter

	return nil
}

// DefaultRuleMatchedEntityTypes are the entity types that rule_matched_entity_total uses as labels when the
// configuration lists none.
var DefaultRuleMatchedEntityTypes = []string{"PCI", "GPU", "GPC", "TPC", "SM", "NVLINK", "NIC", "NICPort", "NVSwitch"}

// unlabelledEntityType is never a label of rule_matched_entity_total: one series per GPU UUID raises the
// cardinality without bound.
const unlabelledEntityType = "GPU_UUID"

type TomlConfig struct {
	// Registers rule_matched_entity_total. Off by default because entity
	// labels raise cardinality (GPU × GPC × TPC × SM per node).
	RuleMatchedEntityMetricEnabled bool `toml:"ruleMatchedEntityMetricEnabled"`
	// RuleMatchedEntityTypes are the entity types that rule_matched_entity_total uses as labels. Empty means
	// DefaultRuleMatchedEntityTypes.
	RuleMatchedEntityTypes []string                   `toml:"ruleMatchedEntityTypes"`
	Rules                  []HealthEventsAnalyzerRule `toml:"rules"`
}

// MetricEntityType reports whether rule_matched_entity_total uses the entity type as a label. The comparison
// ignores case.
func (c *TomlConfig) MetricEntityType(entityType string) bool {
	types := c.RuleMatchedEntityTypes
	if len(types) == 0 {
		types = DefaultRuleMatchedEntityTypes
	}

	for _, t := range types {
		if strings.EqualFold(strings.TrimSpace(t), entityType) {
			return true
		}
	}

	return false
}

func validateMetricEntityTypes(types []string) error {
	seen := make(map[string]bool, len(types))

	for _, t := range types {
		key := strings.ToLower(strings.TrimSpace(t))

		switch {
		case key == "":
			return fmt.Errorf("ruleMatchedEntityTypes has an empty entity type")
		case seen[key]:
			return fmt.Errorf("ruleMatchedEntityTypes lists %q twice", t)
		case strings.EqualFold(key, unlabelledEntityType):
			return fmt.Errorf("ruleMatchedEntityTypes cannot list %s: it adds a series for each GPU",
				unlabelledEntityType)
		}

		seen[key] = true
	}

	return nil
}

// Compile compiles the when expression of every stage rule and every portable rule. LoadTomlConfig calls it, so
// a malformed rule stops the analyzer at startup instead of failing on every event.
func (c *TomlConfig) Compile() error {
	for i := range c.Rules {
		if err := c.Rules[i].compilePortable(); err != nil {
			return fmt.Errorf("rule %q: %w", c.Rules[i].Name, err)
		}

		if err := c.Rules[i].compileWhen(); err != nil {
			return fmt.Errorf("rule %q: %w", c.Rules[i].Name, err)
		}
	}

	return nil
}

func LoadTomlConfig(path string) (*TomlConfig, error) {
	var cfg TomlConfig

	metadata, err := toml.DecodeFile(path, &cfg)
	if err != nil {
		return nil, fmt.Errorf("failed to decode TOML config from %s: %w", path, err)
	}

	if err := checkUnknownKeys(cfg, metadata.Undecoded(), path); err != nil {
		return nil, err
	}

	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	if err := cfg.Compile(); err != nil {
		return nil, fmt.Errorf("invalid rule in TOML config %s: %w", path, err)
	}

	return &cfg, nil
}

// checkUnknownKeys rejects unknown keys in a configuration with a portable rule. A misspelt key must not change a
// portable rule: with fliter for filter, the rule would count every health event in its window. TOML does not say
// which rule holds the key, so the whole configuration is checked. A configuration of stage rules only logs the
// unknown keys.
func checkUnknownKeys(cfg TomlConfig, keys []toml.Key, path string) error {
	if len(keys) == 0 {
		return nil
	}

	portable := false

	for _, rule := range cfg.Rules {
		if rule.IsPortable() {
			portable = true

			break
		}
	}

	names := make([]string, len(keys))
	for i, key := range keys {
		names[i] = key.String()
	}

	if portable {
		return fmt.Errorf("unknown analyzer configuration keys in %s: %s", path, strings.Join(names, ", "))
	}

	for _, name := range names {
		slog.Warn("Ignoring unknown analyzer configuration key", "key", name, "path", path)
	}

	return nil
}

func (c *TomlConfig) HasAnnotationRecovery() bool {
	if c == nil {
		return false
	}

	for _, rule := range c.Rules {
		if rule.EvaluateRule && rule.Recovery != nil {
			return true
		}
	}

	return false
}

// Validate checks the entity types of rule_matched_entity_total and the recovery contract. CEL expressions are
// compiled separately; stages and processing strategies remain validated at evaluation/publication time.
func (c *TomlConfig) Validate() error {
	if err := validateMetricEntityTypes(c.RuleMatchedEntityTypes); err != nil {
		return err
	}

	keys := make(map[string]string)

	for _, rule := range c.Rules {
		if rule.Recovery == nil {
			continue
		}

		if err := rule.Recovery.validate(); err != nil {
			return fmt.Errorf("rule %q: %w", rule.Name, err)
		}

		key := rule.Recovery.AnnotationKey
		if previous, exists := keys[key]; exists {
			return fmt.Errorf("rules %q and %q share recovery.annotation_key %q", previous, rule.Name, key)
		}

		keys[key] = rule.Name
	}

	return nil
}

func (r *RecoveryMapping) validate() error {
	r.AnnotationKey = strings.TrimSpace(r.AnnotationKey)
	if !strings.Contains(r.AnnotationKey, "/") || len(validation.IsQualifiedName(r.AnnotationKey)) != 0 {
		return fmt.Errorf("recovery.annotation_key must be a qualified Kubernetes annotation key")
	}

	switch r.Scope {
	case RecoveryScopeNode:
		if len(r.EntityTypes) != 0 {
			return fmt.Errorf("node recovery must not configure entity_types")
		}
	case RecoveryScopeEntity:
		if len(r.EntityTypes) == 0 {
			return fmt.Errorf("entity recovery requires entity_types")
		}
	default:
		return fmt.Errorf("recovery.scope must be node or entity")
	}

	return validateEntityTypes(r.EntityTypes)
}

func validateEntityTypes(entityTypes []string) error {
	seen := make(map[string]bool)
	for _, entityType := range entityTypes {
		if strings.TrimSpace(entityType) == "" || seen[entityType] {
			return fmt.Errorf("recovery.entity_types must be non-empty and unique")
		}

		seen[entityType] = true
	}

	return nil
}
