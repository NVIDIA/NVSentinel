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
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	nodefields "github.com/nvidia/nvsentinel/commons/pkg/nodecache"
	"github.com/nvidia/nvsentinel/commons/pkg/ruleset"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/config"
)

const (
	// nodeGroupsKey is the configuration key of the node groups.
	nodeGroupsKey = "nodeGroups"
	// outcomeKey is the one outcome key of a node group. The key of the cluster breaker has
	// the same name.
	outcomeKey = "circuitBreaker"
	// unplacedKey is the configuration key of the fallback breaker.
	unplacedKey = "unplacedCircuitBreaker"

	// defaultUnplacedMaxNodes is the window bound of the fallback breaker when the key is
	// omitted. It is the smallest valid value (ADR-073).
	defaultUnplacedMaxNodes = 2

	// sharedKeyPrefix is the prefix that the shared validation gives each error.
	sharedKeyPrefix = "ruleSets["
	// sharedDuplicateText is the text before the key of the first entry in the error of
	// the shared validation for a name that two entries have.
	sharedDuplicateText = "same name as "
)

// entry lets the shared rule set validation read a node group.
type entry struct {
	group config.NodeGroup
}

// entriesOf returns the node groups as entries of the shared rule set package, in the
// order of the configuration.
func entriesOf(groups []config.NodeGroup) []entry {
	entries := make([]entry, 0, len(groups))
	for _, g := range groups {
		entries = append(entries, entry{group: g})
	}

	return entries
}

func (e entry) Common() ruleset.RuleSet { return e.group.RuleSet }

// Outcome returns a nil interface for an omitted circuitBreaker key, so that the shared
// validation reports a missing outcome.
func (e entry) Outcome() (ruleset.Outcome, bool) {
	if e.group.CircuitBreaker == nil {
		return nil, false
	}

	return limitsOutcome{limits: *e.group.CircuitBreaker}, true
}

// limitsOutcome is the circuitBreaker key of a node group.
type limitsOutcome struct {
	limits config.CircuitBreaker
}

// Stopped is always false: a node group has no stop outcome.
func (limitsOutcome) Stopped() bool { return false }

// Validate applies the checks of the cluster breaker to the limits of a group, and then
// the checks that apply only to a group. The checks of the cluster breaker include the
// check that one bound or more is positive. They report the first problem that they find;
// the checks that apply only to a group report each problem.
func (o limitsOutcome) Validate() error {
	var problems []string

	limits, err := Limits(o.limits)

	switch {
	case o.limits.Duration == "":
		problems = append(problems, "duration is required")
	case err != nil:
		problems = append(problems, err.Error())
	default:
		if err := limits.ValidateLimits(); err != nil {
			problems = append(problems, err.Error())
		}
	}

	for _, err := range validateBoundsOfOne(o.limits) {
		problems = append(problems, err.Error())
	}

	// A standing bound has no cap in a node group, so a percentage above 100 never trips.
	if o.limits.MaxCordonedPercentage > 100 {
		problems = append(problems, fmt.Sprintf("maxCordonedPercentage must not be more than 100 in a node group, got %d",
			o.limits.MaxCordonedPercentage))
	}

	if len(problems) == 0 {
		return nil
	}

	// The shared validation puts the name of the group before the first line only, so the
	// problems of one group are one line.
	return fmt.Errorf("%s: %s", outcomeKey, strings.Join(problems, "; "))
}

// validateBoundsOfOne rejects an absolute bound of 1. Such a bound trips at the first
// quarantine, and a trip stops the event stream for all nodes.
func validateBoundsOfOne(limits config.CircuitBreaker) []error {
	var errs []error

	if limits.MaxNodes == 1 {
		errs = append(errs, errors.New("maxNodes must not be 1 when nodeGroups are set: "+
			"the first quarantine would trip the breaker"))
	}

	if limits.MaxCordonedNodes == 1 {
		errs = append(errs, errors.New("maxCordonedNodes must not be 1 when nodeGroups are set: "+
			"the first quarantine would trip the breaker"))
	}

	return errs
}

// renamedKeyError shows the errors of the shared validation with the nodeGroups key. The
// shared validation names each entry with the ruleSets key of node-drainer and
// fault-remediation. errors.Is still finds the errors of the shared package.
type renamedKeyError struct {
	err error
}

func (e renamedKeyError) Error() string {
	lines := strings.Split(e.err.Error(), "\n")
	for i, line := range lines {
		// Only a line of the shared validation starts with its key. The other lines are
		// the source of an expression of the operator, and they stay as they are.
		if rest, ok := strings.CutPrefix(line, sharedKeyPrefix); ok {
			lines[i] = nodeGroupsKey + "[" + renameDuplicateEntry(rest)
		}
	}

	return strings.Join(lines, "\n")
}

// renameDuplicateEntry shows the entry at the end of a duplicate name error with the
// nodeGroups key. The shared validation ends that error with the key and the index of the
// first entry that has the name. A line that does not end in that form stays as it is.
func renameDuplicateEntry(line string) string {
	at := strings.LastIndex(line, sharedDuplicateText+sharedKeyPrefix)
	if at < 0 {
		return line
	}

	index, isEntry := strings.CutSuffix(line[at+len(sharedDuplicateText+sharedKeyPrefix):], "]")
	if !isEntry || index == "" || strings.Trim(index, "0123456789") != "" {
		return line
	}

	return line[:at] + sharedDuplicateText + nodeGroupsKey + "[" + index + "]"
}

func (e renamedKeyError) Unwrap() error { return e.err }

// Validate checks the node groups without a cluster. It checks disabled groups too, so
// that a group that is turned on later is valid. It returns the problems of every group,
// and not only of the first group that has one.
//
// The shared rule set validation checks the name, the match, each expression, and the
// outcome. The checks here are the ones that apply only to a node group.
func Validate(groups []config.NodeGroup) error {
	var errs []error

	if err := ruleset.Validate(entriesOf(groups), outcomeKey, nil); err != nil {
		errs = append(errs, renamedKeyError{err: err})
	}

	for i, g := range groups {
		prefix := groupPrefix(i, g.Name)

		if g.Name == DefaultGroup || g.Name == UnplacedGroup {
			errs = append(errs, fmt.Errorf("%s.name: the name %q is reserved for a breaker that has no node group",
				prefix, g.Name))
		}

		errs = append(errs, validateRules(prefix, "all", g.Match.All)...)
		errs = append(errs, validateRules(prefix, "any", g.Match.Any)...)
	}

	return errors.Join(errs...)
}

func groupPrefix(index int, name string) string {
	if name == "" {
		return fmt.Sprintf("%s[%d]", nodeGroupsKey, index)
	}

	return fmt.Sprintf("%s[%d] %q", nodeGroupsKey, index, name)
}

// validateRules applies the checks that a node group adds to each rule. The shared
// validation reports a rule that does not compile, so such a rule is skipped here.
func validateRules(prefix, list string, rules []ruleset.Rule) []error {
	var errs []error

	for i, rule := range rules {
		rulePrefix := fmt.Sprintf("%s.match.%s[%d]", prefix, list, i)

		// The shared validation reports a kind that it does not know.
		if rule.Kind == ruleset.KindHealthEvent {
			errs = append(errs, fmt.Errorf("%s.kind: a node group accepts only %s rules, got %q",
				rulePrefix, ruleset.KindNode, rule.Kind))
		}

		if rule.Kind != ruleset.KindNode {
			continue
		}

		errs = append(errs, validateNodeReads(rulePrefix, rule.Expression)...)
	}

	return errs
}

// validateNodeReads rejects a rule that cannot be evaluated on a cached node, and a rule
// that fails on a node that does not have a key.
//
// The node cache of fault-quarantine does not keep the status. A rule that reads the
// status, or that uses the node as a whole, would give an error on every node, or it would
// never match. A rule that reads a label or an annotation with no test for the key gives
// an error on each node that does not have the key. The test must protect the read, as
// unguardedKeys describes.
//
// The check is only for labels and annotations. It does not find a read of a different
// optional field, such as node.spec.taints, which fails on a node that does not have the
// field. A rule must test such a field with has() before it reads the field.
func validateNodeReads(prefix, expression string) []error {
	keys := nodefields.NewPruningKeys()

	effect := keys.AddNodeExpression(expression)
	if effect.ParseError != nil {
		return nil
	}

	if effect.Incomplete {
		return []error{fmt.Errorf("%s.expression: the rule uses the node as a whole; "+
			"read the fields of node.metadata or node.spec, and test an optional field with has()", prefix)}
	}

	var errs []error

	if effect.ReadsStatus {
		errs = append(errs, fmt.Errorf("%s.expression: the rule reads the status of the node, "+
			"which the node cache does not keep; read node.metadata or node.spec, "+
			"and test an optional field with has()", prefix))
	}

	// The expression parsed above, so an error here is not a rule that does not compile.
	// A rule that this check cannot read is not checked, so it is an error.
	unguarded, err := unguardedKeys(expression)
	if err != nil {
		return append(errs, fmt.Errorf("%s.expression: cannot check the label and annotation reads: %w", prefix, err))
	}

	for _, read := range unguarded {
		if read.computed {
			errs = append(errs, fmt.Errorf("%s.expression: the rule reads %s with a key that is not a string literal, "+
				"so the read cannot be checked; use a literal key", prefix, read.article()))

			continue
		}

		errs = append(errs, fmt.Errorf(
			"%s.expression: the rule reads the %s %q, and no test for the key protects the read; "+
				"put '%q in node.metadata.%s &&' before the read",
			prefix, read.kind(), read.key, read.key, read.field))
	}

	return errs
}

// ValidateConfig checks the configuration of the node groups, of the fallback breaker, and
// the rules that the cluster breaker gets when node groups are set. With no node groups it
// checks nothing: a configuration with no node groups stays valid.
//
// breakerEnabled is false when the circuit breaker is turned off. No breaker then reads
// the limits of the cluster breaker, so the rules for it do not apply. The node groups and
// the keys of the fallback breaker are still checked, so that the caller can reject a
// configuration that is not valid before the breaker is turned on. The rule for the
// standing bound of a node group is a rule for the group, so it is checked too.
func ValidateConfig(cfg config.TomlConfig, breakerEnabled bool) error {
	if len(cfg.NodeGroups) == 0 {
		return nil
	}

	errs := []error{Validate(cfg.NodeGroups)}
	errs = append(errs, validateUnplaced(cfg.UnplacedCircuitBreaker)...)
	errs = append(errs, validateGroupStandingBounds(cfg)...)

	if breakerEnabled {
		errs = append(errs, validateClusterBreaker(cfg)...)
		errs = append(errs, validateInheritedWindow(cfg)...)
	}

	return errors.Join(errs...)
}

// validateUnplaced checks the keys of the fallback breaker that are set.
func validateUnplaced(unplaced *config.UnplacedCircuitBreaker) []error {
	if unplaced == nil {
		return nil
	}

	var errs []error

	if unplaced.MaxNodes != nil && *unplaced.MaxNodes < defaultUnplacedMaxNodes {
		errs = append(errs, fmt.Errorf("%s: maxNodes must be %d or more, got %d: the fallback breaker is always on, "+
			"and a bound of 1 trips at the first quarantine", unplacedKey, defaultUnplacedMaxNodes, *unplaced.MaxNodes))
	}

	if unplaced.MaxCordonedNodes < 0 || unplaced.MaxCordonedNodes == 1 {
		errs = append(errs, fmt.Errorf("%s: maxCordonedNodes must be 0, which turns it off, or 2 or more, got %d",
			unplacedKey, unplaced.MaxCordonedNodes))
	}

	if unplaced.Duration != "" {
		window, err := time.ParseDuration(unplaced.Duration)

		switch {
		case err != nil:
			errs = append(errs, fmt.Errorf("%s: invalid duration %q: %w", unplacedKey, unplaced.Duration, err))
		case window <= 0:
			errs = append(errs, fmt.Errorf("%s: duration must be positive, got %q", unplacedKey, unplaced.Duration))
		}
	}

	return errs
}

// validateInheritedWindow checks the window of the fallback breaker when it has no duration
// of its own. Its window is then the window of the cluster breaker.
func validateInheritedWindow(cfg config.TomlConfig) []error {
	if cfg.UnplacedCircuitBreaker != nil && cfg.UnplacedCircuitBreaker.Duration != "" {
		return nil
	}

	limits, err := UnplacedLimits(cfg)
	if err != nil || limits.Window <= 0 {
		return []error{fmt.Errorf("%s: with no duration, the fallback breaker has the duration of the cluster "+
			"breaker, which must be a positive duration, got %q", unplacedKey, cfg.CircuitBreaker.Duration)}
	}

	return nil
}

// validateClusterBreaker checks the rules that the cluster breaker gets when node groups
// are set. With node groups, it is possible that no node of the cluster breaker matches the
// managed node label. Its percentage bounds then do not apply, so it needs absolute bounds.
func validateClusterBreaker(cfg config.TomlConfig) []error {
	cluster := cfg.CircuitBreaker

	var errs []error

	if cluster.MaxNodes <= 0 {
		errs = append(errs, fmt.Errorf("%s: when nodeGroups are set, the cluster breaker requires a positive "+
			"maxNodes, so that it keeps a window bound; set maxNodes", outcomeKey))
	}

	if cluster.MaxCordonedPercentage > 0 && cluster.MaxCordonedNodes <= 0 {
		errs = append(errs, fmt.Errorf("%s: when nodeGroups are set, a positive maxCordonedPercentage requires a "+
			"positive maxCordonedNodes, so that the cluster breaker keeps a standing bound; set maxCordonedNodes",
			outcomeKey))
	}

	for _, err := range validateBoundsOfOne(cluster) {
		errs = append(errs, fmt.Errorf("%s: %w", outcomeKey, err))
	}

	return errs
}

// validateGroupStandingBounds checks that each enabled node group has a standing bound
// when the cluster breaker has one. ADR-073: a node in a group is not counted in the
// standing bound of the cluster breaker.
func validateGroupStandingBounds(cfg config.TomlConfig) []error {
	if !hasStandingBound(cfg.CircuitBreaker) {
		return nil
	}

	var errs []error

	for i, g := range cfg.NodeGroups {
		if !g.IsEnabled() || g.CircuitBreaker == nil || hasStandingBound(*g.CircuitBreaker) {
			continue
		}

		errs = append(errs, fmt.Errorf("%s: %s: the cluster breaker has a standing bound, so each enabled node "+
			"group requires a positive maxCordonedPercentage or maxCordonedNodes", groupPrefix(i, g.Name), outcomeKey))
	}

	return errs
}

func hasStandingBound(limits config.CircuitBreaker) bool {
	return limits.MaxCordonedNodes > 0 || limits.MaxCordonedPercentage > 0
}

// Warnings returns the problems of the configuration that are not errors.
func Warnings(cfg config.TomlConfig) []string {
	if len(cfg.NodeGroups) == 0 {
		if cfg.UnplacedCircuitBreaker != nil {
			return []string{unplacedKey + " is ignored: the fallback breaker is used only when nodeGroups are set"}
		}

		return nil
	}

	unplacedStanding := cfg.UnplacedCircuitBreaker != nil && cfg.UnplacedCircuitBreaker.MaxCordonedNodes > 0

	if hasStandingBound(cfg.CircuitBreaker) && !unplacedStanding {
		return []string{"the cluster breaker has a standing bound and the fallback breaker has none: only the window " +
			"bound limits the nodes with a placement error; set " + unplacedKey + ".maxCordonedNodes for a standing bound"}
	}

	return nil
}

// CheckKeySpellings reports a key of the node group configuration that has more than one
// spelling, such as nodeGroups and NodeGroups, or maxNodes and MAXNODES in one table. The
// decoder reads a key whose name differs only in case into the same field. With two
// spellings it keeps one of them, with no report, so a node group can be lost, or a limit
// can have the value of a spelling that the operator did not intend.
//
// It checks the two root keys and each key under them. The keys of each node group have the
// same path, so each node group must use the same spelling of a key.
//
// keys is the list of the keys of the configuration, each as its path. K is a key type
// that is a slice of strings, such as toml.Key. nodeGroupsSet says whether the
// configuration has node groups. With no node groups, the fallback breaker is not used, so
// the spellings of its key are not checked.
func CheckKeySpellings[K ~[]string](keys []K, nodeGroupsSet bool) error {
	roots := []string{nodeGroupsKey}
	if nodeGroupsSet {
		roots = append(roots, unplacedKey)
	}

	seen := keySpellings{byPath: map[string][]string{}}

	for _, key := range keys {
		if len(key) == 0 || !slices.ContainsFunc(roots, func(root string) bool {
			return strings.EqualFold(key[0], root)
		}) {
			continue
		}

		// The list of keys does not have each table as a key of its own. A dotted key, and
		// the header of a table in a table, name a table only as a part of their path. So
		// each part of the path is a key that has a spelling.
		for end := 1; end <= len(key); end++ {
			seen.add(key[:end])
		}
	}

	var errs []error

	for _, path := range seen.written {
		if names := seen.byPath[strings.ToLower(path)]; len(names) > 1 {
			errs = append(errs, fmt.Errorf("%s: the key has the spellings %q; use one spelling", path, names))
		}
	}

	return errors.Join(errs...)
}

// keySpellings has the spellings of the keys of a configuration.
type keySpellings struct {
	// byPath has the spellings of the last name of each path, by the path in lower case.
	byPath map[string][]string
	// written has each path as the configuration writes it first, in the order of the
	// configuration.
	written []string
}

// add records the spelling of the last name of the path of a key.
func (s *keySpellings) add(key []string) {
	path := strings.Join(key, ".")
	folded := strings.ToLower(path)
	name := key[len(key)-1]

	if _, known := s.byPath[folded]; !known {
		s.written = append(s.written, path)
	}

	if !slices.Contains(s.byPath[folded], name) {
		s.byPath[folded] = append(s.byPath[folded], name)
	}
}

// CheckUndecoded reports the configuration keys under nodeGroups and under
// unplacedCircuitBreaker that the configuration type did not decode. The decoder drops
// such a key with no report. Examples are the outcome key of a different component, such
// as drain, and a field with a wrong spelling, which leaves its bound off.
//
// undecoded is the list of keys that the decoder did not use, each as its path. K is a key
// type that is a slice of strings, such as toml.Key. nodeGroupsSet says whether the
// configuration has node groups. With no node groups, the fallback breaker is not used, so
// the keys under its key are not checked.
//
// Each other key is ignored: old and new versions run at the same time during an upgrade,
// and a check of every key would reject configuration that this version does not know.
func CheckUndecoded[K ~[]string](undecoded []K, nodeGroupsSet bool) error {
	var unknown [][]string

	for _, key := range undecoded {
		if len(key) < 2 {
			continue
		}

		if strings.EqualFold(key[0], nodeGroupsKey) || (nodeGroupsSet && strings.EqualFold(key[0], unplacedKey)) {
			unknown = append(unknown, key)
		}
	}

	var errs []error

	seen := map[string]struct{}{}

	for _, key := range unknown {
		if hasUndecodedParent(key, unknown) {
			continue
		}

		text := strings.Join(key, ".")
		if _, ok := seen[text]; ok {
			continue
		}

		seen[text] = struct{}{}

		errs = append(errs, unknownKeyError(key, text))
	}

	return errors.Join(errs...)
}

// unknownKeyError returns the error for a key that the decoder did not use. text is the
// path of the key.
func unknownKeyError(key []string, text string) error {
	if strings.EqualFold(key[0], unplacedKey) {
		return fmt.Errorf("%s: unknown key of the fallback breaker "+
			"(its keys are maxNodes, maxCordonedNodes, and duration)", text)
	}

	if len(key) > 2 { // a key under a key of the node group
		return fmt.Errorf("%s: unknown node group key", text)
	}

	return fmt.Errorf("%s: unknown node group key (the outcome key of a node group is %q)", text, outcomeKey)
}

// hasUndecodedParent reports whether a shorter key in unknown is a prefix of key. The
// decoder lists a table that it did not decode and also each key in it.
func hasUndecodedParent(key []string, unknown [][]string) bool {
	for _, other := range unknown {
		if len(other) >= len(key) {
			continue
		}

		isPrefix := true

		for i := range other {
			if key[i] != other[i] {
				isPrefix = false

				break
			}
		}

		if isPrefix {
			return true
		}
	}

	return false
}
