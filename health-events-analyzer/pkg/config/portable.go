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

package config

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"cel.dev/cel-go/cel"
	"cel.dev/cel-go/common/ast"
	"cel.dev/cel-go/common/operators"

	"github.com/nvidia/nvsentinel/commons/pkg/celevent"
	protos "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/health-events-analyzer/pkg/celquery"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	"github.com/nvidia/nvsentinel/store-client/pkg/query"
)

// The aggregates of a portable rule (ADR-066, "Aggregate primitives").
const (
	AggregateCount    = "count"
	AggregateDistinct = "distinct"
	AggregateBursts   = "bursts"
	AggregateSolo     = "solo"
)

// The results of the aggregates, which match reads.
const (
	resultCount         = "count"
	resultDistinct      = "distinct"
	resultBursts        = "bursts"
	resultLatestTargets = "latestTargets"
	resultSoloGroups    = "soloGroups"
)

var aggregateResults = map[string][]string{
	AggregateCount:    {resultCount},
	AggregateDistinct: {resultDistinct},
	AggregateBursts:   {resultBursts, resultLatestTargets},
	AggregateSolo:     {resultSoloGroups},
}

// HistoryConfig is the [rules.history] table of a portable rule: the window, the filter over the stored events,
// and the aggregate with its parameters.
type HistoryConfig struct {
	Window    string `toml:"window"`
	Filter    string `toml:"filter"`
	Aggregate string `toml:"aggregate"`
	// distinct
	Keys []string `toml:"keys"`
	// bursts
	Gap             string   `toml:"gap"`
	StickyCodes     []string `toml:"sticky_codes"`
	StickyWindow    string   `toml:"sticky_window"`
	SplitStickyRuns bool     `toml:"split_sticky_runs"`
	Target          string   `toml:"target"`
	// solo
	GroupBy  string `toml:"group_by"`
	Others   string `toml:"others"`
	StateKey string `toml:"state_key"`
	Active   string `toml:"active"`
}

// Results are the results of the aggregate of a portable rule, by the name that match reads.
type Results map[string]int64

// portableRule is a compiled portable rule.
type portableRule struct {
	// gate holds the top-level && terms of match that read only event. It is nil when match has none.
	gate    cel.Program
	match   cel.Program
	history *history // nil for a rule that decides on the trigger alone
}

// history is a compiled [rules.history] table.
type history struct {
	window    time.Duration
	filter    *celquery.Filter // nil when the rule has no filter
	aggregate string

	keys []datastore.HistoryKey

	bursts datastore.BurstsQuery
	target *celquery.Filter

	groupBy  datastore.HistoryKey
	others   *celquery.Filter
	stateKey datastore.HistoryKey
	active   *celquery.Filter
}

// IsPortable reports whether the rule is a portable rule: match, and an optional [rules.history].
func (r HealthEventsAnalyzerRule) IsPortable() bool {
	return strings.TrimSpace(r.Match) != "" || r.History != nil
}

// HasHistory reports whether a portable rule reads the history, so that it runs a query.
func (r HealthEventsAnalyzerRule) HasHistory() bool {
	return r.portable != nil && r.portable.history != nil
}

// Trigger is the incoming health event as the expressions of a portable rule read it. Build it once for each
// event, and pass it to Gate and Matches of every rule. The expressions only read it, so the rules can share it.
type Trigger struct {
	event map[string]any
}

// NewTrigger builds the Trigger of event.
func NewTrigger(event *protos.HealthEvent) Trigger {
	return Trigger{event: celevent.BuildEventMap(event)}
}

// Gate evaluates the terms of match that read only the trigger. A false gate means that match is false whatever
// the history holds, so the rule runs no query. An error means no match.
func (r HealthEventsAnalyzerRule) Gate(trigger Trigger) (bool, error) {
	if r.portable == nil {
		return false, fmt.Errorf("rule %q is not a compiled portable rule", r.Name)
	}

	if r.portable.gate == nil {
		return true, nil
	}

	return evalBool(r.portable.gate, map[string]any{celquery.TriggerVar: trigger.event})
}

// Matches evaluates match on the trigger and the results of the aggregate. An error means no match.
func (r HealthEventsAnalyzerRule) Matches(trigger Trigger, results Results) (bool, error) {
	if r.portable == nil {
		return false, fmt.Errorf("rule %q is not a compiled portable rule", r.Name)
	}

	vars := map[string]any{celquery.TriggerVar: trigger.event}
	for name, value := range results {
		vars[name] = value
	}

	return evalBool(r.portable.match, vars)
}

// QueryHistory runs the aggregate of a portable rule for the trigger. The window ends at the trigger's
// generatedTimestamp. recordID is the record ID of the trigger, which solo leaves out of its look-up. boundary,
// when it is not nil, is the history boundary of an annotation recovery. It bounds the events that the filter
// selects, but not the look-up of solo, as for a stage rule.
func (r HealthEventsAnalyzerRule) QueryHistory(ctx context.Context, store datastore.HealthEventStore,
	event *protos.HealthEvent, recordID string, boundary query.Condition,
) (Results, error) {
	if !r.HasHistory() {
		return Results{}, nil
	}

	h := r.portable.history
	to := event.GetGeneratedTimestamp().AsTime()
	q := datastore.HealthEventHistoryQuery{
		NodeName: event.GetNodeName(), From: to.Add(-h.window), To: to, TriggerID: recordID,
	}

	q.Condition = h.condition(event, boundary)

	switch h.aggregate {
	case AggregateCount:
		n, err := store.CountHealthEvents(ctx, q)

		return Results{resultCount: n}, err
	case AggregateDistinct:
		n, err := store.CountDistinctHealthEvents(ctx, q, h.keys)

		return Results{resultDistinct: n}, err
	case AggregateBursts:
		b := h.bursts
		if h.target != nil {
			b.Target = h.target.Bind(event)
		}

		res, err := store.CountHealthEventBursts(ctx, q, b)

		return Results{resultBursts: res.Bursts, resultLatestTargets: res.LatestTargets}, err
	case AggregateSolo:
		n, err := store.CountSoloGroups(ctx, q, datastore.SoloQuery{
			GroupBy:  h.groupBy,
			Others:   func(group string) query.Condition { return h.others.BindGroup(event, group) },
			StateKey: h.stateKey,
			Active:   h.active.Bind(event),
		})

		return Results{resultSoloGroups: n}, err
	}

	return nil, fmt.Errorf("rule %q: unknown aggregate %q", r.Name, h.aggregate)
}

// condition is the filter of the history bound to the trigger, and the recovery boundary when there is one. It is
// nil when neither is set.
func (h *history) condition(event *protos.HealthEvent, boundary query.Condition) query.Condition {
	var filter query.Condition
	if h.filter != nil {
		filter = h.filter.Bind(event)
	}

	switch {
	case boundary == nil:
		return filter
	case filter == nil:
		return boundary
	}

	return query.And(filter, boundary)
}

func evalBool(program cel.Program, vars map[string]any) (bool, error) {
	out, _, err := program.Eval(vars)
	if err != nil {
		return false, fmt.Errorf("evaluation failed: %w", err)
	}

	b, ok := out.Value().(bool)
	if !ok {
		return false, fmt.Errorf("expression returned %s, not a boolean", out.Type())
	}

	return b, nil
}

// compilePortable checks and compiles a portable rule. A stage rule is left alone.
func (r *HealthEventsAnalyzerRule) compilePortable() error {
	r.portable = nil

	if !r.IsPortable() {
		return nil
	}

	if err := r.checkForm(); err != nil {
		return err
	}

	var (
		h       *history
		results []string
		err     error
	)

	if r.History != nil {
		if h, err = compileHistory(*r.History); err != nil {
			return fmt.Errorf("history: %w", err)
		}

		results = aggregateResults[h.aggregate]
	}

	gate, match, err := compileMatch(r.Match, results)
	if err != nil {
		return fmt.Errorf("match: %w", err)
	}

	r.portable = &portableRule{gate: gate, match: match, history: h}

	return nil
}

// checkForm reports a rule that mixes the stage and portable forms.
func (r HealthEventsAnalyzerRule) checkForm() error {
	switch {
	case len(r.Stage) > 0:
		return errors.New("a rule has either stage or match, not both")
	case strings.TrimSpace(r.When) != "":
		return errors.New("a portable rule has no when; match gives its trigger condition")
	case strings.TrimSpace(r.Match) == "":
		return errors.New("[rules.history] needs match")
	}

	return nil
}

// compileMatch compiles match, where results are the results of the aggregate, and the gate from its top-level
// && terms that read only event. A reference to a result of another aggregate fails to compile.
func compileMatch(expression string, results []string) (gate, match cel.Program, err error) {
	opts := append(celevent.EnvOptions(),
		cel.Variable(celquery.TriggerVar, celevent.EventType), cel.EnableMacroCallTracking())
	for _, name := range results {
		opts = append(opts, cel.Variable(name, cel.IntType))
	}

	env, err := cel.NewEnv(opts...)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create CEL environment: %w", err)
	}

	checked, issues := env.Compile(expression)
	if issues != nil && issues.Err() != nil {
		return nil, nil, fmt.Errorf("CEL compilation failed: %w", issues.Err())
	}

	if t := checked.OutputType(); t != cel.BoolType {
		return nil, nil, fmt.Errorf("match must return boolean, got %v", t)
	}

	if match, err = env.Program(checked); err != nil {
		return nil, nil, fmt.Errorf("failed to create CEL program: %w", err)
	}

	if gate, err = compileGate(env, checked, results); err != nil {
		return nil, nil, fmt.Errorf("gate: %w", err)
	}

	return gate, match, nil
}

// compileGate compiles the top-level && terms of match that read no aggregate result, or returns nil when there
// are none.
func compileGate(env *cel.Env, checked *cel.Ast, results []string) (cel.Program, error) {
	info := checked.NativeRep().SourceInfo()

	var terms []string

	for _, term := range andTerms(checked.NativeRep().Expr()) {
		if readsAny(term, results) {
			continue
		}

		text, err := cel.ExprToString(term, info)
		if err != nil {
			return nil, err
		}

		terms = append(terms, "("+text+")")
	}

	if len(terms) == 0 {
		return nil, nil
	}

	gate, issues := env.Compile(strings.Join(terms, " && "))
	if issues != nil && issues.Err() != nil {
		return nil, issues.Err()
	}

	return env.Program(gate)
}

// andTerms returns the terms of the top-level && of e, or e itself.
func andTerms(e ast.Expr) []ast.Expr {
	if e.Kind() != ast.CallKind || e.AsCall().FunctionName() != operators.LogicalAnd {
		return []ast.Expr{e}
	}

	var terms []ast.Expr
	for _, arg := range e.AsCall().Args() {
		terms = append(terms, andTerms(arg)...)
	}

	return terms
}

// readsAny reports whether e reads one of the variables names.
func readsAny(e ast.Expr, names []string) bool {
	found := false

	ast.PostOrderVisit(e, ast.NewExprVisitor(func(sub ast.Expr) {
		if sub.Kind() == ast.IdentKind && slices.Contains(names, sub.AsIdent()) {
			found = true
		}
	}))

	return found
}

// minDuration is the shortest gap and sticky window of bursts, which compares whole seconds.
const minDuration = time.Second

func compileHistory(c HistoryConfig) (*history, error) {
	window, err := parseDuration("window", c.Window, minDuration)
	if err != nil {
		return nil, err
	}

	h := &history{window: window, aggregate: c.Aggregate}

	if strings.TrimSpace(c.Filter) != "" {
		if h.filter, err = celquery.Compile(c.Filter); err != nil {
			return nil, fmt.Errorf("filter: %w", err)
		}
	}

	if err := c.checkParameters(); err != nil {
		return nil, err
	}

	switch c.Aggregate {
	case AggregateCount:
		return h, nil
	case AggregateDistinct:
		return h, compileDistinct(c, h)
	case AggregateBursts:
		return h, compileBursts(c, h)
	case AggregateSolo:
		return h, compileSolo(c, h)
	}

	return nil, fmt.Errorf("aggregate %q: use count, distinct, bursts or solo", c.Aggregate)
}

// checkParameters reports a parameter that the aggregate does not take, which is most likely a mistake.
func (c HistoryConfig) checkParameters() error {
	set := []struct {
		name, aggregate string
		set             bool
	}{
		{"keys", AggregateDistinct, len(c.Keys) > 0},
		{"gap", AggregateBursts, c.Gap != ""},
		{"sticky_codes", AggregateBursts, len(c.StickyCodes) > 0},
		{"sticky_window", AggregateBursts, c.StickyWindow != ""},
		{"split_sticky_runs", AggregateBursts, c.SplitStickyRuns},
		{"target", AggregateBursts, c.Target != ""},
		{"group_by", AggregateSolo, c.GroupBy != ""},
		{"others", AggregateSolo, c.Others != ""},
		{"state_key", AggregateSolo, c.StateKey != ""},
		{"active", AggregateSolo, c.Active != ""},
	}

	for _, p := range set {
		if p.set && p.aggregate != c.Aggregate {
			return fmt.Errorf("%s is not a parameter of aggregate %q", p.name, c.Aggregate)
		}
	}

	return nil
}

func compileDistinct(c HistoryConfig, h *history) error {
	if len(c.Keys) < 1 || len(c.Keys) > 2 {
		return errors.New("distinct needs one or two keys")
	}

	for _, expression := range c.Keys {
		key, err := celquery.CompileKey(expression)
		if err != nil {
			return fmt.Errorf("keys: %w", err)
		}

		h.keys = append(h.keys, key)
	}

	return nil
}

func compileBursts(c HistoryConfig, h *history) error {
	gap, err := parseDuration("gap", c.Gap, minDuration)
	if err != nil {
		return err
	}

	h.bursts = datastore.BurstsQuery{Gap: gap, StickyCodes: c.StickyCodes, SplitStickyRuns: c.SplitStickyRuns}

	if len(c.StickyCodes) > 0 {
		if h.bursts.StickyWindow, err = parseDuration("sticky_window", c.StickyWindow, minDuration); err != nil {
			return err
		}
	} else if c.StickyWindow != "" || c.SplitStickyRuns {
		return errors.New("sticky_window and split_sticky_runs need sticky_codes")
	}

	if strings.TrimSpace(c.Target) != "" {
		if h.target, err = celquery.Compile(c.Target); err != nil {
			return fmt.Errorf("target: %w", err)
		}
	}

	return nil
}

func compileSolo(c HistoryConfig, h *history) error {
	var err error

	if h.groupBy, err = compileRequiredKey("group_by", c.GroupBy); err != nil {
		return err
	}

	if h.stateKey, err = compileRequiredKey("state_key", c.StateKey); err != nil {
		return err
	}

	if strings.TrimSpace(c.Others) == "" || strings.TrimSpace(c.Active) == "" {
		return errors.New("solo needs others and active")
	}

	if h.others, err = celquery.CompileOthers(c.Others); err != nil {
		return fmt.Errorf("others: %w", err)
	}

	if h.active, err = celquery.Compile(c.Active); err != nil {
		return fmt.Errorf("active: %w", err)
	}

	return nil
}

func compileRequiredKey(name, expression string) (datastore.HistoryKey, error) {
	if strings.TrimSpace(expression) == "" {
		return datastore.HistoryKey{}, fmt.Errorf("solo needs %s", name)
	}

	key, err := celquery.CompileKey(expression)
	if err != nil {
		return datastore.HistoryKey{}, fmt.Errorf("%s: %w", name, err)
	}

	return key, nil
}

func parseDuration(name, value string, least time.Duration) (time.Duration, error) {
	d, err := time.ParseDuration(strings.TrimSpace(value))
	if err != nil {
		return 0, fmt.Errorf("%s %q: %w", name, value, err)
	}

	if d < least {
		return 0, fmt.Errorf("%s must be at least %s, got %s", name, least, d)
	}

	return d, nil
}

// RequirePortable reports the first enabled rule that is a stage rule. A datastore other than MongoDB runs only
// portable rules, so the analyzer does not start there with a stage rule.
func (c *TomlConfig) RequirePortable() error {
	if stage := c.StageRules(); len(stage) > 0 {
		return fmt.Errorf("rule %q is a stage rule; give it match and [rules.history]", stage[0])
	}

	return nil
}

// StageRules returns the names of the enabled stage rules, in configuration order. Stage rules are deprecated.
func (c *TomlConfig) StageRules() []string {
	var names []string

	for _, rule := range c.Rules {
		if rule.EvaluateRule && !rule.IsPortable() {
			names = append(names, rule.Name)
		}
	}

	return names
}

// AllPortable reports whether the configuration has rules and every one is a portable rule.
func (c *TomlConfig) AllPortable() bool {
	for _, rule := range c.Rules {
		if !rule.IsPortable() {
			return false
		}
	}

	return len(c.Rules) > 0
}
