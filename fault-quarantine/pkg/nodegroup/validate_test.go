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
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/commons/pkg/configmanager"
	"github.com/nvidia/nvsentinel/commons/pkg/ruleset"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/config"
)

const lpuRule = `"example.com/accelerator" in node.metadata.labels && ` +
	`node.metadata.labels["example.com/accelerator"] == "lpu"`

func nodeRules(expressions ...string) []ruleset.Rule {
	rules := make([]ruleset.Rule, 0, len(expressions))
	for _, expression := range expressions {
		rules = append(rules, ruleset.Rule{Kind: ruleset.KindNode, Expression: expression})
	}

	return rules
}

// group returns a valid node group. Each mutate function changes one thing in it.
func group(name string, mutate ...func(*config.NodeGroup)) config.NodeGroup {
	g := config.NodeGroup{
		RuleSet: ruleset.RuleSet{
			Name:  name,
			Match: ruleset.Match{All: nodeRules(lpuRule)},
		},
		CircuitBreaker: &config.CircuitBreaker{MaxNodes: 5, Duration: "5m"},
	}
	for _, m := range mutate {
		m(&g)
	}

	return g
}

func withRule(expression string) func(*config.NodeGroup) {
	return func(g *config.NodeGroup) { g.Match = ruleset.Match{All: nodeRules(expression)} }
}

func withLimits(limits config.CircuitBreaker) func(*config.NodeGroup) {
	return func(g *config.NodeGroup) { g.CircuitBreaker = &limits }
}

func disabled(g *config.NodeGroup) {
	off := false
	g.Enabled = &off
}

func TestValidate_ValidGroups_ReturnsNoError(t *testing.T) {
	groups := []config.NodeGroup{
		group("lpu"),
		group("gpu", func(g *config.NodeGroup) {
			g.Match = ruleset.Match{Any: nodeRules("true")}
			g.CircuitBreaker = &config.CircuitBreaker{Percentage: 25, MaxCordonedNodes: 20, Duration: "15m"}
		}),
		group("guarded-with-has", withRule(
			`has(node.metadata.labels.accelerator) && node.metadata.labels.accelerator == "lpu"`)),
		group("guarded-annotation", withRule(
			`"example.com/pool" in node.metadata.annotations && node.metadata.annotations["example.com/pool"] == "a"`)),
		group("reads-spec", withRule(`has(node.spec.unschedulable) && node.spec.unschedulable`)),
		group("reads-all-labels", withRule(`node.metadata.labels.exists(k, k.startsWith("example.com/"))`)),
		group("full-standing", withLimits(config.CircuitBreaker{MaxNodes: 5, MaxCordonedPercentage: 100, Duration: "5m"})),
	}

	require.NoError(t, Validate(groups))
}

func TestValidate_GroupNotValid_ReturnsError(t *testing.T) {
	cases := []struct {
		name   string
		groups []config.NodeGroup
		want   []string // each is a substring of the error
	}{
		// The shared validation has the tests of the name, the match and the expressions. This
		// case and the case of no circuitBreaker key show that its errors name the nodeGroups key.
		{
			"duplicate name",
			[]config.NodeGroup{group("lpu"), group("lpu")},
			[]string{`nodeGroups[1] "lpu"`, "same name as nodeGroups[0]"},
		},
		{"the name of the cluster breaker", []config.NodeGroup{group("default")}, []string{`"default"`, "reserved"}},
		{"the name of the fallback breaker", []config.NodeGroup{group("unplaced")}, []string{`"unplaced"`, "reserved"}},
		{
			"a HealthEvent rule",
			[]config.NodeGroup{group("lpu", func(g *config.NodeGroup) {
				g.Match = ruleset.Match{All: []ruleset.Rule{{Kind: ruleset.KindHealthEvent, Expression: "true"}}}
			})},
			[]string{`"lpu"`, "match.all[0]", "only Node rules"},
		},
		{
			"a HealthEvent rule in the any list",
			[]config.NodeGroup{group("lpu", func(g *config.NodeGroup) {
				g.Match = ruleset.Match{Any: []ruleset.Rule{{Kind: ruleset.KindHealthEvent, Expression: "true"}}}
			})},
			[]string{`"lpu"`, "match.any[0]", "only Node rules"},
		},
		{
			"a rule that reads a label with no test for the key",
			[]config.NodeGroup{group("lpu", withRule(`node.metadata.labels["example.com/accelerator"] == "lpu"`))},
			[]string{`"lpu"`, "match.all[0]", `label "example.com/accelerator"`, "no test for the key"},
		},
		{
			"a rule that reads a label with a key that is not a string literal",
			[]config.NodeGroup{group("lpu", withRule(`node.metadata.labels[node.metadata.name] == "lpu"`))},
			[]string{`"lpu"`, "match.all[0]", "a label with a key that is not a string literal"},
		},
		{
			"a rule that reads an annotation with a key that is not a string literal",
			[]config.NodeGroup{group("lpu", withRule(`node.metadata.annotations[node.metadata.name] == "lpu"`))},
			[]string{`"lpu"`, "match.all[0]", "an annotation with a key that is not a string literal"},
		},
		{
			// The read of the list is not a read of a label, so only the test for the key is missing.
			"a rule that reads a label with no test for the key and a list with a computed index",
			[]config.NodeGroup{group("lpu", withRule(`node.metadata.labels["a"] == ["x"][size(node.metadata.name) - 1]`))},
			[]string{`"lpu"`, "no test for the key"},
		},
		{
			"a rule that reads an annotation field with no test for the key",
			[]config.NodeGroup{group("lpu", withRule(`node.metadata.annotations.pool == "a"`))},
			[]string{`"lpu"`, `annotation "pool"`, "no test for the key"},
		},
		{
			"a rule that tests one key and reads a different key",
			[]config.NodeGroup{group("lpu", withRule(
				`"a" in node.metadata.labels && node.metadata.labels["b"] == "x"`))},
			[]string{`label "b"`, "no test for the key"},
		},
		{
			"a rule that tests the key in the annotations and reads the label",
			[]config.NodeGroup{group("lpu", withRule(
				`"a" in node.metadata.annotations && node.metadata.labels["a"] == "x"`))},
			[]string{`label "a"`, "no test for the key"},
		},
		{
			"a rule that has a test for the key that does not protect the read",
			[]config.NodeGroup{group("lpu", withRule(
				`"a" in node.metadata.labels || node.metadata.labels["a"] == "x"`))},
			[]string{`the label "a"`, "no test for the key protects the read", `'"a" in node.metadata.labels &&'`},
		},
		{
			"a rule that reads the status of the node",
			[]config.NodeGroup{group("lpu", withRule(`has(node.status.nodeInfo)`))},
			[]string{`"lpu"`, "match.all[0]", "status"},
		},
		{
			"a rule that uses the node as a whole",
			[]config.NodeGroup{group("lpu", withRule(`node == node`))},
			[]string{`"lpu"`, "match.all[0]", "node as a whole"},
		},
		{
			"no circuitBreaker key",
			[]config.NodeGroup{group("lpu", func(g *config.NodeGroup) { g.CircuitBreaker = nil })},
			[]string{`"lpu"`, `"circuitBreaker"`},
		},
		{
			"no positive node bound",
			[]config.NodeGroup{group("lpu", withLimits(config.CircuitBreaker{Duration: "5m"}))},
			[]string{`"lpu"`, "positive"},
		},
		{
			"no duration",
			[]config.NodeGroup{group("lpu", withLimits(config.CircuitBreaker{MaxNodes: 5}))},
			[]string{`"lpu"`, "duration is required"},
		},
		{
			"a duration that is not positive",
			[]config.NodeGroup{group("lpu", withLimits(config.CircuitBreaker{MaxNodes: 5, Duration: "0s"}))},
			[]string{`"lpu"`, "window must be a positive duration"},
		},
		{
			"a duration that is not valid",
			[]config.NodeGroup{group("lpu", withLimits(config.CircuitBreaker{MaxNodes: 5, Duration: "soon"}))},
			[]string{`"lpu"`, "duration"},
		},
		{
			"a negative bound",
			[]config.NodeGroup{group("lpu", withLimits(config.CircuitBreaker{MaxNodes: -1, Percentage: 10, Duration: "5m"}))},
			[]string{`"lpu"`, "maxNodes"},
		},
		{
			"maxNodes of 1",
			[]config.NodeGroup{group("lpu", withLimits(config.CircuitBreaker{MaxNodes: 1, Duration: "5m"}))},
			[]string{`"lpu"`, "maxNodes", "1"},
		},
		{
			"maxCordonedNodes of 1",
			[]config.NodeGroup{group("lpu", withLimits(config.CircuitBreaker{MaxNodes: 5, MaxCordonedNodes: 1, Duration: "5m"}))},
			[]string{`"lpu"`, "maxCordonedNodes", "1"},
		},
		{
			"maxCordonedPercentage above 100",
			[]config.NodeGroup{group("lpu", withLimits(config.CircuitBreaker{MaxNodes: 5, MaxCordonedPercentage: 101, Duration: "5m"}))},
			[]string{`"lpu"`, "maxCordonedPercentage", "100"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := Validate(tc.groups)
			require.Error(t, err)

			for _, want := range tc.want {
				assert.Contains(t, err.Error(), want)
			}

			assert.NotContains(t, err.Error(), "ruleSets[", "the error must name the nodeGroups key")
		})
	}
}

// The shared validation names a rule set with its own key, and this package shows the
// nodeGroups key in its place. Only that key changes: the text of the expression of the
// operator stays as it is.
func TestValidate_ExpressionWithTheTextOfTheSharedKey_KeepsTheExpression(t *testing.T) {
	err := Validate([]config.NodeGroup{group("lpu", withRule(`ruleSets[0] == "x"`))})

	require.ErrorContains(t, err, `nodeGroups[0] "lpu"`)
	require.ErrorContains(t, err, `| ruleSets[0] == "x"`)

	// The text of the duplicate name error in an expression stays also.
	err = Validate([]config.NodeGroup{group("lpu", withRule(`ruleSets[0] == "same name as ruleSets[0]"`))})

	require.ErrorContains(t, err, `nodeGroups[0] "lpu"`)
	require.ErrorContains(t, err, `| ruleSets[0] == "same name as ruleSets[0]"`)
}

// Only the entry at the end of a duplicate name error has the nodeGroups key.
func TestRenameDuplicateEntry_LineOfTheSharedValidation_RenamesOnlyTheEntryAtTheEnd(t *testing.T) {
	tests := []struct {
		name string
		line string
		want string
	}{
		{"the entry at the end", `1] "lpu": duplicate name: same name as ruleSets[0]`, `1] "lpu": duplicate name: same name as nodeGroups[0]`},
		{"an index of two digits", `12] "lpu": same name as ruleSets[10]`, `12] "lpu": same name as nodeGroups[10]`},
		{"only the last entry", `1] "same name as ruleSets[0]": same name as ruleSets[0]`, `1] "same name as ruleSets[0]": same name as nodeGroups[0]`},
		{"no entry", `0] "lpu": name is required`, `0] "lpu": name is required`},
		{"a short line with no entry", `0]`, `0]`},
		{"text after the entry", `0] "lpu": same name as ruleSets[0]'`, `0] "lpu": same name as ruleSets[0]'`},
		{"an index that is not a number", `0] "lpu": same name as ruleSets[x]`, `0] "lpu": same name as ruleSets[x]`},
		{"no index", `0] "lpu": same name as ruleSets[]`, `0] "lpu": same name as ruleSets[]`},
		{"no end of the index", `0] "lpu": same name as ruleSets[0`, `0] "lpu": same name as ruleSets[0`},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, renameDuplicateEntry(tc.line))
		})
	}
}

// Each problem of a rule has one report.
func TestValidate_ProblemOfARule_IsReportedOneTime(t *testing.T) {
	t.Run("a kind that is not known is reported by the shared validation only", func(t *testing.T) {
		err := Validate([]config.NodeGroup{group("lpu", func(g *config.NodeGroup) {
			g.Match = ruleset.Match{All: []ruleset.Rule{{Kind: "Pod", Expression: "true"}}}
		})})

		require.Error(t, err)
		assert.NotContains(t, err.Error(), "a node group accepts only")
	})

	t.Run("a rule that does not compile has no report of its reads", func(t *testing.T) {
		err := Validate([]config.NodeGroup{group("lpu", withRule(`node.metadata.labels[`))})

		require.Error(t, err)
		assert.NotContains(t, err.Error(), "cannot check the label and annotation reads")
	})

	t.Run("a read with a key that is not a string literal has no report of a key with no test", func(t *testing.T) {
		err := Validate([]config.NodeGroup{group("lpu", withRule(
			`node.metadata.labels[node.metadata.name] == "x"`))})

		require.ErrorContains(t, err, "a key that is not a string literal")
		assert.NotContains(t, err.Error(), "no test for the key")
	})
}

func TestValidate_ErrorOfTheSharedValidation_IsKept(t *testing.T) {
	err := Validate([]config.NodeGroup{group("lpu"), group("lpu")})

	require.ErrorIs(t, err, ruleset.ErrDuplicateName)
}

func TestValidate_DisabledGroupNotValid_ReturnsError(t *testing.T) {
	err := Validate([]config.NodeGroup{group("off", disabled, withRule(`node.metadata.labels["a"] == "x"`))})

	require.ErrorContains(t, err, `nodeGroups[0] "off".match.all[0].expression`)
	require.ErrorContains(t, err, "no test for the key")
}

func TestValidate_MoreThanOneProblem_ReportsEach(t *testing.T) {
	err := Validate([]config.NodeGroup{
		group("default"),
		group("lpu", withLimits(config.CircuitBreaker{MaxNodes: 1, MaxCordonedNodes: 1, Duration: "5m"})),
	})

	require.ErrorContains(t, err, "reserved")
	// The problems of the limits of one group are one line, which names the group.
	require.ErrorContains(t, err, `nodeGroups[1] "lpu": circuitBreaker: maxNodes must not be 1 when nodeGroups are set: `+
		`the first quarantine would trip the breaker; maxCordonedNodes must not be 1`)
}

// clusterConfig returns a configuration with one valid node group and a cluster breaker
// that is valid with node groups.
func clusterConfig(mutate ...func(*config.TomlConfig)) config.TomlConfig {
	cfg := config.TomlConfig{
		CircuitBreaker: config.CircuitBreaker{Percentage: 50, MaxNodes: 10, Duration: "5m"},
		NodeGroups:     []config.NodeGroup{group("lpu")},
	}
	for _, m := range mutate {
		m(&cfg)
	}

	return cfg
}

func intPtr(v int) *int { return &v }

func TestValidateConfig_ValidConfiguration_ReturnsNoError(t *testing.T) {
	require.NoError(t, ValidateConfig(clusterConfig(), true))

	withFallbackKeys := clusterConfig(func(c *config.TomlConfig) {
		c.UnplacedCircuitBreaker = &config.UnplacedCircuitBreaker{
			MaxNodes: intPtr(2), MaxCordonedNodes: 6, Duration: "10m",
		}
	})
	require.NoError(t, ValidateConfig(withFallbackKeys, true))

	// A fallback breaker with a duration of its own does not use the window of the cluster
	// breaker.
	withFallbackKeys.CircuitBreaker.Duration = "0s"
	require.NoError(t, ValidateConfig(withFallbackKeys, true))
}

func TestValidateConfig_NoNodeGroups_ChecksNothing(t *testing.T) {
	cases := map[string]config.TomlConfig{
		"only a percentage": {CircuitBreaker: config.CircuitBreaker{Percentage: 50, Duration: "5m"}},
		"maxNodes of 1":     {CircuitBreaker: config.CircuitBreaker{MaxNodes: 1, Duration: "5m"}},
		"only a standing percentage": {CircuitBreaker: config.CircuitBreaker{
			Percentage: 50, MaxCordonedPercentage: 10, Duration: "5m",
		}},
		"a fallback breaker that is not valid": {
			CircuitBreaker:         config.CircuitBreaker{Percentage: 50, Duration: "5m"},
			UnplacedCircuitBreaker: &config.UnplacedCircuitBreaker{MaxNodes: intPtr(0)},
		},
	}

	for name, cfg := range cases {
		t.Run(name, func(t *testing.T) {
			require.NoError(t, ValidateConfig(cfg, true))
		})
	}
}

func TestValidateConfig_NodeGroupsSetAndConfigurationNotValid_ReturnsError(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*config.TomlConfig)
		want   []string
	}{
		{
			"the cluster breaker has no positive maxNodes",
			func(c *config.TomlConfig) { c.CircuitBreaker = config.CircuitBreaker{Percentage: 50, Duration: "5m"} },
			[]string{"circuitBreaker", "maxNodes", "positive"},
		},
		{
			"the cluster breaker has maxCordonedPercentage and no maxCordonedNodes",
			func(c *config.TomlConfig) { c.CircuitBreaker.MaxCordonedPercentage = 10 },
			[]string{"circuitBreaker", "set maxCordonedNodes"},
		},
		{
			"maxNodes of 1 in the cluster breaker",
			func(c *config.TomlConfig) { c.CircuitBreaker.MaxNodes = 1 },
			[]string{"circuitBreaker", "maxNodes", "1"},
		},
		{
			"maxCordonedNodes of 1 in the cluster breaker",
			func(c *config.TomlConfig) {
				c.CircuitBreaker.MaxCordonedNodes = 1
				c.NodeGroups = []config.NodeGroup{group("lpu", withLimits(
					config.CircuitBreaker{MaxNodes: 5, MaxCordonedNodes: 20, Duration: "5m"}))}
			},
			[]string{"circuitBreaker", "maxCordonedNodes", "1"},
		},
		{
			"the cluster breaker has a standing bound and an enabled group has none",
			func(c *config.TomlConfig) { c.CircuitBreaker.MaxCordonedNodes = 20 },
			[]string{`"lpu"`, "maxCordonedPercentage or maxCordonedNodes"},
		},
		{
			"maxNodes of 0 in the fallback breaker",
			func(c *config.TomlConfig) {
				c.UnplacedCircuitBreaker = &config.UnplacedCircuitBreaker{MaxNodes: intPtr(0)}
			},
			[]string{"unplacedCircuitBreaker", "maxNodes"},
		},
		{
			"maxNodes of 1 in the fallback breaker",
			func(c *config.TomlConfig) {
				c.UnplacedCircuitBreaker = &config.UnplacedCircuitBreaker{MaxNodes: intPtr(1)}
			},
			[]string{"unplacedCircuitBreaker", "maxNodes"},
		},
		{
			"maxCordonedNodes of 1 in the fallback breaker",
			func(c *config.TomlConfig) {
				c.UnplacedCircuitBreaker = &config.UnplacedCircuitBreaker{MaxCordonedNodes: 1}
			},
			[]string{"unplacedCircuitBreaker", "maxCordonedNodes"},
		},
		{
			"a negative maxCordonedNodes in the fallback breaker",
			func(c *config.TomlConfig) {
				c.UnplacedCircuitBreaker = &config.UnplacedCircuitBreaker{MaxCordonedNodes: -1}
			},
			[]string{"unplacedCircuitBreaker", "maxCordonedNodes"},
		},
		{
			"a window of the fallback breaker that is not valid",
			func(c *config.TomlConfig) {
				c.UnplacedCircuitBreaker = &config.UnplacedCircuitBreaker{Duration: "soon"}
			},
			[]string{"unplacedCircuitBreaker", `invalid duration "soon"`},
		},
		{
			"no window of the fallback breaker, and the window of the cluster breaker is not positive",
			func(c *config.TomlConfig) { c.CircuitBreaker.Duration = "0s" },
			[]string{"unplacedCircuitBreaker", `must be a positive duration, got "0s"`},
		},
		{
			"a fallback breaker with no duration, and the window of the cluster breaker is not positive",
			func(c *config.TomlConfig) {
				c.CircuitBreaker.Duration = "0s"
				c.UnplacedCircuitBreaker = &config.UnplacedCircuitBreaker{MaxCordonedNodes: 4}
			},
			[]string{"unplacedCircuitBreaker", `must be a positive duration, got "0s"`},
		},
		{
			"the cluster breaker has a standing bound, and a node group has no circuitBreaker key",
			func(c *config.TomlConfig) {
				c.CircuitBreaker.MaxCordonedNodes = 20
				c.NodeGroups[0].CircuitBreaker = nil
			},
			[]string{`nodeGroups[0] "lpu"`, `"circuitBreaker"`},
		},
		{
			"a window of the fallback breaker that is not positive",
			func(c *config.TomlConfig) {
				c.UnplacedCircuitBreaker = &config.UnplacedCircuitBreaker{Duration: "0s"}
			},
			[]string{"unplacedCircuitBreaker", "duration must be positive"},
		},
		{
			"a node group that is not valid",
			func(c *config.TomlConfig) { c.NodeGroups = []config.NodeGroup{group("unplaced")} },
			[]string{"reserved"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateConfig(clusterConfig(tc.mutate), true)
			require.Error(t, err)

			for _, want := range tc.want {
				assert.Contains(t, err.Error(), want)
			}
		})
	}
}

func TestValidateConfig_StandingBoundInEachEnabledGroup_ReturnsNoError(t *testing.T) {
	cfg := clusterConfig(func(c *config.TomlConfig) {
		c.CircuitBreaker.MaxCordonedNodes = 20
		c.NodeGroups = []config.NodeGroup{
			group("lpu", withLimits(config.CircuitBreaker{MaxNodes: 5, MaxCordonedPercentage: 50, Duration: "5m"})),
			// A disabled group has no nodes, so it needs no standing bound.
			group("off", disabled),
		}
	})

	require.NoError(t, ValidateConfig(cfg, true))
}

// Node groups are set when the list has one entry or more, enabled or not.
func TestValidateConfig_OnlyDisabledGroups_AppliesTheRulesOfNodeGroups(t *testing.T) {
	cfg := clusterConfig(func(c *config.TomlConfig) {
		c.CircuitBreaker = config.CircuitBreaker{Percentage: 50, Duration: "5m"}
		c.NodeGroups = []config.NodeGroup{group("off", disabled)}
	})

	err := ValidateConfig(cfg, true)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "maxNodes")
}

// With the circuit breaker off, no breaker reads the cluster limits. The node groups and
// the keys of the fallback breaker are still validated.
func TestValidateConfig_BreakerOff_SkipsTheRulesOfTheClusterBreaker(t *testing.T) {
	onlyPercentage := clusterConfig(func(c *config.TomlConfig) {
		c.CircuitBreaker = config.CircuitBreaker{Percentage: 50}
	})
	require.NoError(t, ValidateConfig(onlyPercentage, false))

	badGroup := clusterConfig(func(c *config.TomlConfig) { c.NodeGroups = []config.NodeGroup{group("default")} })
	require.Error(t, ValidateConfig(badGroup, false))

	badFallback := clusterConfig(func(c *config.TomlConfig) {
		c.UnplacedCircuitBreaker = &config.UnplacedCircuitBreaker{MaxNodes: intPtr(1)}
	})
	require.Error(t, ValidateConfig(badFallback, false))

	// The rule for the standing bound of a node group is a rule for the group, so it
	// applies also with the breaker off. The rule for maxNodes of the cluster breaker is
	// not, so this configuration has only one error.
	noStandingBoundInGroup := clusterConfig(func(c *config.TomlConfig) {
		c.CircuitBreaker = config.CircuitBreaker{Percentage: 50, MaxCordonedNodes: 20}
	})
	err := ValidateConfig(noStandingBoundInGroup, false)
	require.ErrorContains(t, err, `nodeGroups[0] "lpu": circuitBreaker: the cluster breaker has a standing bound`)
	require.NotContains(t, err.Error(), "requires a positive maxNodes")

	disabledGroup := clusterConfig(func(c *config.TomlConfig) {
		c.CircuitBreaker = config.CircuitBreaker{Percentage: 50, MaxCordonedNodes: 20}
		c.NodeGroups = []config.NodeGroup{group("lpu", disabled)}
	})
	require.NoError(t, ValidateConfig(disabledGroup, false), "the rule applies to an enabled group only")
}

func TestWarnings_StandingBoundsOrUnusedFallbackKey_ReturnsAWarning(t *testing.T) {
	t.Run("a valid configuration has no warning", func(t *testing.T) {
		assert.Empty(t, Warnings(clusterConfig()))
	})

	t.Run("the fallback breaker key with no node groups is ignored", func(t *testing.T) {
		warnings := Warnings(config.TomlConfig{
			CircuitBreaker:         config.CircuitBreaker{Percentage: 50, Duration: "5m"},
			UnplacedCircuitBreaker: &config.UnplacedCircuitBreaker{MaxNodes: intPtr(3)},
		})

		require.Len(t, warnings, 1)
		assert.Contains(t, warnings[0], "unplacedCircuitBreaker")
		assert.Contains(t, warnings[0], "ignored")
	})

	t.Run("the cluster breaker has a standing bound and the fallback breaker has none", func(t *testing.T) {
		warnings := Warnings(clusterConfig(func(c *config.TomlConfig) {
			c.CircuitBreaker.MaxCordonedNodes = 20
			// The key of the fallback breaker is set, with no standing bound.
			c.UnplacedCircuitBreaker = &config.UnplacedCircuitBreaker{MaxNodes: intPtr(3)}
		}))

		require.Len(t, warnings, 1)
		assert.Contains(t, warnings[0], "unplacedCircuitBreaker")
		assert.Contains(t, warnings[0], "maxCordonedNodes")
	})

	t.Run("a standing bound in the two breakers has no warning", func(t *testing.T) {
		assert.Empty(t, Warnings(clusterConfig(func(c *config.TomlConfig) {
			c.CircuitBreaker.MaxCordonedNodes = 20
			c.UnplacedCircuitBreaker = &config.UnplacedCircuitBreaker{MaxCordonedNodes: 4}
		})))
	})
}

func TestCheckKeySpellings_KeysOfTheNodeGroups_ReportsAKeyWithTwoSpellings(t *testing.T) {
	fallbackKeys := [][]string{
		{"unplacedCircuitBreaker"},
		{"unplacedCircuitBreaker", "maxNodes"},
		{"unplacedCircuitBreaker", "MaxNodes"},
	}

	tests := []struct {
		name          string
		keys          [][]string
		nodeGroupsSet bool
		wantInError   []string
	}{
		{
			name: "one spelling of each key in two node groups",
			keys: [][]string{
				{"nodeGroups"},
				{"nodeGroups", "name"},
				{"nodeGroups", "circuitBreaker"},
				{"nodeGroups", "circuitBreaker", "maxNodes"},
				{"nodeGroups", "name"},
				{"nodeGroups", "circuitBreaker"},
				{"nodeGroups", "circuitBreaker", "maxNodes"},
			},
			nodeGroupsSet: true,
		},
		{
			name:          "two spellings of the list",
			keys:          [][]string{{"nodeGroups"}, {"NodeGroups"}},
			nodeGroupsSet: true,
			wantInError:   []string{`nodeGroups: the key has the spellings ["nodeGroups" "NodeGroups"]`},
		},
		{
			name: "two spellings of a limit of a node group",
			keys: [][]string{
				{"nodeGroups"},
				{"nodeGroups", "circuitBreaker"},
				{"nodeGroups", "circuitBreaker", "maxNodes"},
				{"nodeGroups", "circuitBreaker", "MAXNODES"},
			},
			nodeGroupsSet: true,
			wantInError:   []string{`nodeGroups.circuitBreaker.maxNodes: the key has the spellings ["maxNodes" "MAXNODES"]`},
		},
		{
			name: "two spellings of a table that the configuration does not write as a key of its own",
			keys: [][]string{
				{"nodeGroups"},
				{"nodeGroups", "match", "all"},
				{"nodeGroups", "match", "all", "expression"},
				{"nodeGroups", "Match", "all"},
				{"nodeGroups", "Match", "all", "expression"},
			},
			nodeGroupsSet: true,
			wantInError:   []string{`nodeGroups.match: the key has the spellings ["match" "Match"]`},
		},
		{
			name: "two spellings of the limits table, one of them only in a dotted key",
			keys: [][]string{
				{"nodeGroups"},
				{"nodeGroups", "CircuitBreaker", "maxNodes"},
				{"nodeGroups", "circuitBreaker"},
				{"nodeGroups", "circuitBreaker", "maxNodes"},
			},
			nodeGroupsSet: true,
			wantInError: []string{
				`nodeGroups.CircuitBreaker: the key has the spellings ["CircuitBreaker" "circuitBreaker"]`,
			},
		},
		{
			name: "two spellings of the fallback breaker, one of them only in a dotted key",
			keys: [][]string{
				{"nodeGroups"},
				{"UnplacedCircuitBreaker", "maxNodes"},
				{"unplacedCircuitBreaker"},
				{"unplacedCircuitBreaker", "maxNodes"},
			},
			nodeGroupsSet: true,
			wantInError: []string{
				`UnplacedCircuitBreaker: the key has the spellings ["UnplacedCircuitBreaker" "unplacedCircuitBreaker"]`,
			},
		},
		{
			name:          "two spellings of a limit of the fallback breaker",
			keys:          fallbackKeys,
			nodeGroupsSet: true,
			wantInError:   []string{`unplacedCircuitBreaker.maxNodes: the key has the spellings ["maxNodes" "MaxNodes"]`},
		},
		{
			name: "the fallback breaker is not checked with no node groups",
			keys: fallbackKeys,
		},
		{
			name:          "a key of a different part of the configuration is not checked",
			keys:          [][]string{{"circuitBreaker"}, {"circuitBreaker", "maxNodes"}, {"circuitBreaker", "MAXNODES"}},
			nodeGroupsSet: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := CheckKeySpellings(tt.keys, tt.nodeGroupsSet)

			if len(tt.wantInError) == 0 {
				require.NoError(t, err)

				return
			}

			require.Error(t, err)

			for _, want := range tt.wantInError {
				assert.Contains(t, err.Error(), want)
			}
		})
	}
}

func undecodedError(t *testing.T, doc string) error {
	t.Helper()

	path := filepath.Join(t.TempDir(), "config.toml")
	require.NoError(t, os.WriteFile(path, []byte(doc), 0o600))

	var cfg config.TomlConfig

	md, err := configmanager.LoadTOMLConfigWithMetadata(path, &cfg)
	require.NoError(t, err)

	return CheckUndecoded(md.Undecoded(), len(cfg.NodeGroups) > 0)
}

const validGroupTOML = `
[[nodeGroups]]
name = "lpu"

  [[nodeGroups.match.all]]
  kind = "Node"
  expression = 'true'

  [nodeGroups.circuitBreaker]
  maxNodes = 5
  duration = "5m"
`

func TestCheckUndecoded_KeysOfTheNodeGroups_ReportsAnUnknownKey(t *testing.T) {
	t.Run("a valid node group", func(t *testing.T) {
		require.NoError(t, undecodedError(t, validGroupTOML))
	})

	t.Run("an outcome key of a different component", func(t *testing.T) {
		err := undecodedError(t, validGroupTOML+`
  [nodeGroups.drain]
  stop = true
`)

		require.Error(t, err)
		assert.Contains(t, err.Error(), "nodeGroups.drain")
		assert.Contains(t, err.Error(), `"circuitBreaker"`)
	})

	t.Run("keys with a different spelling of case", func(t *testing.T) {
		err := undecodedError(t, `
[[NodeGroups]]
name = "lpu"

  [NodeGroups.drain]
  stop = true

[UnplacedCircuitBreaker]
percentage = 10
`)

		require.Error(t, err)
		assert.Contains(t, err.Error(), "NodeGroups.drain")
		assert.Contains(t, err.Error(), "unknown key of the fallback breaker")
	})

	t.Run("a key under the outcome key has no hint, and a key of two groups is reported one time", func(t *testing.T) {
		err := undecodedError(t, validGroupTOML+`
    maxNode = 5
`+strings.ReplaceAll(validGroupTOML, `"lpu"`, `"gpu"`)+`
    maxNode = 5
`)

		require.EqualError(t, err, "nodeGroups.circuitBreaker.maxNode: unknown node group key")
	})

	t.Run("a field with a wrong spelling", func(t *testing.T) {
		err := undecodedError(t, `
[[nodeGroups]]
name = "lpu"
priorty = 10
`)

		require.Error(t, err)
		assert.Contains(t, err.Error(), "nodeGroups.priorty")
	})

	t.Run("a limit key that this version does not have", func(t *testing.T) {
		err := undecodedError(t, validGroupTOML+`
    [nodeGroups.circuitBreaker.failureDomains]
    topologyKey = "example.com/rack"
    maxDomains = 2
`)

		require.Error(t, err)
		assert.Contains(t, err.Error(), "nodeGroups.circuitBreaker.failureDomains")
		assert.NotContains(t, err.Error(), "topologyKey", "only the first key that was not decoded is reported")
	})

	t.Run("a key outside nodeGroups is ignored", func(t *testing.T) {
		require.NoError(t, undecodedError(t, validGroupTOML+`
[futureFeature]
enabled = true
`))
	})

	t.Run("the keys of the fallback breaker", func(t *testing.T) {
		require.NoError(t, undecodedError(t, validGroupTOML+`
[unplacedCircuitBreaker]
maxNodes = 3
maxCordonedNodes = 4
duration = "10m"
`))
	})

	// The fallback breaker has no percentage bounds. A key with a wrong spelling would
	// leave its bound off with no report.
	t.Run("a key that the fallback breaker does not have", func(t *testing.T) {
		err := undecodedError(t, validGroupTOML+`
[unplacedCircuitBreaker]
percentage = 10
maxCordonedNode = 4
`)

		require.Error(t, err)
		assert.Contains(t, err.Error(), "unplacedCircuitBreaker.percentage")
		assert.Contains(t, err.Error(), "unplacedCircuitBreaker.maxCordonedNode")
		assert.Contains(t, err.Error(), "maxNodes, maxCordonedNodes, and duration")
	})

	// With no node groups, the check does not read the keys of the fallback breaker.
	t.Run("with no node groups, a key that the fallback breaker does not have is ignored", func(t *testing.T) {
		require.NoError(t, undecodedError(t, `
[unplacedCircuitBreaker]
percentage = 10
`))
	})
}
