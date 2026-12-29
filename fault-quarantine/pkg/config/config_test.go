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
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/commons/pkg/configmanager"
	"github.com/nvidia/nvsentinel/commons/pkg/ruleset"
)

func loadTOML(t *testing.T, doc string) TomlConfig {
	t.Helper()

	path := filepath.Join(t.TempDir(), "config.toml")
	require.NoError(t, os.WriteFile(path, []byte(doc), 0o600))

	var cfg TomlConfig
	require.NoError(t, configmanager.LoadTOMLConfig(path, &cfg))

	return cfg
}

func TestTomlConfig_NodeGroupsSet_DecodesEachGroup(t *testing.T) {
	cfg := loadTOML(t, `
[circuitBreaker]
percentage = 50
duration = "5m"

[[nodeGroups]]
name = "lpu"
priority = 10

  [[nodeGroups.match.all]]
  kind = "Node"
  expression = '"example.com/accelerator" in node.metadata.labels'

  [nodeGroups.circuitBreaker]
  percentage = 25
  maxNodes = 5
  maxCordonedNodes = 20
  duration = "15m"

[[nodeGroups]]
name = "off"
enabled = false

  [[nodeGroups.match.any]]
  kind = "Node"
  expression = 'true'
`)

	require.Len(t, cfg.NodeGroups, 2)

	lpu := cfg.NodeGroups[0]
	assert.Equal(t, "lpu", lpu.Name)
	assert.Equal(t, 10, lpu.Priority)
	assert.True(t, lpu.IsEnabled(), "a group with no enabled key is enabled")
	assert.Equal(t, []ruleset.Rule{{
		Kind: ruleset.KindNode, Expression: `"example.com/accelerator" in node.metadata.labels`,
	}}, lpu.Match.All)
	assert.Equal(t,
		&CircuitBreaker{Percentage: 25, MaxNodes: 5, MaxCordonedNodes: 20, Duration: "15m"}, lpu.CircuitBreaker)

	off := cfg.NodeGroups[1]
	assert.False(t, off.IsEnabled())
	assert.Len(t, off.Match.Any, 1)
	assert.Nil(t, off.CircuitBreaker, "an omitted circuitBreaker key is nil, so that it is reported as missing")

	assert.Nil(t, cfg.UnplacedCircuitBreaker, "an omitted unplacedCircuitBreaker key is nil")
}

func TestTomlConfig_UnplacedCircuitBreakerSet_DecodesItsKeys(t *testing.T) {
	cfg := loadTOML(t, `
[unplacedCircuitBreaker]
maxNodes = 3
maxCordonedNodes = 6
duration = "10m"
`)

	maxNodes := 3
	assert.Equal(t,
		&UnplacedCircuitBreaker{MaxNodes: &maxNodes, MaxCordonedNodes: 6, Duration: "10m"}, cfg.UnplacedCircuitBreaker)
}

// An omitted maxNodes is different from 0: the default applies to the first, and the
// second is not valid.
func TestTomlConfig_UnplacedCircuitBreakerWithNoMaxNodes_HasNilMaxNodes(t *testing.T) {
	cfg := loadTOML(t, `
[unplacedCircuitBreaker]
maxCordonedNodes = 4
`)

	require.NotNil(t, cfg.UnplacedCircuitBreaker)
	assert.Nil(t, cfg.UnplacedCircuitBreaker.MaxNodes)

	zero := loadTOML(t, `
[unplacedCircuitBreaker]
maxNodes = 0
`)

	require.NotNil(t, zero.UnplacedCircuitBreaker.MaxNodes)
	assert.Zero(t, *zero.UnplacedCircuitBreaker.MaxNodes)
}
