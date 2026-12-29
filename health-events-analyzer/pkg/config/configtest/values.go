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

// Package configtest loads the rules that the Helm values files ship, for the tests of the analyzer.
package configtest

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/health-events-analyzer/pkg/config"
)

var helmExpression = regexp.MustCompile(`\{\{[^}]*\}\}`)

// LoadValuesRules loads the rules of the literal block key of a values file, such as config or portableConfig.
// Every Helm expression becomes true, so every rule is enabled.
func LoadValuesRules(t testing.TB, path, key string) *config.TomlConfig {
	t.Helper()

	data, err := os.ReadFile(path)
	require.NoError(t, err, "failed to read %s", path)

	toml := helmExpression.ReplaceAllString(valuesBlock(t, string(data), key), "true")

	tomlPath := filepath.Join(t.TempDir(), "rules.toml")
	require.NoError(t, os.WriteFile(tomlPath, []byte(toml), 0o600))

	cfg, err := config.LoadTomlConfig(tomlPath)
	require.NoError(t, err, "failed to load the %s rules of %s", key, path)

	return cfg
}

// valuesBlock returns the lines of the literal block of key in a values file: the lines after "key: |" that are
// indented deeper than key, or blank.
func valuesBlock(t testing.TB, content, key string) string {
	t.Helper()

	loc := regexp.MustCompile(`(?m)^( *)` + regexp.QuoteMeta(key) + `: \|[ \t]*$`).FindStringSubmatchIndex(content)
	require.NotNil(t, loc, "%s: | not found", key)

	keyIndent := loc[3] - loc[2]

	var lines []string

	for _, line := range strings.Split(content[loc[1]:], "\n")[1:] {
		if strings.TrimSpace(line) != "" && len(line)-len(strings.TrimLeft(line, " ")) <= keyIndent {
			break
		}

		lines = append(lines, line)
	}

	return strings.Join(lines, "\n")
}
