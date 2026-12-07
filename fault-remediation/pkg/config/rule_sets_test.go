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
	"os"
	"path/filepath"
	"testing"

	"github.com/BurntSushi/toml"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/commons/pkg/ruleset"
)

// baseConfig is the smallest configuration that passes Validate.
const baseConfig = `
[template]
mountPath = "/etc/config"

[partialRemediationEntityTypes]
`

func TestValidateRuleSets(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		doc      string
		want     []error
		absent   error
		contains []string
	}{
		{
			name: "NoRuleSets_Accepted",
			doc:  "",
		},
		{
			name: "EmptyList_Accepted",
			doc:  "ruleSets = []\n",
		},
		{
			name: "NodeRules_ReturnsErrRuleSetsNotSupported",
			doc: `
[[ruleSets]]
name = "partner-repair"
priority = 100

[[ruleSets.match.all]]
kind = "Node"
expression = '"example.com/repair" in node.metadata.labels && node.metadata.labels["example.com/repair"] == "partner"'

[ruleSets.remediation]
stop = true
`,
			want:     []error{ErrRuleSetsNotSupported},
			contains: []string{"not supported in this release"},
		},
		{
			name: "HealthEventRules_ReturnsErrRuleSetsNotSupported",
			doc: `
[[ruleSets]]
name = "lpu-fault"

[[ruleSets.match.any]]
kind = "HealthEvent"
expression = 'event.componentClass == "LPU"'

[ruleSets.remediation]
stop = true
`,
			want: []error{ErrRuleSetsNotSupported},
		},
		{
			name: "Disabled_ReturnsErrRuleSetsNotSupported",
			doc: `
[[ruleSets]]
name = "off"
enabled = false

[[ruleSets.match.all]]
kind = "Node"
expression = "true"

[ruleSets.remediation]
stop = true
`,
			want: []error{ErrRuleSetsNotSupported},
		},
		{
			name: "StopFalse_ReturnsErrRemediationOutcome",
			doc: `
[[ruleSets]]
name = "no-stop"

[[ruleSets.match.all]]
kind = "Node"
expression = "true"

[ruleSets.remediation]
stop = false
`,
			want:     []error{ErrRemediationOutcome},
			absent:   ErrRuleSetsNotSupported,
			contains: []string{"remediation.stop must be true"},
		},
		{
			name: "EmptyRemediation_ReturnsErrRemediationOutcome",
			doc: `
[[ruleSets]]
name = "empty-remediation"

[[ruleSets.match.all]]
kind = "Node"
expression = "true"

[ruleSets.remediation]
`,
			want:   []error{ErrRemediationOutcome},
			absent: ErrRuleSetsNotSupported,
		},
		{
			name: "MissingRemediation_ReturnsErrMissingOutcome",
			doc: `
[[ruleSets]]
name = "no-outcome"

[[ruleSets.match.all]]
kind = "Node"
expression = "true"
`,
			want:     []error{ruleset.ErrMissingOutcome},
			absent:   ErrRuleSetsNotSupported,
			contains: []string{`"remediation"`},
		},
		{
			name: "ActionKey_ReturnsErrUnknownKey",
			doc: `
[[ruleSets]]
name = "partner-repair"

[[ruleSets.match.all]]
kind = "Node"
expression = "true"

[ruleSets.remediation]
action = "EXTERNAL_REPAIR"
`,
			want:     []error{ruleset.ErrUnknownKey, ErrRemediationOutcome},
			absent:   ErrRuleSetsNotSupported,
			contains: []string{"action"},
		},
		{
			name: "DrainKey_ReturnsErrUnknownKey",
			doc: `
[[ruleSets]]
name = "copied"

[[ruleSets.match.all]]
kind = "Node"
expression = "true"

[ruleSets.drain]
stop = true
`,
			want:     []error{ruleset.ErrUnknownKey, ruleset.ErrMissingOutcome},
			absent:   ErrRuleSetsNotSupported,
			contains: []string{"drain"},
		},
		{
			name: "MisspelledPriority_ReturnsErrUnknownKey",
			doc: `
[[ruleSets]]
name = "hold"
priorty = 100

[[ruleSets.match.all]]
kind = "Node"
expression = "true"

[ruleSets.remediation]
stop = true
`,
			want:     []error{ruleset.ErrUnknownKey},
			absent:   ErrRuleSetsNotSupported,
			contains: []string{"priorty"},
		},
		{
			name: "InvalidName_ReturnsErrInvalidName",
			doc: `
[[ruleSets]]
name = "Bad_Name"

[[ruleSets.match.all]]
kind = "Node"
expression = "true"

[ruleSets.remediation]
stop = true
`,
			want:   []error{ruleset.ErrInvalidName},
			absent: ErrRuleSetsNotSupported,
		},
		{
			name: "BadExpression_ReturnsErrRuleExpression",
			doc: `
[[ruleSets]]
name = "broken"

[[ruleSets.match.all]]
kind = "HealthEvent"
expression = "event.componentClass =="

[ruleSets.remediation]
stop = true
`,
			want:   []error{ruleset.ErrRuleExpression},
			absent: ErrRuleSetsNotSupported,
		},
		{
			name: "SecondRuleSetInvalid_NamesThatRuleSet",
			doc: `
[[ruleSets]]
name = "ok"

[[ruleSets.match.all]]
kind = "Node"
expression = "true"

[ruleSets.remediation]
stop = true

[[ruleSets]]
name = "bad"

[[ruleSets.match.all]]
kind = "Node"
expression = "true"

[ruleSets.remediation]
stop = false
`,
			want:     []error{ErrRemediationOutcome},
			absent:   ErrRuleSetsNotSupported,
			contains: []string{`ruleSets[1] "bad"`},
		},
		{
			name: "UnknownKeyAndInvalidFields_ReportsAll",
			doc: `
[[ruleSets]]
name = "Bad_Name"
priorty = 100

[[ruleSets.match.all]]
kind = "Node"
expression = "true"

[ruleSets.remediation]
stop = false
`,
			want:     []error{ruleset.ErrUnknownKey, ruleset.ErrInvalidName, ErrRemediationOutcome},
			absent:   ErrRuleSetsNotSupported,
			contains: []string{"priorty"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var cfg TomlConfig

			md, err := toml.Decode(tt.doc, &cfg)
			require.NoError(t, err)

			err = cfg.ValidateRuleSets(md)
			if len(tt.want) == 0 {
				require.NoError(t, err)

				return
			}

			for _, want := range tt.want {
				require.ErrorIs(t, err, want)
			}

			if tt.absent != nil {
				require.NotErrorIs(t, err, tt.absent)
			}

			for _, text := range tt.contains {
				require.ErrorContains(t, err, text)
			}
		})
	}
}

func TestLoad_RuleSets(t *testing.T) {
	t.Parallel()

	stopRuleSet := `
[[ruleSets]]
name = "partner-repair"

[[ruleSets.match.all]]
kind = "Node"
expression = "true"

[ruleSets.remediation]
stop = true
`

	tests := []struct {
		name     string
		doc      string
		want     error
		absent   error
		contains string
	}{
		{
			name: "NoRuleSets_Loads",
			doc:  baseConfig,
		},
		{
			name:     "ValidStop_FailsStartup",
			doc:      baseConfig + stopRuleSet,
			want:     ErrRuleSetsNotSupported,
			contains: "configuration validation failed: ruleSets is not supported in this release",
		},
		{
			name:     "ValidStopWithBadConfig_ReturnsValidateErrorFirst",
			doc:      "maxRemediationAttempts = -1\n" + baseConfig + stopRuleSet,
			absent:   ErrRuleSetsNotSupported,
			contains: "maxRemediationAttempts must be non-negative",
		},
		{
			name: "InvalidRuleSet_FailsStartup",
			doc: baseConfig + `
[[ruleSets]]
name = "partner-repair"

[[ruleSets.match.all]]
kind = "Node"
expression = "true"

[ruleSets.remediation]
action = "EXTERNAL_REPAIR"
`,
			want:     ruleset.ErrUnknownKey,
			absent:   ErrRuleSetsNotSupported,
			contains: "configuration validation failed",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			path := filepath.Join(t.TempDir(), "config.toml")
			require.NoError(t, os.WriteFile(path, []byte(tt.doc), 0o600))

			cfg, err := Load(path)
			if tt.want == nil && tt.contains == "" {
				require.NoError(t, err)
				require.Empty(t, cfg.RuleSets)
				require.Equal(t, "/etc/config", cfg.Template.MountPath)

				return
			}

			require.Nil(t, cfg)

			if tt.want != nil {
				require.ErrorIs(t, err, tt.want)
			}

			if tt.absent != nil {
				require.NotErrorIs(t, err, tt.absent)
			}

			if tt.contains != "" {
				require.ErrorContains(t, err, tt.contains)
			}
		})
	}
}

func TestLoad_MissingFile_ReturnsLoadError(t *testing.T) {
	t.Parallel()

	_, err := Load(filepath.Join(t.TempDir(), "missing.toml"))
	require.ErrorContains(t, err, "error while loading the toml Config")
}
