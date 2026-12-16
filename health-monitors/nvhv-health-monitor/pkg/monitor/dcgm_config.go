// Copyright (c) 2026, NVIDIA CORPORATION.  All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package monitor

import (
	"fmt"
	"os"
	"regexp"
	"strings"

	"sigs.k8s.io/yaml"

	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
)

type dcgmSeverity uint8

const (
	dcgmSeverityWarn dcgmSeverity = 10
	dcgmSeverityFail dcgmSeverity = 20
)

// DCGMConfig configures DCGM passive health-watch handling inside Monitor.
// It is independent of Xid handling and top-level NVHVUnreachable handling.
type DCGMConfig struct {
	Enabled            bool
	ProcessingStrategy pb.ProcessingStrategy
	Policy             *DCGMPolicy
	// ChassisSerial returns chassis_serial from gpu_metadata.json,
	// or "" when absent. Never used for GPU identities.
	ChassisSerial func() string
}

// LoadDCGMPolicy reads and validates the mounted dcgm-config.yaml.
func LoadDCGMPolicy(path string) (*DCGMPolicy, error) {
	if path == "" {
		return nil, nil
	}

	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read DCGM config file %s: %w", path, err)
	}

	var cfg struct {
		SuppressedErrorCodes []string          `json:"suppressedErrorCodes"`
		ActionOverrides      map[string]string `json:"actionOverrides"`
	}

	if err := yaml.UnmarshalStrict(data, &cfg); err != nil {
		return nil, fmt.Errorf("failed to parse DCGM config file %s: %w", path, err)
	}

	policy, err := ParseDCGMPolicy(cfg.SuppressedErrorCodes, cfg.ActionOverrides)
	if err != nil {
		return nil, fmt.Errorf("invalid DCGM configuration: %w", err)
	}

	return policy, nil
}

var dcgmCodeNamePattern = regexp.MustCompile(`^DCGM_FR_[A-Z0-9_]+$`)

// allowedOverrideActions lists every RecommendedAction accepted in
// dcgm.actionOverrides. UNKNOWN and CUSTOM are excluded.
var allowedOverrideActions = map[string]pb.RecommendedAction{
	"NONE":            pb.RecommendedAction_NONE,
	"COMPONENT_RESET": pb.RecommendedAction_COMPONENT_RESET,
	"CONTACT_SUPPORT": pb.RecommendedAction_CONTACT_SUPPORT,
	"RUN_FIELDDIAG":   pb.RecommendedAction_RUN_FIELDDIAG,
	"RESTART_VM":      pb.RecommendedAction_RESTART_VM,
	"RESTART_BM":      pb.RecommendedAction_RESTART_BM,
	"REPLACE_VM":      pb.RecommendedAction_REPLACE_VM,
	"RUN_DCGMEUD":     pb.RecommendedAction_RUN_DCGMEUD,
}

type dcgmCodeSeverityKey struct {
	code     string
	severity dcgmSeverity // zero means both severities for suppression; overrides default to FAIL
}

// DCGMPolicy holds validated DCGM suppression and action-override rules.
type DCGMPolicy struct {
	suppressed      map[dcgmCodeSeverityKey]bool
	actionOverrides map[dcgmCodeSeverityKey]pb.RecommendedAction
}

// ParseDCGMPolicy accepts new code names but rejects duplicate overrides, including aliases.
func ParseDCGMPolicy(suppressed []string, overrides map[string]string) (*DCGMPolicy, error) {
	p := &DCGMPolicy{
		suppressed:      map[dcgmCodeSeverityKey]bool{},
		actionOverrides: map[dcgmCodeSeverityKey]pb.RecommendedAction{},
	}

	for _, raw := range suppressed {
		key, err := parseDCGMKey(raw)
		if err != nil {
			return nil, fmt.Errorf("invalid dcgm.suppressedErrorCodes entry %q: %w", raw, err)
		}

		p.suppressed[key] = true
	}

	for rawKey, rawAction := range overrides {
		key, err := parseDCGMKey(rawKey)
		if err != nil {
			return nil, fmt.Errorf("invalid dcgm.actionOverrides key %q: %w", rawKey, err)
		}

		if key.severity == 0 {
			key.severity = dcgmSeverityFail
		}

		action, ok := allowedOverrideActions[strings.ToUpper(strings.TrimSpace(rawAction))]
		if !ok {
			return nil, fmt.Errorf("invalid dcgm.actionOverrides action %q for key %q", rawAction, rawKey)
		}

		if _, dup := p.actionOverrides[key]; dup {
			return nil, fmt.Errorf("duplicate dcgm.actionOverrides entry for %s (key %q)", key.code, rawKey)
		}

		p.actionOverrides[key] = action
	}

	return p, nil
}

func parseDCGMKey(raw string) (dcgmCodeSeverityKey, error) {
	name, suffix, hasSuffix := strings.Cut(raw, ":")
	name = strings.TrimSpace(name)

	if !dcgmCodeNamePattern.MatchString(name) {
		return dcgmCodeSeverityKey{}, fmt.Errorf("code %q must match DCGM_FR_<NAME>", name)
	}

	key := dcgmCodeSeverityKey{code: canonicalDCGMCode(name)}
	if !hasSuffix {
		return key, nil
	}

	switch strings.ToUpper(strings.TrimSpace(suffix)) {
	case "WARN":
		key.severity = dcgmSeverityWarn
	case "FAIL":
		key.severity = dcgmSeverityFail
	default:
		return dcgmCodeSeverityKey{}, fmt.Errorf("severity suffix %q must be WARN or FAIL", strings.TrimSpace(suffix))
	}

	return key, nil
}
