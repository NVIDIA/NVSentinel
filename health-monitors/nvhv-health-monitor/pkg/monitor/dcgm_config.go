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
	Enabled              bool
	ProcessingStrategy   pb.ProcessingStrategy
	SuppressedErrorCodes []string
	ActionOverrides      map[string]string
	// ChassisSerial returns metadata.chassis_serial from gpu_metadata.json,
	// or "" when absent. Never used for GPU identities.
	ChassisSerial func() string
}

// DCGMFileConfig is the schema of the mounted dcgm-config.yaml ConfigMap file.
type DCGMFileConfig struct {
	SuppressedErrorCodes []string          `json:"suppressedErrorCodes"`
	ActionOverrides      map[string]string `json:"actionOverrides"`
}

// LoadDCGMConfigFile reads and strictly parses dcgm-config.yaml.
func LoadDCGMConfigFile(path string) (DCGMFileConfig, error) {
	if path == "" {
		return DCGMFileConfig{}, nil
	}

	data, err := os.ReadFile(path)
	if err != nil {
		return DCGMFileConfig{}, fmt.Errorf("failed to read DCGM config file %s: %w", path, err)
	}

	var cfg DCGMFileConfig
	if err := yaml.UnmarshalStrict(data, &cfg); err != nil {
		return DCGMFileConfig{}, fmt.Errorf("failed to parse DCGM config file %s: %w", path, err)
	}

	return cfg, nil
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
	severity dcgmSeverity
}

type dcgmPolicy struct {
	suppressAll      map[string]bool
	suppressSeverity map[dcgmCodeSeverityKey]bool
	actionOverrides  map[dcgmCodeSeverityKey]pb.RecommendedAction
}

// ValidateDCGMPolicy parses and validates suppressedErrorCodes and
// actionOverrides. Code names are validated by syntax (DCGM_FR_[A-Z0-9_]+) so
// newer DCGM codes can be configured without a monitor release, while aliases
// such as CLOCK_THROTTLE_* and CLOCKS_EVENT_* are canonicalized and checked
// for duplicates.
func ValidateDCGMPolicy(suppressed []string, overrides map[string]string) error {
	_, err := newDCGMPolicy(suppressed, overrides)

	return err
}

func newDCGMPolicy(suppressed []string, overrides map[string]string) (*dcgmPolicy, error) {
	p := &dcgmPolicy{
		suppressAll:      map[string]bool{},
		suppressSeverity: map[dcgmCodeSeverityKey]bool{},
		actionOverrides:  map[dcgmCodeSeverityKey]pb.RecommendedAction{},
	}

	if err := p.loadSuppressed(suppressed); err != nil {
		return nil, err
	}

	if err := p.loadOverrides(overrides); err != nil {
		return nil, err
	}

	return p, nil
}

func (p *dcgmPolicy) loadSuppressed(entries []string) error {
	for _, raw := range entries {
		code, sev, hasSev, err := parseDCGMKey(raw)
		if err != nil {
			return fmt.Errorf("invalid dcgm.suppressedErrorCodes entry %q: %w", raw, err)
		}

		if !hasSev {
			p.suppressAll[code] = true

			continue
		}

		p.suppressSeverity[dcgmCodeSeverityKey{code: code, severity: sev}] = true
	}

	return nil
}

func (p *dcgmPolicy) loadOverrides(entries map[string]string) error {
	for rawKey, rawAction := range entries {
		code, sev, hasSev, err := parseDCGMKey(rawKey)
		if err != nil {
			return fmt.Errorf("invalid dcgm.actionOverrides key %q: %w", rawKey, err)
		}

		if !hasSev {
			sev = dcgmSeverityFail
		}

		action, ok := allowedOverrideActions[strings.ToUpper(strings.TrimSpace(rawAction))]
		if !ok {
			return fmt.Errorf("invalid dcgm.actionOverrides action %q for key %q", rawAction, rawKey)
		}

		k := dcgmCodeSeverityKey{code: code, severity: sev}
		if _, dup := p.actionOverrides[k]; dup {
			return fmt.Errorf("duplicate dcgm.actionOverrides entry for %s (key %q)", code, rawKey)
		}

		p.actionOverrides[k] = action
	}

	return nil
}

// parseDCGMKey parses "DCGM_FR_<NAME>", "DCGM_FR_<NAME>:FAIL", or
// "DCGM_FR_<NAME>:WARN" (case-insensitive severity suffix), returning the
// canonical code name.
func parseDCGMKey(raw string) (code string, sev dcgmSeverity, hasSev bool, err error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", 0, false, fmt.Errorf("entry must not be empty")
	}

	namePart, sevPart, hasColon := strings.Cut(trimmed, ":")
	name := strings.TrimSpace(namePart)

	if !dcgmCodeNamePattern.MatchString(name) {
		return "", 0, false, fmt.Errorf("code %q must match DCGM_FR_<NAME>", name)
	}

	canonical := canonicalDCGMCode(name)
	if !hasColon {
		return canonical, 0, false, nil
	}

	switch strings.ToUpper(strings.TrimSpace(sevPart)) {
	case "WARN":
		return canonical, dcgmSeverityWarn, true, nil
	case "FAIL":
		return canonical, dcgmSeverityFail, true, nil
	default:
		return "", 0, false, fmt.Errorf("severity suffix %q must be WARN or FAIL", strings.TrimSpace(sevPart))
	}
}

func (p *dcgmPolicy) isSuppressed(code string, sev dcgmSeverity) bool {
	if p == nil {
		return false
	}

	canonical := canonicalDCGMCode(code)

	return p.suppressAll[canonical] || p.suppressSeverity[dcgmCodeSeverityKey{code: canonical, severity: sev}]
}

func (p *dcgmPolicy) overrideAction(code string, sev dcgmSeverity) (pb.RecommendedAction, bool) {
	if p == nil {
		return 0, false
	}

	action, ok := p.actionOverrides[dcgmCodeSeverityKey{code: canonicalDCGMCode(code), severity: sev}]

	return action, ok
}
