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

package initializer

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
)

func TestValidate(t *testing.T) {
	ok := Params{NodeName: "n", PollInterval: 15 * time.Second, RequestTimeout: 90 * time.Second, ProcessingStrategy: "STORE_ONLY"}

	got, err := validate(ok)
	require.NoError(t, err, "the timeout may exceed the poll interval")
	assert.Equal(t, pb.ProcessingStrategy_STORE_ONLY, got.strategy)
	assert.Equal(t, pb.ProcessingStrategy_STORE_ONLY, got.dcgmStrategy, "unset dcgm strategy inherits top-level strategy")

	ok.DCGMProcessingStrategy = "EXECUTE_REMEDIATION"
	got, err = validate(ok)
	require.NoError(t, err)
	assert.Equal(t, pb.ProcessingStrategy_STORE_ONLY, got.strategy)
	assert.Equal(t, pb.ProcessingStrategy_EXECUTE_REMEDIATION, got.dcgmStrategy)

	ok.DCGMProcessingStrategy = "UNSPECIFIED"
	_, err = validate(ok)
	assert.ErrorContains(t, err, "unexpected dcgm-processing-strategy value")

	ok.DCGMProcessingStrategy = "BOGUS"
	_, err = validate(ok)
	assert.ErrorContains(t, err, "unexpected dcgm-processing-strategy value")
	ok.DCGMProcessingStrategy = ""

	_, err = validate(Params{PollInterval: time.Second})
	assert.ErrorContains(t, err, "node name is required")

	_, err = validate(Params{NodeName: "n"})
	assert.ErrorContains(t, err, "poll-interval must be positive")

	ok.RequestTimeout = 0
	_, err = validate(ok)
	assert.ErrorContains(t, err, "request-timeout must be positive")

	ok.RequestTimeout = time.Minute
	ok.ProcessingStrategy = "NOT_A_STRATEGY"
	_, err = validate(ok)
	assert.ErrorContains(t, err, "unexpected processingStrategy value")
}

func TestValidateDCGMConfigFile(t *testing.T) {
	base := Params{
		NodeName:           "n",
		PollInterval:       15 * time.Second,
		RequestTimeout:     160 * time.Second,
		ProcessingStrategy: "STORE_ONLY",
		DCGMEnabled:        true,
	}

	validPath := filepath.Join(t.TempDir(), "dcgm-config.yaml")
	require.NoError(t, os.WriteFile(validPath, []byte(`
suppressedErrorCodes:
  - DCGM_FR_CLOCK_THROTTLE_POWER
  - DCGM_FR_NVLINK_ERROR_CRITICAL:WARN
actionOverrides:
  DCGM_FR_NVLINK_DOWN: RESTART_VM
  "DCGM_FR_CORRUPT_INFOROM:WARN": COMPONENT_RESET
`), 0o600))

	p := base
	p.DCGMConfigPath = validPath
	got, err := validate(p)
	require.NoError(t, err)
	assert.Len(t, got.dcgmFileCfg.SuppressedErrorCodes, 2)
	assert.Equal(t, "RESTART_VM", got.dcgmFileCfg.ActionOverrides["DCGM_FR_NVLINK_DOWN"])

	badActionPath := filepath.Join(t.TempDir(), "bad-action.yaml")
	require.NoError(t, os.WriteFile(badActionPath, []byte(`
actionOverrides:
  DCGM_FR_NVLINK_DOWN: INVALID_ACTION
`), 0o600))

	p.DCGMConfigPath = badActionPath
	_, err = validate(p)
	require.Error(t, err)
	assert.ErrorContains(t, err, "invalid dcgm.actionOverrides action")

	unknownKeyPath := filepath.Join(t.TempDir(), "unknown-field.yaml")
	require.NoError(t, os.WriteFile(unknownKeyPath, []byte(`
actionOverride:
  DCGM_FR_NVLINK_DOWN: NONE
`), 0o600))

	p.DCGMConfigPath = unknownKeyPath
	_, err = validate(p)
	require.Error(t, err)
	assert.ErrorContains(t, err, "failed to parse DCGM config file")
}
