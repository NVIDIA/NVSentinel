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
	"context"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/internal/mocknvhv"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/monitor"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/statefile"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/verdict"
)

func TestValidate(t *testing.T) {
	ok := Params{NodeName: "n", PollInterval: 15 * time.Second, RequestTimeout: 90 * time.Second, ProcessingStrategy: "STORE_ONLY"}

	got, err := validate(ok)
	require.NoError(t, err, "the timeout may exceed the poll interval")
	assert.Equal(t, pb.ProcessingStrategy_STORE_ONLY, got.strategy)
	assert.Equal(t, pb.ProcessingStrategy_UNSPECIFIED, got.xidStrategy, "unset: the monitor uses processingStrategy")
	assert.Equal(t, pb.ProcessingStrategy_STORE_ONLY, got.dcgmStrategy, "unset dcgm strategy inherits top-level strategy")

	ok.DCGMProcessingStrategy = "BOGUS"
	ok.DCGMConfigPath = filepath.Join(t.TempDir(), "missing-dcgm-config.yaml")
	got, err = validate(ok)
	require.NoError(t, err, "DCGM options must be ignored when DCGM is disabled")
	assert.Equal(t, pb.ProcessingStrategy_STORE_ONLY, got.dcgmStrategy)
	assert.Nil(t, got.dcgmPolicy)

	ok.DCGMEnabled = true
	ok.DCGMConfigPath = ""
	ok.DCGMProcessingStrategy = "EXECUTE_REMEDIATION"
	got, err = validate(ok)
	require.NoError(t, err)
	assert.Equal(t, pb.ProcessingStrategy_STORE_ONLY, got.strategy)
	assert.Equal(t, pb.ProcessingStrategy_EXECUTE_REMEDIATION, got.dcgmStrategy)

	ok.DCGMProcessingStrategy = "STORE_AND_ANALYSE"
	got, err = validate(ok)
	require.NoError(t, err)
	assert.Equal(t, pb.ProcessingStrategy_STORE_AND_ANALYSE, got.dcgmStrategy)

	for _, invalid := range []string{"UNSPECIFIED", "BOGUS"} {
		ok.DCGMProcessingStrategy = invalid
		_, err = validate(ok)
		assert.ErrorContains(t, err, "unexpected dcgm-processing-strategy value")
	}

	ok.DCGMEnabled = false
	ok.DCGMProcessingStrategy = ""

	ok.XidProcessingStrategy = "EXECUTE_REMEDIATION"
	got, err = validate(ok)
	require.NoError(t, err)
	assert.Equal(t, pb.ProcessingStrategy_STORE_ONLY, got.strategy, "only Xid events remediate")
	assert.Equal(t, pb.ProcessingStrategy_EXECUTE_REMEDIATION, got.xidStrategy)

	ok.XidProcessingStrategy = "UNSPECIFIED"
	_, err = validate(ok)
	assert.ErrorContains(t, err, "unexpected xidProcessingStrategy value")

	ok.XidProcessingStrategy = ""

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
	p := Params{
		NodeName:           "n",
		PollInterval:       15 * time.Second,
		RequestTimeout:     160 * time.Second,
		ProcessingStrategy: "STORE_ONLY",
		DCGMEnabled:        true,
		DCGMConfigPath:     filepath.Join(t.TempDir(), "dcgm-config.yaml"),
	}

	for _, tc := range []struct{ name, config, wantErr string }{
		{"valid", `suppressedErrorCodes: [DCGM_FR_CLOCK_THROTTLE_POWER, "DCGM_FR_NVLINK_ERROR_CRITICAL:WARN"]
actionOverrides: {DCGM_FR_NVLINK_DOWN: RESTART_VM, "DCGM_FR_CORRUPT_INFOROM:WARN": COMPONENT_RESET}`, ""},
		{"bad action", "actionOverrides: {DCGM_FR_NVLINK_DOWN: INVALID_ACTION}", "invalid dcgm.actionOverrides action"},
		{"unknown field", "actionOverride: {DCGM_FR_NVLINK_DOWN: NONE}", "failed to parse DCGM config file"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, os.WriteFile(p.DCGMConfigPath, []byte(tc.config), 0o600))
			got, err := validate(p)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}

			require.NoError(t, err)
			assert.NotNil(t, got.dcgmPolicy)
		})
	}
}

type capturingConnector struct {
	pb.UnimplementedPlatformConnectorServer

	mu      sync.Mutex
	batches [][]*pb.HealthEvent
}

func (c *capturingConnector) HealthEventOccurredV1(
	_ context.Context, in *pb.HealthEvents,
) (*emptypb.Empty, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.batches = append(c.batches, in.GetEvents())

	return &emptypb.Empty{}, nil
}

func (c *capturingConnector) allBatches() [][]*pb.HealthEvent {
	c.mu.Lock()
	defer c.mu.Unlock()

	out := make([][]*pb.HealthEvent, len(c.batches))
	copy(out, c.batches)

	return out
}

func TestInitializeAll_DCGMPolicyWiring(t *testing.T) {
	t.Setenv("HEALTH_PUBLISH_TARGET", "")

	dir := t.TempDir()
	bootFile := filepath.Join(dir, "boot_id")
	metaFile := filepath.Join(dir, "gpu_metadata.json")
	cfgFile := filepath.Join(dir, "dcgm-config.yaml")

	require.NoError(t, os.WriteFile(bootFile, []byte("boot-test-1\n"), 0o600))
	require.NoError(t, os.WriteFile(metaFile, []byte(`{"chassis_serial":"CHASSIS-99"}`), 0o600))
	require.NoError(t, os.WriteFile(cfgFile, []byte(
		"suppressedErrorCodes:\n  - DCGM_FR_CLOCK_THROTTLE_POWER\n"+
			"actionOverrides:\n  DCGM_FR_NVLINK_DOWN: RESTART_VM\n",
	), 0o600))

	prevBootIDPath := bootIDPath
	bootIDPath = bootFile

	t.Cleanup(func() { bootIDPath = prevBootIDPath })

	nvhvSrv, nvhvAddr := mocknvhv.Start(t, mocknvhv.Options{})

	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	connector := &capturingConnector{}
	pcSrv := grpc.NewServer()
	pb.RegisterPlatformConnectorServer(pcSrv, connector)

	go func() { _ = pcSrv.Serve(lis) }()

	t.Cleanup(pcSrv.Stop)

	comps, err := InitializeAll(Params{
		NVHVAddress:             nvhvAddr,
		NodeName:                "init-dcgm-node",
		PollInterval:            15 * time.Second,
		RequestTimeout:          5 * time.Second,
		UnreachableAfter:        5 * time.Minute,
		CollectionFailureAfter:  5 * time.Minute,
		StateFile:               filepath.Join(dir, "state.json"),
		ProcessingStrategy:      "STORE_ONLY",
		DCGMEnabled:             true,
		DCGMProcessingStrategy:  "EXECUTE_REMEDIATION",
		DCGMConfigPath:          cfgFile,
		MetadataPath:            metaFile,
		PlatformConnectorSocket: lis.Addr().String(),
	})
	require.NoError(t, err)
	t.Cleanup(comps.Close)

	observed := map[string]string{
		"dcgm_gpu_id":      "GPU-1",
		"dcgm_pci_address": "00000000:1A:00.0",
	}

	nvhvSrv.Set(&verdict.Verdict{
		SchemaVersion: "v1",
		Results: []verdict.Result{
			{
				CheckID:            "dcgm_health_nvlink_down",
				Severity:           verdict.Critical,
				Category:           "nvlink",
				OperationalState:   "drain",
				RemediationActions: []string{"reset_gpu"},
				Messages:           []string{"NVLink down"},
				AffectedEntities:   []string{"GPU-1"},
				ObservedStrings:    observed,
			},
			{
				CheckID:            "dcgm_health_clocks_event_power",
				Severity:           verdict.Critical,
				Category:           "gpu",
				OperationalState:   "drain",
				RemediationActions: []string{"reset_gpu"},
				Messages:           []string{"power throttle"},
				AffectedEntities:   []string{"GPU-1"},
				ObservedStrings:    observed,
			},
		},
	}, nil)

	comps.Poller.Poll(t.Context())

	batches := connector.allBatches()
	require.Len(t, batches, 1)

	var nvlinkFault *pb.HealthEvent

	for _, e := range batches[0] {
		assert.NotContains(t, e.GetErrorCode(), "DCGM_FR_CLOCKS_EVENT_POWER")
		assert.Equal(t, pb.ProcessingStrategy_EXECUTE_REMEDIATION, e.GetProcessingStrategy())
		assert.Equal(t, "CHASSIS-99", e.GetMetadata()["chassis_serial"])

		if e.GetCheckName() == monitor.DCGMWatchNvlink && !e.GetIsHealthy() {
			nvlinkFault = e
		}
	}

	require.NotNil(t, nvlinkFault)
	assert.Equal(t, []string{"DCGM_FR_NVLINK_DOWN"}, nvlinkFault.GetErrorCode())
	assert.Equal(t, pb.RecommendedAction_RESTART_VM, nvlinkFault.GetRecommendedAction())
	assert.True(t, nvlinkFault.GetIsFatal())
	assert.Equal(t, "true", nvlinkFault.GetMetadata()[model.MetadataForcePublish])

	nvhvSrv.Set(&verdict.Verdict{
		SchemaVersion: "v1",
		Results: []verdict.Result{{
			CheckID:         "dcgm_health_nvlink_down",
			Severity:        verdict.Pass,
			Category:        "nvlink",
			ObservedStrings: observed,
		}},
	}, nil)

	comps.Poller.Poll(t.Context())

	batches = connector.allBatches()
	require.Len(t, batches, 2)
	require.Len(t, batches[1], 1)

	recovery := batches[1][0]
	assert.Equal(t, monitor.DCGMWatchNvlink, recovery.GetCheckName())
	assert.True(t, recovery.GetIsHealthy())
	assert.Empty(t, recovery.GetErrorCode())
	assert.Equal(t, nvlinkFault.GetEntitiesImpacted(), recovery.GetEntitiesImpacted())
	assert.Equal(t, pb.ProcessingStrategy_EXECUTE_REMEDIATION, recovery.GetProcessingStrategy())
}

func TestLoadStateOverwritesOnlyAFileWithNothingToKeep(t *testing.T) {
	for _, tc := range []struct {
		name, content string
		saves         bool
	}{
		{"broken JSON", `{"xidLastToMicros":`, true},
		{"unknown format", `{"dcgmInventory":[]}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "state.json")
			require.NoError(t, os.WriteFile(path, []byte(tc.content), 0o600))

			_, save := loadState(statefile.File{Path: path})
			assert.Equal(t, tc.saves, save != nil)
		})
	}
}
