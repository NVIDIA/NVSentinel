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

package main

import (
	"context"
	"flag"
	"io"
	"path/filepath"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/metadata-collector/pkg/collector"
	"github.com/nvidia/nvsentinel/metadata-collector/pkg/writer"
)

// An older pod spec or host setup still passes the flags of the pod device mapper. metadata-collector must parse
// them, including a bare boolean --pod-mapper-enabled, and report which ones it ignores.
func TestMovedFlags_OlderCommandLine_ParsesAndReportsThem(t *testing.T) {
	flags := flag.NewFlagSet("test", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	flags.String("output-path", "", "")

	for _, name := range movedFlags {
		flags.String(name, "", "")
	}

	flags.Bool(movedBoolFlag, true, "")

	require.NoError(t, flags.Parse([]string{
		"--output-path=/var/lib/nvsentinel/gpu_metadata.json",
		"--pod-mapper-enabled",
		"--pod-mapper-max-consecutive-failures=10",
		"--config=/etc/config/config.toml",
		"--kubeconfig=/etc/kubeconfig",
		"--kubelet-kubeconfig=/etc/kubelet.kubeconfig",
	}))
	assert.ElementsMatch(t, []string{
		"pod-mapper-enabled", "pod-mapper-max-consecutive-failures", "config", "kubeconfig", "kubelet-kubeconfig",
	}, setMovedFlags(flags))
}

func TestMovedFlags_CurrentCommandLine_ReportsNone(t *testing.T) {
	flags := flag.NewFlagSet("test", flag.ContinueOnError)
	flags.String("output-path", "", "")

	for _, name := range movedFlags {
		flags.String(name, "", "")
	}

	require.NoError(t, flags.Parse([]string{"--output-path=/var/lib/nvsentinel/gpu_metadata.json"}))
	assert.Empty(t, setMovedFlags(flags))
}

// Alerts on a stalled collection depend on this metric being scrapeable at 0 before collection
// completes, so its name and starting value are part of the contract.
func TestCollectionCompletedGauge_StartsAtZero(t *testing.T) {
	reg := prometheus.NewRegistry()
	gauge := newCollectionCompletedGauge(reg)

	count, err := testutil.GatherAndCount(reg, "metadata_collector_collection_completed_timestamp_seconds")
	require.NoError(t, err)
	assert.Equal(t, 1, count)
	assert.Zero(t, testutil.ToFloat64(gauge))

	gauge.SetToCurrentTime()
	assert.InDelta(t, float64(time.Now().Unix()), testutil.ToFloat64(gauge), 5)
}

// goodRun returns the metadata of a run where every nvidia-smi step succeeded, on a fake node.
func goodRun() *model.GPUMetadata {
	return &model.GPUMetadata{
		DriverVersion: "580.95.05",
		GPUs: []model.GPUInfo{
			{UUID: "GPU-a", NUMANode: 0, NVLinks: []model.NVLink{
				{LinkID: 0, RemotePCIAddress: "0000:05:00.0", RemoteLinkID: 34},
				{LinkID: 1, RemotePCIAddress: "0000:06:00.0", RemoteLinkID: 12},
			}},
			{UUID: "GPU-b", NUMANode: 1, NVLinks: []model.NVLink{
				{LinkID: 0, RemotePCIAddress: "0000:05:00.0", RemoteLinkID: 35},
			}},
		},
		NICTopology:             map[string][]string{"mlx5_0": {"PIX", "SYS"}},
		NICTopologyPCIAddresses: map[string]string{"mlx5_0": "0000:0c:00.0"},
	}
}

// failedRun returns goodRun as it is collected when the given steps fail.
func failedRun(steps ...string) *model.GPUMetadata {
	metadata := goodRun()

	for _, step := range steps {
		switch step {
		case collector.StepTopo:
			metadata.NICTopology = nil
			metadata.NICTopologyPCIAddresses = nil
			for i := range metadata.GPUs {
				metadata.GPUs[i].NUMANode = -1
			}
		case collector.StepNVLink:
			for i := range metadata.GPUs {
				for j := range metadata.GPUs[i].NVLinks {
					metadata.GPUs[i].NVLinks[j].RemoteLinkID = -1
				}
			}
		}
	}

	return metadata
}

// writePrevious writes goodRun, after edit changes it, as the previous file at path.
func writePrevious(t *testing.T, path string, edit func(*model.GPUMetadata)) {
	t.Helper()

	previous := goodRun()
	edit(previous)

	metadataWriter, err := writer.NewWriter(path)
	require.NoError(t, err)
	require.NoError(t, metadataWriter.Write(previous))
}

// Carrying a good run over into a failed run of the same node must give the good run back, so a
// field that a step fills but the carry-over forgets fails here.
func TestCarryOverFailedSteps_RoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "gpu_metadata.json")
	writePrevious(t, path, func(*model.GPUMetadata) {})

	both := []string{collector.StepNVLink, collector.StepTopo}
	metadata := failedRun(both...)

	assert.Equal(t, both, carryOverFailedSteps(path, metadata, both))
	assert.Equal(t, goodRun(), metadata)
}

func TestCarryOverFailedSteps(t *testing.T) {
	both := []string{collector.StepNVLink, collector.StepTopo}

	tests := []struct {
		name     string
		previous func(*model.GPUMetadata) // nil: no previous file
		failed   []string
		carried  []string
		want     func(*model.GPUMetadata) // applied to failedRun(failed...) for the expected result
	}{
		{name: "no previous file", failed: both},
		{
			name:     "different driver version",
			previous: func(p *model.GPUMetadata) { p.DriverVersion = "570.172.08" },
			failed:   both,
		},
		{
			name:     "GPUs in a different order",
			previous: func(p *model.GPUMetadata) { p.GPUs[0], p.GPUs[1] = p.GPUs[1], p.GPUs[0] },
			failed:   both,
		},
		{
			name:     "only topo failed leaves the link IDs of this run",
			previous: func(p *model.GPUMetadata) { p.GPUs[0].NVLinks[0].RemoteLinkID = 99 },
			failed:   []string{collector.StepTopo},
			carried:  []string{collector.StepTopo},
			want: func(m *model.GPUMetadata) {
				m.NICTopology = goodRun().NICTopology
				m.NICTopologyPCIAddresses = goodRun().NICTopologyPCIAddresses
				m.GPUs[0].NUMANode, m.GPUs[1].NUMANode = 0, 1
			},
		},
		{
			name:     "only nvlink failed leaves the topology of this run",
			previous: func(p *model.GPUMetadata) { p.NICTopology = map[string][]string{"mlx5_9": {"SYS", "SYS"}} },
			failed:   []string{collector.StepNVLink},
			carried:  []string{collector.StepNVLink},
			want:     func(m *model.GPUMetadata) { *m = *goodRun() },
		},
		{
			name:     "link with a different remote PCI address is not matched",
			previous: func(p *model.GPUMetadata) { p.GPUs[0].NVLinks[1].RemotePCIAddress = "0000:07:00.0" },
			failed:   []string{collector.StepNVLink},
			carried:  []string{collector.StepNVLink},
			want: func(m *model.GPUMetadata) {
				m.GPUs[0].NVLinks[0].RemoteLinkID = 34
				m.GPUs[1].NVLinks[0].RemoteLinkID = 35
			},
		},
		{
			name:     "previous file without nic_topology, as on a node without NICs",
			previous: func(p *model.GPUMetadata) { p.NICTopology = nil },
			failed:   []string{collector.StepTopo},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "gpu_metadata.json")
			if tt.previous != nil {
				writePrevious(t, path, tt.previous)
			}

			want := failedRun(tt.failed...)
			if tt.want != nil {
				tt.want(want)
			}

			metadata := failedRun(tt.failed...)
			assert.Equal(t, tt.carried, carryOverFailedSteps(path, metadata, tt.failed))
			assert.Equal(t, want, metadata)
		})
	}
}

func TestPrepareWrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "gpu_metadata.json")
	writePrevious(t, path, func(*model.GPUMetadata) {})

	failed := []string{collector.StepTopo}

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()

	metadata := failedRun(failed...)
	assert.False(t, prepareWrite(cancelled, path, metadata, failed), "steps failed during shutdown")
	assert.Equal(t, failedRun(failed...), metadata, "nothing carried over during shutdown")

	assert.True(t, prepareWrite(cancelled, path, goodRun(), nil), "no failed steps")

	metadata = failedRun(failed...)
	assert.True(t, prepareWrite(context.Background(), path, metadata, failed))
	assert.Equal(t, goodRun(), metadata, "failed steps carried over")
}
