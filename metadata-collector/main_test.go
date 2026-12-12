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

// completeMetadata returns metadata with the data of both nvidia-smi steps.
func completeMetadata() *model.GPUMetadata {
	return &model.GPUMetadata{
		CollectorVersion: "v1.2.0",
		DriverVersion:    "580.95.05",
		GPUs: []model.GPUInfo{
			{UUID: "GPU-a", NVLinks: []model.NVLink{{LinkID: 0, RemoteLinkID: 34}}},
			{UUID: "GPU-b"},
		},
		NICTopology: map[string][]string{"mlx5_0": {"PIX", "SYS"}},
	}
}

// writePrevious writes completeMetadata, after edit changes it, as the previous file at path.
func writePrevious(t *testing.T, path string, edit func(*model.GPUMetadata)) {
	t.Helper()

	previous := completeMetadata()
	edit(previous)

	metadataWriter, err := writer.NewWriter(path)
	require.NoError(t, err)
	require.NoError(t, metadataWriter.Write(previous))
}

func TestPreviousCoversRun(t *testing.T) {
	path := filepath.Join(t.TempDir(), "gpu_metadata.json")

	// nvlinkFailed is this run with nvlink -R failed: its remote link IDs are -1.
	nvlinkFailed := completeMetadata()
	nvlinkFailed.GPUs[0].NVLinks[0].RemoteLinkID = -1

	assert.False(t, previousCoversRun(path, nvlinkFailed), "no previous file")

	writePrevious(t, path, func(*model.GPUMetadata) {})
	assert.True(t, previousCoversRun(path, nvlinkFailed))

	writePrevious(t, path, func(p *model.GPUMetadata) { p.GPUs[1].UUID = "GPU-c" })
	assert.False(t, previousCoversRun(path, nvlinkFailed), "different GPU")

	writePrevious(t, path, func(p *model.GPUMetadata) { p.DriverVersion = "570.172.08" })
	assert.False(t, previousCoversRun(path, nvlinkFailed), "different driver version")

	// A file from another collector version, or from before collector_version existed, can lack
	// newer fields such as nvlink_present_link_count.
	writePrevious(t, path, func(p *model.GPUMetadata) { p.CollectorVersion = "v1.1.0" })
	assert.False(t, previousCoversRun(path, nvlinkFailed), "different collector version")

	writePrevious(t, path, func(p *model.GPUMetadata) { p.CollectorVersion = "" })
	assert.False(t, previousCoversRun(path, nvlinkFailed), "no collector version")

	// On a node whose topo -m lists no NICs, neither run has nic_topology, so a failed nvlink -R
	// keeps the previous remote link IDs.
	writePrevious(t, path, func(p *model.GPUMetadata) { p.NICTopology = nil })

	noNICs := completeMetadata()
	noNICs.NICTopology = nil
	noNICs.GPUs[0].NVLinks[0].RemoteLinkID = -1
	assert.True(t, previousCoversRun(path, noNICs), "no NICs on the node")

	// The same previous file is not kept over a run that collected nic_topology.
	assert.False(t, previousCoversRun(path, nvlinkFailed), "topo data missing")

	topoFailed := completeMetadata()
	topoFailed.NICTopology = nil

	writePrevious(t, path, func(p *model.GPUMetadata) { p.GPUs[0].NVLinks[0].RemoteLinkID = -1 })
	assert.False(t, previousCoversRun(path, topoFailed), "nvlink data missing")
}

func TestKeepPreviousReason(t *testing.T) {
	path := filepath.Join(t.TempDir(), "gpu_metadata.json")
	topoFailed := completeMetadata()
	topoFailed.NICTopology = nil
	failed := []string{collector.StepTopo}

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()

	assert.Empty(t, keepPreviousReason(cancelled, path, completeMetadata(), nil), "no failed steps")
	assert.Equal(t, "shutting down", keepPreviousReason(cancelled, path, topoFailed, failed),
		"steps failed during shutdown, with no previous file")
	assert.Empty(t, keepPreviousReason(context.Background(), path, topoFailed, failed), "no previous file")

	writePrevious(t, path, func(*model.GPUMetadata) {})
	assert.NotEmpty(t, keepPreviousReason(context.Background(), path, topoFailed, failed),
		"previous file covers the run")
}
