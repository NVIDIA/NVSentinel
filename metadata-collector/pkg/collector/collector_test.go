// Copyright (c) 2025, NVIDIA CORPORATION.  All rights reserved.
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

package collector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	gonvml "github.com/NVIDIA/go-nvml/pkg/nvml"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/metadata-collector/pkg/nic"
	"github.com/nvidia/nvsentinel/metadata-collector/pkg/nvml"
	"github.com/nvidia/nvsentinel/metadata-collector/pkg/writer"
)

type fakeNICTopoCollector struct {
	matrix *nic.TopoMatrix
	err    error
	calls  int
}

func (f *fakeNICTopoCollector) Collect(context.Context) (*nic.TopoMatrix, error) {
	f.calls++
	return f.matrix, f.err
}

// fakeNVMLClient is a test double for the nvmlClient interface.
type fakeNVMLClient struct {
	deviceCount           int
	driverVersion         string
	chassisSerial         *string
	getChassisSerialCalls int
	nvlinkErr             error
	gpuErrors             map[int]error
	gpuInfoCalls          []int
	topologyCalls         []int
}

// GetDeviceCount returns the configured device count.
func (f *fakeNVMLClient) GetDeviceCount() (int, error) {
	return f.deviceCount, nil
}

// GetDriverVersion returns the configured driver version string.
func (f *fakeNVMLClient) GetDriverVersion() (string, error) {
	return f.driverVersion, nil
}

// BuildDeviceMap returns an empty device map.
func (f *fakeNVMLClient) BuildDeviceMap() (map[string]gonvml.Device, error) {
	return map[string]gonvml.Device{}, nil
}

// ParseNVLinkTopologyWithContext returns an empty topology map and the configured error.
func (f *fakeNVMLClient) ParseNVLinkTopologyWithContext(context.Context) (map[int]nvml.GPUNVLinkTopology, error) {
	return map[int]nvml.GPUNVLinkTopology{}, f.nvlinkErr
}

// GetGPUInfo returns a stub GPUInfo for the given index.
func (f *fakeNVMLClient) GetGPUInfo(index int) (*model.GPUInfo, error) {
	f.gpuInfoCalls = append(f.gpuInfoCalls, index)
	if err := f.gpuErrors[index]; err != nil {
		return nil, err
	}

	return &model.GPUInfo{
		GPUID:      index,
		UUID:       fmt.Sprintf("GPU-test-%d", index),
		PCIAddress: fmt.Sprintf("0000:%02x:00.0", index+1),
		DeviceName: "NVIDIA Test GPU",
		NVLinks:    []model.NVLink{},
	}, nil
}

// GetChassisSerial records the call and returns the configured serial.
func (f *fakeNVMLClient) GetChassisSerial(index int) *string {
	f.getChassisSerialCalls++
	return f.chassisSerial
}

// CollectNVLinkTopology returns an empty NVSwitch set.
func (f *fakeNVMLClient) CollectNVLinkTopology(
	_ *model.GPUInfo,
	index int,
	_ map[string]gonvml.Device,
	_ map[int]nvml.GPUNVLinkTopology,
) (map[string]struct{}, error) {
	f.topologyCalls = append(f.topologyCalls, index)

	return map[string]struct{}{}, nil
}

// TestSupportsChassisSerial validates driver version gating for chassis serial collection.
func TestSupportsChassisSerial(t *testing.T) {
	tests := []struct {
		name          string
		driverVersion string
		expected      bool
	}{
		{name: "older R550 driver", driverVersion: "550.54.15", expected: false},
		{name: "older R559 driver", driverVersion: "559.99.99", expected: false},
		{name: "minimum supported R560 driver", driverVersion: "560.0.0", expected: true},
		{name: "newer driver", driverVersion: "575.51.02", expected: true},
		{name: "major version only", driverVersion: "560", expected: true},
		{name: "driver version with whitespace", driverVersion: " 560.35.03 ", expected: true},
		{name: "empty version", driverVersion: "", expected: false},
		{name: "invalid version", driverVersion: "invalid", expected: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expected, supportsChassisSerial(tc.driverVersion))
		})
	}
}

// TestCollectSkipsChassisSerialOnUnsupportedDrivers verifies that pre-R560 drivers do not call GetChassisSerial.
func TestCollectSkipsChassisSerialOnUnsupportedDrivers(t *testing.T) {
	serial := "CHASSIS-1234"
	fake := &fakeNVMLClient{
		deviceCount:   1,
		driverVersion: "550.54.15",
		chassisSerial: &serial,
	}

	collector := NewCollector(fake, &fakeNICTopoCollector{})

	metadata, err := collector.Collect(context.Background())
	require.NoError(t, err)
	assert.Nil(t, metadata.ChassisSerial)
	assert.Equal(t, 0, fake.getChassisSerialCalls)
}

// TestCollectCollectsChassisSerialOnSupportedDrivers verifies that R560+ drivers populate chassis serial.
func TestCollectCollectsChassisSerialOnSupportedDrivers(t *testing.T) {
	serial := "CHASSIS-1234"
	fake := &fakeNVMLClient{
		deviceCount:   1,
		driverVersion: "560.35.03",
		chassisSerial: &serial,
	}

	collector := NewCollector(fake, &fakeNICTopoCollector{})

	metadata, err := collector.Collect(context.Background())
	require.NoError(t, err)
	require.NotNil(t, metadata.ChassisSerial)
	assert.Equal(t, serial, *metadata.ChassisSerial)
	assert.Equal(t, 1, fake.getChassisSerialCalls)
}

// TestCollectPopulatesNICTopology verifies that the NIC topo matrix is
// copied verbatim into GPUMetadata.NICTopology and that GPU NUMA nodes
// are populated from the topo matrix.
func TestCollectPopulatesNICTopology(t *testing.T) {
	fake := &fakeNVMLClient{
		deviceCount:   2,
		driverVersion: "560.35.03",
	}

	matrix := &nic.TopoMatrix{
		GPUs:         []string{"GPU0", "GPU1"},
		NICs:         []string{"mlx5_0", "mlx5_1"},
		GPUNUMANodes: []int{0, 1},
		Relationships: map[string][]string{
			"mlx5_0": {"PIX", "SYS"},
			"mlx5_1": {"SYS", "PIX"},
		},
	}

	topo := &fakeNICTopoCollector{matrix: matrix}

	collector := NewCollector(fake, topo)

	metadata, err := collector.Collect(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 1, topo.calls)
	assert.Equal(t, matrix.Relationships, metadata.NICTopology)
	assert.Equal(t, 0, metadata.GPUs[0].NUMANode)
	assert.Equal(t, 1, metadata.GPUs[1].NUMANode)
	assert.Empty(t, collector.FailedSteps())
}

// TestCollectTopoFailureLeavesTopologyEmpty verifies the collector does
// not abort when `nvidia-smi topo -m` fails.
func TestCollectTopoFailureLeavesTopologyEmpty(t *testing.T) {
	fake := &fakeNVMLClient{deviceCount: 1, driverVersion: "560.35.03"}
	topo := &fakeNICTopoCollector{err: fmt.Errorf("nvidia-smi not available")}

	collector := NewCollector(fake, topo)

	metadata, err := collector.Collect(context.Background())
	require.NoError(t, err)
	assert.Empty(t, metadata.NICTopology)
	assert.Equal(t, []string{StepTopo}, collector.FailedSteps())
}

// TestCollectRecordsFailedSteps verifies that failed nvidia-smi steps are reported, so the
// caller can count them and keep the previous metadata file.
func TestCollectRecordsFailedSteps(t *testing.T) {
	fake := &fakeNVMLClient{deviceCount: 1, driverVersion: "560.35.03", nvlinkErr: fmt.Errorf("nvlink -R timed out")}

	collector := NewCollector(fake, &fakeNICTopoCollector{err: fmt.Errorf("topo -m exited 1")})

	_, err := collector.Collect(context.Background())
	require.NoError(t, err)
	assert.Equal(t, []string{StepNVLink, StepTopo}, collector.FailedSteps())
}

// TestCollectNoNICsLeavesTopologyEmptyButPopulatesNUMA verifies that a
// topo matrix with GPUs but no NICs still populates gpus[].numa_node
// while leaving nic_topology empty.
func TestCollectNoNICsLeavesTopologyEmptyButPopulatesNUMA(t *testing.T) {
	fake := &fakeNVMLClient{deviceCount: 1, driverVersion: "560.35.03"}
	topo := &fakeNICTopoCollector{matrix: &nic.TopoMatrix{
		GPUs:         []string{"GPU0"},
		GPUNUMANodes: []int{0},
	}}

	collector := NewCollector(fake, topo)

	metadata, err := collector.Collect(context.Background())
	require.NoError(t, err)
	assert.Empty(t, metadata.NICTopology)
	assert.Equal(t, 0, metadata.GPUs[0].NUMANode, "NUMA must be populated even without NICs")
}

// TestCollectEmptyTopoCollectorLeavesFieldsEmpty verifies that a topo
// collector returning nil matrix leaves topology fields empty.
func TestCollectEmptyTopoCollectorLeavesFieldsEmpty(t *testing.T) {
	fake := &fakeNVMLClient{deviceCount: 1, driverVersion: "560.35.03"}

	collector := NewCollector(fake, &fakeNICTopoCollector{})

	metadata, err := collector.Collect(context.Background())
	require.NoError(t, err)
	assert.Empty(t, metadata.NICTopology)
	assert.Equal(t, -1, metadata.GPUs[0].NUMANode)
}

// TestCollectGPUCountMismatchDropsTopology verifies that when the topo
// matrix reports a different GPU count than NVML, nic_topology and
// numa_node are dropped rather than silently misaligned.
func TestCollectGPUCountMismatchDropsTopology(t *testing.T) {
	fake := &fakeNVMLClient{deviceCount: 1, driverVersion: "560.35.03"}
	matrix := &nic.TopoMatrix{
		GPUs:         []string{"GPU0", "GPU1"},
		NICs:         []string{"mlx5_0"},
		GPUNUMANodes: []int{0, 1},
		Relationships: map[string][]string{
			"mlx5_0": {"PIX", "SYS"},
		},
	}

	collector := NewCollector(fake, &fakeNICTopoCollector{matrix: matrix})

	metadata, err := collector.Collect(context.Background())
	require.NoError(t, err)
	assert.Empty(t, metadata.NICTopology, "topology must be dropped on GPU count mismatch")
	assert.Equal(t, -1, metadata.GPUs[0].NUMANode, "NUMA must stay -1 when topology is dropped")
	assert.Equal(t, []string{StepTopo}, collector.FailedSteps())
}

func TestAlignTopologyToGPUs(t *testing.T) {
	gpus := func(ids ...int) *model.GPUMetadata {
		m := &model.GPUMetadata{}
		for _, id := range ids {
			m.GPUs = append(m.GPUs, model.GPUInfo{GPUID: id})
		}

		return m
	}

	tests := []struct {
		name        string
		labels      []string
		collected   *model.GPUMetadata
		deviceCount int
		want        map[int]int
		wantErr     string
	}{
		{name: "full match", labels: []string{"GPU0", "GPU1"}, collected: gpus(0, 1), deviceCount: 2,
			want: map[int]int{0: 0, 1: 1}},
		{name: "column for a skipped GPU is kept", labels: []string{"GPU0", "GPU1", "GPU2", "GPU3"},
			collected: gpus(0, 2, 3), deviceCount: 4, want: map[int]int{0: 0, 1: 1, 2: 2, 3: 3}},
		{name: "equal counts but different labels", labels: []string{"GPU0", "GPU1", "GPU2"},
			collected: gpus(0, 2, 3), deviceCount: 4, wantErr: "no column for GPU3"},
		{name: "column NVML does not report", labels: []string{"GPU0", "GPU1"}, collected: gpus(0), deviceCount: 1,
			wantErr: "not a GPU NVML reports"},
		{name: "collected GPU missing from matrix", labels: []string{"GPU0"}, collected: gpus(0, 1), deviceCount: 2,
			wantErr: "no column for GPU1"},
		{name: "malformed label", labels: []string{"GPU0", "NIC1"}, collected: gpus(0), deviceCount: 2,
			wantErr: "not of the form GPU<n>"},
		{name: "duplicate label", labels: []string{"GPU0", "GPU0"}, collected: gpus(0), deviceCount: 2,
			wantErr: "more than once"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := alignTopologyToGPUs(&nic.TopoMatrix{GPUs: tc.labels}, tc.collected, tc.deviceCount)
			if tc.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tc.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestCollect_GPUIdentityFailures_KeepsHealthyGPUs(t *testing.T) {
	tests := []struct {
		name    string
		errors  map[int]error
		wantIDs []int
	}{
		{name: "happy path", wantIDs: []int{0, 1, 2, 3}},
		{name: "lost GPU", errors: map[int]error{1: gonvml.ERROR_GPU_IS_LOST}, wantIDs: []int{0, 2, 3}},
		{name: "first GPU lost", errors: map[int]error{0: gonvml.ERROR_GPU_IS_LOST}, wantIDs: []int{1, 2, 3}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			serial := "CHASSIS-1234"
			fake := &fakeNVMLClient{
				deviceCount: 4, driverVersion: "560.35.03", chassisSerial: &serial, gpuErrors: tc.errors,
			}
			counter := prometheus.NewCounter(prometheus.CounterOpts{Name: "test_gpus_skipped_total"})
			topo := &fakeNICTopoCollector{matrix: &nic.TopoMatrix{
				GPUs:          []string{"GPU0", "GPU1", "GPU2", "GPU3"},
				GPUNUMANodes:  []int{0, 1, 2, 3},
				NICs:          []string{"mlx5_0"},
				Relationships: map[string][]string{"mlx5_0": {"PIX", "PXB", "NODE", "SYS"}},
			}}

			metadata, err := NewCollector(fake, topo, WithSkippedGPUCounter(counter)).Collect(t.Context())
			require.NoError(t, err)
			assert.Equal(t, []int{0, 1, 2, 3}, fake.gpuInfoCalls)
			assert.Equal(t, tc.wantIDs, fake.topologyCalls)
			assert.Equal(t, float64(len(tc.errors)), testutil.ToFloat64(counter))
			assert.Equal(t, &serial, metadata.ChassisSerial)
			assert.Equal(t, 1, fake.getChassisSerialCalls)

			path := filepath.Join(t.TempDir(), "gpu_metadata.json")
			w, err := writer.NewWriter(path)
			require.NoError(t, err)
			require.NoError(t, w.Write(metadata))

			data, err := os.ReadFile(path)
			require.NoError(t, err)

			var written model.GPUMetadata
			require.NoError(t, json.Unmarshal(data, &written))
			require.Len(t, written.GPUs, len(tc.wantIDs))

			for i, id := range tc.wantIDs {
				assert.Equal(t, id, written.GPUs[i].GPUID)
				assert.Equal(t, fmt.Sprintf("GPU-test-%d", id), written.GPUs[i].UUID)
				assert.Equal(t, fmt.Sprintf("0000:%02x:00.0", id+1), written.GPUs[i].PCIAddress)
			}

			// A skipped GPU keeps its matrix column, so the NIC relationships stay intact
			// and each surviving GPU gets the NUMA value of its own labeled column.
			// Each relationship list is aligned with written.GPUs, per the shared model.
			levels := topo.matrix.Relationships["mlx5_0"]
			want := make([]string, 0, len(tc.wantIDs))
			for _, id := range tc.wantIDs {
				want = append(want, levels[id])
			}
			assert.Equal(t, map[string][]string{"mlx5_0": want}, written.NICTopology)

			for _, gpu := range written.GPUs {
				assert.Equal(t, gpu.GPUID, gpu.NUMANode)
			}

			// A skipped GPU keeps its NUMA node and NIC levels in unidentified_gpus, so the NIC
			// monitor can still classify the NICs that only it uses.
			var wantUnidentified []model.UnidentifiedGPU
			for id := range 4 {
				if _, skipped := tc.errors[id]; skipped {
					wantUnidentified = append(wantUnidentified, model.UnidentifiedGPU{
						GPUID: id, NUMANode: id, NICTopology: map[string]string{"mlx5_0": levels[id]},
					})
				}
			}
			assert.Equal(t, wantUnidentified, written.UnidentifiedGPUs)
		})
	}
}

// An empty cell for a skipped GPU, from a truncated matrix row, is not published.
func TestCollect_UnidentifiedGPU_SkipsInvalidLevels(t *testing.T) {
	fake := &fakeNVMLClient{
		deviceCount: 2, driverVersion: "560.35.03", gpuErrors: map[int]error{0: gonvml.ERROR_GPU_IS_LOST},
	}
	topo := &fakeNICTopoCollector{matrix: &nic.TopoMatrix{
		GPUs:          []string{"GPU0", "GPU1"},
		GPUNUMANodes:  []int{0, 1},
		NICs:          []string{"mlx5_0", "mlx5_1"},
		Relationships: map[string][]string{"mlx5_0": {"", "SYS"}, "mlx5_1": {"NV12", "PIX"}},
	}}

	metadata, err := NewCollector(fake, topo).Collect(t.Context())
	require.NoError(t, err)
	assert.Equal(t, []model.UnidentifiedGPU{
		{GPUID: 0, NUMANode: 0, NICTopology: map[string]string{"mlx5_1": "NV12"}},
	}, metadata.UnidentifiedGPUs)
}

// A skipped GPU without usable NIC topology fails the collection, so the previous file and its
// topology stay in place for the NIC monitor. A matrix without NICs is still usable.
func TestCollect_SkippedGPU_NoNICTopology_ReturnsError(t *testing.T) {
	tests := []struct {
		name    string
		topo    *fakeNICTopoCollector
		wantErr string
	}{
		{name: "topo command fails", topo: &fakeNICTopoCollector{err: fmt.Errorf("nvidia-smi not available")},
			wantErr: "nvidia-smi not available"},
		{name: "no matrix", topo: &fakeNICTopoCollector{}, wantErr: "returned no topology matrix"},
		{name: "misaligned matrix", topo: &fakeNICTopoCollector{matrix: &nic.TopoMatrix{
			GPUs:          []string{"GPU1"},
			GPUNUMANodes:  []int{1},
			NICs:          []string{"mlx5_0"},
			Relationships: map[string][]string{"mlx5_0": {"PIX"}},
		}}, wantErr: "no column for GPU0"},
		{name: "matrix without NICs", topo: &fakeNICTopoCollector{matrix: &nic.TopoMatrix{
			GPUs:         []string{"GPU0", "GPU1"},
			GPUNUMANodes: []int{0, 1},
		}}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeNVMLClient{
				deviceCount: 2, driverVersion: "560.35.03", gpuErrors: map[int]error{1: gonvml.ERROR_GPU_IS_LOST},
			}

			collector := NewCollector(fake, tc.topo)

			metadata, err := collector.Collect(t.Context())
			if tc.wantErr == "" {
				require.NoError(t, err)
				assert.Empty(t, metadata.NICTopology)
				assert.Equal(t, 0, metadata.GPUs[0].NUMANode)
				assert.Empty(t, collector.FailedSteps())

				return
			}

			require.ErrorContains(t, err, "skipped 1 of 2 GPUs and could not collect NIC topology")
			assert.ErrorContains(t, err, tc.wantErr)
			assert.Nil(t, metadata)
		})
	}
}

// A collection that fails on a skipped GPU still reports its failed nvidia-smi steps, so they are counted.
func TestCollect_SkippedGPU_TopoFailure_RecordsFailedSteps(t *testing.T) {
	fake := &fakeNVMLClient{
		deviceCount: 2, driverVersion: "560.35.03", nvlinkErr: fmt.Errorf("nvlink -R timed out"),
		gpuErrors: map[int]error{1: gonvml.ERROR_GPU_IS_LOST},
	}

	collector := NewCollector(fake, &fakeNICTopoCollector{err: fmt.Errorf("topo -m timed out")})

	_, err := collector.Collect(t.Context())
	require.Error(t, err)
	assert.Equal(t, []string{StepNVLink, StepTopo}, collector.FailedSteps())
}

func TestCollect_AllGPUsLost_ReturnsError(t *testing.T) {
	fake := &fakeNVMLClient{
		deviceCount: 2, driverVersion: "560.35.03",
		gpuErrors: map[int]error{0: gonvml.ERROR_GPU_IS_LOST, 1: gonvml.ERROR_GPU_IS_LOST},
	}
	counter := prometheus.NewCounter(prometheus.CounterOpts{Name: "test_gpus_skipped_total"})
	topo := &fakeNICTopoCollector{}

	metadata, err := NewCollector(fake, topo, WithSkippedGPUCounter(counter)).Collect(t.Context())
	require.ErrorContains(t, err, "could not query identity for any of 2 GPUs")
	assert.Nil(t, metadata)
	assert.Equal(t, []int{0, 1}, fake.gpuInfoCalls)
	assert.Empty(t, fake.topologyCalls)
	assert.Equal(t, 0, topo.calls)
	assert.Equal(t, float64(2), testutil.ToFloat64(counter))
}

func TestCollect_ZeroGPUs_ReturnsEmptyInventory(t *testing.T) {
	fake := &fakeNVMLClient{driverVersion: "560.35.03"}

	metadata, err := NewCollector(fake, &fakeNICTopoCollector{}).Collect(t.Context())
	require.NoError(t, err)
	require.NotNil(t, metadata)
	assert.Empty(t, metadata.GPUs)
	assert.Empty(t, fake.gpuInfoCalls)
}

// topoOutput is nvidia-smi topo -m output for one GPU and two NICs named in the NIC Legend.
func topoOutput(nic0, nic1 string) string {
	return "\tGPU0\tNIC0\tNIC1\tCPU Affinity\tNUMA Affinity\n" +
		"GPU0\t X \tPXB\tSYS\t0-55\t0\n\n" +
		"NIC Legend:\n\n  NIC0: " + nic0 + "\n  NIC1: " + nic1 + "\n"
}

func TestDefaultNICTopoCollectorCollect_PairsNICsWithPCIAddresses(t *testing.T) {
	// The renamer swaps mlx5_0 and mlx5_1 through temporary names. mlx5_2 is not in the matrix.
	boot := map[string]string{"mlx5_0": "0000:1f:00.0", "mlx5_1": "0000:0c:00.0", "mlx5_2": "0000:18:00.0"}
	temporary := map[string]string{"mlx5_tmp0": "0000:1f:00.0", "mlx5_tmp1": "0000:0c:00.0", "mlx5_2": "0000:18:00.0"}
	final := map[string]string{"mlx5_0": "0000:0c:00.0", "mlx5_1": "0000:1f:00.0", "mlx5_2": "0000:18:00.0"}

	finalOutput := topoOutput("mlx5_0", "mlx5_1")
	temporaryOutput := topoOutput("mlx5_tmp0", "mlx5_tmp1")
	finalAddresses := map[string]string{"mlx5_0": "0000:0c:00.0", "mlx5_1": "0000:1f:00.0"}
	topoErr := errors.New("nvidia-smi failed")

	tests := []struct {
		name          string
		outputs       []string            // "" fails the run
		reads         []map[string]string // nil fails the read
		readErr       error
		sleepErr      error
		cancelOnFail  bool // a failed run cancels the context first
		wantNICs      []string
		wantAddresses map[string]string
		wantErr       error
		wantRuns      int
	}{
		{
			name:          "names stable",
			outputs:       []string{finalOutput},
			reads:         []map[string]string{final, final},
			wantNICs:      []string{"mlx5_0", "mlx5_1"},
			wantAddresses: finalAddresses,
			wantRuns:      1,
		},
		{
			name:    "renamed during the run, run again after the names settle",
			outputs: []string{temporaryOutput, finalOutput},
			// The run sees the temporary names, which are in neither read.
			reads:         []map[string]string{boot, temporary, final, final, final, final},
			wantNICs:      []string{"mlx5_0", "mlx5_1"},
			wantAddresses: finalAddresses,
			wantRuns:      2,
		},
		{
			name:          "address read fails while waiting for the names to settle",
			outputs:       []string{temporaryOutput, finalOutput},
			reads:         []map[string]string{boot, temporary, nil, final, final, final, final},
			wantNICs:      []string{"mlx5_0", "mlx5_1"},
			wantAddresses: finalAddresses,
			wantRuns:      2,
		},
		{
			name:     "names do not settle",
			outputs:  []string{temporaryOutput},
			reads:    []map[string]string{boot, temporary, boot, temporary, boot, temporary, boot},
			wantNICs: []string{"mlx5_tmp0", "mlx5_tmp1"},
			wantRuns: 1,
		},
		{
			name:     "renamed during every run",
			outputs:  []string{temporaryOutput, temporaryOutput, finalOutput},
			reads:    []map[string]string{boot, temporary, temporary, final, boot, boot, temporary, final},
			wantNICs: []string{"mlx5_0", "mlx5_1"},
			wantRuns: 3,
		},
		{
			name:     "nvidia-smi fails on the run after a rename",
			outputs:  []string{temporaryOutput, ""},
			reads:    []map[string]string{boot, temporary, final, final, final},
			wantNICs: []string{"mlx5_tmp0", "mlx5_tmp1"},
			wantRuns: 2,
		},
		{
			name:         "cancelled during the run after a rename",
			outputs:      []string{temporaryOutput, ""},
			reads:        []map[string]string{boot, temporary, final, final, final},
			cancelOnFail: true,
			wantErr:      context.Canceled,
			wantRuns:     2,
		},
		{
			name:     "nvidia-smi fails",
			outputs:  []string{""},
			reads:    []map[string]string{final},
			wantErr:  topoErr,
			wantRuns: 1,
		},
		{
			name:     "addresses unreadable",
			outputs:  []string{finalOutput},
			readErr:  errors.New("permission denied"),
			wantNICs: []string{"mlx5_0", "mlx5_1"},
			wantRuns: 1,
		},
		{
			name:     "cancelled while waiting for the names to settle",
			outputs:  []string{temporaryOutput},
			reads:    []map[string]string{boot, temporary},
			sleepErr: context.Canceled,
			wantErr:  context.Canceled,
			wantRuns: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			runs, reads := 0, 0
			topo := &defaultNICTopoCollector{
				runTopo: func(ctx context.Context) (string, error) {
					require.Less(t, runs, len(tt.outputs), "unexpected nvidia-smi run")
					runs++

					if out := tt.outputs[runs-1]; out != "" {
						return out, nil
					}

					if tt.cancelOnFail {
						cancel()
						return "", ctx.Err()
					}

					return "", topoErr
				},
				readAddresses: func() (map[string]string, error) {
					if tt.readErr != nil {
						return nil, tt.readErr
					}

					require.Less(t, reads, len(tt.reads), "unexpected address read")
					reads++

					if tt.reads[reads-1] == nil {
						return nil, errors.New("read failed")
					}

					return tt.reads[reads-1], nil
				},
				sleep: func(_ context.Context, d time.Duration) error {
					assert.Equal(t, settleInterval, d)
					return tt.sleepErr
				},
			}

			matrix, err := topo.Collect(ctx)
			assert.Equal(t, tt.wantRuns, runs)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantNICs, matrix.NICs)
			assert.Equal(t, tt.wantAddresses, matrix.PCIAddresses)

			if tt.readErr == nil {
				assert.Equal(t, len(tt.reads), reads, "address reads")
			}
		})
	}
}

func TestCollectPublishesNICPCIAddresses(t *testing.T) {
	addresses := map[string]string{"mlx5_0": "0000:0c:00.0", "mlx5_1": "0000:1f:00.0"}
	topo := &fakeNICTopoCollector{matrix: &nic.TopoMatrix{
		GPUs:          []string{"GPU0"},
		NICs:          []string{"mlx5_0", "mlx5_1"},
		GPUNUMANodes:  []int{0},
		Relationships: map[string][]string{"mlx5_0": {"PIX"}, "mlx5_1": {"SYS"}},
		PCIAddresses:  addresses,
	}}

	metadata, err := NewCollector(&fakeNVMLClient{deviceCount: 1, driverVersion: "560.35.03"}, topo).
		Collect(context.Background())
	require.NoError(t, err)
	assert.Equal(t, addresses, metadata.NICTopologyPCIAddresses)
}
