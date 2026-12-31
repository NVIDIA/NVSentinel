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

package model

type GPUMetadata struct {
	Version       string    `json:"version"`
	Timestamp     string    `json:"timestamp"`
	NodeName      string    `json:"node_name"`
	DriverVersion string    `json:"driver_version"`
	ChassisSerial *string   `json:"chassis_serial"`
	GPUs          []GPUInfo `json:"gpus"`
	NVSwitches    []string  `json:"nvswitches"`

	// NICTopology publishes the raw GPU↔NIC relationship matrix from
	// `nvidia-smi topo -m` for downstream consumers. Keys are InfiniBand
	// device names (e.g., "mlx5_0"); values are a list of topology-level
	// strings aligned to the GPUs slice, so NICTopology["mlx5_0"][i] is the
	// level between GPUs[i] and "mlx5_0". Valid level strings are "X",
	// "PIX", "PXB", "PHB", "NODE", "SYS", or "NV<n>" for NVLink bonds.
	NICTopology map[string][]string `json:"nic_topology,omitempty"`

	// NICTopologyPCIAddresses maps each NICTopology key to the PCI address
	// (e.g., "0000:9a:00.0") the device had when the matrix was collected.
	// RDMA devices can be renamed after collection, so consumers find a
	// device's row by its current PCI address. Absent when the addresses
	// could not be read, or the names changed while the matrix was
	// collected; consumers then use the NICTopology keys.
	NICTopologyPCIAddresses map[string]string `json:"nic_topology_pci_addresses,omitempty"`

	// UnidentifiedGPUs lists GPUs that NVML reports but whose identity (handle, UUID, PCI address or
	// name) could not be read, so they are missing from GPUs. Each keeps the topology data that does
	// not need the identity, so a consumer that classifies NICs, such as the NIC Health Monitor, still
	// sees the GPU's NUMA node and NIC levels. Empty when every GPU was collected.
	UnidentifiedGPUs []UnidentifiedGPU `json:"unidentified_gpus,omitempty"`
}

// UnidentifiedGPU is the topology of a GPU that is missing from GPUMetadata.GPUs.
type UnidentifiedGPU struct {
	// GPUID is the NVML index of the GPU, the N in its GPU<n> topology column.
	GPUID int `json:"gpu_id"`
	// NUMANode is the NUMA Affinity of the GPU from nvidia-smi topo -m, or -1 when unknown.
	NUMANode int `json:"numa_node"`
	// NICTopology maps each InfiniBand device name to its topology level to this GPU.
	NICTopology map[string]string `json:"nic_topology,omitempty"`
}

type GPUInfo struct {
	GPUID        int      `json:"gpu_id"`
	UUID         string   `json:"uuid"`
	PCIAddress   string   `json:"pci_address"`
	SerialNumber string   `json:"serial_number"`
	DeviceName   string   `json:"device_name"`
	NVLinks      []NVLink `json:"nvlinks"`

	// NVLinkLinkCount is the number of NVLink links the GPU hardware supports,
	// regardless of current link state: links where NVML GetNvLinkState returns
	// SUCCESS. GPUs without NVLink silicon (L40, A40) report zero, but
	// NVLink-bridge-capable PCIe cards (A100/H100 PCIe) report their bridge
	// links even when no bridge is installed, so a non-zero count does not
	// mean NVLink is in use. Zero means verifiably no NVLink hardware; nil
	// (field absent in JSON) means the count could not be collected and
	// consumers must treat capability as unknown rather than absent.
	NVLinkLinkCount *int `json:"nvlink_link_count,omitempty"`

	// NVLinkActiveLinkCount is the number of NVLink links in the ACTIVE
	// (FEATURE_ENABLED) state at collection time. Zero on an unbridged PCIe
	// card is normal steady state; zero on an SXM/HGX system usually means
	// fabric-manager link training had not finished when metadata was
	// collected, so consumers must not treat zero alone as "NVLink unused" —
	// cross-check NVLinkLinkCount and the device name. nil means unknown.
	NVLinkActiveLinkCount *int `json:"nvlink_active_link_count,omitempty"`

	// NVLinkPresentLinkCount is the number of NVLink links physically present on
	// the GPU, read from NVML_FI_DEV_NVLINK_LINK_COUNT. Unlike NVLinkLinkCount,
	// it does not depend on GetNvLinkState succeeding. nil means the field could
	// not be read; 0 means NVLink hardware is verified absent.
	NVLinkPresentLinkCount *uint64 `json:"nvlink_present_link_count,omitempty"`

	// NUMANode is the NUMA Affinity of the GPU, parsed from the
	// `nvidia-smi topo -m` output. A value of -1 means the information
	// was not available (e.g., older driver or single-socket system).
	// Consumed by the NIC Health Monitor for management-NIC exclusion.
	NUMANode int `json:"numa_node"`

	// SlowdownTLimitC is the signed HW slowdown T.Limit offset (°C) from
	// NVML_FI_DEV_TEMPERATURE_SLOWDOWN_TLIMIT. Omitted when unsupported.
	SlowdownTLimitC *int `json:"slowdown_tlimit_c,omitempty"`

	// MinorNumber is the GPU's device minor number, the N in /dev/nvidiaN,
	// from nvmlDeviceGetMinorNumber. The NVIDIA DRA driver names devices
	// gpu-<minor>, so this is what maps a DRA allocation back to a UUID.
	// nil means NVML could not report it.
	MinorNumber *int `json:"minor_number,omitempty"`
}

type NVLink struct {
	LinkID           int    `json:"link_id"`
	RemotePCIAddress string `json:"remote_pci_address"`
	RemoteLinkID     int    `json:"remote_link_id"`
}
