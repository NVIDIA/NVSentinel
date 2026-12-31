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

package nic

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReadPCIAddresses(t *testing.T) {
	dir := t.TempDir()
	uevents := map[string]string{
		"mlx5_0": "DRIVER=mlx5_core\nPCI_CLASS=20000\nPCI_SLOT_NAME=0000:0c:00.0\nMODALIAS=pci:v000015B3\n",
		"mlx5_1": "DRIVER=mlx5_core\nPCI_SLOT_NAME=0000:1f:00.0\n",
		"rxe0":   "DRIVER=rdma_rxe\n",
	}

	for name, uevent := range uevents {
		require.NoError(t, os.MkdirAll(filepath.Join(dir, name, "device"), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(dir, name, "device", "uevent"), []byte(uevent), 0o644))
	}

	addresses, err := ReadPCIAddresses(dir)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"mlx5_0": "0000:0c:00.0", "mlx5_1": "0000:1f:00.0"}, addresses)
}

func TestReadPCIAddresses_NoRDMADevices_ReturnsEmpty(t *testing.T) {
	addresses, err := ReadPCIAddresses(filepath.Join(t.TempDir(), "infiniband"))
	require.NoError(t, err)
	assert.Empty(t, addresses)
}

func TestReadPCIAddresses_DeviceGoneWhileReading_LeftOut(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(dir, "mlx5_0"), 0o755))

	addresses, err := ReadPCIAddresses(dir)
	require.NoError(t, err)
	assert.Empty(t, addresses)
}

func TestReadPCIAddresses_UnreadableUevent_ReturnsError(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "mlx5_0", "device", "uevent"), 0o755))

	_, err := ReadPCIAddresses(dir)
	require.Error(t, err)
}
