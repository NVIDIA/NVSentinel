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

package gpumetadata

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNormalizePCI(t *testing.T) {
	for in, want := range map[string]string{
		"00000000:8A:00.0": "0000:8a:00",
		"0000:8a:00.0":     "0000:8a:00",
		"0000:8a:00":       "0000:8a:00",
		"8a:00":            "8a:00",
	} {
		assert.Equal(t, want, NormalizePCI(in), in)
	}
}

func TestReader(t *testing.T) {
	path := filepath.Join(t.TempDir(), "gpu_metadata.json")

	r := NewReader(path)
	_, ok := r.ByUUID("GPU-1")
	assert.False(t, ok, "no file yet")

	require.NoError(t, os.WriteFile(path, []byte(`{"chassis_serial":"S1",
		"gpus":[{"uuid":"GPU-1","pci_address":"00000000:1B:00.0"}]}`), 0o600))

	g, ok := r.ByPCI("0000:1b:00.0")
	require.True(t, ok)
	assert.Equal(t, GPU{UUID: "GPU-1", PCI: "0000:1b:00"}, g)

	g, ok = r.ByUUID("GPU-1")
	require.True(t, ok)
	assert.Equal(t, "0000:1b:00", g.PCI)
	assert.Equal(t, "S1", r.ChassisSerial())

	// A broken rewrite keeps the last good copy.
	require.NoError(t, os.WriteFile(path, []byte(`{`), 0o600))
	require.NoError(t, os.Chtimes(path, time.Now(), time.Now().Add(time.Second)))

	_, ok = r.ByUUID("GPU-1")
	assert.True(t, ok)

	_, ok = NewReader("").ByUUID("GPU-1")
	assert.False(t, ok, "an empty path finds nothing")
}
