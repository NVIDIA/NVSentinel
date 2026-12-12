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

package metadata

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReader_EmptyAndMissingPath(t *testing.T) {
	assert.Empty(t, (*Reader)(nil).GetChassisSerial())
	assert.Empty(t, NewReader("").GetChassisSerial())
	assert.Empty(t, NewReader(filepath.Join(t.TempDir(), "missing.json")).GetChassisSerial())
}

func TestReader_ReadsAndReloadsChassisSerial(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "gpu_metadata.json")
	r := NewReader(path)

	// Before file appears, returns empty and picks it up once written.
	assert.Empty(t, r.GetChassisSerial())

	require.NoError(t, os.WriteFile(path, []byte(`{"chassis_serial":"SN-100"}`), 0o600))
	assert.Equal(t, "SN-100", r.GetChassisSerial())

	// Atomic replacement updates cached value.
	tmp := filepath.Join(dir, "tmp.json")
	require.NoError(t, os.WriteFile(tmp, []byte(`{"chassis_serial":"SN-200"}`), 0o600))
	require.NoError(t, os.Rename(tmp, path))
	assert.Equal(t, "SN-200", r.GetChassisSerial())

	// Corrupt replacement preserves last valid snapshot.
	tmpBad := filepath.Join(dir, "bad.json")
	require.NoError(t, os.WriteFile(tmpBad, []byte(`{invalid`), 0o600))
	require.NoError(t, os.Rename(tmpBad, path))
	assert.Equal(t, "SN-200", r.GetChassisSerial())

	// Explicit null clears serial.
	tmpNull := filepath.Join(dir, "null.json")
	require.NoError(t, os.WriteFile(tmpNull, []byte(`{"chassis_serial":null}`), 0o600))
	require.NoError(t, os.Rename(tmpNull, path))
	assert.Empty(t, r.GetChassisSerial())
}
