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

	strategy, xidStrategy, err := validate(ok)
	require.NoError(t, err, "the timeout may exceed the poll interval")
	assert.Equal(t, pb.ProcessingStrategy_STORE_ONLY, strategy)
	assert.Equal(t, pb.ProcessingStrategy_UNSPECIFIED, xidStrategy, "unset: the monitor uses processingStrategy")

	ok.XidProcessingStrategy = "EXECUTE_REMEDIATION"
	strategy, xidStrategy, err = validate(ok)
	require.NoError(t, err)
	assert.Equal(t, pb.ProcessingStrategy_STORE_ONLY, strategy, "only Xid events remediate")
	assert.Equal(t, pb.ProcessingStrategy_EXECUTE_REMEDIATION, xidStrategy)

	ok.XidProcessingStrategy = "UNSPECIFIED"
	_, _, err = validate(ok)
	assert.ErrorContains(t, err, "unexpected xidProcessingStrategy value")

	ok.XidProcessingStrategy = ""

	_, _, err = validate(Params{PollInterval: time.Second})
	assert.ErrorContains(t, err, "node name is required")

	_, _, err = validate(Params{NodeName: "n"})
	assert.ErrorContains(t, err, "poll-interval must be positive")

	ok.RequestTimeout = 0
	_, _, err = validate(ok)
	assert.ErrorContains(t, err, "request-timeout must be positive")

	ok.RequestTimeout = time.Minute
	ok.ProcessingStrategy = "NOT_A_STRATEGY"
	_, _, err = validate(ok)
	assert.ErrorContains(t, err, "unexpected processingStrategy value")
}

func TestReadBootID(t *testing.T) {
	dir := t.TempDir()
	idPath := filepath.Join(dir, "boot_id")

	_, err := readBootID(idPath)
	require.ErrorContains(t, err, "failed to read the boot ID")

	require.NoError(t, os.WriteFile(idPath, []byte("\n"), 0o600))
	_, err = readBootID(idPath)
	require.ErrorContains(t, err, "empty", "an empty boot ID cannot tell a reboot from a restart")

	require.NoError(t, os.WriteFile(idPath, []byte("b1\n"), 0o600))
	id, err := readBootID(idPath)
	require.NoError(t, err)
	assert.Equal(t, "b1", id)
}
