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

package config

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConfig_Validate_SkipStatusCodes(t *testing.T) {
	tests := []struct {
		name    string
		codes   []int
		wantErr string
	}{
		{name: "no list is valid"},
		{name: "every allowed status is valid", codes: []int{400, 413, 422}},
		{name: "unauthorized is refused", codes: []int{401}, wantErr: "401 is not one of [400 413 422]"},
		{name: "not found is refused", codes: []int{413, 404}, wantErr: "404 is not one of [400 413 422]"},
		{name: "too many requests is refused", codes: []int{429}, wantErr: "429 is not one of [400 413 422]"},
		{name: "server error is refused", codes: []int{503}, wantErr: "503 is not one of [400 413 422]"},
		{name: "success is refused", codes: []int{200}, wantErr: "200 is not one of [400 413 422]"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validConfig("")
			cfg.Exporter.FailureHandling.SkipStatusCodes = tc.codes

			err := cfg.Validate()
			if tc.wantErr == "" {
				require.NoError(t, err)

				return
			}

			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantErr)
		})
	}
}
