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
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestResolveManagedNodeLabel(t *testing.T) {
	const (
		newLabel     = "example.com/accelerator=true"
		oldLabel     = "example.com/gpu=true"
	)

	tests := []struct {
		name       string
		managed    string
		managedSet bool
		gpu        string
		gpuSet     bool
		wantFlag   string
		wantLabel  string
	}{
		{
			name:     "neither set gives an empty label",
			wantFlag: managedNodeLabelFlag,
		},
		{
			name:       "only the new flag set",
			managed:    newLabel,
			managedSet: true,
			wantFlag:   managedNodeLabelFlag,
			wantLabel:  newLabel,
		},
		{
			name:      "only the deprecated flag set",
			gpu:       oldLabel,
			gpuSet:    true,
			wantFlag:  gpuNodeLabelFlag,
			wantLabel: oldLabel,
		},
		{
			name:       "both set, the new flag wins",
			managed:    newLabel,
			managedSet: true,
			gpu:        oldLabel,
			gpuSet:     true,
			wantFlag:   managedNodeLabelFlag,
			wantLabel:  newLabel,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotFlag, gotLabel := resolveManagedNodeLabel(tt.managed, tt.managedSet, tt.gpu, tt.gpuSet)
			assert.Equal(t, tt.wantFlag, gotFlag)
			assert.Equal(t, tt.wantLabel, gotLabel)
		})
	}
}
