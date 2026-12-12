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

package annotation

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestValidationSessionRoundTrip(t *testing.T) {
	entries := []ValidationSessionEntry{
		{Name: "vr-1", Tests: []string{"dcgm-diag"}},
		{Name: "vr-2", Failed: true},
	}

	value, err := MarshalValidationSession(entries)
	require.NoError(t, err)
	assert.JSONEq(t, `[{"name":"vr-1","tests":["dcgm-diag"]},{"name":"vr-2","failed":true}]`, value)

	parsed, err := ParseValidationSession(value)
	require.NoError(t, err)
	assert.Equal(t, entries, parsed)
}

func TestParseValidationSession(t *testing.T) {
	entries, err := ParseValidationSession("")
	require.NoError(t, err)
	assert.Nil(t, entries)

	_, err = ParseValidationSession("{")
	require.Error(t, err)
	assert.Contains(t, err.Error(), ValidationSessionKey)
}

// TestEnsureValidationSessionEntry_Retry_PreservesOtherAndFailedHolds checks shared registration semantics.
func TestEnsureValidationSessionEntry_Retry_PreservesOtherAndFailedHolds(t *testing.T) {
	tests := []struct {
		name  string
		value string
		entry ValidationSessionEntry
		want  string
	}{
		{name: "new session", entry: ValidationSessionEntry{Name: "new", Tests: []string{"basic"}},
			want: `[{"name":"new","tests":["basic"]}]`},
		{name: "other hold", value: `[{"name":"old","failed":true}]`, entry: ValidationSessionEntry{Name: "new"},
			want: `[{"name":"old","failed":true},{"name":"new"}]`},
		{name: "retry failed hold", value: `[{"name":"new","tests":["basic"],"failed":true}]`,
			entry: ValidationSessionEntry{Name: "new", Tests: []string{"different"}},
			want:  `[{"name":"new","tests":["basic"],"failed":true}]`},
		{name: "resolve omitted tests", value: `[{"name":"new","failed":true}]`,
			entry: ValidationSessionEntry{Name: "new", Tests: []string{"basic"}},
			want:  `[{"name":"new","tests":["basic"],"failed":true}]`},
		{name: "retry omitted tests", value: `[{"name":"new"}]`, entry: ValidationSessionEntry{Name: "new"},
			want: `[{"name":"new"}]`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			value, err := EnsureValidationSessionEntry(tt.value, tt.entry)
			require.NoError(t, err)
			require.JSONEq(t, tt.want, value)
			again, err := EnsureValidationSessionEntry(value, tt.entry)
			require.NoError(t, err)
			require.Equal(t, value, again)
		})
	}
	_, err := EnsureValidationSessionEntry("{", ValidationSessionEntry{Name: "new"})
	require.Error(t, err)
}
