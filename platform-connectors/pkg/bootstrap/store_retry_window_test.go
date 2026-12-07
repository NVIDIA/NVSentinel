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

package bootstrap

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/platform-connectors/pkg/connectors/store"
)

// TestStoreRetryWindow_PostgreSQLOnly_DefaultsAndRefusals checks that the store
// connector's retry window applies to PostgreSQL alone, whose writes fail at
// once while the server is down. Absent or zero selects the default, which is
// what a chart that predates the key renders, and a value that is not a
// positive duration is refused rather than read as something else.
func TestStoreRetryWindow_PostgreSQLOnly_DefaultsAndRefusals(t *testing.T) {
	postgres := func(window any) map[string]any {
		raw := map[string]any{"enablePostgresDBStorePlatformConnector": "true"}
		if window != nil {
			raw["StoreConnectorRetryWindow"] = window
		}

		return raw
	}

	tests := []struct {
		name    string
		raw     map[string]any
		want    time.Duration
		wantErr string
	}{
		{name: "PostgreSQL without the key gets the default", raw: postgres(nil), want: store.DefaultPostgreSQLRetryWindow},
		{name: "a configured window", raw: postgres("90s"), want: 90 * time.Second},
		{name: "zero selects the default", raw: postgres("0s"), want: store.DefaultPostgreSQLRetryWindow},
		{name: "a negative window is refused", raw: postgres("-1s"), wantErr: "must not be negative"},
		{name: "a value that is not a duration is refused", raw: postgres("soon"), wantErr: "StoreConnectorRetryWindow"},
		{name: "a number without a unit is refused", raw: postgres(json.Number("300")), wantErr: "StoreConnectorRetryWindow"},
		{
			name: "MongoDB keeps retrying by count alone",
			raw:  map[string]any{"enableMongoDBStorePlatformConnector": "true", "StoreConnectorRetryWindow": "90s"},
			want: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := storeRetryWindow(tt.raw)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
}
