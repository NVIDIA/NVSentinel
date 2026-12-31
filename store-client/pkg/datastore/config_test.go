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

package datastore

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLoadDatastoreConfig_MaxConnectionsEnv_PopulatesOptions(t *testing.T) {
	tests := []struct {
		name     string
		provider DataStoreProvider
		env      string
		wantSet  bool
		want     string
	}{
		{name: "set value lands in the maxConnections option", provider: ProviderMongoDB, env: "30", wantSet: true, want: "30"},
		{name: "unset leaves the option absent", provider: ProviderPostgreSQL, env: "", wantSet: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("DATASTORE_PROVIDER", string(tt.provider))
			t.Setenv("DATASTORE_MAX_CONNECTIONS", tt.env)

			config, err := LoadDatastoreConfig()
			require.NoError(t, err)

			got, set := config.Options["maxConnections"]
			assert.Equal(t, tt.wantSet, set)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestMaxConnections_Precedence_OptionThenEnvironmentThenZero(t *testing.T) {
	tests := []struct {
		name    string
		env     string
		options map[string]string
		want    int
	}{
		{name: "nothing configured is zero, the provider default", env: "", options: nil, want: 0},
		{name: "empty options and no environment is zero", env: "", options: map[string]string{}, want: 0},
		{
			name: "the option wins over the environment",
			env:  "40", options: map[string]string{"maxConnections": "10"}, want: 10,
		},
		{name: "the environment is the fallback", env: "40", options: nil, want: 40},
		{
			name: "an invalid option falls through to the environment",
			env:  "40", options: map[string]string{"maxConnections": "abc"}, want: 40,
		},
		{
			name: "invalid values everywhere fall through to zero",
			env:  "-5", options: map[string]string{"maxConnections": "0"}, want: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("DATASTORE_MAX_CONNECTIONS", tt.env)
			assert.Equal(t, tt.want, MaxConnections(tt.options))
		})
	}
}

func TestLoadDatastoreConfig_HealthEventsRetentionEnv_PopulatesOptions(t *testing.T) {
	t.Setenv("DATASTORE_PROVIDER", "postgresql")
	t.Setenv("DATASTORE_HEALTH_EVENTS_RETENTION", "720h")
	t.Setenv("DATASTORE_HEALTH_EVENTS_CLEANUP_INTERVAL", "30m")
	t.Setenv("DATASTORE_HEALTH_EVENTS_CLEANUP_BATCH_SIZE", "500")
	t.Setenv("DATASTORE_HEALTH_EVENTS_CLEANUP_MAX_BATCHES", "20")

	config, err := LoadDatastoreConfig()
	require.NoError(t, err)
	require.Equal(t, "720h", config.Options["healthEventsRetention"])
	require.Equal(t, "30m", config.Options["healthEventsCleanupInterval"])
	require.Equal(t, "500", config.Options["healthEventsCleanupBatchSize"])
	require.Equal(t, "20", config.Options["healthEventsCleanupMaxBatches"])
}

func TestLoadDatastoreConfig_CleanupEnv_PopulatesOptionsWithoutRejectingInvalidValues(t *testing.T) {
	t.Setenv("DATASTORE_PROVIDER", "postgresql")
	for _, raw := range []string{"", "0", "7d", "168h"} {
		t.Run(raw, func(t *testing.T) {
			t.Setenv("DATASTORE_CHANGELOG_RETENTION", raw)
			t.Setenv("DATASTORE_CHANGELOG_CLEANUP_INTERVAL", "2h")
			t.Setenv("DATASTORE_CHANGELOG_CLEANUP_BATCH_SIZE", "50")
			t.Setenv("DATASTORE_CHANGELOG_CLEANUP_MAX_BATCHES", "5")
			config, err := LoadDatastoreConfig()
			require.NoError(t, err)
			require.Equal(t, raw, config.Options["changelogRetention"])
			require.Equal(t, "2h", config.Options["changelogCleanupInterval"])
			require.Equal(t, "50", config.Options["changelogCleanupBatchSize"])
			require.Equal(t, "5", config.Options["changelogCleanupMaxBatches"])
		})
	}
}

func TestConnMaxIdleTime_Precedence_OptionThenEnvironmentThenUnset(t *testing.T) {
	tests := []struct {
		name    string
		env     string
		options map[string]string
		want    time.Duration
		wantSet bool
	}{
		{name: "nothing configured is unset, the provider default"},
		{name: "the option wins over the environment", env: "1m", options: map[string]string{"connMaxIdleTime": "30s"},
			want: 30 * time.Second, wantSet: true},
		{name: "the environment is the fallback", env: "1m", want: time.Minute, wantSet: true},
		{name: "zero is a setting, it keeps idle connections open", env: "0", want: 0, wantSet: true},
		{name: "an invalid option falls through to the environment", env: "20s",
			options: map[string]string{"connMaxIdleTime": "10"}, want: 20 * time.Second, wantSet: true},
		{name: "invalid and negative values everywhere leave it unset", env: "-1s",
			options: map[string]string{"connMaxIdleTime": "soon"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("DATASTORE_CONN_MAX_IDLE_TIME", tt.env)

			got, set := ConnMaxIdleTime(tt.options)
			assert.Equal(t, tt.wantSet, set)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestLoadDatastoreConfig_ConnMaxIdleTimeEnv_PopulatesOptions(t *testing.T) {
	t.Setenv("DATASTORE_PROVIDER", "postgresql")
	t.Setenv("DATASTORE_CONN_MAX_IDLE_TIME", "45s")

	config, err := LoadDatastoreConfig()
	require.NoError(t, err)
	assert.Equal(t, "45s", config.Options["connMaxIdleTime"])

	t.Setenv("DATASTORE_CONN_MAX_IDLE_TIME", "")

	config, err = LoadDatastoreConfig()
	require.NoError(t, err)
	assert.NotContains(t, config.Options, "connMaxIdleTime")
}
