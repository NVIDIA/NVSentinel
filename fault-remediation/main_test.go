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
	"flag"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestParseFlags_LeaderElectionDefaults checks that fault-remediation keeps its lease through the
// same API server stalls as janitor and lifecycle-manager, which use the same three durations, and
// that a deployment that sets some of the durations keeps the earlier defaults for the others.
func TestParseFlags_LeaderElectionDefaults(t *testing.T) {
	tests := []struct {
		name                string
		args                []string
		lease, renew, retry time.Duration
	}{
		{
			name:  "no timing flag",
			lease: 90 * time.Second, renew: 60 * time.Second, retry: 5 * time.Second,
		},
		{
			name:  "lease duration only",
			args:  []string{"--leader-elect-lease-duration=30s"},
			lease: 30 * time.Second, renew: 10 * time.Second, retry: 2 * time.Second,
		},
		{
			name:  "retry period only",
			args:  []string{"--leader-elect-retry-period=1s"},
			lease: 15 * time.Second, renew: 10 * time.Second, retry: time.Second,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			args, flags := os.Args, flag.CommandLine
			t.Cleanup(func() { os.Args, flag.CommandLine = args, flags })

			flag.CommandLine = flag.NewFlagSet("fault-remediation", flag.ContinueOnError)
			os.Args = append([]string{"fault-remediation"}, tt.args...)

			parseFlags()

			require.Equal(t, tt.lease, leaderElectionLeaseDuration)
			require.Equal(t, tt.renew, leaderElectionRenewDeadline)
			require.Equal(t, tt.retry, leaderElectionRetryPeriod)
		})
	}
}
