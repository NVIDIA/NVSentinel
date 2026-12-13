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
// same API server stalls as janitor and lifecycle-manager, which use the same three durations.
func TestParseFlags_LeaderElectionDefaults(t *testing.T) {
	args, flags := os.Args, flag.CommandLine
	t.Cleanup(func() { os.Args, flag.CommandLine = args, flags })

	flag.CommandLine = flag.NewFlagSet("fault-remediation", flag.ContinueOnError)
	os.Args = []string{"fault-remediation"}

	parseFlags()

	require.Equal(t, 90*time.Second, leaderElectionLeaseDuration)
	require.Equal(t, 60*time.Second, leaderElectionRenewDeadline)
	require.Equal(t, 5*time.Second, leaderElectionRetryPeriod)
}
