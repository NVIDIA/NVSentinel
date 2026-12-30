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
package syslogmonitor

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// The liveness probe tracks the polling loop, including failed runs, so a
	// check that keeps failing stays live. These two gauges separate attempts
	// from successes per check. Both start at monitor startup so their age is
	// observable even if the first run never finishes.
	checkLastCompletedTimestamp = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "syslog_health_monitor_check_last_completed_timestamp_seconds",
		Help: "Unix timestamp of monitor startup or the last run of the check, successful or not",
	}, []string{"node", "check"})

	checkLastSuccessTimestamp = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "syslog_health_monitor_check_last_success_timestamp_seconds",
		Help: "Unix timestamp of monitor startup or the last successful run of the check",
	}, []string{"node", "check"})
)

func initCheckFreshness(nodeName string, checks []CheckDefinition) {
	for _, check := range checks {
		checkLastCompletedTimestamp.WithLabelValues(nodeName, check.Name).SetToCurrentTime()
		checkLastSuccessTimestamp.WithLabelValues(nodeName, check.Name).SetToCurrentTime()
	}
}

func recordCheckRun(nodeName, checkName string, err error) {
	checkLastCompletedTimestamp.WithLabelValues(nodeName, checkName).SetToCurrentTime()

	if err == nil {
		checkLastSuccessTimestamp.WithLabelValues(nodeName, checkName).SetToCurrentTime()
	}
}
