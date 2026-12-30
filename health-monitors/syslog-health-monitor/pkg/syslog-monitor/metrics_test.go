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
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
)

const (
	completedMetric = "syslog_health_monitor_check_last_completed_timestamp_seconds"
	successMetric   = "syslog_health_monitor_check_last_success_timestamp_seconds"
)

// gaugeValue reads a check's gauge for TEST_NODE from the default registry.
func gaugeValue(t *testing.T, name, check string) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	for _, family := range families {
		if family.GetName() != name {
			continue
		}

		for _, metric := range family.GetMetric() {
			labels := map[string]string{}
			for _, label := range metric.GetLabel() {
				labels[label.GetName()] = label.GetValue()
			}

			if labels["node"] == TEST_NODE && labels["check"] == check {
				return metric.GetGauge().GetValue()
			}
		}
	}

	t.Fatalf("no %s series for check %s", name, check)

	return 0
}

func TestCheckFreshnessGaugesSeparateAttemptsFromSuccesses(t *testing.T) {
	okCheck := CheckDefinition{Name: "freshnessOkCheck", JournalPath: TEST_JOURNAL_PATH}
	// The mock factory has no journal for this path, so opening it fails.
	brokenCheck := CheckDefinition{Name: "freshnessBrokenCheck", JournalPath: "/no/such/journal"}

	mockFactory := NewMockJournalFactory()
	mockFactory.JournalsByPath[okCheck.JournalPath] = &MockJournal{
		Entries:         []MockJournalEntry{{Message: "entry1", Cursor: "cursor-1", BootID: "boot-1"}},
		CurrentPosition: -1,
		TestBootID:      "boot-1",
	}

	stateFile := filepath.Join(t.TempDir(), "state.json")
	writeStateForCurrentBoot(t, stateFile)

	sm, err := NewSyslogMonitorWithFactory(
		TEST_NODE,
		[]CheckDefinition{okCheck, brokenCheck},
		&mockPlatformConnectorClient{},
		TEST_AGENT,
		TEST_COMPONENT,
		"60s",
		stateFile,
		mockFactory,
		"http://localhost:8080",
		"/tmp/metadata.json",
		pb.ProcessingStrategy_EXECUTE_REMEDIATION,
		"", "",
		nil,
		"tcp://test",
		30*time.Minute,
	)
	require.NoError(t, err)

	for _, check := range []CheckDefinition{okCheck, brokenCheck} {
		sm.checkToHandlerMap[check.Name] = &mockHandler{
			nodeName:              TEST_NODE,
			defaultAgentName:      TEST_AGENT,
			defaultComponentClass: TEST_COMPONENT,
			checkName:             check.Name,
		}

		assert.Positive(t, gaugeValue(t, completedMetric, check.Name),
			"completed gauge for %s should be set at startup", check.Name)
		assert.Positive(t, gaugeValue(t, successMetric, check.Name),
			"success gauge for %s should be set at startup", check.Name)

		// Sentinel value: any later write replaces it with the current time.
		checkLastCompletedTimestamp.WithLabelValues(TEST_NODE, check.Name).Set(1)
		checkLastSuccessTimestamp.WithLabelValues(TEST_NODE, check.Name).Set(1)
	}

	require.Error(t, sm.Run(context.Background()))

	assert.Greater(t, gaugeValue(t, completedMetric, okCheck.Name), 1.0)
	assert.Greater(t, gaugeValue(t, successMetric, okCheck.Name), 1.0)

	assert.Greater(t, gaugeValue(t, completedMetric, brokenCheck.Name), 1.0,
		"a failed run still counts as completed")
	assert.Equal(t, 1.0, gaugeValue(t, successMetric, brokenCheck.Name),
		"a failed run must not advance the success gauge")
}
