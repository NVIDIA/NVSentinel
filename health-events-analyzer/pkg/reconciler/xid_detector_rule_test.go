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

package reconciler

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	datamodels "github.com/nvidia/nvsentinel/data-models/pkg/model"
	protos "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/health-events-analyzer/pkg/analyzer"
	config "github.com/nvidia/nvsentinel/health-events-analyzer/pkg/config"
	"github.com/nvidia/nvsentinel/health-events-analyzer/pkg/publisher"
)

const detectorTestGPU = "GPU-dddddddd-0000-0000-0000-000000000000"

// TestXidDetectorConfig_ReadFromShippedRule pins the detector's windows to the rule the chart
// ships. values-tilt.yaml is the decisive source: its windows all differ from the detector's
// defaults, so a parse that found nothing would fail there.
func TestXidDetectorConfig_ReadFromShippedRule(t *testing.T) {
	want := map[string]analyzer.XidBurstDetectorConfig{
		"values.yaml": {
			BurstWindow:    180 * time.Second,
			StickyWindow:   3 * time.Hour,
			LookbackWindow: 24 * time.Hour,
			BurstThreshold: 5,
		},
		"values-tilt.yaml": {
			BurstWindow:    15 * time.Second,
			StickyWindow:   30 * time.Second,
			LookbackWindow: 120 * time.Second,
			BurstThreshold: 2,
		},
	}

	for _, source := range shippedRuleSources(t) {
		t.Run(source.name, func(t *testing.T) {
			rules := loadShippedRules(t, source.path)

			list := make([]config.HealthEventsAnalyzerRule, 0, len(rules))
			for _, rule := range rules {
				list = append(list, rule)
			}

			rule, ok := findXidDetectorRule(list)
			require.True(t, ok, "%s must ship the rule the XID detector stands in for", source.name)
			assert.Equal(t, xidDetectorRuleName, rule.Name)

			assert.Equal(t, want[source.name], analyzer.ParseXidConfigFromPipeline(rule.Stage))
		})
	}
}

func TestConfigureXidDetector(t *testing.T) {
	shipped := loadShippedRules(t, shippedRuleSources(t)[0].path)[xidDetectorRuleName]

	disabled := shipped
	disabled.EvaluateRule = false

	legacy := config.HealthEventsAnalyzerRule{Name: legacyXidDetectorRuleName, EvaluateRule: true}
	other := config.HealthEventsAnalyzerRule{Name: "MultipleRemediations", EvaluateRule: true}

	cases := []struct {
		name     string
		rules    []config.HealthEventsAnalyzerRule
		enabled  bool
		ruleName string
	}{
		{name: "shipped rule enabled", rules: []config.HealthEventsAnalyzerRule{other, shipped}, enabled: true,
			ruleName: xidDetectorRuleName},
		{name: "shipped rule disabled by its flag", rules: []config.HealthEventsAnalyzerRule{disabled}},
		{name: "no rule for the detector", rules: []config.HealthEventsAnalyzerRule{other}},
		{name: "no rules", rules: nil},
		{name: "legacy name still enables it", rules: []config.HealthEventsAnalyzerRule{legacy}, enabled: true,
			ruleName: legacyXidDetectorRuleName},
		{name: "shipped name wins over the legacy name", rules: []config.HealthEventsAnalyzerRule{legacy, shipped},
			enabled: true, ruleName: xidDetectorRuleName},
		{name: "disabled shipped rule is not replaced by the legacy one",
			rules: []config.HealthEventsAnalyzerRule{legacy, disabled}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := &Reconciler{config: HealthEventsAnalyzerReconcilerConfig{
				HealthEventsAnalyzerRules: &config.TomlConfig{Rules: tc.rules},
			}}

			r.configureXidDetector(context.Background())

			assert.Equal(t, tc.enabled, r.useXidDetector)

			if !tc.enabled {
				assert.Nil(t, r.xidDetector)

				return
			}

			require.NotNil(t, r.xidDetector)
			assert.Equal(t, tc.ruleName, r.xidRule.Name)
		})
	}
}

// TestHandleXidDetector_CountsOnlyEventsTheRuleSelects checks that the detector counts the events
// the rule's pipeline counts on MongoDB, and publishes once an XID recurs in the rule's number of
// bursts.
func TestHandleXidDetector_CountsOnlyEventsTheRuleSelects(t *testing.T) {
	shipped := loadShippedRules(t, shippedRuleSources(t)[0].path)[xidDetectorRuleName]

	cases := []struct {
		name      string
		checkName string
		xid       string
		publishes bool
	}{
		{name: "counted XID publishes on the fifth burst", checkName: "SysLogsXIDError", xid: "48", publishes: true},
		{name: "XID the rule excludes is not counted", checkName: "SysLogsXIDError", xid: "31"},
		{name: "XID 45 is not counted", checkName: "SysLogsXIDError", xid: "45"},
		{name: "GPU event from another check is not counted", checkName: "GpuDcgmXidError", xid: "48"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mockPub := &mockPublisher{}
			if tc.publishes {
				mockPub.On("HealthEventOccurredV1", mock.Anything, mock.MatchedBy(func(got *protos.HealthEvents) bool {
					return len(got.GetEvents()) == 1 && got.GetEvents()[0].GetCheckName() == "RepeatedXidError"
				})).Return(&emptypb.Empty{}, nil).Once()
			}

			r := &Reconciler{config: HealthEventsAnalyzerReconcilerConfig{
				HealthEventsAnalyzerRules: &config.TomlConfig{Rules: []config.HealthEventsAnalyzerRule{shipped}},
				Publisher:                 publisher.NewPublisher(mockPub, protos.ProcessingStrategy_EXECUTE_REMEDIATION),
			}}
			r.configureXidDetector(context.Background())
			require.True(t, r.useXidDetector)

			node := "detector-" + tc.xid + "-" + tc.checkName
			start := time.Now().Add(-time.Hour).Unix()

			// Five events four minutes apart: each is its own burst under the 3 minute burst window.
			var published []bool

			for i := range 5 {
				event := detectorTestEvent(node, tc.checkName, tc.xid, start+int64(i)*240)

				got, err := r.handleXidDetector(context.Background(), event)
				require.NoError(t, err)

				published = append(published, got)
			}

			if tc.publishes {
				assert.Equal(t, []bool{false, false, false, false, true}, published)
				assert.Equal(t, 5, r.xidDetector.GetBurstStats()[node])
			} else {
				assert.Equal(t, []bool{false, false, false, false, false}, published)
				assert.Zero(t, r.xidDetector.GetBurstStats()[node], "the detector must not record the event")
			}

			mockPub.AssertExpectations(t)
		})
	}
}

// TestHandleXidDetector_DisabledRuleNeverPublishes is the reported case: with the rule turned off,
// five bursts of a counted XID publish nothing.
func TestHandleXidDetector_DisabledRuleNeverPublishes(t *testing.T) {
	shipped := loadShippedRules(t, shippedRuleSources(t)[0].path)[xidDetectorRuleName]
	shipped.EvaluateRule = false

	mockPub := &mockPublisher{}
	r := &Reconciler{config: HealthEventsAnalyzerReconcilerConfig{
		HealthEventsAnalyzerRules: &config.TomlConfig{Rules: []config.HealthEventsAnalyzerRule{shipped}},
		Publisher:                 publisher.NewPublisher(mockPub, protos.ProcessingStrategy_EXECUTE_REMEDIATION),
	}}
	r.configureXidDetector(context.Background())

	start := time.Now().Add(-time.Hour).Unix()

	for i := range 5 {
		published, err := r.handleXidDetector(context.Background(),
			detectorTestEvent("detector-disabled", "SysLogsXIDError", "48", start+int64(i)*240))
		require.NoError(t, err)
		assert.False(t, published)
	}

	mockPub.AssertNotCalled(t, "HealthEventOccurredV1", mock.Anything, mock.Anything)
}

// TestXidRuleApplies_FailingWhenCountsTheEvent keeps the fallback of ruleApplies: a when expression
// that cannot be evaluated must not hide a burst.
func TestXidRuleApplies_FailingWhenCountsTheEvent(t *testing.T) {
	// A when that was never compiled fails to evaluate.
	r := &Reconciler{xidRule: config.HealthEventsAnalyzerRule{Name: xidDetectorRuleName, When: "event.checkName == 'x'"}}

	assert.True(t, r.xidRuleApplies(context.Background(),
		detectorTestEvent("n", "SysLogsXIDError", "31", time.Now().Unix()).HealthEvent))
}

func detectorTestEvent(node, checkName, xid string, generated int64) *datamodels.HealthEventWithStatus {
	return &datamodels.HealthEventWithStatus{
		HealthEvent: &protos.HealthEvent{
			Agent:          "syslog-health-monitor",
			CheckName:      checkName,
			ComponentClass: "GPU",
			ErrorCode:      []string{xid},
			EntitiesImpacted: []*protos.Entity{
				{EntityType: "PCI", EntityValue: "0000:17:00"},
				{EntityType: "GPU_UUID", EntityValue: detectorTestGPU},
			},
			IsFatal:            true,
			NodeName:           node,
			GeneratedTimestamp: &timestamppb.Timestamp{Seconds: generated},
		},
	}
}
