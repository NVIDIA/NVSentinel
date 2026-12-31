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
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	protos "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	config "github.com/nvidia/nvsentinel/health-events-analyzer/pkg/config"
	"github.com/nvidia/nvsentinel/health-events-analyzer/pkg/publisher"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

// portableFakeStore counts 2 events for every count query and fails every distinct query. It records the record
// IDs of the triggers that it was queried with.
type portableFakeStore struct {
	datastore.HealthEventStore

	triggerIDs []string
}

func (s *portableFakeStore) CountHealthEvents(_ context.Context, q datastore.HealthEventHistoryQuery) (int64, error) {
	s.triggerIDs = append(s.triggerIDs, q.TriggerID)

	return 2, nil
}

func (s *portableFakeStore) CountDistinctHealthEvents(
	context.Context, datastore.HealthEventHistoryQuery, []datastore.HistoryKey,
) (int64, error) {
	return 0, errors.New("datastore unavailable")
}

type portableFakeDataStore struct {
	datastore.DataStore

	store *portableFakeStore
}

func (d portableFakeDataStore) HealthEventStore() datastore.HealthEventStore { return d.store }

func (d portableFakeDataStore) Provider() datastore.DataStoreProvider {
	return datastore.ProviderPostgreSQL
}

func portableRule(name, match, aggregate string) config.HealthEventsAnalyzerRule {
	rule := config.HealthEventsAnalyzerRule{
		Name: name, RecommendedAction: "CONTACT_SUPPORT", EvaluateRule: true, Match: match,
	}
	if aggregate != "" {
		rule.History = &config.HistoryConfig{Window: "1h", Aggregate: aggregate}
		if aggregate == config.AggregateDistinct {
			rule.History.Keys = []string{"e.errorCode[0]"}
		}
	}

	return rule
}

// TestHandleEvent_PortableRules_GateQueryAndMatch checks that a closed gate runs no query, that the count
// decides a match, that a match that fails is no match and counts as a match error, that a rule without history
// runs no query, and that a datastore error fails the event without hiding the other rules' matches. It also
// checks that a match of a rule that selects on an entity labels rule_matched_entity_total only with the
// configured entity types.
func TestHandleEvent_PortableRules_GateQueryAndMatch(t *testing.T) {
	countMatches := portableRule("count-matches", "size(event.errorCode) > 0 && event.errorCode[0] == '13' && count >= 2",
		"count")
	countMatches.History.Filter = "e.entity('PCI') == event.entity('PCI')"

	cfg := &config.TomlConfig{
		RuleMatchedEntityMetricEnabled: true,
		RuleMatchedEntityTypes:         []string{"PCI", "ACCEL"},
		Rules: []config.HealthEventsAnalyzerRule{
			portableRule("gate-closed", "size(event.errorCode) > 0 && event.errorCode[0] == '74' && count >= 1", "count"),
			countMatches,
			portableRule("count-too-low", "count >= 3", "count"),
			portableRule("match-fails", "count / (count - count) >= 1", "count"),
			portableRule("trigger-only", "event.isFatal == true", ""),
			portableRule("store-fails", "distinct >= 1", "distinct"),
		}}
	require.NoError(t, cfg.Compile())

	store := &portableFakeStore{}
	connector := &whenRecordingConnector{}
	r := &Reconciler{
		config: HealthEventsAnalyzerReconcilerConfig{
			HealthEventsAnalyzerRules: cfg,
			Publisher:                 publisher.NewPublisher(connector, protos.ProcessingStrategy_EXECUTE_REMEDIATION),
		},
		datastore: portableFakeDataStore{store: store},
	}

	skippedBefore := counterValue(t, ruleSkippedTotal.WithLabelValues("gate-closed"))
	matchErrorsBefore := counterValue(t, ruleMatchErrorsTotal.WithLabelValues("match-fails"))

	event := healthEvent_13
	event.RecordID = "record-13"
	event.HealthEvent = proto.Clone(healthEvent_13.HealthEvent).(*protos.HealthEvent)
	event.HealthEvent.EntitiesImpacted = []*protos.Entity{
		{EntityType: "PCI", EntityValue: "0000:19:00.0"},
		{EntityType: "ACCEL", EntityValue: "3"},
		{EntityType: "GPC", EntityValue: "1"},
	}

	node := event.HealthEvent.NodeName
	entityCount := func(entityType, value string) float64 {
		return counterValue(t, ruleMatchedEntityTotal.WithLabelValues("count-matches", node, entityType, value))
	}
	pciBefore, accelBefore, gpcBefore := entityCount("PCI", "0000:19:00"), entityCount("ACCEL", "3"), entityCount("GPC", "1")

	published, err := r.handleEvent(context.Background(), &event)

	require.Error(t, err)
	assert.Contains(t, err.Error(), `query the history of rule "store-fails"`)
	assert.True(t, published)
	assert.Equal(t, []string{"count-matches", "trigger-only"}, connector.published)
	assert.Equal(t, []string{"record-13", "record-13", "record-13"}, store.triggerIDs,
		"only the three count rules with an open gate query the history")
	assert.Equal(t, 1.0, counterValue(t, ruleSkippedTotal.WithLabelValues("gate-closed"))-skippedBefore)
	assert.Equal(t, 1.0, counterValue(t, ruleMatchErrorsTotal.WithLabelValues("match-fails"))-matchErrorsBefore)

	assert.Equal(t, 1.0, entityCount("PCI", "0000:19:00")-pciBefore, "a configured type, as domain:bus:device")
	assert.Equal(t, 1.0, entityCount("ACCEL", "3")-accelBefore, "a configured type that is not in the default list")
	assert.Equal(t, 0.0, entityCount("GPC", "1")-gpcBefore, "a default type that the configuration leaves out")
}
