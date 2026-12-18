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

// Package historytest holds one table of history query cases that the integration tests of every store run, so
// that MongoDB and PostgreSQL count the same history.
package historytest

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	"github.com/nvidia/nvsentinel/store-client/pkg/query"
)

// Trigger is the time of the trigger in every case. Each window is the hour before it.
var Trigger = time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)

const window = time.Hour

// Event is a health event that a case stores. Store writes it as platform-connectors does, then writes
// faultRemediated as fault-remediation does when Remediated is set.
type Event struct {
	// Check is the check name. Run makes it unique on the node, so a store can find the event it wrote.
	Check      string
	Node       string
	Agent      string
	At         time.Time
	Strategy   protos.ProcessingStrategy
	Healthy    bool
	Fatal      bool
	Remediated bool
}

// HealthEvent is the event that platform-connectors stores for e.
func (e Event) HealthEvent() *protos.HealthEvent {
	return &protos.HealthEvent{
		NodeName:           e.Node,
		Agent:              e.Agent,
		CheckName:          e.Check,
		IsHealthy:          e.Healthy,
		IsFatal:            e.Fatal,
		GeneratedTimestamp: timestamppb.New(e.At),
		ProcessingStrategy: e.Strategy,
	}
}

// Store writes events into the store under test. It returns once they are stored.
type Store func(t *testing.T, events []Event)

// Case is one history query: the events on its node, the condition, and the count it must return.
type Case struct {
	Name      string
	Events    []Event
	Condition query.Condition
	Want      int64
}

// Cases returns the cases. Each uses its own node, so they can share one collection or table.
func Cases() []Case {
	inside := Trigger.Add(-window / 2)

	return []Case{
		{
			Name: "base predicate",
			Events: []Event{
				event("base", inside, protos.ProcessingStrategy_EXECUTE_REMEDIATION),
				event("base", Trigger.Add(-window), protos.ProcessingStrategy_EXECUTE_REMEDIATION),
				event("base", Trigger, protos.ProcessingStrategy_EXECUTE_REMEDIATION),
				event("base", inside, protos.ProcessingStrategy_STORE_AND_ANALYSE),
				// Not counted: before and after the window, another node, the analyzer, STORE_ONLY.
				event("base", Trigger.Add(-window-time.Second), protos.ProcessingStrategy_EXECUTE_REMEDIATION),
				event("base", Trigger.Add(time.Second), protos.ProcessingStrategy_EXECUTE_REMEDIATION),
				event("base-other-node", inside, protos.ProcessingStrategy_EXECUTE_REMEDIATION),
				withAgent(event("base", inside, protos.ProcessingStrategy_EXECUTE_REMEDIATION),
					datastore.HealthEventsAnalyzerAgent),
				event("base", inside, protos.ProcessingStrategy_STORE_ONLY),
			},
			Want: 4,
		},
		{
			Name: "unhealthy events",
			Events: []Event{
				event("unhealthy", inside, protos.ProcessingStrategy_EXECUTE_REMEDIATION),
				event("unhealthy", inside, protos.ProcessingStrategy_EXECUTE_REMEDIATION),
				healthy(event("unhealthy", inside, protos.ProcessingStrategy_EXECUTE_REMEDIATION)),
			},
			Condition: IsHealthy(false),
			Want:      2,
		},
		{
			Name: "remediated fatal events",
			Events: []Event{
				remediated(fatal(event("remediated", inside, protos.ProcessingStrategy_EXECUTE_REMEDIATION))),
				remediated(fatal(event("remediated", inside, protos.ProcessingStrategy_EXECUTE_REMEDIATION))),
				remediated(event("remediated", inside, protos.ProcessingStrategy_EXECUTE_REMEDIATION)),
				fatal(event("remediated", inside, protos.ProcessingStrategy_EXECUTE_REMEDIATION)),
			},
			Condition: query.And(Remediated(true), IsFatal(true)),
			Want:      2,
		},
		{
			Name: "no events in the window",
			Events: []Event{
				event("empty", Trigger.Add(-2*window), protos.ProcessingStrategy_EXECUTE_REMEDIATION),
			},
			Want: 0,
		},
	}
}

// Run stores the events of every case with store, then checks the count of each case on hs.
func Run(t *testing.T, hs datastore.HealthEventStore, store Store) {
	t.Helper()

	cases := Cases()
	for _, c := range cases {
		for i := range c.Events {
			c.Events[i].Check = fmt.Sprintf("check-%d", i)
		}

		store(t, c.Events)
	}

	for _, c := range cases {
		t.Run(c.Name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()

			got, err := hs.CountHealthEvents(ctx, Query(c))
			require.NoError(t, err)
			require.Equal(t, c.Want, got)
		})
	}
}

// Query is the history query of c.
func Query(c Case) datastore.HealthEventHistoryQuery {
	return datastore.HealthEventHistoryQuery{
		NodeName: NodeOf(c), From: Trigger.Add(-window), To: Trigger, Condition: c.Condition,
	}
}

// NodeOf is the node that the query of c reads: the node of its first event.
func NodeOf(c Case) string {
	return c.Events[0].Node
}

const nodePrefix = "history-"

func event(node string, at time.Time, strategy protos.ProcessingStrategy) Event {
	return Event{Node: nodePrefix + node, Agent: "syslog-health-monitor", At: at, Strategy: strategy}
}

func withAgent(e Event, agent string) Event {
	e.Agent = agent

	return e
}

func healthy(e Event) Event {
	e.Healthy = true

	return e
}

func fatal(e Event) Event {
	e.Fatal = true

	return e
}

func remediated(e Event) Event {
	e.Remediated = true

	return e
}

// boolCondition is a condition on a boolean field in the form that the health-events-analyzer celquery package
// compiles: false also matches a missing field, as the writers omit a false value in PostgreSQL.
type boolCondition struct {
	mongo string
	sql   string
	value bool
	// column reads a boolean column instead of a text key of the document.
	column bool
}

// IsHealthy is e.isHealthy == value.
func IsHealthy(value bool) query.Condition {
	return boolCondition{
		mongo: "healthevent.ishealthy", sql: "document->'healthevent'->>'isHealthy'", value: value,
	}
}

// IsFatal is e.isFatal == value.
func IsFatal(value bool) query.Condition {
	return boolCondition{mongo: "healthevent.isfatal", sql: "document->'healthevent'->>'isFatal'", value: value}
}

// Remediated is e.status.faultRemediated == value.
func Remediated(value bool) query.Condition {
	return boolCondition{
		mongo: "healtheventstatus.faultremediated.value", sql: "fault_remediated", value: value, column: true,
	}
}

func (c boolCondition) ToMongo() map[string]any {
	if c.value {
		return map[string]any{c.mongo: true}
	}

	return map[string]any{c.mongo: map[string]any{"$in": []any{false, nil}}}
}

func (c boolCondition) ToSQL(paramNum int) (string, []any, int) {
	if c.column {
		return fmt.Sprintf("COALESCE(%s, false) = $%d", c.sql, paramNum), []any{c.value}, paramNum + 1
	}

	return fmt.Sprintf("COALESCE(%s, 'false') = $%d", c.sql, paramNum), []any{fmt.Sprint(c.value)}, paramNum + 1
}
