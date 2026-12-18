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
	// ID is the record ID of the stored event. Run sets it for the trigger of a case.
	ID        string
	ErrorCode string // the only error code, or none when empty
	Entities  []*protos.Entity
}

// HealthEvent is the event that platform-connectors stores for e.
func (e Event) HealthEvent() *protos.HealthEvent {
	var codes []string
	if e.ErrorCode != "" {
		codes = []string{e.ErrorCode}
	}

	return &protos.HealthEvent{
		ErrorCode:          codes,
		EntitiesImpacted:   e.Entities,
		NodeName:           e.Node,
		Agent:              e.Agent,
		CheckName:          e.Check,
		IsHealthy:          e.Healthy,
		IsFatal:            e.Fatal,
		GeneratedTimestamp: timestamppb.New(e.At),
		ProcessingStrategy: e.Strategy,
	}
}

// Store writes events into the store under test, and returns their record IDs once they are stored.
type Store func(t *testing.T, events []Event) []string

// Aggregate runs one aggregate on a history query.
type Aggregate func(
	ctx context.Context, hs datastore.HealthEventStore, q datastore.HealthEventHistoryQuery,
) (any, error)

// Case is one history query: the events on its node, the condition, the aggregate, and the result it must return.
type Case struct {
	Name      string
	Events    []Event
	Condition query.Condition
	// Window is the length of the window, which ends at Trigger. Zero is one hour.
	Window time.Duration
	// TriggerEvent is the index of the event whose record ID is the trigger's.
	TriggerEvent int
	// Aggregate is the aggregate of the case. Nil is count.
	Aggregate Aggregate
	Want      any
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
			Want: int64(4),
		},
		{
			Name: "unhealthy events",
			Events: []Event{
				event("unhealthy", inside, protos.ProcessingStrategy_EXECUTE_REMEDIATION),
				event("unhealthy", inside, protos.ProcessingStrategy_EXECUTE_REMEDIATION),
				healthy(event("unhealthy", inside, protos.ProcessingStrategy_EXECUTE_REMEDIATION)),
			},
			Condition: IsHealthy(false),
			Want:      int64(2),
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
			Want:      int64(2),
		},
		{
			Name: "no events in the window",
			Events: []Event{
				event("empty", Trigger.Add(-2*window), protos.ProcessingStrategy_EXECUTE_REMEDIATION),
			},
			Want: int64(0),
		},
		{
			Name: "distinct GPUs",
			Events: []Event{
				entities(event("gpus", inside, xid), gpu("A")),
				entities(event("gpus", inside, xid), gpu("A")),
				// Only the first GPU of an event is its key.
				entities(event("gpus", inside, xid), gpu("B"), gpu("C")),
				// Not counted: no GPU, and a GPU before the window.
				event("gpus", inside, xid),
				entities(event("gpus", Trigger.Add(-2*window), xid), gpu("D")),
			},
			Aggregate: distinct(datastore.HistoryKey{Kind: datastore.KeyEntity, EntityType: "GPU_UUID"}),
			Want:      int64(2),
		},
		{
			Name: "distinct GPC and TPC pairs",
			Events: []Event{
				entities(event("pairs", inside, xid), entity("GPC", "1"), entity("TPC", "1")),
				entities(event("pairs", inside, xid), entity("GPC", "1"), entity("TPC", "1")),
				entities(event("pairs", inside, xid), entity("GPC", "1"), entity("TPC", "2")),
				// Not counted: a pair with a null value.
				entities(event("pairs", inside, xid), entity("GPC", "2")),
			},
			Aggregate: distinct(
				datastore.HistoryKey{Kind: datastore.KeyEntity, EntityType: "GPC"},
				datastore.HistoryKey{Kind: datastore.KeyEntity, EntityType: "TPC"},
			),
			Want: int64(2),
		},
		burstsCase(),
		soloCase(),
	}
}

// burstsCase has a sticky candidate that continues a burst over a gap, one whose sticky window has passed, and
// two candidates in one second. Without the sticky codes, it has 4 bursts.
func burstsCase() Case {
	t0 := Trigger.Add(-2 * window)
	at := func(seconds int, code string) Event {
		e := event("bursts", t0.Add(time.Duration(seconds)*time.Second), xid)
		e.ErrorCode = code

		return e
	}

	return Case{
		Name:   "bursts",
		Window: 2 * window,
		Events: []Event{
			at(0, "74"), at(0, "74"), at(100, "13"), // burst 1: 2 targets
			at(1000, "74"),                 // sticky: 1000 s after the sticky 74 at 0, so still burst 1
			at(2000, "13"), at(2100, "74"), // burst 2: a gap of 1000 s, then a sticky 74
			at(4000, "74"), // burst 3: the latest sticky 74 is 1900 s earlier
		},
		Aggregate: func(
			ctx context.Context, hs datastore.HealthEventStore, q datastore.HealthEventHistoryQuery,
		) (any, error) {
			return hs.CountHealthEventBursts(ctx, q, datastore.BurstsQuery{
				Gap: 180 * time.Second, StickyCodes: []string{"74", "79"}, StickyWindow: 1500 * time.Second,
				Target: ErrorCode0("74"),
			})
		},
		Want: datastore.BurstsResult{Bursts: 3, LatestTargets: 1},
	}
}

// soloCase has two groups. GPU A is solo: its other XID 79 is healthy in its newest second, and the look-up
// leaves out the trigger, the only active XID 74 of GPU A. GPU B is not solo: XID 13 is active on it.
func soloCase() Case {
	at := func(minutes int, code, gpuID string, isHealthy bool) Event {
		e := entities(event("solo", Trigger.Add(-time.Duration(minutes)*time.Minute), xid), gpu(gpuID))
		e.ErrorCode, e.Healthy = code, isHealthy

		return e
	}

	return Case{
		Name: "solo",
		Events: []Event{
			at(0, "74", "A", false), // the trigger
			at(40, "74", "A", true),
			at(30, "79", "A", false), at(15, "79", "A", true),
			at(20, "74", "B", false), at(25, "13", "B", false),
		},
		Condition: ErrorCode0("74"),
		Aggregate: func(
			ctx context.Context, hs datastore.HealthEventStore, q datastore.HealthEventHistoryQuery,
		) (any, error) {
			return hs.CountSoloGroups(ctx, q, datastore.SoloQuery{
				GroupBy:  datastore.HistoryKey{Kind: datastore.KeyEntity, EntityType: "GPU_UUID"},
				Others:   func(group string) query.Condition { return EntityIs("GPU_UUID", group) },
				StateKey: datastore.HistoryKey{Kind: datastore.KeyErrorCode0},
				Active:   IsHealthy(false),
			})
		},
		Want: int64(1),
	}
}

func distinct(keys ...datastore.HistoryKey) Aggregate {
	return func(ctx context.Context, hs datastore.HealthEventStore, q datastore.HealthEventHistoryQuery) (any, error) {
		return hs.CountDistinctHealthEvents(ctx, q, keys)
	}
}

func count(ctx context.Context, hs datastore.HealthEventStore, q datastore.HealthEventHistoryQuery) (any, error) {
	return hs.CountHealthEvents(ctx, q)
}

// Run stores the events of every case with store, then checks the count of each case on hs.
func Run(t *testing.T, hs datastore.HealthEventStore, store Store) {
	t.Helper()

	cases := Cases()
	for _, c := range cases {
		for i := range c.Events {
			c.Events[i].Check = fmt.Sprintf("check-%d", i)
		}

		ids := store(t, c.Events)
		c.Events[c.TriggerEvent].ID = ids[c.TriggerEvent]
	}

	for _, c := range cases {
		t.Run(c.Name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()

			aggregate := c.Aggregate
			if aggregate == nil {
				aggregate = count
			}

			q := Query(c)
			q.TriggerID = c.Events[c.TriggerEvent].ID

			got, err := aggregate(ctx, hs, q)
			require.NoError(t, err)
			require.Equal(t, c.Want, got)
		})
	}
}

// Query is the history query of c.
func Query(c Case) datastore.HealthEventHistoryQuery {
	w := c.Window
	if w == 0 {
		w = window
	}

	return datastore.HealthEventHistoryQuery{
		NodeName: NodeOf(c), From: Trigger.Add(-w), To: Trigger, Condition: c.Condition,
	}
}

// NodeOf is the node that the query of c reads: the node of its first event.
func NodeOf(c Case) string {
	return c.Events[0].Node
}

const (
	nodePrefix = "history-"
	xid        = protos.ProcessingStrategy_EXECUTE_REMEDIATION
)

func entity(entityType, value string) *protos.Entity {
	return &protos.Entity{EntityType: entityType, EntityValue: value}
}

func gpu(id string) *protos.Entity {
	return entity("GPU_UUID", "GPU-"+id)
}

func entities(e Event, list ...*protos.Entity) Event {
	e.Entities = list

	return e
}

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

// testCondition is a condition in the form that the health-events-analyzer celquery package compiles.
type testCondition struct {
	mongo map[string]any
	sql   string // with one parameter, $%d
	value any
}

func (c testCondition) ToMongo() map[string]any { return c.mongo }

func (c testCondition) ToSQL(paramNum int) (string, []any, int) {
	return fmt.Sprintf(c.sql, paramNum), []any{c.value}, paramNum + 1
}

// ErrorCode0 is e.errorCode[0] == code.
func ErrorCode0(code string) query.Condition {
	return testCondition{
		mongo: map[string]any{"healthevent.errorcode.0": code},
		sql:   "COALESCE(document->'healthevent'->'errorCode'->>0 = $%d, false)", value: code,
	}
}

// EntityIs is value in e.entities(entityType).
func EntityIs(entityType, value string) query.Condition {
	return testCondition{
		mongo: map[string]any{"healthevent.entitiesimpacted": map[string]any{
			"$elemMatch": map[string]any{"entitytype": entityType, "entityvalue": value},
		}},
		sql: "EXISTS (SELECT 1 FROM jsonb_array_elements(COALESCE(document->'healthevent'->'entitiesImpacted', " +
			"'[]'::jsonb)) AS t(x) WHERE x->>'entityType' = '" + entityType + "' AND x->>'entityValue' = $%d)",
		value: value,
	}
}
