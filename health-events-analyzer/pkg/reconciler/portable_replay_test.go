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
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	datamodels "github.com/nvidia/nvsentinel/data-models/pkg/model"
	protos "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/health-events-analyzer/pkg/celquery"
	"github.com/nvidia/nvsentinel/health-events-analyzer/pkg/config"
	"github.com/nvidia/nvsentinel/store-client/pkg/client"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore/providers/mongodb"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore/providers/postgresql"
	"github.com/nvidia/nvsentinel/store-client/pkg/query"
)

// envTestPostgresURL names a PostgreSQL database for the replay test, as a URL such as
// postgres://postgres:secret@localhost:5432/postgres?sslmode=disable. The replay test runs the portable rules on
// PostgreSQL too when it is set.
const envTestPostgresURL = "NVSENTINEL_TEST_POSTGRES_URL"

// replayEvent is one stored event of the replay dataset. age is how many seconds it precedes the start of the
// replay.
type replayEvent struct {
	node, agent, check string
	code               string // the only error code, or none when empty
	entities           []*protos.Entity
	healthy, fatal     bool
	remediated         bool
	age                int64
	// storedLate is how many seconds after its generatedTimestamp the event is stored. It is negative for an
	// event that is stored before its generatedTimestamp, as with a clock skew.
	storedLate int64
}

// TestPortableRules_Replay_GiveTheStageResults replays one dataset through the stage and the portable form of
// every default rule (ADR-066, "Testing"). It stores the events oldest first, as platform-connectors does, and
// after each one evaluates every rule with that event as the trigger:
//
//   - the stage rule on MongoDB, as the analyzer does with ruleFormat stage;
//   - the portable rule on MongoDB, and with its gate turned off;
//   - the portable rule on PostgreSQL, when NVSENTINEL_TEST_POSTGRES_URL is set.
//
// It then evaluates both forms again with the history boundary of an annotation recovery: the trigger's GPU, and a
// recovery verified 6 hours before the start of the replay. The stage rule gets it in its first $match, and the
// portable rule as a condition on the events that its filter selects, as the analyzer adds them.
//
// Every result must be the same, and every rule must match at least once and miss at least once, so that the
// dataset exercises it. The dataset stays within the last 20 hours, so the look-up of the stage solo rules, which
// covers the 24 hours before now, and the portable window, which covers the 24 hours before the trigger, read
// the same events.
func TestPortableRules_Replay_GiveTheStageResults(t *testing.T) {
	r := &Reconciler{databaseClient: newRuleTestMongoDBClient(t)}

	source := shippedRuleSources(t)[0]
	require.Equal(t, "values.yaml", source.name)

	stage := loadShippedRules(t, source.path)
	portable := loadShippedRulesBlock(t, source.path, "portableConfig")
	require.Len(t, portable, len(stage))

	stores := map[string]replayStore{"mongodb": newMongoReplayStore(r.databaseClient)}
	if pg := newPostgresReplayStore(t); pg != nil {
		stores["postgresql"] = pg
	}

	names := make([]string, 0, len(stage))
	for name := range stage {
		names = append(names, name)
	}

	sort.Strings(names)

	ctx := context.Background()
	now := time.Now().Unix()
	run := strconv.FormatInt(time.Now().UnixNano(), 36)
	fired := map[string]int{}
	evaluated, changed := 0, 0

	for _, ev := range replayDataset() {
		ev.node = "replay-" + run + "-" + ev.node
		stored := ev.withStatus(now)

		ids := map[string]string{}
		for name, store := range stores {
			ids[name] = store.insert(t, stored)
		}

		if ev.healthy {
			continue // the analyzer's change stream delivers only unhealthy events
		}

		evaluated++

		boundary := replayBoundary(stored, now)

		for _, name := range names {
			want := stageResult(t, r, stage[name], stored, nil)
			if want {
				fired[name]++
			}

			bounded := stageResult(t, r, stage[name], stored, &boundary)
			if bounded != want {
				changed++
			}

			for storeName, store := range stores {
				got := portableResult(t, ctx, portable[name], store.history(), stored, ids[storeName], true, nil)
				assert.Equal(t, want, got, "%s on %s for %s", name, storeName, ev.describe())

				got = portableResult(t, ctx, portable[name], store.history(), stored, ids[storeName], true, &boundary)
				assert.Equal(t, bounded, got, "%s on %s with a recovery boundary for %s", name, storeName, ev.describe())
			}

			ungated := portableResult(t, ctx, portable[name], stores["mongodb"].history(), stored, ids["mongodb"], false,
				nil)
			assert.Equal(t, want, ungated, "%s without its gate for %s", name, ev.describe())
		}
	}

	t.Logf("evaluated %d triggers on %d datastores; matches by rule: %v; results that the recovery boundary changes: %d",
		evaluated, len(stores), fired, changed)
	assert.Positive(t, changed, "the recovery boundary never changes a result")

	for _, name := range names {
		assert.Positive(t, fired[name], "the dataset never matches %s", name)
		assert.Less(t, fired[name], evaluated, "the dataset always matches %s", name)
	}
}

// TestPortableMultipleRemediations_HealthyMarkers_DoNotCount checks that the portable MultipleRemediations rule
// counts only unhealthy events. fault-remediation also sets faultRemediated on the healthy event that ends or
// narrows a quarantine, and no remediation ran for it (#2831). The stage rule gets the same condition separately,
// so this test is not part of the replay.
func TestPortableMultipleRemediations_HealthyMarkers_DoNotCount(t *testing.T) {
	stores := map[string]replayStore{"mongodb": newMongoReplayStore(newRuleTestMongoDBClient(t))}
	if pg := newPostgresReplayStore(t); pg != nil {
		stores["postgresql"] = pg
	}

	now := time.Now().Unix()
	run := strconv.FormatInt(time.Now().UnixNano(), 36)

	for i, source := range shippedRuleSources(t) {
		rule, ok := loadShippedRulesBlock(t, source.path, "portableConfig")["MultipleRemediations"]
		require.True(t, ok, "MultipleRemediations not found in %s", source.name)

		tests := []struct {
			name    string
			healthy bool
			want    bool
		}{
			{"healthy markers do not count", true, false},
			{"remediated unhealthy events count", false, true},
		}

		for _, tc := range tests {
			t.Run(source.name+"/"+tc.name, func(t *testing.T) {
				node := fmt.Sprintf("markers-%s-%d-%t", run, i, tc.healthy)

				for name, store := range stores {
					for age := int64(300); age > 0; age -= 60 {
						e := xid(node, "48", gpuA, age)
						e.fatal, e.healthy, e.remediated = false, tc.healthy, true
						store.insert(t, e.withStatus(now))
					}

					trigger := xid(node, "48", gpuA, 0)
					trigger.fatal = false
					stored := trigger.withStatus(now)
					id := store.insert(t, stored)

					got := portableResult(t, context.Background(), rule, store.history(), stored, id, true, nil)
					assert.Equal(t, tc.want, got, name)
				}
			})
		}
	}
}

// recoveryBoundary is the history boundary of an annotation recovery: the recovered entities and the verification
// time.
type recoveryBoundary struct {
	entities []*protos.Entity
	verified time.Time
}

// replayBoundary is the boundary of a recovery of the trigger's GPU, verified 6 hours before now. A trigger without a
// GPU gets a node recovery.
func replayBoundary(event datamodels.HealthEventWithStatus, now int64) recoveryBoundary {
	b := recoveryBoundary{verified: time.Unix(now-6*hour, 0)}

	for _, e := range event.HealthEvent.EntitiesImpacted {
		if e.EntityType == "GPU_UUID" {
			b.entities = []*protos.Entity{e}

			break
		}
	}

	return b
}

func stageResult(t *testing.T, r *Reconciler, rule config.HealthEventsAnalyzerRule,
	event datamodels.HealthEventWithStatus, boundary *recoveryBoundary) bool {
	t.Helper()

	applies, err := rule.Applies(event.HealthEvent)
	require.NoError(t, err)

	if !applies {
		return false
	}

	ctx := context.Background()

	pipeline, err := r.getPipelineStages(rule, event)
	require.NoError(t, err)

	if boundary != nil {
		addStageRecoveryBoundary(pipeline, boundary.entities, boundary.verified)
	}

	matched, err := r.runStagePipeline(ctx, trace.SpanFromContext(ctx), rule, event, pipeline)
	require.NoError(t, err)

	return matched
}

func portableResult(t *testing.T, ctx context.Context, rule config.HealthEventsAnalyzerRule,
	store datastore.HealthEventStore, event datamodels.HealthEventWithStatus, recordID string, gated bool,
	boundary *recoveryBoundary,
) bool {
	t.Helper()

	if gated {
		open, err := rule.Gate(config.NewTrigger(event.HealthEvent))
		require.NoError(t, err, rule.Name)

		if !open {
			return false
		}
	}

	var condition query.Condition
	if boundary != nil {
		// The boundary is of the trigger's own identity, so the trigger itself is cut off as the analyzer does.
		if triggerRecovered(event.HealthEvent, boundary.verified) {
			return false
		}

		condition = celquery.RecoveryBoundary(boundary.entities, boundary.verified)
	}

	results, err := rule.QueryHistory(ctx, store, event.HealthEvent, recordID, condition)
	require.NoError(t, err, rule.Name)

	matched, err := rule.Matches(config.NewTrigger(event.HealthEvent), results)
	require.NoError(t, err, rule.Name)

	return matched
}

func (e replayEvent) describe() string {
	return fmt.Sprintf("%s %s %s at -%ds", e.node, e.check, e.code, e.age)
}

func (e replayEvent) withStatus(now int64) datamodels.HealthEventWithStatus {
	var codes []string
	if e.code != "" {
		codes = []string{e.code}
	}

	generated := now - e.age
	status := &protos.HealthEventStatus{}

	if e.remediated {
		status.FaultRemediated = wrapperspb.Bool(true)
	}

	return datamodels.HealthEventWithStatus{
		CreatedAt: time.Unix(generated+e.storedLate, 0).UTC(),
		HealthEvent: &protos.HealthEvent{
			Version:            1,
			Agent:              e.agent,
			CheckName:          e.check,
			ComponentClass:     "GPU",
			ErrorCode:          codes,
			EntitiesImpacted:   e.entities,
			IsFatal:            e.fatal,
			IsHealthy:          e.healthy,
			NodeName:           e.node,
			ProcessingStrategy: protos.ProcessingStrategy_EXECUTE_REMEDIATION,
			GeneratedTimestamp: &timestamppb.Timestamp{Seconds: generated},
		},
		HealthEventStatus: status,
	}
}

// replayStore stores the replay events in one datastore and runs the history queries there.
type replayStore interface {
	insert(t *testing.T, event datamodels.HealthEventWithStatus) string
	history() datastore.HealthEventStore
}

type mongoReplayStore struct {
	db    client.DatabaseClient
	store datastore.HealthEventStore
}

func newMongoReplayStore(db client.DatabaseClient) *mongoReplayStore {
	return &mongoReplayStore{db: db, store: mongodb.NewMongoHealthEventStore(db, nil)}
}

func (s *mongoReplayStore) insert(t *testing.T, event datamodels.HealthEventWithStatus) string {
	t.Helper()

	result, err := s.db.InsertManyIdempotent(context.Background(), []any{event})
	require.NoError(t, err)
	require.Len(t, result.InsertedIDs, 1)

	// The ID is a MongoDB ObjectID. Only store-client depends on the MongoDB driver, so read its hex form.
	id, ok := result.InsertedIDs[0].(interface{ Hex() string })
	require.True(t, ok, "inserted ID %T", result.InsertedIDs[0])

	return id.Hex()
}

func (s *mongoReplayStore) history() datastore.HealthEventStore { return s.store }

type postgresReplayStore struct {
	db    *sql.DB
	store datastore.HealthEventStore
}

// newPostgresReplayStore opens the PostgreSQL datastore of envTestPostgresURL, which creates its tables, or
// returns nil when the variable is unset.
func newPostgresReplayStore(t *testing.T) *postgresReplayStore {
	t.Helper()

	raw := os.Getenv(envTestPostgresURL)
	if raw == "" {
		t.Logf("%s is unset; the replay runs the portable rules on MongoDB only", envTestPostgresURL)

		return nil
	}

	u, err := url.Parse(raw)
	require.NoError(t, err)

	port, err := strconv.Atoi(u.Port())
	require.NoError(t, err)

	password, _ := u.User.Password()

	ds, err := postgresql.NewPostgreSQLStore(context.Background(), datastore.DataStoreConfig{
		Provider: datastore.ProviderPostgreSQL,
		Connection: datastore.ConnectionConfig{
			Host: u.Hostname(), Port: port, Database: strings.TrimPrefix(u.Path, "/"),
			Username: u.User.Username(), Password: password, SSLMode: u.Query().Get("sslmode"),
		},
	})
	require.NoError(t, err)

	t.Cleanup(func() { require.NoError(t, ds.Close(context.Background())) })

	withDB, ok := ds.(interface{ GetDB() *sql.DB })
	require.True(t, ok)

	return &postgresReplayStore{db: withDB.GetDB(), store: ds.HealthEventStore()}
}

func (s *postgresReplayStore) insert(t *testing.T, event datamodels.HealthEventWithStatus) string {
	t.Helper()

	ctx := context.Background()

	inserter, ok := s.store.(interface {
		InsertHealthEvents(ctx context.Context, events *datastore.HealthEventWithStatus) error
	})
	require.True(t, ok)
	require.NoError(t, inserter.InsertHealthEvents(ctx, &datastore.HealthEventWithStatus{HealthEvent: event.HealthEvent}))

	var id string
	require.NoError(t, s.db.QueryRowContext(ctx, `SELECT id::text FROM health_events
		WHERE node_name = $1 ORDER BY created_at DESC, id DESC LIMIT 1`, event.HealthEvent.NodeName).Scan(&id))

	// The replay stores events of the past. Store them at their createdAt, as on MongoDB, for the recovery boundary.
	_, err := s.db.ExecContext(ctx, `UPDATE health_events SET created_at = $1 WHERE id::text = $2`, event.CreatedAt, id)
	require.NoError(t, err)

	if event.HealthEventStatus.GetFaultRemediated().GetValue() {
		remediated := true
		require.NoError(t, s.store.UpdateHealthEventStatus(ctx, id, datastore.HealthEventStatus{FaultRemediated: &remediated}))
	}

	return id
}

func (s *postgresReplayStore) history() datastore.HealthEventStore { return s.store }

// The replay dataset. Each scenario has a node of its own, so the events of one scenario are the history of its
// triggers only.
const (
	syslog   = "syslog-health-monitor"
	xidCheck = "SysLogsXIDError"
	gpuA     = "GPU-replay-a"
	gpuB     = "GPU-replay-b"
	hour     = int64(3600)
)

func entity(entityType, value string) *protos.Entity {
	return &protos.Entity{EntityType: entityType, EntityValue: value}
}

// xid is an unhealthy XID event on a GPU, with extra entities.
func xid(node, code, gpu string, age int64, extra ...*protos.Entity) replayEvent {
	return replayEvent{
		node: node, agent: syslog, check: xidCheck, code: code, age: age, fatal: true,
		entities: append([]*protos.Entity{entity("PCI", "0000:17:00"), entity("GPU_UUID", gpu)}, extra...),
	}
}

// xid74 is an XID 74 on NVLink link of a GPU with the registers regs, and zero in the other registers.
func xid74(node, gpu, link string, age int64, regs map[string]string) replayEvent {
	extra := []*protos.Entity{entity("NVLINK", link)}

	for i := range 7 {
		register := "REG" + strconv.Itoa(i)

		value, ok := regs[register]
		if !ok {
			value = regZero
		}

		extra = append(extra, entity(register, value))
	}

	return xid(node, "74", gpu, age, extra...)
}

func healthy(e replayEvent) replayEvent {
	e.healthy = true

	return e
}

// bit is a register with one bit set, counted from the right.
func bit(n int) string {
	b := []byte(regZero)
	b[len(b)-1-n] = '1'

	return string(b)
}

func replayDataset() []replayEvent {
	var events []replayEvent

	add := func(e ...replayEvent) { events = append(events, e...) }

	// MultipleRemediations: fatal events that fault-remediation remediated, 5 within 7 days on the node.
	for i := range int64(6) {
		e := xid("remediations", "48", gpuA, 7*hour-i*hour)
		e.remediated = true
		add(e)
	}

	notFatal := xid("remediations", "48", gpuA, 30*60)
	notFatal.fatal, notFatal.remediated = false, true
	add(notFatal, xid("remediations", "48", gpuA, 20*60))

	// fault-remediation also marks the healthy event that ends a quarantine as remediated. Five such markers do not
	// count, so the next non-fatal event does not match.
	for i := range int64(5) {
		marker := healthy(xid("markers", "48", gpuA, 2*hour-i*10*60))
		marker.fatal, marker.remediated = false, true
		add(marker)
	}

	trigger := xid("markers", "48", gpuA, hour)
	trigger.fatal = false
	add(trigger)

	// RepeatedXIDErrorOnSameGPU: single XID 48 bursts an hour apart on GPU A, a burst of two, excluded and
	// sticky codes in between, and a sticky XID 109 every 90 minutes on GPU B.
	for i := range int64(6) {
		add(xid("bursts", "48", gpuA, 12*hour-i*hour))
	}

	add(xid("bursts", "94", gpuA, 6*hour+60), xid("bursts", "45", gpuA, 5*hour+60),
		xid("bursts", "79", gpuA, 4*hour+100), xid("bursts", "48", gpuA, 4*hour+30))

	for i := range int64(12) {
		add(xid("bursts", "109", gpuB, 19*hour-i*90*60))
	}

	// XID 31 on one GPU twice, on another GPU, and twice in one burst.
	add(xid("xid31", "31", gpuA, 5*hour), xid("xid31", "31", gpuA, 3*hour), xid("xid31", "31", gpuB, 2*hour),
		xid("xid31", "31", gpuA, hour+30), xid("xid31", "31", gpuA, hour))

	// XID 13 on GPC and TPC pairs: the same pair in two bursts, another pair, no pair, and two in one burst.
	gpc := func(g, tpc string) []*protos.Entity { return []*protos.Entity{entity("GPC", g), entity("TPC", tpc)} }
	add(xid("xid13", "13", gpuA, 4*hour, gpc("1", "1")...), xid("xid13", "13", gpuA, 3*hour, gpc("1", "1")...),
		xid("xid13", "13", gpuA, 2*hour, gpc("2", "1")...), xid("xid13", "13", gpuA, 90*60),
		xid("xid13", "13", gpuA, hour+10, gpc("3", "3")...), xid("xid13", "13", gpuA, hour, gpc("3", "3")...))

	// XIDErrorSoloNoBurst: one XID 13 alone, then an XID 31 burst of two.
	add(xid("solo13", "13", gpuA, 2*hour), xid("solo13", "31", gpuA, hour+60), xid("solo13", "31", gpuA, hour))

	// The XID 74 register rules: two of each register pattern on one link, one on another link, and the solo
	// patterns with and without another active error on the GPU.
	patterns := []map[string]string{
		{"REG0": bit(4)}, {"REG0": bit(8)}, {"REG0": bit(27)}, {"REG2": bit(0)}, {"REG2": bit(16)},
		{"REG2": bit(17)}, {"REG4": bit(18)}, {"REG4": bit(20)},
	}
	for i, regs := range patterns {
		age := 18*hour - int64(i)*2*hour
		add(xid74("xid74", gpuA, "14", age, regs), xid74("xid74", gpuA, "15", age-10*60, regs),
			xid74("xid74", gpuA, "14", age-20*60, regs))
	}

	add(xid74("xid74", gpuA, "14", 90*60, map[string]string{"REG2": bit(13)}))

	solo := []map[string]string{{"REG0": bit(1)}, {"REG0": bit(21)}, {"REG3": bit(16)}, {"REG3": bit(18)}}
	for i, regs := range solo {
		node := "solo74-" + strconv.Itoa(i)
		add(xid(node, "48", gpuA, 5*hour),
			xid74(node, gpuA, "14", 4*hour, regs), // GPU A has an active XID 48: not solo
			xid74(node, gpuB, "14", 3*hour, regs), // GPU B has no other error: solo
			healthy(xid(node, "48", gpuA, 2*hour)),
			xid74(node, gpuA, "14", hour, regs)) // the XID 48 of GPU A is healthy now: solo
	}

	// The NIC rules: a driver error three times in an hour, and degradation on one port three times.
	nic := func(check, agent, code string, age int64, port string) replayEvent {
		return replayEvent{
			node: "nic", agent: agent, check: check, code: code, age: age,
			entities: []*protos.Entity{entity("NIC", "mlx5_0"), entity("NICPort", port)},
		}
	}
	for i := range int64(4) {
		add(nic("SysLogsNICDriverError", syslog, "netdev_watchdog", 3*hour-i*10*60, "1"),
			nic("InfiniBandDegradationCheck", "nic-health-monitor", "symbol_error", 2*hour-i*10*60, "1"))
	}

	add(nic("InfiniBandDegradationCheck", "nic-health-monitor", "symbol_error", 2*hour-5*60, "2"),
		nic("InfiniBandDegradationCheck", "nic-health-monitor", "rnr_nak_retry_err", 2*hour-15*60, "1"))

	// The recovery boundary keeps the events that were stored and generated after the recovery, 6 hours ago. An
	// event that was generated before it but stored after it, and an event that was stored before it but generated
	// after it, are both out of the boundary, so the trigger of each node does not match with the boundary.
	lateRegs := map[string]string{"REG0": bit(8)}
	late := xid74("stored-late", gpuA, "14", 7*hour, lateRegs)
	late.storedLate = 2 * hour
	early := xid74("stored-early", gpuA, "14", 5*hour, lateRegs)
	early.storedLate = -2 * hour

	add(late, xid74("stored-late", gpuA, "14", hour, lateRegs),
		early, xid74("stored-early", gpuA, "14", hour, lateRegs))

	// A rule that decides on the trigger alone must not match a trigger from before the recovery: the stage rule
	// cannot, because the boundary leaves the trigger out of its history.
	add(xid74("before-recovery", gpuA, "14", 8*hour, map[string]string{"REG2": bit(13)}))

	// Oldest first. A stable sort keeps the order of events of the same second.
	sort.SliceStable(events, func(i, j int) bool { return events[i].age > events[j].age })

	return events
}
