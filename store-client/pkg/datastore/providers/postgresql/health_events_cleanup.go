// Copyright (c) 2025, NVIDIA CORPORATION.  All rights reserved.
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

package postgresql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/lib/pq"
)

// Health events retention deletes the health_events rows older than the retention, as the
// MongoDB TTL index does for the HealthEvents collection, by insert time. Unlike the TTL, it
// keeps the events of drains in progress, so a node-drainer restart can resume them.

const healthEventsCleanupLockKey int64 = 2026112401

// Keep at least a week of events. health-events-analyzer's default MultipleRemediations rule counts
// a node's remediations over the last 7 days, so a shorter retention would quietly stop it firing.
const minimumHealthEventsRetention = 7 * 24 * time.Hour

const minimumHealthEventsCleanupInterval = time.Minute

// The batches walk idx_health_events_created_id, find kept drains through idx_health_events_document_gin
// and remove their changelog rows through idx_changelog_table_record. Without them each batch would
// scan a whole table.
const healthEventsCleanupPrerequisitesQuery = `SELECT
 to_regclass('health_events') IS NOT NULL
 AND to_regclass('datastore_changelog') IS NOT NULL
 AND EXISTS (SELECT 1 FROM pg_index i
 WHERE i.indexrelid = to_regclass('idx_health_events_created_id')
 AND i.indrelid = to_regclass('health_events') AND i.indisvalid)
 AND EXISTS (SELECT 1 FROM pg_index i
 WHERE i.indexrelid = to_regclass('idx_health_events_document_gin')
 AND i.indrelid = to_regclass('health_events') AND i.indisvalid)
 AND EXISTS (SELECT 1 FROM pg_index i
 WHERE i.indexrelid = to_regclass('idx_changelog_table_record')
 AND i.indrelid = to_regclass('datastore_changelog') AND i.indisvalid)`

// The open-quarantine check probes these two indexes for every expired quarantined event. Without
// them it would read all of a node's events for each one, and a node can have hundreds of thousands.
// The cleaner builds them CONCURRENTLY, so they never block the components' writes; building them at
// setup without CONCURRENTLY would. It builds them under the setup lock, as the setup builds its own
// CONCURRENTLY indexes (see setupLockKey).
var healthEventsCleanupIndexes = []struct{ name, create string }{
	{"idx_health_events_quarantine_ends", "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_health_events_quarantine_ends " +
		"ON health_events (node_name, created_at) WHERE " + quarantineEnded("")},
	{"idx_health_events_node_created", "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_health_events_node_created " +
		"ON health_events (node_name, created_at)"},
}

const healthEventsCleanupIndexStateQuery = `SELECT i.indisvalid FROM pg_index i
 WHERE i.indexrelid = to_regclass($1::text) AND i.indrelid = to_regclass('health_events')`

// healthEventsDrainInProgress matches an event whose drain node-drainer is running: its cold start
// resumes it. A quarantined event whose drain never started is not kept. Kept, it could outlive the
// later event that ended its quarantine, and a cold start would then replay it as active. Only the
// status key counts: node-drainer's cold start resumes and cancels by it alone, so a row whose
// legacy Status says InProgress is never resumed or cleared, and keeping it would keep it forever.
// Containment uses idx_health_events_document_gin and is never NULL.
const healthEventsDrainInProgress = `(
 document @> '{"healtheventstatus":{"userpodsevictionstatus":{"status":"InProgress"}}}')`

// quarantineEnded matches an UnQuarantined or Cancelled event, in both spellings of the key, as
// the readers' COALESCE does. idx_health_events_quarantine_ends indexes exactly these rows. An empty
// alias leaves the columns unqualified, as an index predicate needs.
func quarantineEnded(alias string) string {
	if alias != "" {
		alias += "."
	}

	return fmt.Sprintf(`(%[1]sdocument @> '{"healtheventstatus":{"nodequarantined":"UnQuarantined"}}'
  OR %[1]sdocument @> '{"healtheventstatus":{"nodequarantined":"Cancelled"}}'
  OR %[1]sdocument @> '{"healtheventstatus":{"nodeQuarantined":"UnQuarantined"}}'
  OR %[1]sdocument @> '{"healtheventstatus":{"nodeQuarantined":"Cancelled"}}')`, alias)
}

// healthEventsEndsKeptDrain matches an UnQuarantined or Cancelled event of a node whose kept drain
// started before it. A drain can stay InProgress after its quarantine ended, as when node-drainer
// restarts before it stores the cancellation. Its cold start then cancels the drain only while
// this later event exists, so the event stays until the drain is no longer InProgress.
var healthEventsEndsKeptDrain = `(` + quarantineEnded("") + `
 AND EXISTS (SELECT 1 FROM health_events AS drain
  WHERE drain.node_name = health_events.node_name AND drain.created_at < health_events.created_at
  AND drain.document @> '{"healtheventstatus":{"userpodsevictionstatus":{"status":"InProgress"}}}'))`

// healthEventsQuarantineOpen matches a Quarantined or AlreadyQuarantined event of a node whose
// quarantine has not ended: no later UnQuarantined or Cancelled event. fault-remediation's pending
// remediations are such events, and it drops one whose row is gone, leaving the node quarantined.
// A quarantined node that is deleted gets no end event, so the event is kept only while its node
// has an event newer than the cutoff ($1): a deleted node's events expire one retention after its
// last. The two probes use idx_health_events_quarantine_ends and idx_health_events_node_created.
var healthEventsQuarantineOpen = `((document @> '{"healtheventstatus":{"nodequarantined":"Quarantined"}}'
  OR document @> '{"healtheventstatus":{"nodequarantined":"AlreadyQuarantined"}}'
  OR document @> '{"healtheventstatus":{"nodeQuarantined":"Quarantined"}}'
  OR document @> '{"healtheventstatus":{"nodeQuarantined":"AlreadyQuarantined"}}')
 AND NOT EXISTS (SELECT 1 FROM health_events AS ended
  WHERE ended.node_name = health_events.node_name AND ended.created_at > health_events.created_at
  AND ` + quarantineEnded("ended") + `)
 AND EXISTS (SELECT 1 FROM health_events AS recent
  WHERE recent.node_name = health_events.node_name AND recent.created_at >= $1))`

// healthEventsWindowEndQuery finds the end of the window of expired events a batch examines: the
// batchSize-th event after the position ($2, $3) in insert order ($4 is batchSize - 1), through
// idx_health_events_created_id. No row means the window reaches the cutoff ($1).
const healthEventsWindowEndQuery = `SELECT created_at, id::text FROM health_events
WHERE created_at < $1 AND (created_at, id) > ($2, $3::uuid)
ORDER BY created_at, id OFFSET $4 LIMIT 1`

// healthEventsDeleteQuery deletes the expired events of one window, after ($2, $3) and up to
// ($4, $5), except the kept ones, and deletes them by primary key. A batch examines at most a
// window of events, kept or not, so the events kept at the head of the table cannot make a batch
// read more than its window. The window holds at most batchSize ($6) events, so the LIMIT never
// cuts it; with the ORDER BY it keeps the planner on idx_health_events_created_id. A join on the
// candidates lets the planner hash every expired row for each batch. The outer conditions are
// checked again against a row a concurrent writer updates.
//
//nolint:gosec // G202: the fragments are constants of this file; every value is a bound parameter.
var healthEventsDeleteQuery = `DELETE FROM health_events
WHERE id = ANY (ARRAY(
 SELECT id FROM health_events
 WHERE created_at < $1 AND (created_at, id) > ($2, $3::uuid) AND (created_at, id) <= ($4, $5::uuid)
 AND NOT ` + healthEventsDrainInProgress + `
 AND NOT ` + healthEventsEndsKeptDrain + `
 AND NOT ` + healthEventsQuarantineOpen + `
 ORDER BY created_at, id LIMIT $6
)) AND NOT ` + healthEventsDrainInProgress + `
AND NOT ` + healthEventsEndsKeptDrain + `
AND NOT ` + healthEventsQuarantineOpen + `
RETURNING id::text`

// The health_events trigger skips the cleaner's deletes (healthEventsCleanupBatchSettings). A
// trigger from before that setting still logs them, with a copy of the row. No consumer acts on a
// delete, and nothing cleans the changelog yet (#2170), so keeping those rows would only move the
// expired events into datastore_changelog. They are removed in the transaction that wrote them, so
// no consumer can read them.
const healthEventsDeleteChangesQuery = `DELETE FROM datastore_changelog
WHERE table_name = 'health_events' AND operation = 'DELETE' AND record_id = ANY($1::uuid[])`

// healthEventsCleanupBatchSettings configures each batch's transaction:
//   - lock_timeout and statement_timeout: a batch that waits on a row lock gives up instead of
//     waiting forever. Meanwhile a component that starts would queue its table setup behind it,
//     and every query on health_events behind that.
//   - nvsentinel.health_events_cleanup: log_table_changes() then neither writes a changelog row nor
//     sends a NOTIFY for the batch's deletes. A batch of 10,000 notices would overflow the 1000 ids
//     a watcher keeps, so a real change that commits meanwhile could be missed.
const healthEventsCleanupBatchSettings = `SELECT set_config('lock_timeout', '5s', true),
 set_config('statement_timeout', '60s', true),
 set_config('nvsentinel.health_events_cleanup', 'on', true)`

type healthEventsCleanupConfig struct {
	retention  time.Duration
	interval   time.Duration
	batchSize  int
	maxBatches int
}

// Resolve once per store. Invalid settings disable the cleanup and never prevent ingestion.
func loadHealthEventsCleanupConfig(options map[string]string) healthEventsCleanupConfig {
	rawRetention := cleanupConfigValue(options,
		"healthEventsRetention", "DATASTORE_HEALTH_EVENTS_RETENTION", "0")

	retention, err := time.ParseDuration(rawRetention)
	if err == nil && retention == 0 {
		return healthEventsCleanupConfig{}
	}

	if err != nil || retention < minimumHealthEventsRetention {
		slog.Warn("Invalid health events retention; cleanup disabled",
			"value", rawRetention, "minimum", minimumHealthEventsRetention, "error", err)

		return healthEventsCleanupConfig{}
	}

	rawInterval := cleanupConfigValue(options,
		"healthEventsCleanupInterval", "DATASTORE_HEALTH_EVENTS_CLEANUP_INTERVAL", "1h")

	interval, err := time.ParseDuration(rawInterval)
	if err != nil || interval < minimumHealthEventsCleanupInterval {
		slog.Warn("Invalid health events cleanup interval; cleanup disabled",
			"value", rawInterval, "minimum", minimumHealthEventsCleanupInterval)

		return healthEventsCleanupConfig{}
	}

	rawSize := cleanupConfigValue(options,
		"healthEventsCleanupBatchSize", "DATASTORE_HEALTH_EVENTS_CLEANUP_BATCH_SIZE", "10000")
	size := cleanupPositiveInt(rawSize)

	rawBatches := cleanupConfigValue(options,
		"healthEventsCleanupMaxBatches", "DATASTORE_HEALTH_EVENTS_CLEANUP_MAX_BATCHES", "100")
	batches := cleanupPositiveInt(rawBatches)

	if size == 0 || batches == 0 {
		slog.Warn("Invalid health events cleanup batch limits; cleanup disabled",
			"batch_size", rawSize, "max_batches", rawBatches)

		return healthEventsCleanupConfig{}
	}

	return healthEventsCleanupConfig{retention: retention, interval: interval, batchSize: size, maxBatches: batches}
}

type healthEventsCleaner struct {
	db     *sql.DB
	config healthEventsCleanupConfig
	cancel context.CancelFunc
	done   chan struct{}
	// next is where the next run continues: after the last window a run examined when it used up
	// its batches, so the events kept at the head of the table cannot stall the cleanup, run
	// after run. A run that reaches the cutoff starts the next one at the oldest event again,
	// which examines the kept events once more. Only the cleaner's loop uses it.
	next healthEventsPosition
}

func startHealthEventsCleaner(ctx context.Context, db *sql.DB, options map[string]string) *healthEventsCleaner {
	config := loadHealthEventsCleanupConfig(options)
	if config.retention == 0 {
		return nil
	}

	ctx, cancel := context.WithCancel(context.WithoutCancel(ctx))

	c := &healthEventsCleaner{db: db, config: config, cancel: cancel, done: make(chan struct{})}
	go c.loop(ctx)

	slog.Info("PostgreSQL health events retention enabled",
		"retention", config.retention, "interval", config.interval)

	return c
}

func (c *healthEventsCleaner) loop(ctx context.Context) {
	defer close(c.done)

	ticker := time.NewTicker(c.config.interval)
	defer ticker.Stop()

	for {
		if _, err := c.run(ctx); err != nil && ctx.Err() == nil {
			slog.Warn("PostgreSQL health events cleanup failed; ending run", "error", err)
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// stop cancels the cleaner and waits for its run to end. The pool close that follows waits
// for any query still in progress, so the pool is closed even when this wait gives up.
func (c *healthEventsCleaner) stop(ctx context.Context) error {
	if c == nil {
		return nil
	}

	c.cancel()

	select {
	case <-c.done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("waiting for health events cleaner: %w", ctx.Err())
	}
}

// run deletes the expired events in batches, one run at a time across all store owners.
func (c *healthEventsCleaner) run(ctx context.Context) (int64, error) {
	conn, err := c.db.Conn(ctx)
	if err != nil {
		return 0, fmt.Errorf("reserve health events cleanup connection: %w", err)
	}
	defer conn.Close()

	var locked bool
	if err := conn.QueryRowContext(ctx, "SELECT pg_try_advisory_lock($1)", healthEventsCleanupLockKey).
		Scan(&locked); err != nil {
		// An interrupted lock query may have acquired the lock before its result was lost.
		discardCleanupSession(conn)
		return 0, fmt.Errorf("take health events cleanup lock: %w", err)
	}

	if !locked {
		return 0, nil
	}

	defer releaseCleanupLock(conn, healthEventsCleanupLockKey)

	var ready bool
	if err := conn.QueryRowContext(ctx, healthEventsCleanupPrerequisitesQuery).Scan(&ready); err != nil {
		return 0, fmt.Errorf("check health events cleanup prerequisites: %w", err)
	}

	if !ready {
		slog.Warn("Health events cleanup requires the schema and valid idx_health_events_created_id, " +
			"idx_health_events_document_gin and idx_changelog_table_record; run store setup or provision them")

		return 0, nil
	}

	built, err := ensureHealthEventsCleanupIndexes(ctx, conn)
	if err != nil || !built {
		return 0, err
	}

	var now time.Time
	if err := conn.QueryRowContext(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
		return 0, fmt.Errorf("read health events cleanup database clock: %w", err)
	}

	cutoff := now.Add(-c.config.retention)

	total, err := c.deleteBatches(ctx, conn, cutoff)
	if total > 0 {
		slog.Info("Deleted expired health events", "rows", total, "created_before", cutoff)
	}

	return total, err
}

// ensureHealthEventsCleanupIndexes builds the indexes the batches need, and reports whether they
// are all valid. A build that failed or was cancelled leaves an INVALID index, which IF NOT EXISTS
// would keep, so that one is dropped and built again. Only the cleaner builds them, under its lock.
//
// The builds also take the setup lock, as the setup's own CONCURRENTLY builds do. A component that
// starts while one runs then waits for it before its setup, instead of queueing the setup's DDL
// behind the build, and every read and write of health_events behind that DDL. A component that is
// setting up holds the lock; the builds then wait for the next run, and the run deletes nothing.
func ensureHealthEventsCleanupIndexes(ctx context.Context, conn *sql.Conn) (bool, error) {
	builds, err := pendingHealthEventsCleanupIndexes(ctx, conn)
	if err != nil || len(builds) == 0 {
		return err == nil, err
	}

	var locked bool
	if err := conn.QueryRowContext(ctx, "SELECT pg_try_advisory_lock($1)", setupLockKey).Scan(&locked); err != nil {
		// An interrupted lock query may have taken the lock before its result was lost. A session
		// that kept it would hold up every component's setup.
		discardCleanupSession(conn)
		return false, fmt.Errorf("take the setup lock for the health events cleanup indexes: %w", err)
	}

	if !locked {
		slog.Info("A component is setting the tables up; building the health events cleanup indexes next run")
		return false, nil
	}

	defer releaseCleanupLock(conn, setupLockKey)

	if err := buildHealthEventsCleanupIndexes(ctx, conn, builds); err != nil {
		return false, err
	}

	return true, nil
}

// healthEventsCleanupIndexBuild is an index of healthEventsCleanupIndexes that is missing, or
// INVALID after a failed build.
type healthEventsCleanupIndexBuild struct {
	name, create string
	invalid      bool
}

// pendingHealthEventsCleanupIndexes returns the indexes of healthEventsCleanupIndexes that are not
// valid.
func pendingHealthEventsCleanupIndexes(ctx context.Context, conn *sql.Conn) ([]healthEventsCleanupIndexBuild, error) {
	var builds []healthEventsCleanupIndexBuild

	for _, index := range healthEventsCleanupIndexes {
		var valid bool

		err := conn.QueryRowContext(ctx, healthEventsCleanupIndexStateQuery, index.name).Scan(&valid)

		switch {
		case errors.Is(err, sql.ErrNoRows):
			builds = append(builds, healthEventsCleanupIndexBuild{name: index.name, create: index.create})
		case err != nil:
			return nil, fmt.Errorf("check health events cleanup index %s: %w", index.name, err)
		case !valid:
			builds = append(builds, healthEventsCleanupIndexBuild{name: index.name, create: index.create, invalid: true})
		}
	}

	return builds, nil
}

// buildHealthEventsCleanupIndexes drops each INVALID leftover and builds the index.
func buildHealthEventsCleanupIndexes(
	ctx context.Context, conn *sql.Conn, builds []healthEventsCleanupIndexBuild,
) error {
	for _, index := range builds {
		if index.invalid {
			if _, err := conn.ExecContext(ctx, "DROP INDEX CONCURRENTLY IF EXISTS "+index.name); err != nil {
				return fmt.Errorf("drop invalid health events cleanup index %s: %w", index.name, err)
			}
		}

		slog.Info("Building health events cleanup index", "index", index.name)

		if _, err := conn.ExecContext(ctx, index.create); err != nil {
			return fmt.Errorf("build health events cleanup index %s: %w", index.name, err)
		}
	}

	return nil
}

// healthEventsPosition is a (created_at, id) position in the order the batches walk.
type healthEventsPosition struct {
	createdAt time.Time
	id        string
}

// healthEventsStart is before every event. The canonical text of a uuid sorts as PostgreSQL sorts
// the uuid itself.
var healthEventsStart = healthEventsPosition{id: "00000000-0000-0000-0000-000000000000"}

// healthEventsCutoffEnd is the end of a window that reaches the cutoff: every expired event is
// before it.
func healthEventsCutoffEnd(cutoff time.Time) healthEventsPosition {
	return healthEventsPosition{createdAt: cutoff, id: "ffffffff-ffff-ffff-ffff-ffffffffffff"}
}

// resume returns where the run starts: where the previous run stopped, or the oldest event.
func (c *healthEventsCleaner) resume() healthEventsPosition {
	if c.next.id == "" {
		return healthEventsStart
	}

	return c.next
}

func (c *healthEventsCleaner) deleteBatches(ctx context.Context, conn *sql.Conn, cutoff time.Time) (int64, error) {
	var total int64

	after := c.resume()

	for range c.config.maxBatches {
		if err := ctx.Err(); err != nil {
			return total, fmt.Errorf("health events cleanup cancelled: %w", err)
		}

		deleted, end, full, err := c.deleteBatch(ctx, conn, cutoff, after)
		if err != nil {
			return total, err
		}

		total += deleted

		if !full {
			c.next = healthEventsStart
			return total, nil
		}

		after = end
		c.next = end
	}

	return total, nil
}

// deleteBatch examines the window of the next batchSize expired events after the given position,
// deletes those that are not kept, and the changelog rows their deletes wrote. It returns the end
// of the window, where the next batch starts, and whether the window was full: a window that is
// not full reached the cutoff.
func (c *healthEventsCleaner) deleteBatch(
	ctx context.Context, conn *sql.Conn, cutoff time.Time, after healthEventsPosition,
) (int64, healthEventsPosition, bool, error) {
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return 0, after, false, fmt.Errorf("begin health events cleanup batch: %w", err)
	}
	defer func() {
		if err := tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
			slog.Warn("Rollback health events cleanup batch failed", "error", err)
		}
	}()

	if _, err := tx.ExecContext(ctx, healthEventsCleanupBatchSettings); err != nil {
		return 0, after, false, fmt.Errorf("configure health events cleanup batch: %w", err)
	}

	end, full, err := healthEventsWindowEnd(ctx, tx, cutoff, after, c.config.batchSize)
	if err != nil {
		return 0, after, false, err
	}

	ids, err := deleteExpiredHealthEvents(ctx, tx, cutoff, after, end, c.config.batchSize)
	if err != nil {
		return 0, after, false, err
	}

	if err := commitHealthEventsBatch(ctx, tx, ids); err != nil {
		return 0, after, false, err
	}

	return int64(len(ids)), end, full, nil
}

// healthEventsWindowEnd returns the end of the window of the next size expired events after the
// given position, and whether the window is full. A window that is not full ends at the cutoff.
func healthEventsWindowEnd(ctx context.Context, tx *sql.Tx, cutoff time.Time, after healthEventsPosition,
	size int) (healthEventsPosition, bool, error) {
	var end healthEventsPosition

	err := tx.QueryRowContext(ctx, healthEventsWindowEndQuery, cutoff, after.createdAt, after.id, size-1).
		Scan(&end.createdAt, &end.id)

	switch {
	case errors.Is(err, sql.ErrNoRows):
		return healthEventsCutoffEnd(cutoff), false, nil
	case err != nil:
		return after, false, fmt.Errorf("find the window of the health events cleanup batch: %w", err)
	}

	return end, true, nil
}

// commitHealthEventsBatch deletes the changelog rows the batch's deletes wrote and commits the
// batch. A batch that deleted nothing changed nothing, and its transaction is rolled back.
func commitHealthEventsBatch(ctx context.Context, tx *sql.Tx, ids []string) error {
	if len(ids) == 0 {
		return nil
	}

	if _, err := tx.ExecContext(ctx, healthEventsDeleteChangesQuery, pq.Array(ids)); err != nil {
		return fmt.Errorf("delete changelog rows of expired health events: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit health events cleanup batch: %w", err)
	}

	return nil
}

func deleteExpiredHealthEvents(
	ctx context.Context, tx *sql.Tx, cutoff time.Time, after, end healthEventsPosition, batchSize int,
) ([]string, error) {
	rows, err := tx.QueryContext(ctx, healthEventsDeleteQuery,
		cutoff, after.createdAt, after.id, end.createdAt, end.id, batchSize)
	if err != nil {
		return nil, fmt.Errorf("delete expired health events: %w", err)
	}

	var ids []string

	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan expired health event: %w", errors.Join(err, rows.Close()))
		}

		ids = append(ids, id)
	}

	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return nil, fmt.Errorf("finish deleting expired health events: %w", err)
	}

	return ids, nil
}
