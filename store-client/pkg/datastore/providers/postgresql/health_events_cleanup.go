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
// The cleaner builds them CONCURRENTLY under its lock, so they never block the components' writes;
// building them at setup without CONCURRENTLY would.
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

// A batch picks its rows from idx_health_events_created_id, after the position the previous batch
// of the run reached, and deletes them by primary key. It reads only its own rows and the kept
// rows it passes, however large the expired backlog is, and a run passes each kept row once. A
// join on the candidates lets the planner hash every expired row for each batch. The outer
// conditions are checked again against a row a concurrent writer updates.
var healthEventsDeleteQuery = `DELETE FROM health_events
WHERE id = ANY (ARRAY(
 SELECT id FROM health_events
 WHERE created_at < $1 AND (created_at, id) > ($3, $4::uuid)
 AND NOT ` + healthEventsDrainInProgress + `
 AND NOT ` + healthEventsEndsKeptDrain + `
 AND NOT ` + healthEventsQuarantineOpen + `
 ORDER BY created_at, id LIMIT $2
)) AND NOT ` + healthEventsDrainInProgress + `
AND NOT ` + healthEventsEndsKeptDrain + `
AND NOT ` + healthEventsQuarantineOpen + `
RETURNING id::text, created_at`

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

	if err := ensureHealthEventsCleanupIndexes(ctx, conn); err != nil {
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

// ensureHealthEventsCleanupIndexes builds the indexes the batches need. A build that failed or was
// cancelled leaves an INVALID index, which IF NOT EXISTS would keep, so that one is dropped and built
// again. Only the cleaner builds them, and only under its lock.
func ensureHealthEventsCleanupIndexes(ctx context.Context, conn *sql.Conn) error {
	for _, index := range healthEventsCleanupIndexes {
		var valid bool

		err := conn.QueryRowContext(ctx, healthEventsCleanupIndexStateQuery, index.name).Scan(&valid)

		switch {
		case errors.Is(err, sql.ErrNoRows):
		case err != nil:
			return fmt.Errorf("check health events cleanup index %s: %w", index.name, err)
		case valid:
			continue
		default:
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

func (p healthEventsPosition) before(other healthEventsPosition) bool {
	return p.createdAt.Before(other.createdAt) || (p.createdAt.Equal(other.createdAt) && p.id < other.id)
}

func (c *healthEventsCleaner) deleteBatches(ctx context.Context, conn *sql.Conn, cutoff time.Time) (int64, error) {
	var total int64

	after := healthEventsStart

	for range c.config.maxBatches {
		if err := ctx.Err(); err != nil {
			return total, fmt.Errorf("health events cleanup cancelled: %w", err)
		}

		deleted, reached, err := c.deleteBatch(ctx, conn, cutoff, after)
		if err != nil {
			return total, err
		}

		total += deleted
		if deleted < int64(c.config.batchSize) {
			return total, nil
		}

		after = reached
	}

	return total, nil
}

// deleteBatch deletes one batch of expired events after the given position, and the changelog rows
// its deletes wrote. It returns the position of the last event it deleted.
func (c *healthEventsCleaner) deleteBatch(
	ctx context.Context, conn *sql.Conn, cutoff time.Time, after healthEventsPosition,
) (int64, healthEventsPosition, error) {
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return 0, after, fmt.Errorf("begin health events cleanup batch: %w", err)
	}
	defer func() {
		if err := tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
			slog.Warn("Rollback health events cleanup batch failed", "error", err)
		}
	}()

	if _, err := tx.ExecContext(ctx, healthEventsCleanupBatchSettings); err != nil {
		return 0, after, fmt.Errorf("configure health events cleanup batch: %w", err)
	}

	ids, reached, err := deleteExpiredHealthEvents(ctx, tx, cutoff, c.config.batchSize, after)
	if err != nil {
		return 0, after, err
	}

	if len(ids) == 0 {
		return 0, after, nil
	}

	if _, err := tx.ExecContext(ctx, healthEventsDeleteChangesQuery, pq.Array(ids)); err != nil {
		return 0, after, fmt.Errorf("delete changelog rows of expired health events: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return 0, after, fmt.Errorf("commit health events cleanup batch: %w", err)
	}

	return int64(len(ids)), reached, nil
}

func deleteExpiredHealthEvents(
	ctx context.Context, tx *sql.Tx, cutoff time.Time, limit int, after healthEventsPosition,
) ([]string, healthEventsPosition, error) {
	rows, err := tx.QueryContext(ctx, healthEventsDeleteQuery, cutoff, limit, after.createdAt, after.id)
	if err != nil {
		return nil, after, fmt.Errorf("delete expired health events: %w", err)
	}

	var ids []string

	reached := after

	for rows.Next() {
		var deleted healthEventsPosition
		if err := rows.Scan(&deleted.id, &deleted.createdAt); err != nil {
			return nil, after, fmt.Errorf("scan expired health event: %w", errors.Join(err, rows.Close()))
		}

		ids = append(ids, deleted.id)

		if reached.before(deleted) {
			reached = deleted
		}
	}

	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return nil, after, fmt.Errorf("finish deleting expired health events: %w", err)
	}

	return ids, reached, nil
}
