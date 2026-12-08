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

//go:build integration

package postgresql

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

// NVSENTINEL_TEST_POSTGRES_DSN must point to a disposable PostgreSQL database, as for
// TestChangelogCleaner_Integration_Safety. The test owns a unique schema and drops it.
func TestHealthEventsCleaner_Integration_DeletesExpiredEventsAndOwnChanges(t *testing.T) {
	dsn := os.Getenv("NVSENTINEL_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set NVSENTINEL_TEST_POSTGRES_DSN to run PostgreSQL retention tests")
	}

	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		var err error
		dsn, err = pq.ParseURL(dsn)
		require.NoError(t, err)
	}

	admin, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	defer admin.Close()

	// Keep public in search_path: createTables uses uuid-ossp functions that can live there.
	schema := fmt.Sprintf("events_cleaner_%d", time.Now().UnixNano())
	_, err = admin.ExecContext(t.Context(), "CREATE SCHEMA "+pq.QuoteIdentifier(schema))
	require.NoError(t, err)

	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := admin.ExecContext(cleanupCtx, "DROP SCHEMA "+pq.QuoteIdentifier(schema)+" CASCADE")
		require.NoError(t, err)
	}()

	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()

	db, err := sql.Open("postgres", dsn+" search_path="+schema+",public")
	require.NoError(t, err)
	defer db.Close()

	require.NoError(t, createTables(ctx, db))

	var ready bool
	require.NoError(t, db.QueryRowContext(ctx, healthEventsCleanupPrerequisitesQuery).Scan(&ready))
	require.True(t, ready)

	// Events written through the production trigger, three of them older than the retention.
	insert := func(t *testing.T, node string, age time.Duration) {
		t.Helper()
		_, err := db.ExecContext(ctx, `INSERT INTO health_events (node_name, document, created_at)
 VALUES ($1, '{}'::jsonb, clock_timestamp() - $2::interval)`, node, fmt.Sprintf("%d seconds", int(age.Seconds())))
		require.NoError(t, err)
	}

	for _, node := range []string{"expired-a", "expired-b", "expired-c"} {
		insert(t, node, 40*24*time.Hour)
	}

	insert(t, "boundary-kept", 29*24*time.Hour)
	insert(t, "fresh-kept", time.Minute)

	_, err = db.ExecContext(ctx, `UPDATE health_events SET node_quarantined = 'Quarantined' WHERE node_name = 'expired-a'`)
	require.NoError(t, err)

	count := func(t *testing.T, query string) int {
		t.Helper()

		var n int
		require.NoError(t, db.QueryRowContext(ctx, query).Scan(&n))

		return n
	}

	require.Equal(t, 6, count(t, `SELECT count(*) FROM datastore_changelog WHERE table_name = 'health_events'`))

	var expiredIDs []string

	idRows, err := db.QueryContext(ctx, `SELECT id::text FROM health_events WHERE node_name LIKE 'expired-%' ORDER BY id`)
	require.NoError(t, err)

	for idRows.Next() {
		var id string
		require.NoError(t, idRows.Scan(&id))
		expiredIDs = append(expiredIDs, id)
	}

	require.NoError(t, idRows.Err())
	require.NoError(t, idRows.Close())
	require.Len(t, expiredIDs, 3)

	// DELETE history the cleaner did not write: one for an event it does not delete, and one
	// for another table that carries the id of an event it does delete. Both must stay.
	changelogRow := func(t *testing.T, table, recordID string) int64 {
		t.Helper()

		var id int64
		require.NoError(t, db.QueryRowContext(ctx, `INSERT INTO datastore_changelog (table_name, record_id, operation, old_values)
 VALUES ($1, $2::uuid, 'DELETE', '{}'::jsonb) RETURNING id`, table, recordID).Scan(&id))

		return id
	}

	unrelated := changelogRow(t, "health_events", "00000000-0000-4000-8000-000000000001")
	otherTable := changelogRow(t, "maintenance_events", expiredIDs[0])

	cleaner := &healthEventsCleaner{db: db, config: healthEventsCleanupConfig{720 * time.Hour, time.Hour, 2, 10}}

	n, err := cleaner.run(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(3), n, "two batches: a full one of 2, then a short one of 1")

	rows, err := db.QueryContext(ctx, `SELECT node_name FROM health_events ORDER BY node_name`)
	require.NoError(t, err)

	var kept []string

	for rows.Next() {
		var node string
		require.NoError(t, rows.Scan(&node))
		kept = append(kept, node)
	}

	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	require.Equal(t, []string{"boundary-kept", "fresh-kept"}, kept)

	// The deletes wrote changelog rows in their transaction; the cleaner removed them before commit.
	var owned int
	require.NoError(t, db.QueryRowContext(ctx, `SELECT count(*) FROM datastore_changelog
 WHERE table_name = 'health_events' AND operation = 'DELETE' AND record_id = ANY($1::uuid[])`,
		pq.Array(expiredIDs)).Scan(&owned))
	require.Zero(t, owned)

	var deleteHistory []int64

	historyRows, err := db.QueryContext(ctx, `SELECT id FROM datastore_changelog WHERE operation = 'DELETE' ORDER BY id`)
	require.NoError(t, err)

	for historyRows.Next() {
		var id int64
		require.NoError(t, historyRows.Scan(&id))
		deleteHistory = append(deleteHistory, id)
	}

	require.NoError(t, historyRows.Err())
	require.NoError(t, historyRows.Close())
	require.Equal(t, []int64{unrelated, otherTable}, deleteHistory, "DELETE history the cleaner did not write stays")
	// The earlier history of the expired events is the changelog retention's to remove (#2170).
	require.Equal(t, 5, count(t, `SELECT count(*) FROM datastore_changelog WHERE operation = 'INSERT'`))
	require.Equal(t, 1, count(t, `SELECT count(*) FROM datastore_changelog WHERE operation = 'UPDATE'`))

	n, err = cleaner.run(ctx)
	require.NoError(t, err)
	require.Zero(t, n)

	// Another owner holding the lock keeps this run from deleting anything.
	insert(t, "expired-d", 40*24*time.Hour)

	holder, err := db.Conn(ctx)
	require.NoError(t, err)
	defer holder.Close()

	var locked bool
	require.NoError(t, holder.QueryRowContext(ctx, "SELECT pg_try_advisory_lock($1)", healthEventsCleanupLockKey).Scan(&locked))
	require.True(t, locked)

	n, err = cleaner.run(ctx)
	require.NoError(t, err)
	require.Zero(t, n)
	require.Equal(t, 1, count(t, `SELECT count(*) FROM health_events WHERE node_name = 'expired-d'`))

	require.NoError(t, holder.QueryRowContext(ctx, "SELECT pg_advisory_unlock($1)", healthEventsCleanupLockKey).Scan(&locked))
	require.True(t, locked)

	n, err = cleaner.run(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(1), n)
}

// The events of drains in progress stay however old they are, and a run deletes past them in
// order: batches continue after the last event they deleted. A quarantined event whose drain never
// started goes, together with the later event that ended its quarantine, so no stale record
// outlives its end and is replayed on restart. A legacy Status of InProgress does not count:
// node-drainer never resumes or clears it.
func TestHealthEventsCleaner_Integration_KeepsDrainsInProgress(t *testing.T) {
	dsn := os.Getenv("NVSENTINEL_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set NVSENTINEL_TEST_POSTGRES_DSN to run PostgreSQL retention tests")
	}

	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		var err error
		dsn, err = pq.ParseURL(dsn)
		require.NoError(t, err)
	}

	admin, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	defer admin.Close()

	schema := fmt.Sprintf("events_kept_%d", time.Now().UnixNano())
	_, err = admin.ExecContext(t.Context(), "CREATE SCHEMA "+pq.QuoteIdentifier(schema))
	require.NoError(t, err)

	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := admin.ExecContext(cleanupCtx, "DROP SCHEMA "+pq.QuoteIdentifier(schema)+" CASCADE")
		require.NoError(t, err)
	}()

	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()

	db, err := sql.Open("postgres", dsn+" search_path="+schema+",public")
	require.NoError(t, err)
	defer db.Close()

	require.NoError(t, createTables(ctx, db))

	// Oldest first, so kept events sit ahead of and between the expired ones.
	for i, event := range []struct{ node, document string }{
		{"keep-in-progress", `{"healtheventstatus":{"nodequarantined":"Quarantined","userpodsevictionstatus":{"status":"InProgress"}}}`},
		{"delete-drained", `{"healtheventstatus":{"nodequarantined":"Quarantined","userpodsevictionstatus":{"status":"Succeeded"}}}`},
		{"delete-stale-not-started", `{"healtheventstatus":{"nodequarantined":"Quarantined","userpodsevictionstatus":{"status":""}}}`},
		{"delete-legacy-in-progress", `{"healtheventstatus":{"nodeQuarantined":"AlreadyQuarantined","userpodsevictionstatus":{"Status":"InProgress"}}}`},
		{"delete-session-end", `{"healtheventstatus":{"nodequarantined":"UnQuarantined","userpodsevictionstatus":{"status":"Succeeded"}}}`},
		{"delete-no-drain-status", `{"healtheventstatus":{"nodequarantined":"AlreadyQuarantined"}}`},
		{"delete-no-status", `{}`},
		{"delete-cancelled", `{"healtheventstatus":{"nodequarantined":"AlreadyQuarantined","userpodsevictionstatus":{"status":"Cancelled"}}}`},
	} {
		_, err := db.ExecContext(ctx, `INSERT INTO health_events (node_name, document, created_at)
 VALUES ($1, $2::jsonb, clock_timestamp() - interval '40 days' + make_interval(secs => $3))`, event.node, event.document, i)
		require.NoError(t, err)
	}

	_, err = db.ExecContext(ctx, `INSERT INTO health_events (node_name, document) VALUES ('keep-fresh', '{}'::jsonb)`)
	require.NoError(t, err)

	cleaner := &healthEventsCleaner{db: db, config: healthEventsCleanupConfig{720 * time.Hour, time.Hour, 2, 10}}

	n, err := cleaner.run(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(7), n, "three full batches of 2, then a short one of 1")

	rows, err := db.QueryContext(ctx, `SELECT node_name FROM health_events ORDER BY created_at`)
	require.NoError(t, err)

	var kept []string

	for rows.Next() {
		var node string
		require.NoError(t, rows.Scan(&node))
		kept = append(kept, node)
	}

	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	require.Equal(t, []string{"keep-in-progress", "keep-fresh"}, kept)
}

// A drain that stayed InProgress after its quarantine ended keeps the later UnQuarantined and
// Cancelled events of its node, which node-drainer's cold start needs to cancel it. Once the drain
// is no longer InProgress, both expire. A legacy Status of InProgress does not keep a drain or its end.
func TestHealthEventsCleaner_Integration_KeepsTheEndOfAKeptDrain(t *testing.T) {
	dsn := os.Getenv("NVSENTINEL_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set NVSENTINEL_TEST_POSTGRES_DSN to run PostgreSQL retention tests")
	}

	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		var err error
		dsn, err = pq.ParseURL(dsn)
		require.NoError(t, err)
	}

	admin, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	defer admin.Close()

	schema := fmt.Sprintf("events_ends_%d", time.Now().UnixNano())
	_, err = admin.ExecContext(t.Context(), "CREATE SCHEMA "+pq.QuoteIdentifier(schema))
	require.NoError(t, err)

	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := admin.ExecContext(cleanupCtx, "DROP SCHEMA "+pq.QuoteIdentifier(schema)+" CASCADE")
		require.NoError(t, err)
	}()

	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()

	db, err := sql.Open("postgres", dsn+" search_path="+schema+",public")
	require.NoError(t, err)
	defer db.Close()

	require.NoError(t, createTables(ctx, db))

	const (
		inProgress    = `{"healtheventstatus":{"nodequarantined":"Quarantined","userpodsevictionstatus":{"status":"InProgress"}}}`
		unquarantined = `{"healtheventstatus":{"nodequarantined":"UnQuarantined","userpodsevictionstatus":{"status":"Succeeded"}}}`
		cancelled     = `{"healtheventstatus":{"nodequarantined":"Cancelled","userpodsevictionstatus":{"status":"Cancelled"}}}`
		legacyStatus  = `{"healtheventstatus":{"nodequarantined":"Quarantined","userpodsevictionstatus":{"status":"","Status":"InProgress"}}}`
	)

	// Oldest first, all expired.
	for i, event := range []struct{ key, node, document string }{
		{"x-end-before-drain", "node-x", unquarantined},
		{"x-drain", "node-x", inProgress},
		{"x-unquarantined", "node-x", unquarantined},
		{"x-cancelled", "node-x", cancelled},
		{"y-end-without-drain", "node-y", unquarantined},
		{"z-legacy-drain", "node-z", legacyStatus},
		{"z-unquarantined", "node-z", unquarantined},
	} {
		_, err := db.ExecContext(ctx, `INSERT INTO health_events (node_name, event_type, document, created_at)
 VALUES ($1, $2, $3::jsonb, clock_timestamp() - interval '40 days' + make_interval(secs => $4))`,
			event.node, event.key, event.document, i)
		require.NoError(t, err)
	}

	kept := func(t *testing.T) []string {
		t.Helper()

		rows, err := db.QueryContext(ctx, `SELECT event_type FROM health_events ORDER BY created_at`)
		require.NoError(t, err)

		var keys []string

		for rows.Next() {
			var key string
			require.NoError(t, rows.Scan(&key))
			keys = append(keys, key)
		}

		require.NoError(t, rows.Err())
		require.NoError(t, rows.Close())

		return keys
	}

	cleaner := &healthEventsCleaner{db: db, config: healthEventsCleanupConfig{720 * time.Hour, time.Hour, 2, 10}}

	n, err := cleaner.run(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(4), n)
	require.Equal(t, []string{"x-drain", "x-unquarantined", "x-cancelled"}, kept(t))

	// node-drainer's cold start cancels node-x's stale drain: its end events are no longer needed.
	_, err = db.ExecContext(ctx, `UPDATE health_events SET document = $1::jsonb WHERE event_type = 'x-drain'`,
		`{"healtheventstatus":{"nodequarantined":"Quarantined","userpodsevictionstatus":{"status":"Cancelled"}}}`)
	require.NoError(t, err)

	n, err = cleaner.run(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(3), n)
	require.Empty(t, kept(t))
}

// openEventsCleanupIntegrationDB opens a schema of its own in the database of
// NVSENTINEL_TEST_POSTGRES_DSN, with the production tables and triggers, and drops it at the end.
// It returns the connection string of that schema too.
func openEventsCleanupIntegrationDB(t *testing.T, prefix string) (*sql.DB, string) {
	t.Helper()

	dsn := os.Getenv("NVSENTINEL_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set NVSENTINEL_TEST_POSTGRES_DSN to run PostgreSQL retention tests")
	}

	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		var err error
		dsn, err = pq.ParseURL(dsn)
		require.NoError(t, err)
	}

	admin, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { admin.Close() })

	schema := fmt.Sprintf("%s_%d", prefix, time.Now().UnixNano())
	_, err = admin.ExecContext(t.Context(), "CREATE SCHEMA "+pq.QuoteIdentifier(schema))
	require.NoError(t, err)

	schemaDSN := dsn + " search_path=" + schema + ",public"

	db, err := sql.Open("postgres", schemaDSN)
	require.NoError(t, err)

	t.Cleanup(func() {
		db.Close()

		cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := admin.ExecContext(cleanupCtx, "DROP SCHEMA "+pq.QuoteIdentifier(schema)+" CASCADE")
		require.NoError(t, err)
	})

	require.NoError(t, createTables(t.Context(), db))

	return db, schemaDSN
}

func insertExpiredHealthEvents(t *testing.T, db *sql.DB, nodes ...string) {
	t.Helper()

	for i, node := range nodes {
		_, err := db.ExecContext(t.Context(), `INSERT INTO health_events (node_name, document, created_at)
 VALUES ($1, '{}'::jsonb, clock_timestamp() - interval '40 days' + make_interval(secs => $2))`, node, i)
		require.NoError(t, err)
	}
}

// The cleaner's deletes write no changelog row and send no NOTIFY, so a batch cannot flood the
// watchers. Any other delete of a health event is still logged and notified.
func TestHealthEventsCleaner_Integration_SkipsTheChangelogAndNotifyOfItsDeletes(t *testing.T) {
	db, schemaDSN := openEventsCleanupIntegrationDB(t, "events_notify")

	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	listener := pq.NewListener(schemaDSN, time.Second, time.Second, nil)
	defer listener.Close()
	require.NoError(t, listener.Listen("nvsentinel_changes"))

	insertExpiredHealthEvents(t, db, "expired-a", "expired-b", "expired-c", "expired-d")

	// Read the notices of the inserts, so only later ones remain.
	deletes := func(t *testing.T, wait time.Duration) int {
		t.Helper()

		n := 0

		for {
			select {
			case notice := <-listener.Notify:
				if notice != nil && strings.Contains(notice.Extra, `"operation" : "DELETE"`) {
					n++
				}
			case <-time.After(wait):
				return n
			}
		}
	}
	require.Zero(t, deletes(t, time.Second))

	cleaner := &healthEventsCleaner{db: db, config: healthEventsCleanupConfig{720 * time.Hour, time.Hour, 2, 10}}

	n, err := cleaner.run(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(4), n)
	require.Zero(t, deletes(t, time.Second), "the cleaner's deletes send no NOTIFY")

	var logged int
	require.NoError(t, db.QueryRowContext(ctx,
		`SELECT count(*) FROM datastore_changelog WHERE operation = 'DELETE'`).Scan(&logged))
	require.Zero(t, logged)

	// The setting is local to the cleaner's transactions: a later delete on a pooled connection
	// is logged and notified as before.
	insertExpiredHealthEvents(t, db, "deleted-by-hand")
	require.Zero(t, deletes(t, time.Second))

	_, err = db.ExecContext(ctx, `DELETE FROM health_events WHERE node_name = 'deleted-by-hand'`)
	require.NoError(t, err)
	require.Equal(t, 1, deletes(t, 2*time.Second))
	require.NoError(t, db.QueryRowContext(ctx,
		`SELECT count(*) FROM datastore_changelog WHERE operation = 'DELETE'`).Scan(&logged))
	require.Equal(t, 1, logged)
}

// A batch that waits on a row lock gives up after lock_timeout and ends the run, and the next
// run deletes the event once the lock is gone.
func TestHealthEventsCleaner_Integration_LockTimeoutEndsTheRun(t *testing.T) {
	db, _ := openEventsCleanupIntegrationDB(t, "events_lock")

	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	insertExpiredHealthEvents(t, db, "locked")

	holder, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)

	defer func() { _ = holder.Rollback() }()

	_, err = holder.ExecContext(ctx, `SELECT id FROM health_events WHERE node_name = 'locked' FOR UPDATE`)
	require.NoError(t, err)

	cleaner := &healthEventsCleaner{db: db, config: healthEventsCleanupConfig{720 * time.Hour, time.Hour, 2, 10}}

	start := time.Now()
	n, err := cleaner.run(ctx)
	require.Error(t, err)
	require.Zero(t, n)

	var pqErr *pq.Error
	require.ErrorAs(t, err, &pqErr)
	require.Equal(t, pq.ErrorCode("55P03"), pqErr.Code, "lock_not_available")
	require.Less(t, time.Since(start), 15*time.Second)

	// The timeouts are local to the batch: the pooled connection keeps no lock_timeout.
	var lockTimeout string
	require.NoError(t, db.QueryRowContext(ctx, "SHOW lock_timeout").Scan(&lockTimeout))
	require.Equal(t, "0", lockTimeout)

	require.NoError(t, holder.Rollback())

	n, err = cleaner.run(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(1), n)
}

// The events of a quarantine that has not ended stay while their node is active, and expire once
// a later UnQuarantined or Cancelled event ends it, or once the node has had no event for a
// retention: a quarantined node that is deleted gets no end event.
func TestHealthEventsCleaner_Integration_KeepsOpenQuarantinesOfActiveNodes(t *testing.T) {
	db, _ := openEventsCleanupIntegrationDB(t, "events_open")

	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	const (
		quarantined   = `{"healtheventstatus":{"nodequarantined":"Quarantined","userpodsevictionstatus":{"status":"Succeeded"}}}`
		already       = `{"healtheventstatus":{"nodequarantined":"AlreadyQuarantined","userpodsevictionstatus":{"status":"AlreadyDrained"}}}`
		camelCase     = `{"healtheventstatus":{"nodeQuarantined":"Quarantined"}}`
		unquarantined = `{"healtheventstatus":{"nodequarantined":"UnQuarantined"}}`
		cancelled     = `{"healtheventstatus":{"nodequarantined":"Cancelled"}}`
	)

	insert := func(t *testing.T, key, node, document string, expired bool, second int) {
		t.Helper()

		age := "interval '0 days'"
		if expired {
			age = "interval '40 days'"
		}

		_, err := db.ExecContext(ctx, `INSERT INTO health_events (node_name, event_type, document, created_at)
 VALUES ($1, $2, $3::jsonb, clock_timestamp() - `+age+` + make_interval(secs => $4))`, node, key, document, second)
		require.NoError(t, err)
	}

	// Oldest first.
	for i, event := range []struct {
		key, node, document string
		expired             bool
	}{
		{"open-quarantined", "open", quarantined, true},
		{"open-already", "open", already, true},
		{"ended-quarantined", "ended", quarantined, true},
		{"ended-unquarantined", "ended", unquarantined, true},
		{"cancelled-quarantined", "cancelled", quarantined, true},
		{"deleted-quarantined", "deleted", quarantined, true},
		{"deleted-already", "deleted", already, true},
		{"camel-quarantined", "camel", camelCase, true},
		{"ends-later-quarantined", "ends-later", quarantined, true},
		{"open-fresh", "open", already, false},
		{"ended-fresh", "ended", already, false},
		{"cancelled-cancelled", "cancelled", cancelled, false},
		{"camel-fresh", "camel", `{}`, false},
		{"ends-later-unquarantined", "ends-later", unquarantined, false},
	} {
		insert(t, event.key, event.node, event.document, event.expired, i)
	}

	kept := func(t *testing.T) []string {
		t.Helper()

		rows, err := db.QueryContext(ctx, `SELECT event_type FROM health_events WHERE created_at < clock_timestamp() - interval '1 day' ORDER BY created_at`)
		require.NoError(t, err)

		var keys []string

		for rows.Next() {
			var key string
			require.NoError(t, rows.Scan(&key))
			keys = append(keys, key)
		}

		require.NoError(t, rows.Err())
		require.NoError(t, rows.Close())

		return keys
	}

	cleaner := &healthEventsCleaner{db: db, config: healthEventsCleanupConfig{720 * time.Hour, time.Hour, 2, 10}}

	n, err := cleaner.run(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(6), n)
	require.Equal(t, []string{"open-quarantined", "open-already", "camel-quarantined"}, kept(t),
		"an open quarantine of an active node stays; an ended one, or one of a quiet node, goes")

	// The run built the indexes, and the open-quarantine probes use them.
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()

	_, err = conn.ExecContext(ctx, "SET enable_seqscan = off")
	require.NoError(t, err)

	cutoff := time.Now().Add(-720 * time.Hour)
	end := healthEventsCutoffEnd(cutoff)

	planRows, err := conn.QueryContext(ctx, "EXPLAIN "+healthEventsDeleteQuery,
		cutoff, healthEventsStart.createdAt, healthEventsStart.id, end.createdAt, end.id, 2)
	require.NoError(t, err)

	var plan strings.Builder

	for planRows.Next() {
		var line string
		require.NoError(t, planRows.Scan(&line))
		plan.WriteString(line + "\n")
	}

	require.NoError(t, planRows.Err())
	require.NoError(t, planRows.Close())
	require.Contains(t, plan.String(), "idx_health_events_quarantine_ends")
	require.Contains(t, plan.String(), "idx_health_events_node_created")

	// The quarantine of node open ends: its events expire.
	insert(t, "open-unquarantined", "open", unquarantined, false, 100)

	n, err = cleaner.run(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(2), n)
	require.Equal(t, []string{"camel-quarantined"}, kept(t))
}

// A failed or cancelled CONCURRENTLY build leaves an INVALID index. The next run drops and builds it.
func TestHealthEventsCleaner_Integration_RebuildsAnInvalidIndex(t *testing.T) {
	db, _ := openEventsCleanupIntegrationDB(t, "events_index")

	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	// A unique index on a column with duplicates fails CONCURRENTLY and stays INVALID, under the
	// name the cleaner uses.
	insertExpiredHealthEvents(t, db, "same", "same")

	_, err := db.ExecContext(ctx,
		"CREATE UNIQUE INDEX CONCURRENTLY idx_health_events_node_created ON health_events (node_name)")
	require.Error(t, err)

	valid := func(t *testing.T) bool {
		t.Helper()

		var v bool
		require.NoError(t, db.QueryRowContext(ctx, healthEventsCleanupIndexStateQuery, "idx_health_events_node_created").Scan(&v))

		return v
	}
	require.False(t, valid(t))

	cleaner := &healthEventsCleaner{db: db, config: healthEventsCleanupConfig{720 * time.Hour, time.Hour, 2, 10}}

	n, err := cleaner.run(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(2), n)
	require.True(t, valid(t))

	var definition string
	require.NoError(t, db.QueryRowContext(ctx,
		`SELECT pg_get_indexdef(to_regclass('idx_health_events_node_created'))`).Scan(&definition))
	require.Contains(t, definition, "(node_name, created_at)")
}

// A run examines at most maxBatches windows of batchSize expired events. Events kept at the head of
// the table that fill a whole run do not stall the cleanup: the next run continues after them. A
// run that reaches the cutoff starts the next one at the oldest event again, so a kept event that
// is no longer kept goes then.
func TestHealthEventsCleaner_Integration_KeptEventsAtTheHeadDoNotStallTheCleanup(t *testing.T) {
	db, _ := openEventsCleanupIntegrationDB(t, "events_head")

	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	const inProgress = `{"healtheventstatus":{"nodequarantined":"Quarantined","userpodsevictionstatus":{"status":"InProgress"}}}`

	// Oldest first: six drains in progress, then one expired event that can go.
	for i := range 7 {
		document := inProgress
		if i >= 6 {
			document = `{}`
		}

		_, err := db.ExecContext(ctx, `INSERT INTO health_events (node_name, event_type, document, created_at)
 VALUES ($1, $2, $3::jsonb, clock_timestamp() - interval '40 days' + make_interval(secs => $4))`,
			fmt.Sprintf("node-%d", i), fmt.Sprintf("event-%d", i), document, i)
		require.NoError(t, err)
	}

	remaining := func(t *testing.T) int {
		t.Helper()

		var n int
		require.NoError(t, db.QueryRowContext(ctx, `SELECT count(*) FROM health_events`).Scan(&n))

		return n
	}

	// Each run examines two windows of two events.
	cleaner := &healthEventsCleaner{db: db, config: healthEventsCleanupConfig{720 * time.Hour, time.Hour, 2, 2}}

	n, err := cleaner.run(ctx)
	require.NoError(t, err)
	require.Zero(t, n, "the first run examines four drains in progress")

	n, err = cleaner.run(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(1), n, "the second run continues after them, and reaches the cutoff")
	require.Equal(t, 6, remaining(t))

	// The oldest drain ends. The previous run reached the cutoff, so the next one starts over.
	_, err = db.ExecContext(ctx, `UPDATE health_events SET document = '{}'::jsonb WHERE event_type = 'event-0'`)
	require.NoError(t, err)

	n, err = cleaner.run(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(1), n)
	require.Equal(t, 5, remaining(t))
}

// While a component's setup holds the setup lock, the cleaner does not build its indexes, so the
// setup's DDL cannot queue behind a build. It deletes nothing until a later run builds them.
func TestHealthEventsCleaner_Integration_IndexBuildsWaitForTheSetupLock(t *testing.T) {
	db, _ := openEventsCleanupIntegrationDB(t, "events_setup")

	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	insertExpiredHealthEvents(t, db, "expired")

	exists := func(t *testing.T, index string) bool {
		t.Helper()

		var found bool
		require.NoError(t, db.QueryRowContext(ctx, `SELECT to_regclass($1::text) IS NOT NULL`, index).Scan(&found))

		return found
	}

	for _, index := range healthEventsCleanupIndexes {
		require.False(t, exists(t, index.name))
	}

	setup, err := db.Conn(ctx)
	require.NoError(t, err)
	defer setup.Close()

	var locked bool
	require.NoError(t, setup.QueryRowContext(ctx, "SELECT pg_try_advisory_lock($1)", setupLockKey).Scan(&locked))
	require.True(t, locked)

	cleaner := &healthEventsCleaner{db: db, config: healthEventsCleanupConfig{720 * time.Hour, time.Hour, 2, 10}}

	n, err := cleaner.run(ctx)
	require.NoError(t, err)
	require.Zero(t, n)

	for _, index := range healthEventsCleanupIndexes {
		require.False(t, exists(t, index.name), "no build while the setup lock is held")
	}

	require.NoError(t, setup.QueryRowContext(ctx, "SELECT pg_advisory_unlock($1)", setupLockKey).Scan(&locked))
	require.True(t, locked)

	n, err = cleaner.run(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(1), n)

	for _, index := range healthEventsCleanupIndexes {
		require.True(t, exists(t, index.name))
	}

	// The cleaner released the setup lock after its builds.
	require.NoError(t, setup.QueryRowContext(ctx, "SELECT pg_try_advisory_lock($1)", setupLockKey).Scan(&locked))
	require.True(t, locked)
	require.NoError(t, setup.QueryRowContext(ctx, "SELECT pg_advisory_unlock($1)", setupLockKey).Scan(&locked))
}
