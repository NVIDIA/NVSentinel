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
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

func TestLoadHealthEventsCleanupConfig_Retention_ValidateOrDisable(t *testing.T) {
	for _, raw := range []string{
		"", "0", "30d", "-24h", "24h", "167h59m", "broken", "999999999999999999999h", "168h", "720h",
	} {
		t.Run(raw, func(t *testing.T) {
			t.Setenv("DATASTORE_HEALTH_EVENTS_RETENTION", raw)
			c := loadHealthEventsCleanupConfig(nil)
			if raw != "168h" && raw != "720h" {
				require.Zero(t, c.retention)
				return
			}
			expected, err := time.ParseDuration(raw)
			require.NoError(t, err)
			require.Equal(t, expected, c.retention)
			require.Equal(t, time.Hour, c.interval)
			require.Equal(t, 10000, c.batchSize)
			require.Equal(t, 100, c.maxBatches)
		})
	}
}

func TestLoadHealthEventsCleanupConfig_OptionsOverrideEnvironment(t *testing.T) {
	t.Setenv("DATASTORE_HEALTH_EVENTS_RETENTION", "168h")
	t.Setenv("DATASTORE_HEALTH_EVENTS_CLEANUP_INTERVAL", "2h")
	c := loadHealthEventsCleanupConfig(map[string]string{
		"healthEventsRetention":         "720h",
		"healthEventsCleanupInterval":   "10m",
		"healthEventsCleanupBatchSize":  "7",
		"healthEventsCleanupMaxBatches": "3",
	})
	require.Equal(t, healthEventsCleanupConfig{720 * time.Hour, 10 * time.Minute, 7, 3}, c)
}

func TestLoadHealthEventsCleanupConfig_InvalidLimits_Disable(t *testing.T) {
	for name, options := range map[string]map[string]string{
		"interval below a minute": {"healthEventsCleanupInterval": "30s"},
		"malformed interval":      {"healthEventsCleanupInterval": "hourly"},
		"zero batch size":         {"healthEventsCleanupBatchSize": "0"},
		"negative batch size":     {"healthEventsCleanupBatchSize": "-5"},
		"malformed max batches":   {"healthEventsCleanupMaxBatches": "many"},
	} {
		t.Run(name, func(t *testing.T) {
			options["healthEventsRetention"] = "720h"
			require.Zero(t, loadHealthEventsCleanupConfig(options))
		})
	}
}

func TestStartHealthEventsCleaner_Disabled_StartsNothing(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	cleaner := startHealthEventsCleaner(t.Context(), db, nil)
	require.Nil(t, cleaner)
	require.NoError(t, cleaner.stop(t.Context()))
	require.NoError(t, mock.ExpectationsWereMet())
}

var eventsCleanupTestNow = time.Date(2026, 11, 24, 0, 0, 0, 0, time.UTC)

func newEventsCleanupTest(t *testing.T) (*healthEventsCleaner, sqlmock.Sqlmock) {
	t.Helper()
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, mock.ExpectationsWereMet()); db.Close() })

	return &healthEventsCleaner{db: db, config: healthEventsCleanupConfig{720 * time.Hour, time.Hour, 2, 3}}, mock
}

// expectEventsCleanupStart expects the lock, the prerequisite check and, when ready, the clock read.
func expectEventsCleanupStart(mock sqlmock.Sqlmock, ready bool) {
	mock.ExpectQuery(regexp.QuoteMeta("SELECT pg_try_advisory_lock($1)")).WithArgs(healthEventsCleanupLockKey).
		WillReturnRows(sqlmock.NewRows([]string{"locked"}).AddRow(true))
	mock.ExpectQuery(regexp.QuoteMeta(healthEventsCleanupPrerequisitesQuery)).
		WillReturnRows(sqlmock.NewRows([]string{"ready"}).AddRow(ready))

	if ready {
		for range healthEventsCleanupIndexes {
			mock.ExpectQuery(regexp.QuoteMeta(healthEventsCleanupIndexStateQuery)).
				WillReturnRows(sqlmock.NewRows([]string{"valid"}).AddRow(true))
		}

		mock.ExpectQuery("SELECT clock_timestamp").
			WillReturnRows(sqlmock.NewRows([]string{"now"}).AddRow(eventsCleanupTestNow))
	}
}

// expectEventsBatchSettings expects the lock and statement timeouts and the changelog skip of a batch.
func expectEventsBatchSettings(mock sqlmock.Sqlmock) *sqlmock.ExpectedExec {
	return mock.ExpectExec(regexp.QuoteMeta(healthEventsCleanupBatchSettings)).WillReturnResult(sqlmock.NewResult(0, 0))
}

func expectEventsCleanupUnlock(mock sqlmock.Sqlmock) {
	mock.ExpectQuery(regexp.QuoteMeta("SELECT pg_advisory_unlock($1)")).WithArgs(healthEventsCleanupLockKey).
		WillReturnRows(sqlmock.NewRows([]string{"released"}).AddRow(true))
}

// eventsCleanupTestPosition is the position of the test event at the given seconds after
// eventsCleanupTestNow-60d, whose id is e<seconds>.
func eventsCleanupTestPosition(second int) healthEventsPosition {
	return healthEventsPosition{
		createdAt: eventsCleanupTestNow.Add(-60*24*time.Hour + time.Duration(second)*time.Second),
		id:        fmt.Sprintf("e%03d", second),
	}
}

// expectEventsBatch expects one batch of the test cleaner, whose batches hold 2 events. Its window
// starts after the given position and ends at the test event of windowEnd seconds, a full window,
// or at the cutoff when windowEnd is negative. The batch deletes the given test events, and then
// their changelog rows. It returns the end of the window, where the next batch starts.
func expectEventsBatch(t *testing.T, mock sqlmock.Sqlmock, after healthEventsPosition, windowEnd int,
	deleted ...int) healthEventsPosition {
	t.Helper()
	mock.ExpectBegin()
	expectEventsBatchSettings(mock)

	cutoff := eventsCleanupTestNow.Add(-720 * time.Hour)
	end := healthEventsCutoffEnd(cutoff)
	window := sqlmock.NewRows([]string{"created_at", "id"})

	if windowEnd >= 0 {
		end = eventsCleanupTestPosition(windowEnd)
		window.AddRow(end.createdAt, end.id)
	}

	mock.ExpectQuery(regexp.QuoteMeta(healthEventsWindowEndQuery)).
		WithArgs(cutoff, after.createdAt, after.id, 1).WillReturnRows(window)

	rows := sqlmock.NewRows([]string{"id"})
	ids := make([]string, 0, len(deleted))

	for _, second := range deleted {
		id := eventsCleanupTestPosition(second).id
		rows.AddRow(id)
		ids = append(ids, id)
	}

	mock.ExpectQuery(regexp.QuoteMeta(healthEventsDeleteQuery)).
		WithArgs(cutoff, after.createdAt, after.id, end.createdAt, end.id, 2).WillReturnRows(rows)

	if len(ids) == 0 {
		mock.ExpectRollback()
		return end
	}

	encoded, err := pq.Array(ids).Value()
	require.NoError(t, err)
	mock.ExpectExec(regexp.QuoteMeta(healthEventsDeleteChangesQuery)).WithArgs(encoded).
		WillReturnResult(sqlmock.NewResult(0, int64(len(ids))))
	mock.ExpectCommit()

	return end
}

func TestHealthEventsCleaner_Prerequisites_NoDelete(t *testing.T) {
	for _, mode := range []string{"held lock", "missing schema or index", "lock error", "prerequisite error", "clock error"} {
		t.Run(mode, func(t *testing.T) {
			c, mock := newEventsCleanupTest(t)
			switch mode {
			case "lock error":
				mock.ExpectQuery("SELECT pg_try_advisory_lock").WillReturnError(sql.ErrConnDone)
				mock.ExpectClose()
			case "held lock":
				mock.ExpectQuery("SELECT pg_try_advisory_lock").
					WillReturnRows(sqlmock.NewRows([]string{"locked"}).AddRow(false))
			default:
				mock.ExpectQuery("SELECT pg_try_advisory_lock").
					WillReturnRows(sqlmock.NewRows([]string{"locked"}).AddRow(true))
				q := mock.ExpectQuery(regexp.QuoteMeta(healthEventsCleanupPrerequisitesQuery))
				if mode == "prerequisite error" {
					q.WillReturnError(sql.ErrConnDone)
				} else {
					q.WillReturnRows(sqlmock.NewRows([]string{"ready"}).AddRow(mode == "clock error"))
				}
				if mode == "clock error" {
					for range healthEventsCleanupIndexes {
						mock.ExpectQuery(regexp.QuoteMeta(healthEventsCleanupIndexStateQuery)).
							WillReturnRows(sqlmock.NewRows([]string{"valid"}).AddRow(true))
					}

					mock.ExpectQuery("SELECT clock_timestamp").WillReturnError(sql.ErrConnDone)
				}
				expectEventsCleanupUnlock(mock)
			}

			n, err := c.run(t.Context())
			require.Zero(t, n)
			if mode == "held lock" || mode == "missing schema or index" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}

// eventsCleanupTestBatch is one batch of expectEventsBatch: the end of its window, or -1 for a
// window that reaches the cutoff, and the test events it deletes.
type eventsCleanupTestBatch struct {
	windowEnd int
	deleted   []int
}

// Each batch examines a window of 2 expired events, kept or not, and the next one continues after
// it. A window that is not full reached the cutoff and ends the run; a run that uses up its 3
// batches stops after its last window.
func TestHealthEventsCleaner_Batches_ExamineAWindowEachAndStopAtTheCutoffOrLimit(t *testing.T) {
	for _, tt := range []struct {
		name    string
		batches []eventsCleanupTestBatch
		want    int64
	}{
		{name: "nothing expired", batches: []eventsCleanupTestBatch{{windowEnd: -1}}},
		{name: "one short window", batches: []eventsCleanupTestBatch{{-1, []int{1}}}, want: 1},
		{name: "full then short", batches: []eventsCleanupTestBatch{{2, []int{1, 2}}, {-1, []int{5}}}, want: 3},
		{
			name:    "a window of kept events deletes nothing and the next continues after it",
			batches: []eventsCleanupTestBatch{{2, nil}, {-1, []int{3}}},
			want:    1,
		},
		{
			name:    "stops at the limit",
			batches: []eventsCleanupTestBatch{{2, []int{1}}, {4, []int{3, 4}}, {6, nil}},
			want:    3,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c, mock := newEventsCleanupTest(t)
			expectEventsCleanupStart(mock, true)

			after := healthEventsStart
			for _, batch := range tt.batches {
				after = expectEventsBatch(t, mock, after, batch.windowEnd, batch.deleted...)
			}

			expectEventsCleanupUnlock(mock)

			n, err := c.run(t.Context())
			require.NoError(t, err)
			require.Equal(t, tt.want, n)
		})
	}
}

// A run that uses up its batches leaves the next run to continue after its last window, so the
// events kept at the head of the table are not examined again run after run. A run that reaches
// the cutoff starts the next one at the oldest event again.
func TestHealthEventsCleaner_Batches_NextRunContinuesWhereTheLimitStoppedOne(t *testing.T) {
	c, mock := newEventsCleanupTest(t)

	expectEventsCleanupStart(mock, true)
	after := expectEventsBatch(t, mock, healthEventsStart, 2)
	after = expectEventsBatch(t, mock, after, 4)
	after = expectEventsBatch(t, mock, after, 6)
	expectEventsCleanupUnlock(mock)

	n, err := c.run(t.Context())
	require.NoError(t, err)
	require.Zero(t, n)
	require.Equal(t, eventsCleanupTestPosition(6), c.next)

	expectEventsCleanupStart(mock, true)
	expectEventsBatch(t, mock, after, -1, 7)
	expectEventsCleanupUnlock(mock)

	n, err = c.run(t.Context())
	require.NoError(t, err)
	require.Equal(t, int64(1), n)
	require.Equal(t, healthEventsStart, c.next)

	expectEventsCleanupStart(mock, true)
	expectEventsBatch(t, mock, healthEventsStart, -1, 1)
	expectEventsCleanupUnlock(mock)

	n, err = c.run(t.Context())
	require.NoError(t, err)
	require.Equal(t, int64(1), n)
}

// A batch that fails keeps the position of the last batch that ended, so the next run examines the
// failed window again.
func TestHealthEventsCleaner_Batches_FailedBatchIsExaminedAgain(t *testing.T) {
	c, mock := newEventsCleanupTest(t)

	expectEventsCleanupStart(mock, true)
	after := expectEventsBatch(t, mock, healthEventsStart, 2, 1, 2)
	mock.ExpectBegin().WillReturnError(sql.ErrConnDone)
	expectEventsCleanupUnlock(mock)

	n, err := c.run(t.Context())
	require.Error(t, err)
	require.Equal(t, int64(2), n)
	require.Equal(t, after, c.next)

	expectEventsCleanupStart(mock, true)
	expectEventsBatch(t, mock, after, -1, 3)
	expectEventsCleanupUnlock(mock)

	n, err = c.run(t.Context())
	require.NoError(t, err)
	require.Equal(t, int64(1), n)
}

func TestHealthEventsCleaner_TransactionErrors_RollbackAndEndRun(t *testing.T) {
	for _, phase := range []string{"begin", "settings", "window", "event delete", "rows", "changelog delete", "commit"} {
		t.Run(phase, func(t *testing.T) {
			c, mock := newEventsCleanupTest(t)
			expectEventsCleanupStart(mock, true)

			begin := mock.ExpectBegin()

			switch phase {
			case "begin":
				begin.WillReturnError(sql.ErrConnDone)
			case "settings":
				expectEventsBatchSettings(mock).WillReturnError(sql.ErrConnDone)
				mock.ExpectRollback()
			default:
				expectEventsBatchSettings(mock)

				window := mock.ExpectQuery(regexp.QuoteMeta(healthEventsWindowEndQuery))
				if phase == "window" {
					window.WillReturnError(sql.ErrConnDone)
					mock.ExpectRollback()

					break
				}

				window.WillReturnRows(sqlmock.NewRows([]string{"created_at", "id"}))

				del := mock.ExpectQuery(regexp.QuoteMeta(healthEventsDeleteQuery))

				switch phase {
				case "event delete":
					del.WillReturnError(sql.ErrConnDone)
				case "rows":
					del.WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow("a").RowError(0, sql.ErrConnDone))
				default:
					del.WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow("a").AddRow("b"))

					changes := mock.ExpectExec(regexp.QuoteMeta(healthEventsDeleteChangesQuery))
					if phase == "changelog delete" {
						changes.WillReturnError(sql.ErrConnDone)
					} else {
						changes.WillReturnResult(sqlmock.NewResult(0, 2))
					}
				}

				if phase == "commit" {
					mock.ExpectCommit().WillReturnError(sql.ErrConnDone)
				} else {
					mock.ExpectRollback()
				}
			}

			expectEventsCleanupUnlock(mock)

			n, err := c.run(t.Context())
			require.Error(t, err)
			require.Zero(t, n)
			require.Equal(t, healthEventsStart, c.resume(), "a failed first batch is examined again")
		})
	}
}

func TestHealthEventsCleaner_Cancellation_StopsBeforeBatch(t *testing.T) {
	c, _ := newEventsCleanupTest(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	n, err := c.deleteBatches(ctx, mustConn(t, c.db), eventsCleanupTestNow.Add(-720*time.Hour))
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, n)
}

func mustConn(t *testing.T, db *sql.DB) *sql.Conn {
	t.Helper()
	conn, err := db.Conn(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })

	return conn
}

func TestHealthEventsCleaner_DeleteSQL_ExpiresByInsertTimeAndDropsOwnChanges(t *testing.T) {
	require.Contains(t, healthEventsDeleteQuery, "WHERE id = ANY (ARRAY(")
	require.Contains(t, healthEventsDeleteQuery,
		"WHERE created_at < $1 AND (created_at, id) > ($2, $3::uuid) AND (created_at, id) <= ($4, $5::uuid)")
	require.Contains(t, healthEventsDeleteQuery, "ORDER BY created_at, id LIMIT $6",
		"the window bounds the batch; the LIMIT keeps the planner on the index")
	require.Contains(t, healthEventsWindowEndQuery, "WHERE created_at < $1 AND (created_at, id) > ($2, $3::uuid)")
	require.Contains(t, healthEventsWindowEndQuery, "ORDER BY created_at, id OFFSET $4 LIMIT 1")
	// Inside the candidates and again on the row deleted, as a concurrent writer may update it.
	require.Equal(t, 2, strings.Count(healthEventsDeleteQuery, "AND NOT "+healthEventsDrainInProgress))
	require.Equal(t, 2, strings.Count(healthEventsDeleteQuery, "AND NOT "+healthEventsEndsKeptDrain))
	require.Equal(t, 2, strings.Count(healthEventsDeleteQuery, "AND NOT "+healthEventsQuarantineOpen))
	require.NotContains(t, healthEventsDrainInProgress, "COALESCE", "an empty key must not hide the other spelling")
	require.Contains(t, healthEventsDeleteChangesQuery, "table_name = 'health_events'")
	require.Contains(t, healthEventsDeleteChangesQuery, "operation = 'DELETE'")
	require.Contains(t, healthEventsDeleteChangesQuery, "record_id = ANY($1::uuid[])")
	require.NotEqual(t, setupLockKey, healthEventsCleanupLockKey)
	require.NotEqual(t, cleanupLockKey, healthEventsCleanupLockKey)
}

func TestHealthEventsCleaner_StoreClose_StopsCleanerBeforePoolClose(t *testing.T) {
	t.Setenv("DATASTORE_HEALTH_EVENTS_RETENTION", "720h")
	reached := make(chan struct{})
	matcher := sqlmock.QueryMatcherFunc(func(expected, actual string) error {
		err := sqlmock.QueryMatcherRegexp.Match(expected, actual)
		if err == nil && actual == "SELECT pg_advisory_unlock($1)" {
			close(reached)
		}

		return err
	})
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(matcher))
	require.NoError(t, err)
	defer db.Close()

	expectEventsCleanupStart(mock, false)
	expectEventsCleanupUnlock(mock)
	mock.ExpectClose()

	store := &PostgreSQLDataStore{db: db, eventsCleaner: startHealthEventsCleaner(t.Context(), db, nil)}
	require.NotNil(t, store.eventsCleaner)

	select {
	case <-reached:
	case <-time.After(5 * time.Second):
		t.Fatal("health events cleaner did not run")
	}

	require.NoError(t, store.Close(t.Context()))

	select {
	case <-store.eventsCleaner.done:
	default:
		t.Fatal("pool closed before the health events cleaner stopped")
	}

	require.NoError(t, mock.ExpectationsWereMet())
}

func TestHealthEventsCleaner_StoreCloseTimeout_StillClosesPool(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.MonitorPingsOption(true))
	require.NoError(t, err)
	defer db.Close()

	stuck := &healthEventsCleaner{cancel: func() {}, done: make(chan struct{})}
	store := &PostgreSQLDataStore{db: db, eventsCleaner: stuck}

	ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
	defer cancel()

	mock.ExpectClose()
	require.ErrorIs(t, store.Close(ctx), context.DeadlineExceeded)
	require.ErrorContains(t, db.PingContext(t.Context()), "database is closed")
	require.NoError(t, mock.ExpectationsWereMet())
	close(stuck.done)
}

// expectSetupUnlock expects the release of the setup lock the index builds took.
func expectSetupUnlock(mock sqlmock.Sqlmock) {
	mock.ExpectQuery(regexp.QuoteMeta("SELECT pg_advisory_unlock($1)")).WithArgs(setupLockKey).
		WillReturnRows(sqlmock.NewRows([]string{"released"}).AddRow(true))
}

// The cleaner builds a missing index, and rebuilds an INVALID leftover of a failed build, under the
// setup lock. While a component's setup holds that lock, it builds nothing and deletes nothing. A
// failed check, lock or build deletes nothing either.
func TestHealthEventsCleaner_Indexes_BuildUnderTheSetupLockOrNoDelete(t *testing.T) {
	ends, nodeCreated := healthEventsCleanupIndexes[0], healthEventsCleanupIndexes[1]

	for _, mode := range []string{
		"missing", "invalid", "state error", "setup lock held", "setup lock error", "drop error", "build error",
	} {
		t.Run(mode, func(t *testing.T) {
			c, mock := newEventsCleanupTest(t)
			mock.ExpectQuery(regexp.QuoteMeta("SELECT pg_try_advisory_lock($1)")).WithArgs(healthEventsCleanupLockKey).
				WillReturnRows(sqlmock.NewRows([]string{"locked"}).AddRow(true))
			mock.ExpectQuery(regexp.QuoteMeta(healthEventsCleanupPrerequisitesQuery)).
				WillReturnRows(sqlmock.NewRows([]string{"ready"}).AddRow(true))

			state := mock.ExpectQuery(regexp.QuoteMeta(healthEventsCleanupIndexStateQuery)).WithArgs(ends.name)

			if mode == "state error" {
				state.WillReturnError(sql.ErrConnDone)
				expectEventsCleanupUnlock(mock)

				n, err := c.run(t.Context())
				require.Error(t, err)
				require.Zero(t, n)

				return
			}

			invalid := mode == "invalid" || mode == "drop error"
			if invalid {
				state.WillReturnRows(sqlmock.NewRows([]string{"valid"}).AddRow(false))
			} else {
				state.WillReturnRows(sqlmock.NewRows([]string{"valid"}))
			}

			mock.ExpectQuery(regexp.QuoteMeta(healthEventsCleanupIndexStateQuery)).WithArgs(nodeCreated.name).
				WillReturnRows(sqlmock.NewRows([]string{"valid"}).AddRow(true))

			lock := mock.ExpectQuery(regexp.QuoteMeta("SELECT pg_try_advisory_lock($1)")).WithArgs(setupLockKey)

			switch mode {
			case "setup lock held":
				lock.WillReturnRows(sqlmock.NewRows([]string{"locked"}).AddRow(false))
				expectEventsCleanupUnlock(mock)

				n, err := c.run(t.Context())
				require.NoError(t, err)
				require.Zero(t, n)

				return
			case "setup lock error":
				// The session may hold the setup lock, so it is discarded rather than reused.
				lock.WillReturnError(sql.ErrConnDone)
				mock.ExpectClose()

				n, err := c.run(t.Context())
				require.Error(t, err)
				require.Zero(t, n)

				return
			}

			lock.WillReturnRows(sqlmock.NewRows([]string{"locked"}).AddRow(true))

			if invalid {
				drop := mock.ExpectExec(regexp.QuoteMeta("DROP INDEX CONCURRENTLY IF EXISTS " + ends.name))
				if mode == "drop error" {
					drop.WillReturnError(sql.ErrConnDone)
				} else {
					drop.WillReturnResult(sqlmock.NewResult(0, 0))
				}
			}

			if mode != "drop error" {
				build := mock.ExpectExec(regexp.QuoteMeta(ends.create))
				if mode == "build error" {
					build.WillReturnError(sql.ErrConnDone)
				} else {
					build.WillReturnResult(sqlmock.NewResult(0, 0))
				}
			}

			expectSetupUnlock(mock)

			if mode == "missing" || mode == "invalid" {
				mock.ExpectQuery("SELECT clock_timestamp").
					WillReturnRows(sqlmock.NewRows([]string{"now"}).AddRow(eventsCleanupTestNow))
				c.config.maxBatches = 1
				expectEventsBatch(t, mock, healthEventsStart, -1)
			}

			expectEventsCleanupUnlock(mock)

			n, err := c.run(t.Context())
			require.Zero(t, n)

			if mode == "missing" || mode == "invalid" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}
