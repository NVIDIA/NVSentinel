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

package factory

import (
	"context"
	"database/sql"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// tooManyClients is what PostgreSQL answers when every connection slot is taken.
var tooManyClients = &pq.Error{Code: "53300", Message: "sorry, too many clients already"}

// newPostgreSQLFactory builds a factory from the environment the chart renders
// for PostgreSQL, with the given ping interval and timeout in seconds.
func newPostgreSQLFactory(t *testing.T, interval, timeout string) *ClientFactory {
	t.Helper()

	t.Setenv("DATASTORE_PROVIDER", "postgresql")
	t.Setenv("DATASTORE_HOST", "localhost")
	t.Setenv("DATASTORE_DATABASE", "nvsentinel")
	t.Setenv("DATASTORE_USERNAME", "postgres")
	t.Setenv("MONGODB_COLLECTION_NAME", "HealthEvents")
	t.Setenv("MONGODB_PING_INTERVAL_SECONDS", interval)
	t.Setenv("MONGODB_PING_TIMEOUT_TOTAL_SECONDS", timeout)

	f, err := NewClientFactoryFromEnv()
	require.NoError(t, err)

	return f
}

// TestCreatePostgreSQLDatabaseClient_RefusedPing_RetriedUntilAnswered checks
// that a PostgreSQL that refuses the connection at start, because its
// connection slots are all taken, is asked again until it answers. The client
// is created then, and the process that asked goes on instead of exiting.
func TestCreatePostgreSQLDatabaseClient_RefusedPing_RetriedUntilAnswered(t *testing.T) {
	f := newPostgreSQLFactory(t, "1", "30")

	db, mock, err := sqlmock.New(sqlmock.MonitorPingsOption(true))
	require.NoError(t, err)

	mock.ExpectPing().WillReturnError(tooManyClients)
	mock.ExpectPing().WillReturnError(tooManyClients)
	mock.ExpectPing()
	mock.ExpectClose()

	c, err := f.createPostgreSQLDatabaseClient(t.Context(), func(string) (*sql.DB, error) { return db, nil })
	require.NoError(t, err, "a refused connection at start is retried, not returned")
	require.NoError(t, c.Close(t.Context()))
	require.NoError(t, mock.ExpectationsWereMet())
}

// TestCreatePostgreSQLDatabaseClient_RefusedPings_BackOff checks that the pause
// between two pings doubles from the ping interval, so nodes that start
// together do not flood a PostgreSQL that has no free connection slot with
// attempts, each of which costs it a backend. The fake clock checks the pauses
// without waiting for them.
func TestCreatePostgreSQLDatabaseClient_RefusedPings_BackOff(t *testing.T) {
	f := newPostgreSQLFactory(t, "1", "300")

	synctest.Test(t, func(t *testing.T) {
		db, mock, err := sqlmock.New(sqlmock.MonitorPingsOption(true))
		require.NoError(t, err)

		for range 3 {
			mock.ExpectPing().WillReturnError(tooManyClients)
		}

		mock.ExpectPing()
		mock.ExpectClose()

		start := time.Now()

		c, err := f.createPostgreSQLDatabaseClient(t.Context(), func(string) (*sql.DB, error) { return db, nil })
		require.NoError(t, err)

		// Pauses of 1, 2 and 4 seconds, each up to half as long again for jitter.
		elapsed := time.Since(start)
		assert.GreaterOrEqual(t, elapsed, 7*time.Second, "the pauses grow")
		assert.LessOrEqual(t, elapsed, 10500*time.Millisecond)

		require.NoError(t, c.Close(t.Context()))
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

// TestCreatePostgreSQLDatabaseClient_NoAnswerWithinPingTimeout_Fails checks
// that the retries end with the ping timeout, so a datastore that stays
// unreachable still fails the start, with PostgreSQL's last answer in the
// error.
func TestCreatePostgreSQLDatabaseClient_NoAnswerWithinPingTimeout_Fails(t *testing.T) {
	f := newPostgreSQLFactory(t, "1", "2")

	db, mock, err := sqlmock.New(sqlmock.MonitorPingsOption(true))
	require.NoError(t, err)

	mock.ExpectPing().WillReturnError(tooManyClients)
	mock.ExpectPing().WillReturnError(tooManyClients)
	mock.ExpectClose()

	began := time.Now()

	_, err = f.createPostgreSQLDatabaseClient(t.Context(), func(string) (*sql.DB, error) { return db, nil })
	require.Error(t, err)
	assert.Contains(t, err.Error(), "too many clients")
	assert.Less(t, time.Since(began), 10*time.Second, "the retries stop at the ping timeout")
	require.NoError(t, mock.ExpectationsWereMet(), "pinged within the timeout, then closed the pool")
}

// TestCreatePostgreSQLDatabaseClient_PauseLongerThanTheTimeLeft_PingsOnceMore
// checks that the retries use the whole ping timeout. With an interval one
// second under the timeout, the first pause of 299 to 448 seconds would nearly
// always end past the timeout. The pause is cut short, and one more ping goes
// out a second before the timeout.
func TestCreatePostgreSQLDatabaseClient_PauseLongerThanTheTimeLeft_PingsOnceMore(t *testing.T) {
	f := newPostgreSQLFactory(t, "299", "300")

	synctest.Test(t, func(t *testing.T) {
		db, mock, err := sqlmock.New(sqlmock.MonitorPingsOption(true))
		require.NoError(t, err)

		mock.ExpectPing().WillReturnError(tooManyClients)
		mock.ExpectPing()
		mock.ExpectClose()

		start := time.Now()

		c, err := f.createPostgreSQLDatabaseClient(t.Context(), func(string) (*sql.DB, error) { return db, nil })
		require.NoError(t, err, "the time left before the timeout is used for one more ping")
		assert.Equal(t, 299*time.Second, time.Since(start))

		require.NoError(t, c.Close(t.Context()))
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

// TestCreatePostgreSQLDatabaseClient_ServerTakesTheConnectionAndSaysNothing_FailsAtThePingTimeout
// checks that a server that takes the connection and then never answers does
// not hold the start past the ping timeout. The driver follows the context
// only while it dials, so the ping itself would wait for as long as the server
// keeps the connection open.
func TestCreatePostgreSQLDatabaseClient_ServerTakesTheConnectionAndSaysNothing_FailsAtThePingTimeout(t *testing.T) {
	// A listener that never accepts still completes the TCP handshake.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	t.Cleanup(func() { listener.Close() })

	_, port, err := net.SplitHostPort(listener.Addr().String())
	require.NoError(t, err)

	t.Setenv("DATASTORE_PORT", port)
	t.Setenv("DATASTORE_SSLMODE", "disable")

	f := newPostgreSQLFactory(t, "1", "2")
	result := make(chan error, 1)

	go func() {
		_, err := f.createPostgreSQLDatabaseClient(t.Context(), func(uri string) (*sql.DB, error) {
			return sql.Open("postgres", uri)
		})
		result <- err
	}()

	select {
	case err := <-result:
		require.ErrorIs(t, err, context.DeadlineExceeded)
	case <-time.After(10 * time.Second):
		t.Fatal("the start still waits 10 s after a ping timeout of 2 s")
	}
}

// TestCreatePostgreSQLDatabaseClient_ContextEndsWhileWaiting_StopsAtOnce checks
// that a start that is canceled while it waits for the next attempt returns at
// once instead of waiting out the interval.
func TestCreatePostgreSQLDatabaseClient_ContextEndsWhileWaiting_StopsAtOnce(t *testing.T) {
	f := newPostgreSQLFactory(t, "30", "300")

	db, mock, err := sqlmock.New(sqlmock.MonitorPingsOption(true))
	require.NoError(t, err)

	mock.ExpectPing().WillReturnError(tooManyClients)
	mock.ExpectClose()

	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()

	began := time.Now()

	_, err = f.createPostgreSQLDatabaseClient(ctx, func(string) (*sql.DB, error) { return db, nil })
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Contains(t, err.Error(), "too many clients", "the last answer from PostgreSQL is kept")
	assert.Less(t, time.Since(began), 10*time.Second, "the 30 s interval is not waited out")
	require.NoError(t, mock.ExpectationsWereMet())
}
