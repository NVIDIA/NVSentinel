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

package mongodb

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/store-client/pkg/client"
)

// deletingClient is a database client that can delete documents. Its queries fail, and it reports
// each one on found.
type deletingClient struct {
	client.DatabaseClient
	found chan struct{}
}

func (c deletingClient) Find(context.Context, any, *client.FindOptions) (client.Cursor, error) {
	c.found <- struct{}{}

	return nil, errors.New("store unavailable")
}

func (deletingClient) DeleteManyDocuments(context.Context, any) (int64, error) {
	return 0, errors.New("unexpected delete")
}

func TestStartHealthEventsCleaner_OffWithoutAValidExpiry(t *testing.T) {
	db := deletingClient{found: make(chan struct{}, 1)}

	require.Nil(t, startHealthEventsCleaner(t.Context(), db))
	require.NoError(t, (*healthEventsCleaner)(nil).stop(t.Context()))

	for _, invalid := range []string{"-1", "7d", "1.5"} {
		t.Setenv(envCollectionExpirySeconds, invalid)
		require.Nil(t, startHealthEventsCleaner(t.Context(), db), invalid)
	}

	// A client that cannot delete documents leaves the cleanup off.
	t.Setenv(envCollectionExpirySeconds, "604800")
	require.Nil(t, startHealthEventsCleaner(t.Context(), &MockDatabaseClient{}))
}

func TestHealthEventsCleaner_RunsAtStartAndStops(t *testing.T) {
	db := deletingClient{found: make(chan struct{}, 1)}

	t.Setenv(envCollectionExpirySeconds, "604800")

	cleaner := startHealthEventsCleaner(t.Context(), db)
	require.NotNil(t, cleaner)
	require.Equal(t, 168*time.Hour, cleaner.retention)
	require.Equal(t, time.Hour, cleaner.interval)

	select {
	case <-db.found:
	case <-time.After(5 * time.Second):
		t.Fatal("the cleaner did not run at start")
	}

	require.NoError(t, cleaner.stop(t.Context()))

	select {
	case <-cleaner.done:
	default:
		t.Fatal("stop returned before the cleaner's loop ended")
	}
}
