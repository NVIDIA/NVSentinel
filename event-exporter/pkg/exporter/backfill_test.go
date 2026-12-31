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

package exporter

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/event-exporter/pkg/config"
	"github.com/nvidia/nvsentinel/event-exporter/pkg/transformer"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

// fakeStore pages through its events as the real stores do.
type fakeStore struct {
	datastore.HealthEventStore

	events    []datastore.HealthEventWithStatus
	pageSizes []int
	readErr   error
	closeErr  error
	closed    int

	closeCtxErr error
}

func newFakeStore(events int) *fakeStore {
	s := &fakeStore{}
	for i := range events {
		s.events = append(s.events, storedEvent("node-"+strconv.Itoa(i)))
	}

	return s
}

func storedEvent(node string) datastore.HealthEventWithStatus {
	return datastore.HealthEventWithStatus{RawEvent: datastore.Event{
		"healthevent":       map[string]any{"nodename": node},
		"healtheventstatus": map[string]any{},
	}}
}

type fakeDataStore struct {
	datastore.DataStore

	store *fakeStore
}

func (d fakeDataStore) HealthEventStore() datastore.HealthEventStore { return d.store }

func (d fakeDataStore) Close(ctx context.Context) error {
	d.store.closed++
	d.store.closeCtxErr = ctx.Err()

	return d.store.closeErr
}

func (s *fakeStore) FindHealthEventsByQueryBatched(
	_ context.Context, _ datastore.QueryBuilder, batchSize int, fn func([]datastore.HealthEventWithStatus) error,
) error {
	for page := range slices.Chunk(s.events, batchSize) {
		s.pageSizes = append(s.pageSizes, len(page))

		if err := fn(page); err != nil {
			return err
		}
	}

	return s.readErr
}

// recordingSink keeps the node of each event, in the order of the requests.
type recordingSink struct{ nodes []string }

func (s *recordingSink) Publish(_ context.Context, event *transformer.CloudEvent) error {
	s.nodes = append(s.nodes, event.Data["healthEvent"].(map[string]any)["nodeName"].(string))

	return nil
}

func (s *recordingSink) Close(context.Context) error { return nil }

func recordingExporter(backfill config.BackfillConfig) (*HealthEventsExporter, *recordingSink) {
	s := &recordingSink{}
	exp := exporterWithSink(s)
	exp.cfg.Exporter.Backfill = backfill
	exp.transformer = transformer.NewCloudEventsTransformer(map[string]string{"cluster": "test"})

	return exp, s
}

func backfill(t *testing.T, exp *HealthEventsExporter, store *fakeStore) (int, error) {
	t.Helper()

	return exp.processBackfillEvents(t.Context(), store, time.Now().Add(-time.Hour), time.Now())
}

func TestProcessBackfillEvents_ReadsPagesOfBatchSizeUpToMaxEvents(t *testing.T) {
	tests := []struct {
		name      string
		cfg       config.BackfillConfig
		stored    int
		wantPages []int
		wantCount int
	}{
		{name: "all events", cfg: config.BackfillConfig{MaxEvents: 100, BatchSize: 3}, stored: 7,
			wantPages: []int{3, 3, 1}, wantCount: 7},
		{name: "limit inside a page", cfg: config.BackfillConfig{MaxEvents: 5, BatchSize: 3}, stored: 9,
			wantPages: []int{3, 3}, wantCount: 5},
		{name: "limit at the end of a page", cfg: config.BackfillConfig{MaxEvents: 6, BatchSize: 3}, stored: 9,
			wantPages: []int{3, 3}, wantCount: 6},
		{name: "page is not larger than the limit", cfg: config.BackfillConfig{MaxEvents: 2, BatchSize: 500}, stored: 9,
			wantPages: []int{2}, wantCount: 2},
		{name: "no batch size", cfg: config.BackfillConfig{MaxEvents: 1000}, stored: 501,
			wantPages: []int{500, 1}, wantCount: 501},
		{name: "no events", cfg: config.BackfillConfig{MaxEvents: 5, BatchSize: 3}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			exp, sink := recordingExporter(tc.cfg)
			store := newFakeStore(tc.stored)

			count, err := backfill(t, exp, store)

			require.NoError(t, err)
			assert.Equal(t, tc.wantCount, count)
			assert.Equal(t, tc.wantPages, store.pageSizes)
			require.Len(t, sink.nodes, tc.wantCount)

			for i, node := range sink.nodes {
				assert.Equal(t, "node-"+strconv.Itoa(i), node)
			}
		})
	}
}

// The limit counts the events that the backfill reads, not only the events that it publishes.
func TestProcessBackfillEvents_SkippedEventsCountForMaxEvents(t *testing.T) {
	exp, sink := recordingExporter(config.BackfillConfig{MaxEvents: 3, BatchSize: 10})
	exp.cfg.Exporter.Filter.Expression = `event.nodeName != 'filtered'`

	filter, err := exp.cfg.Exporter.Filter.Compile()
	require.NoError(t, err)

	exp.filter = filter
	store := &fakeStore{events: []datastore.HealthEventWithStatus{
		{RawEvent: datastore.Event{"healthevent": "not an event"}},
		storedEvent("filtered"),
		storedEvent("node-a"),
		storedEvent("node-b"),
	}}

	count, err := backfill(t, exp, store)

	require.NoError(t, err)
	assert.Equal(t, 1, count)
	assert.Equal(t, []string{"node-a"}, sink.nodes)
}

func TestProcessBackfillEvents_InvalidMaxEvents_DoesNotRead(t *testing.T) {
	exp, _ := recordingExporter(config.BackfillConfig{BatchSize: 10})
	store := newFakeStore(1)

	_, err := backfill(t, exp, store)

	require.ErrorContains(t, err, "MaxEvents")
	assert.Empty(t, store.pageSizes)
}

func TestRunBackfill_ClosesStore(t *testing.T) {
	errRead, errOpen := errors.New("read failed"), errors.New("open failed")

	cancelled, cancel := context.WithCancel(t.Context())
	cancel()

	tests := []struct {
		name       string
		ctx        context.Context
		store      *fakeStore
		openErr    error
		wantErr    error
		wantClosed int
	}{
		{name: "after success", ctx: t.Context(), store: newFakeStore(2), wantClosed: 1},
		{name: "after a read error", ctx: t.Context(), store: &fakeStore{readErr: errRead}, wantErr: errRead, wantClosed: 1},
		{name: "after a shutdown", ctx: cancelled, store: newFakeStore(2), wantErr: context.Canceled, wantClosed: 1},
		{name: "close error is not fatal", ctx: t.Context(), store: &fakeStore{closeErr: errRead}, wantClosed: 1},
		{name: "open error", ctx: t.Context(), store: newFakeStore(2), openErr: errOpen, wantErr: errOpen},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			exp, _ := recordingExporter(config.BackfillConfig{MaxAge: "1h", MaxEvents: 10, BatchSize: 1})
			exp.openStore = func(context.Context) (datastore.DataStore, error) {
				return fakeDataStore{store: tc.store}, tc.openErr
			}

			require.ErrorIs(t, exp.runBackfill(tc.ctx), tc.wantErr)
			assert.Equal(t, tc.wantClosed, tc.store.closed)
			assert.NoError(t, tc.store.closeCtxErr, "a shutdown must not cancel the close")
		})
	}
}
