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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/event-exporter/pkg/config"
	"github.com/nvidia/nvsentinel/event-exporter/pkg/sink"
	"github.com/nvidia/nvsentinel/event-exporter/pkg/transformer"
)

const (
	testMaxRetries = 2
	rejectedMetric = "health_events_exporter_events_rejected_total"
	backfillMetric = "health_events_exporter_backfill_events_processed_total"
)

// counterValue returns the sum of a registered counter over the series with all given label
// values, or 0 before its first use.
func counterValue(t *testing.T, name string, labelValues ...string) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	var sum float64

	for _, family := range families {
		if family.GetName() != name {
			continue
		}

		for _, m := range family.GetMetric() {
			var got []string
			for _, label := range m.GetLabel() {
				got = append(got, label.GetValue())
			}

			if len(labelValues) == 0 || slices.Equal(got, labelValues) {
				sum += m.GetCounter().GetValue()
			}
		}
	}

	return sum
}

// scriptedSink answers the n-th call with the n-th error, and with success after the last one.
type scriptedSink struct {
	answers []error
	calls   int
}

func (s *scriptedSink) Publish(context.Context, *transformer.CloudEvent) error {
	s.calls++

	if s.calls > len(s.answers) {
		return nil
	}

	return s.answers[s.calls-1]
}

func (s *scriptedSink) Close(context.Context) error { return nil }

func status(code int) error { return &sink.StatusError{Code: code} }

func repeat(err error, n int) []error {
	out := make([]error, n)
	for i := range out {
		out[i] = err
	}

	return out
}

func exporterWithSink(s sink.EventSink, skipStatusCodes ...int) *HealthEventsExporter {
	cfg := &config.Config{}
	cfg.Exporter.FailureHandling = config.FailureHandlingConfig{
		MaxRetries:        testMaxRetries,
		InitialBackoff:    "1ms",
		MaxBackoff:        "2ms",
		BackoffMultiplier: 2,
		SkipStatusCodes:   skipStatusCodes,
	}

	return &HealthEventsExporter{cfg: cfg, transformer: stubTransformer{}, sink: s}
}

func TestPublishWithRetry_SinkStatus(t *testing.T) {
	const listed = http.StatusRequestEntityTooLarge

	tests := []struct {
		name         string
		skip         []int
		answer       error
		wantCalls    int
		wantRejected bool
	}{
		{name: "listed status is not retried", skip: []int{listed}, answer: status(listed), wantCalls: 1, wantRejected: true},
		{name: "wrapped status is not retried", skip: []int{listed}, answer: fmt.Errorf("publish: %w", status(listed)),
			wantCalls: 1, wantRejected: true},
		{name: "empty list retries", answer: status(listed), wantCalls: testMaxRetries + 1},
		{name: "unlisted rejection retries", skip: []int{listed}, answer: status(http.StatusBadRequest), wantCalls: testMaxRetries + 1},
		{name: "server error retries", skip: []int{listed}, answer: status(http.StatusServiceUnavailable), wantCalls: testMaxRetries + 1},
		{name: "connection error retries", skip: []int{listed}, answer: errors.New("connection refused"), wantCalls: testMaxRetries + 1},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := &scriptedSink{answers: repeat(tc.answer, testMaxRetries+1)}
			before, beforeAll := counterValue(t, rejectedMetric, "413"), counterValue(t, rejectedMetric)

			err := exporterWithSink(s, tc.skip...).publishWithRetry(t.Context(), &pb.HealthEvent{})
			require.Error(t, err)

			var rejected *rejectedError

			assert.Equal(t, tc.wantRejected, errors.As(err, &rejected))
			assert.Equal(t, tc.wantCalls, s.calls)

			if tc.wantRejected {
				assert.InDelta(t, 1, counterValue(t, rejectedMetric, "413")-before, 0)
			} else {
				assert.InDelta(t, 0, counterValue(t, rejectedMetric)-beforeAll, 0)
			}
		})
	}
}

func TestWorkerPool_RejectedEvent_StillAdvancesResumeToken(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	// The sink accepts the first event, rejects the second one and accepts the third one.
	s := &scriptedSink{answers: []error{nil, status(http.StatusUnprocessableEntity)}}
	exp := exporterWithSink(s, http.StatusUnprocessableEntity)
	source := &mockSource{}
	pool := newWorkerPool(1, exp.processEvent, source, cancel)

	done := make(chan error, 1)

	go func() { done <- pool.run(ctx) }()

	for i := range 3 {
		require.True(t, pool.dispatch(ctx, workItem{
			seq:         uint64(i + 1),
			event:       fakeEvent{healthEvent: &pb.HealthEvent{NodeName: "node-1"}, token: []byte{byte(i)}},
			resumeToken: []byte{byte(i)},
		}))
	}

	pool.closeDispatch()
	require.NoError(t, <-done, "a rejected event must not be a fatal process error")
	assert.Equal(t, 3, s.calls, "the rejected event must be sent once")
	assert.Equal(t, [][]byte{{0}, {1}, {2}}, source.getTokens())
}

func TestProcessEvent_SinkRejectsEverything_FailsAfterLimit(t *testing.T) {
	s := &scriptedSink{answers: repeat(status(http.StatusBadRequest), 100)}
	exp := exporterWithSink(s, http.StatusBadRequest)
	event := fakeEvent{healthEvent: &pb.HealthEvent{}}

	for i := range maxSkipsInARow {
		require.NoError(t, exp.processEvent(t.Context(), event), "rejection %d is within the limit", i+1)
	}

	require.Error(t, exp.processEvent(t.Context(), event), "the next rejection must count as an outage")
	assert.Equal(t, maxSkipsInARow+testMaxRetries+1, s.calls)
}

// captureLogs returns the log records of fn with the given message.
func captureLogs(t *testing.T, message string, fn func()) []map[string]any {
	t.Helper()

	var buf bytes.Buffer

	previous := slog.Default()

	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, nil)))
	defer slog.SetDefault(previous)

	fn()

	var records []map[string]any

	for line := range strings.Lines(buf.String()) {
		var record map[string]any

		require.NoError(t, json.Unmarshal([]byte(line), &record))

		if record["msg"] == message {
			records = append(records, record)
		}
	}

	return records
}

func TestProcessEvent_RejectedEvent_LogsWhichEventWasSkipped(t *testing.T) {
	s := &scriptedSink{answers: []error{status(http.StatusRequestEntityTooLarge)}}
	exp := exporterWithSink(s, http.StatusRequestEntityTooLarge)

	records := captureLogs(t, "Sink rejected event, skipping it", func() {
		event := &pb.HealthEvent{NodeName: "node-1", CheckName: "check-1"}
		require.NoError(t, exp.processEvent(t.Context(), fakeEvent{healthEvent: event}))
	})

	require.Len(t, records, 1)
	assert.Equal(t, "ERROR", records[0]["level"])
	assert.InDelta(t, 413, records[0]["status"], 0)
	assert.Equal(t, "uuid-1", records[0]["recordID"])
	assert.Equal(t, "node-1", records[0]["node"])
	assert.Equal(t, "check-1", records[0]["checkName"])
}

func TestAsRejection_SkipLimitReached_LogsOnce(t *testing.T) {
	exp := exporterWithSink(&scriptedSink{}, http.StatusBadRequest)

	reject := func(times int) []map[string]any {
		return captureLogs(t, "Skip limit reached, retrying the rejected event", func() {
			for range times {
				exp.asRejection(t.Context(), status(http.StatusBadRequest))
			}
		})
	}

	assert.Empty(t, reject(maxSkipsInARow))

	records := reject(1)
	require.Len(t, records, 1)
	assert.Equal(t, "WARN", records[0]["level"])
	assert.InDelta(t, 400, records[0]["status"], 0)

	assert.Empty(t, reject(testMaxRetries))
}

func TestProcessEvent_AcceptedEvent_ResetsSkipLimit(t *testing.T) {
	answers := repeat(status(http.StatusBadRequest), maxSkipsInARow)
	answers = append(answers, nil)
	answers = append(answers, repeat(status(http.StatusBadRequest), maxSkipsInARow)...)

	s := &scriptedSink{answers: answers}
	exp := exporterWithSink(s, http.StatusBadRequest)

	for i := range answers {
		require.NoError(t, exp.processEvent(t.Context(), fakeEvent{healthEvent: &pb.HealthEvent{}}), "event %d", i+1)
	}

	assert.Equal(t, len(answers), s.calls)
}

type fakeCursor struct {
	remaining int
}

func (c *fakeCursor) Next(context.Context) bool {
	c.remaining--

	return c.remaining >= 0
}

func (c *fakeCursor) Decode(v any) error {
	target, ok := v.(*model.HealthEventWithStatus)
	if !ok {
		return fmt.Errorf("unexpected decode target %T", v)
	}

	target.HealthEvent = &pb.HealthEvent{}

	return nil
}

func (c *fakeCursor) Close(context.Context) error    { return nil }
func (c *fakeCursor) All(context.Context, any) error { return errors.New("not implemented") }
func (c *fakeCursor) Err() error                     { return nil }

func TestProcessBackfillCursor_RejectedEvent_ContinuesWithNextEvent(t *testing.T) {
	s := &scriptedSink{answers: []error{nil, status(http.StatusRequestEntityTooLarge)}}
	exp := exporterWithSink(s, http.StatusRequestEntityTooLarge)
	before := counterValue(t, backfillMetric)

	count, err := exp.processBackfillCursor(t.Context(), &fakeCursor{remaining: 3})

	require.NoError(t, err)
	assert.Equal(t, 2, count, "the rejected event is not counted as processed")
	assert.InDelta(t, 2, counterValue(t, backfillMetric)-before, 0)
	assert.Equal(t, 3, s.calls)
}

func TestProcessBackfillCursor_UnlistedStatus_StopsBackfill(t *testing.T) {
	s := &scriptedSink{answers: repeat(status(http.StatusRequestEntityTooLarge), 100)}

	count, err := exporterWithSink(s).processBackfillCursor(t.Context(), &fakeCursor{remaining: 3})

	require.Error(t, err)
	assert.Zero(t, count)
	assert.Equal(t, testMaxRetries+1, s.calls)
}

func TestProcessBackfillCursor_SinkRejectsEverything_StopsBackfill(t *testing.T) {
	s := &scriptedSink{answers: repeat(status(http.StatusBadRequest), 100)}

	count, err := exporterWithSink(s, http.StatusBadRequest).
		processBackfillCursor(t.Context(), &fakeCursor{remaining: 2 * maxSkipsInARow})

	require.Error(t, err)
	assert.Zero(t, count)
	assert.Equal(t, maxSkipsInARow+testMaxRetries+1, s.calls)
}

// A rejected event is a request to the sink too, so it must wait for the rate limit.
func TestProcessBackfillCursor_RejectedEvents_KeepRateLimit(t *testing.T) {
	const (
		events    = 5
		rateLimit = 50
	)

	s := &scriptedSink{answers: repeat(status(http.StatusRequestEntityTooLarge), events)}
	exp := exporterWithSink(s, http.StatusRequestEntityTooLarge)
	exp.cfg.Exporter.Backfill.RateLimit = rateLimit

	start := time.Now()
	_, err := exp.processBackfillCursor(t.Context(), &fakeCursor{remaining: events})

	require.NoError(t, err)
	// A ticker keeps at most one tick, so at least all but one of the waits take a full interval.
	assert.GreaterOrEqual(t, time.Since(start), (events-1)*time.Second/rateLimit)
}
