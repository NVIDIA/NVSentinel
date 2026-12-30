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
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/breaker"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/coldstart"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/config"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/eventwatcher"
	"github.com/nvidia/nvsentinel/store-client/pkg/client"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

type cursorModeBreakerStub struct {
	mode    breaker.CursorMode
	actions *[]string
}

func (*cursorModeBreakerStub) AddCordonEvent(string) {}

func (*cursorModeBreakerStub) ForgetDeletedNodes(context.Context) error { return nil }

func (*cursorModeBreakerStub) IsTripped(context.Context) (bool, error) {
	return false, nil
}

func (*cursorModeBreakerStub) IsTrippedWithout(context.Context, string) (bool, error) {
	return false, nil
}

func (*cursorModeBreakerStub) ForceState(context.Context, breaker.State) error {
	return nil
}

func (*cursorModeBreakerStub) CurrentState() breaker.State {
	return breaker.StateClosed
}

func (s *cursorModeBreakerStub) GetCursorMode(context.Context) (breaker.CursorMode, error) {
	return s.mode, nil
}

func (s *cursorModeBreakerStub) SetCursorMode(_ context.Context, mode breaker.CursorMode) error {
	*s.actions = append(*s.actions, "reset-breaker")
	s.mode = mode

	return nil
}

type resumeTokenClientStub struct {
	client.DatabaseClient
}

type coldStartCallbackWatcherStub struct {
	eventwatcher.EventWatcherInterface
	callback func(context.Context) error
	process  func(context.Context, model.HealthEventWithStatus, string) (coldstart.ProcessResult, error)
}

func (s *coldStartCallbackWatcherStub) SetColdStartCallback(callback func(context.Context) error) {
	s.callback = callback
}

func (s *coldStartCallbackWatcherStub) ProcessStoredEvent(
	ctx context.Context, event model.HealthEventWithStatus, documentID string,
) (coldstart.ProcessResult, error) {
	return s.process(ctx, event, documentID)
}

type emptyHealthEventStoreStub struct {
	datastore.HealthEventStore
	builder datastore.QueryBuilder
	findErr error
}

func (s *emptyHealthEventStoreStub) FindHealthEventsByQueryBatched(
	_ context.Context,
	builder datastore.QueryBuilder,
	_ int,
	_ func([]datastore.HealthEventWithStatus) error,
) error {
	s.builder = builder

	return s.findErr
}

// seedRefusalScanStoreStub delivers one stored event to the first (fault-phase)
// scan and reports no superseding state to later resolver lookups.
type seedRefusalScanStoreStub struct {
	datastore.HealthEventStore
	scanBuilder datastore.QueryBuilder
	record      datastore.HealthEventWithStatus
}

func (s *seedRefusalScanStoreStub) FindHealthEventsByQueryBatched(
	_ context.Context,
	builder datastore.QueryBuilder,
	_ int,
	visit func([]datastore.HealthEventWithStatus) error,
) error {
	if s.scanBuilder == nil {
		s.scanBuilder = builder

		return visit([]datastore.HealthEventWithStatus{s.record})
	}

	return nil
}

func TestHandleCircuitBreakerCreate_Success_PersistsCutoffBeforeDeletingToken(t *testing.T) {
	var actions []string
	tokenConfig := client.TokenConfig{
		ClientName:      "fault-quarantine",
		TokenDatabase:   "HealthEventsDatabase",
		TokenCollection: "ResumeTokens",
	}
	cb := &cursorModeBreakerStub{mode: breaker.CursorModeCreate, actions: &actions}
	dbClient := &resumeTokenClientStub{}
	r := NewReconciler(ReconcilerConfig{
		CircuitBreakerEnabled: true,
		TokenConfig:           tokenConfig,
	}, nil, cb)
	r.resetResumeTokenForCreate = func(
		_ context.Context,
		gotDBClient client.DatabaseClient,
		gotTokenConfig client.TokenConfig,
		onTokenDeleted func() error,
	) (client.ResumeControlDecision, error) {
		actions = append(actions, "persist-cutoff", "delete-token")
		assert.Same(t, dbClient, gotDBClient)
		assert.Equal(t, tokenConfig, gotTokenConfig)
		require.NoError(t, onTokenDeleted())

		return client.ResumeControlDecision{StartFresh: true, ColdStartCutoff: time.Now()}, nil
	}

	startFresh, err := r.handleCircuitBreakerCursorMode(context.Background(), dbClient)
	require.NoError(t, err)
	assert.True(t, startFresh)
	assert.Equal(t, []string{"persist-cutoff", "delete-token", "reset-breaker"}, actions)
}

func TestHandleCircuitBreakerCreate_CutoffPersistenceFailure_KeepsToken(t *testing.T) {
	var actions []string
	persistErr := errors.New("config map unavailable")
	cb := &cursorModeBreakerStub{mode: breaker.CursorModeCreate, actions: &actions}
	dbClient := &resumeTokenClientStub{}
	r := NewReconciler(ReconcilerConfig{CircuitBreakerEnabled: true}, nil, cb)
	r.resetResumeTokenForCreate = func(
		context.Context, client.DatabaseClient, client.TokenConfig, func() error,
	) (client.ResumeControlDecision, error) {
		actions = append(actions, "persist-cutoff")

		return client.ResumeControlDecision{}, persistErr
	}

	startFresh, err := r.handleCircuitBreakerCursorMode(context.Background(), dbClient)
	require.ErrorIs(t, err, persistErr)
	assert.False(t, startFresh)
	assert.Equal(t, []string{"persist-cutoff"}, actions)
}

func TestConfigureColdStart_MissingCutoff_SeedsAndPersistsBoundedWindow(t *testing.T) {
	watcher := &coldStartCallbackWatcherStub{}
	store := &emptyHealthEventStoreStub{}
	r := NewReconciler(ReconcilerConfig{TokenConfig: client.TokenConfig{
		ClientName: "fault-quarantine",
	}}, nil, nil)
	r.eventWatcher = watcher
	var persistedCutoff time.Time
	r.setColdStartCutoff = func(_ context.Context, clientName string, cutoff time.Time) error {
		assert.Equal(t, "fault-quarantine", clientName)
		persistedCutoff = cutoff

		return nil
	}

	r.configureColdStart(
		context.Background(), false, false, time.Time{}, store)
	require.NotNil(t, watcher.callback)
	configuredAt := time.Now().UTC()
	require.NoError(t, watcher.callback(context.Background()))

	_, args := store.builder.ToSQL()
	require.NotEmpty(t, args)
	lowerBoundary, ok := args[0].(time.Time)
	require.True(t, ok)
	upperBoundary, ok := args[len(args)-1].(time.Time)
	require.True(t, ok)
	assert.True(t, lowerBoundary.Before(upperBoundary), "seeded recovery window must be non-empty")
	assert.False(t, lowerBoundary.After(configuredAt), "lower watermark must be captured before recovery starts")
	assert.Equal(t, upperBoundary, persistedCutoff)
}

func TestConfigureColdStart_MissingCutoff_BreakerRefusal_PersistsLowerBound(t *testing.T) {
	processed := 0
	watcher := &coldStartCallbackWatcherStub{
		process: func(
			_ context.Context,
			_ model.HealthEventWithStatus,
			_ string,
		) (coldstart.ProcessResult, error) {
			processed++

			return coldstart.ProcessResultFailed, coldstart.ErrBreakerRefused
		},
	}
	store := &seedRefusalScanStoreStub{record: datastore.HealthEventWithStatus{
		RawEvent: datastore.Event{
			"id": "seed-refused",
			"healthevent": map[string]any{
				"agent": "agent", "componentClass": "GPU", "checkName": "check", "nodeName": "node-a",
			},
			"healtheventstatus": map[string]any{},
		},
	}}
	r := NewReconciler(ReconcilerConfig{TokenConfig: client.TokenConfig{
		ClientName: "fault-quarantine",
	}}, nil, nil)
	r.eventWatcher = watcher
	var persistedCutoff time.Time
	r.setColdStartCutoff = func(_ context.Context, clientName string, cutoff time.Time) error {
		assert.Equal(t, "fault-quarantine", clientName)
		persistedCutoff = cutoff

		return nil
	}

	r.configureColdStart(context.Background(), false, false, time.Time{}, store)
	require.NotNil(t, watcher.callback)
	require.NoError(t, watcher.callback(context.Background()),
		"a breaker refusal during the seed scan is a stop signal, not a recovery failure")
	assert.Equal(t, 1, processed, "the scan must stop at the refused event")

	_, args := store.scanBuilder.ToSQL()
	require.NotEmpty(t, args)
	lowerBoundary, ok := args[0].(time.Time)
	require.True(t, ok)
	upperBoundary, ok := args[len(args)-1].(time.Time)
	require.True(t, ok)
	assert.True(t, lowerBoundary.Before(upperBoundary), "seeded recovery window must be non-empty")
	assert.Equal(t, lowerBoundary, persistedCutoff,
		"an incomplete seed scan must persist the window's lower bound, or the next startup starts above events this scan never finished")
}

func TestConfigureColdStart_FailedSweep_DoesNotAdvanceCutoff(t *testing.T) {
	sweepErr := errors.New("database unavailable")
	watcher := &coldStartCallbackWatcherStub{}
	r := NewReconciler(ReconcilerConfig{TokenConfig: client.TokenConfig{
		ClientName: "fault-quarantine",
	}}, nil, nil)
	r.eventWatcher = watcher
	persistCalls := 0
	r.setColdStartCutoff = func(context.Context, string, time.Time) error {
		persistCalls++

		return nil
	}

	r.configureColdStart(context.Background(), false, false, time.Time{},
		&emptyHealthEventStoreStub{findErr: sweepErr})
	require.NotNil(t, watcher.callback)
	require.ErrorIs(t, watcher.callback(context.Background()), sweepErr)
	assert.Zero(t, persistCalls)
}

func TestConfigureColdStart_ExistingCutoff_DoesNotAdvanceWatermark(t *testing.T) {
	watcher := &coldStartCallbackWatcherStub{}
	store := &emptyHealthEventStoreStub{}
	r := NewReconciler(ReconcilerConfig{TokenConfig: client.TokenConfig{
		ClientName: "fault-quarantine",
	}}, nil, nil)
	r.eventWatcher = watcher
	persistCalls := 0
	r.setColdStartCutoff = func(context.Context, string, time.Time) error {
		persistCalls++

		return nil
	}
	existingCutoff := time.Date(2026, time.August, 30, 12, 0, 0, 0, time.UTC)

	r.configureColdStart(context.Background(), false, false, existingCutoff, store)
	require.NotNil(t, watcher.callback)
	require.NoError(t, watcher.callback(context.Background()))

	_, args := store.builder.ToSQL()
	require.NotEmpty(t, args)
	assert.Equal(t, existingCutoff, args[0])
	assert.Zero(t, persistCalls)
}

// The event watcher tries a live health event that got no status again for the window of the circuit breaker. With no
// valid window in the configuration, the reconciler leaves the default of the event watcher in place.
func TestBreakerWindow_IsTheWindowOfTheCircuitBreaker(t *testing.T) {
	tests := []struct {
		name       string
		duration   string
		wantWindow time.Duration
		wantOK     bool
	}{
		{name: "the default window", duration: "5m", wantWindow: 5 * time.Minute, wantOK: true},
		{name: "a longer window", duration: "10m", wantWindow: 10 * time.Minute, wantOK: true},
		{name: "a shorter window", duration: "90s", wantWindow: 90 * time.Second, wantOK: true},
		{name: "no window", duration: ""},
		{name: "not a duration", duration: "five minutes"},
		{name: "a window of zero", duration: "0s"},
		{name: "a negative window", duration: "-1m"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := NewReconciler(ReconcilerConfig{TomlConfig: config.TomlConfig{
				CircuitBreaker: config.CircuitBreaker{Duration: tt.duration},
			}}, nil, nil)

			window, ok := r.breakerWindow()
			assert.Equal(t, tt.wantOK, ok)
			assert.Equal(t, tt.wantWindow, window)
		})
	}
}

// A start that fails stops, and the next start has an empty circuit breaker window. So a start that the breaker
// counted a cordon for must stop only when the window has passed since that cordon. Otherwise each start cordons into
// an empty window, and the breaker never counts the cordons of two starts together.
func TestConfigureColdStart_FailedSweep_StopsWhenTheBreakerWindowHasNoCordonOfTheStart(t *testing.T) {
	sweepErr := errors.New("database unavailable")
	fault := &model.HealthEventWithStatus{HealthEvent: &protos.HealthEvent{NodeName: "node-a"}}
	forced := &model.HealthEventWithStatus{HealthEvent: &protos.HealthEvent{
		NodeName: "node-a", QuarantineOverrides: &protos.BehaviourOverrides{Force: true},
	}}

	tests := []struct {
		name string
		// cordon is the event that a node got a cordon for in the start, if any.
		cordon *model.HealthEventWithStatus
		// afterCordon is how long the start runs on after the cordon before the sweep fails.
		afterCordon time.Duration
		breakerOff  bool
		dryRun      bool
		sweepErr    error
		wantWait    time.Duration
	}{
		{name: "a cordon two minutes before", cordon: fault, afterCordon: 2 * time.Minute, sweepErr: sweepErr,
			wantWait: 3 * time.Minute},
		{name: "a cordon right before", cordon: fault, sweepErr: sweepErr, wantWait: 5 * time.Minute},
		{name: "a cordon longer ago than the window", cordon: fault, afterCordon: 6 * time.Minute, sweepErr: sweepErr},
		{name: "no cordon", sweepErr: sweepErr},
		{name: "a cordon that the breaker does not count", cordon: forced, sweepErr: sweepErr},
		{name: "the breaker is off", cordon: fault, breakerOff: true, sweepErr: sweepErr},
		{name: "dry run", cordon: fault, dryRun: true, sweepErr: sweepErr},
		{name: "the sweep does not fail", cordon: fault},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				watcher := &coldStartCallbackWatcherStub{}
				r := NewReconciler(ReconcilerConfig{
					TokenConfig:           client.TokenConfig{ClientName: "fault-quarantine"},
					TomlConfig:            config.TomlConfig{CircuitBreaker: config.CircuitBreaker{Duration: "5m"}},
					CircuitBreakerEnabled: !tt.breakerOff,
					DryRun:                tt.dryRun,
				}, nil, &cursorModeBreakerStub{})
				defer r.cancelQueue.ShutDown() // the queue has goroutines, and the bubble waits for them
				r.eventWatcher = watcher

				r.configureColdStart(t.Context(), false, false, time.Now().Add(-time.Hour),
					&emptyHealthEventStoreStub{findErr: tt.sweepErr})
				require.NotNil(t, watcher.callback)

				if tt.cordon != nil {
					r.noteAppliedCordon(tt.cordon)
					time.Sleep(tt.afterCordon)
				}

				called := time.Now()

				require.ErrorIs(t, watcher.callback(t.Context()), tt.sweepErr)
				assert.Equal(t, tt.wantWait, time.Since(called))
			})
		})
	}
}

// A shutdown ends the wait of a failed start.
func TestConfigureColdStart_ShutdownDuringTheWait_StopsAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sweepErr := errors.New("database unavailable")
		watcher := &coldStartCallbackWatcherStub{}
		r := NewReconciler(ReconcilerConfig{
			TokenConfig:           client.TokenConfig{ClientName: "fault-quarantine"},
			TomlConfig:            config.TomlConfig{CircuitBreaker: config.CircuitBreaker{Duration: "5m"}},
			CircuitBreakerEnabled: true,
		}, nil, &cursorModeBreakerStub{})
		defer r.cancelQueue.ShutDown()
		r.eventWatcher = watcher

		ctx, shutdown := context.WithCancel(t.Context())
		time.AfterFunc(time.Minute, shutdown)

		r.configureColdStart(ctx, false, false, time.Now().Add(-time.Hour), &emptyHealthEventStoreStub{findErr: sweepErr})
		r.noteAppliedCordon(&model.HealthEventWithStatus{
			HealthEvent: &protos.HealthEvent{NodeName: "node-a"},
		})

		called := time.Now()

		require.ErrorIs(t, watcher.callback(ctx), sweepErr)
		assert.Equal(t, time.Minute, time.Since(called))
	})
}
