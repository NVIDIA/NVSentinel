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

// Package quarantinesession finds the events of a node's current quarantine session.
//
// A quarantine session is the time fault-quarantine keeps a node quarantined. The session
// starts at the newest event of the node whose quarantine status is Quarantined, and only
// when that event is newer than every UnQuarantined and Cancelled event of the node. The
// events of the session are every event of the node stored at or after that start.
//
// Find only reads the datastore. It does not choose a drain method.
package quarantinesession

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	"github.com/nvidia/nvsentinel/store-client/pkg/query"
)

const (
	fieldNodeName        = "healthevent.nodename"
	fieldNodeQuarantined = "healtheventstatus.nodequarantined"
	fieldCreatedAt       = "createdAt"
)

// sessionBatchSize is how many events Find reads at a time. Both datastores return
// each batch oldest first, and Find keeps that order.
const sessionBatchSize = 100

var (
	errNilEventFinder       = errors.New("event finder is nil")
	errEmptyNodeName        = errors.New("node name is empty")
	errSessionStartTime     = errors.New("quarantine session start has no createdAt")
	errSessionStatusMissing = errors.New("quarantine session start has no quarantine status")
	errSessionEventsMissing = errors.New("quarantine session events were not returned")
)

// EventFinder is the part of datastore.HealthEventStore that Find reads.
// The MongoDB and PostgreSQL stores implement it. A provider that keeps no event
// history returns an error, and Find returns that error to the caller.
type EventFinder interface {
	FindLatestHealthEventByQuery(
		ctx context.Context, builder datastore.QueryBuilder,
	) (*datastore.HealthEventWithStatus, error)
	FindHealthEventsByQueryBatched(
		ctx context.Context, builder datastore.QueryBuilder, batchSize int,
		fn func([]datastore.HealthEventWithStatus) error,
	) error
}

// Session is one open quarantine of a node.
type Session struct {
	// Start is the createdAt of the event that opened the session.
	Start time.Time
	// Events are the events of the node stored at or after Start, oldest first.
	// The event that opened the session is included.
	Events []datastore.HealthEventWithStatus
}

// Find returns the events of the node's current quarantine session.
// It returns nil and no error when the newest Quarantined, UnQuarantined, or Cancelled
// event is not Quarantined. A healthy end writes a newer UnQuarantined event. A cancel
// returns nil once it has marked the opening event, or any newer event, as Cancelled.
// An older event marked Cancelled does not close the session.
//
// Find does not add event IDs from the node's quarantineHealthEvent annotation.
// An event stored just before the first event of the session, which the annotation
// can still name, is not included. ADR-064 reads the session from the datastore.
func Find(ctx context.Context, store EventFinder, nodeName string) (*Session, error) {
	if err := validateFindArgs(store, nodeName); err != nil {
		return nil, sessionError(nodeName, err)
	}

	if err := ctx.Err(); err != nil {
		return nil, sessionError(nodeName, err)
	}

	start, open, err := findSessionStart(ctx, store, nodeName)
	if err != nil || !open {
		return nil, err
	}

	events, err := findSessionEvents(ctx, store, nodeName, start)
	if err != nil {
		return nil, err
	}

	return &Session{Start: start, Events: events}, nil
}

func validateFindArgs(store EventFinder, nodeName string) error {
	if store == nil {
		return errNilEventFinder
	}

	if nodeName == "" {
		return errEmptyNodeName
	}

	return nil
}

// findSessionStart returns the createdAt of the event that opened the current session.
// The session is open only when the newest Quarantined, UnQuarantined or Cancelled event
// of the node is Quarantined. A Quarantined event stays Quarantined after the session ends,
// so a newer UnQuarantined or Cancelled event is what shows that the session is closed.
// A cancel marks newer AlreadyQuarantined events before the opening event. Until one of
// those newer events, or the opening event, is Cancelled, this still returns the session.
func findSessionStart(
	ctx context.Context, store EventFinder, nodeName string,
) (time.Time, bool, error) {
	latest, err := store.FindLatestHealthEventByQuery(ctx, sessionBoundaryQuery(nodeName))
	if err != nil {
		return time.Time{}, false, sessionError(nodeName, err)
	}

	if latest == nil {
		return time.Time{}, false, nil
	}

	if latest.HealthEventStatus.NodeQuarantined == nil {
		return time.Time{}, false, sessionError(nodeName, errSessionStatusMissing)
	}

	if !sessionIsOpen(latest) {
		return time.Time{}, false, nil
	}

	if latest.CreatedAt.IsZero() {
		return time.Time{}, false, sessionError(nodeName, errSessionStartTime)
	}

	return latest.CreatedAt, true, nil
}

func sessionIsOpen(event *datastore.HealthEventWithStatus) bool {
	if event == nil || event.HealthEventStatus.NodeQuarantined == nil {
		return false
	}

	return string(*event.HealthEventStatus.NodeQuarantined) == string(model.Quarantined)
}

// findSessionEvents reads every event of the node stored at or after start.
// The batched read is oldest first on both datastores, and it fills createdAt.
// The plain FindHealthEventsByQuery does neither on PostgreSQL.
func findSessionEvents(
	ctx context.Context, store EventFinder, nodeName string, start time.Time,
) ([]datastore.HealthEventWithStatus, error) {
	var events []datastore.HealthEventWithStatus

	err := store.FindHealthEventsByQueryBatched(ctx, sessionEventsQuery(nodeName, start), sessionBatchSize,
		func(batch []datastore.HealthEventWithStatus) error {
			if err := ctx.Err(); err != nil {
				return err
			}

			events = append(events, batch...)

			return nil
		})
	if err != nil {
		return nil, sessionError(nodeName, err)
	}

	if len(events) == 0 {
		return nil, sessionError(nodeName, errSessionEventsMissing)
	}

	return events, nil
}

// sessionBoundaryQuery selects the events that can open or close a session.
// AlreadyQuarantined is not one of them: it belongs to a session, but it does not start
// or end one.
func sessionBoundaryQuery(nodeName string) datastore.QueryBuilder {
	return query.New().Build(query.And(
		query.Eq(fieldNodeName, nodeName),
		query.In(fieldNodeQuarantined, sessionMarkerStatuses()),
	))
}

// sessionEventsQuery selects the events stored at or after the session start.
// Greater-than-or-equal keeps an event that shares the start time, such as another
// event of the same batch.
func sessionEventsQuery(nodeName string, start time.Time) datastore.QueryBuilder {
	return query.New().Build(query.And(
		query.Eq(fieldNodeName, nodeName),
		query.Gte(fieldCreatedAt, start),
	))
}

func sessionMarkerStatuses() []any {
	return []any{
		string(model.Quarantined),
		string(model.UnQuarantined),
		string(model.Cancelled),
	}
}

func sessionError(nodeName string, err error) error {
	return fmt.Errorf("find quarantine session for node %s: %w", nodeName, err)
}
