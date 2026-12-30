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
// A quarantine session is the time fault-quarantine keeps a node quarantined. Normally the
// session starts at the newest event of the node whose quarantine status is Quarantined, and
// only when that event is newer than every UnQuarantined and Cancelled event of the node. The
// events of the session are the Quarantined and AlreadyQuarantined events of the node
// stored at or after that start. fault-quarantine writes no status on an event that it
// skips, and node-drainer acts only on an event that has a status.
//
// fault-quarantine can fail to write Quarantined on the first event of a session. It does
// not retry the write until it restarts, and it writes AlreadyQuarantined on the later events
// of the session. So when the newest Quarantined, UnQuarantined or Cancelled event is not
// Quarantined, Find reads the Quarantined and AlreadyQuarantined events stored after that
// newest event, or all of them if the node has none of the three. If there are none, Find
// returns nil. If the newest event is UnQuarantined, or the node has none of the three, the
// session starts at the first of them. If the newest event is Cancelled, Find returns
// ErrSessionAfterCancel, because Find cannot tell the causes apart. For example, a cancel that
// stopped partway on MongoDB, a cancel that did not reach every event of a session without a
// Quarantined status, and a new session that lost its first status look the same.
//
// Find reads the datastore twice: first the newest Quarantined, UnQuarantined or Cancelled
// event, then the events of the session. fault-quarantine writes Quarantined only when it
// starts a session. So if the second read returns a Quarantined event newer than the start,
// a new session started between the two reads, and Find returns the events from the newest
// Quarantined event on. If a session ends between the two reads and no new one starts, Find
// can return the session that just ended. If the new session also has no Quarantined status,
// Find can return the events of both sessions as one session.
//
// A cancel of a session without a Quarantined status can mark no event Cancelled. The
// AlreadyQuarantined events of that session then stay in the datastore, and Find returns
// them as an open session until a newer Quarantined, UnQuarantined or Cancelled event is
// stored. If the next session also loses its Quarantined status, Find can return the events
// of both sessions as one session.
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

// ErrSessionAfterCancel means that AlreadyQuarantined events follow the newest Cancelled
// event of the node. Find cannot tell an incomplete cancel from a new session that lost its
// first status. The datastore can stay in this state until a newer Quarantined, UnQuarantined
// or Cancelled event is stored, so a caller that only retries can wait for the whole session.
// Use errors.Is to tell it from a datastore failure.
var ErrSessionAfterCancel = errors.New(
	"AlreadyQuarantined events follow the newest Cancelled event: for example, a cancel can be " +
		"in progress or incomplete, or a new session has no Quarantined event")

var (
	errNilEventFinder       = errors.New("event finder is nil")
	errEmptyNodeName        = errors.New("node name is empty")
	errSessionStartTime     = errors.New("quarantine session start has no createdAt")
	errSessionEndTime       = errors.New("quarantine session end has no createdAt")
	errSessionStatusMissing = errors.New("quarantine session boundary has no quarantine status")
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
	// Start is the createdAt of the event that opened the session. When fault-quarantine
	// did not write Quarantined on that event, Start is the createdAt of the oldest event
	// that Find returns. In that case Start can move earlier: if fault-quarantine restarts
	// and replays the first event while the node stays quarantined, it can write
	// AlreadyQuarantined on it. Start does not identify a session.
	Start time.Time
	// Events are the Quarantined and AlreadyQuarantined events of the node stored at
	// or after Start, oldest first. The event at Start is included.
	Events []datastore.HealthEventWithStatus
}

// Find returns the events of the node's current quarantine session.
// It returns nil and no error when the newest Quarantined, UnQuarantined, or Cancelled
// event is not Quarantined and no Quarantined or AlreadyQuarantined event follows it, and
// when the node has no Quarantined or AlreadyQuarantined event.
// A healthy end writes a newer UnQuarantined event. A cancel marks the events of the
// session Cancelled, except in the cases that the package doc describes. An older event
// marked Cancelled does not close the session. Find returns ErrSessionAfterCancel when the
// newest of the three is Cancelled and only AlreadyQuarantined events follow it.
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

	latest, err := findLatestBoundary(ctx, store, nodeName)
	if err != nil {
		return nil, err
	}

	if isStatus(latest, model.Quarantined) {
		return findOpenSession(ctx, store, nodeName, latest)
	}

	return findSessionWithoutStart(ctx, store, nodeName, latest)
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

// findLatestBoundary returns the newest Quarantined, UnQuarantined or Cancelled event of
// the node, or nil when the node has none. A Quarantined event stays Quarantined after the
// session ends, so a newer UnQuarantined or Cancelled event is what shows that the session
// is closed. A cancel marks newer AlreadyQuarantined events before the opening event. Until
// one of those newer events, or the opening event, is Cancelled, the session stays open.
func findLatestBoundary(
	ctx context.Context, store EventFinder, nodeName string,
) (*datastore.HealthEventWithStatus, error) {
	latest, err := store.FindLatestHealthEventByQuery(ctx, sessionBoundaryQuery(nodeName))
	if err != nil {
		return nil, sessionError(nodeName, err)
	}

	if latest != nil && latest.HealthEventStatus.NodeQuarantined == nil {
		return nil, sessionError(nodeName, errSessionStatusMissing)
	}

	return latest, nil
}

// findOpenSession reads the session that the Quarantined event start opened.
func findOpenSession(
	ctx context.Context, store EventFinder, nodeName string, start *datastore.HealthEventWithStatus,
) (*Session, error) {
	if start.CreatedAt.IsZero() {
		return nil, sessionError(nodeName, errSessionStartTime)
	}

	events, err := readEvents(ctx, store, nodeName, sessionEventsQuery(nodeName, start.CreatedAt))
	if err != nil {
		return nil, err
	}

	if len(events) == 0 {
		return nil, sessionError(nodeName, errSessionEventsMissing)
	}

	if opener, session, ok := fromNewestOpener(events); ok {
		return &Session{Start: opener, Events: session}, nil
	}

	return &Session{Start: start.CreatedAt, Events: events}, nil
}

// findSessionWithoutStart reads the Quarantined and AlreadyQuarantined events stored after
// lastEnd, the newest UnQuarantined or Cancelled event of the node. lastEnd is nil when the
// node has none. These events show a session whose first event has no Quarantined status.
// A Quarantined event among them was written after the boundary read, and the session
// starts at the newest one.
func findSessionWithoutStart(
	ctx context.Context, store EventFinder, nodeName string, lastEnd *datastore.HealthEventWithStatus,
) (*Session, error) {
	if lastEnd != nil && lastEnd.CreatedAt.IsZero() {
		return nil, sessionError(nodeName, errSessionEndTime)
	}

	events, err := readEvents(ctx, store, nodeName, eventsAfterEndQuery(nodeName, lastEnd))
	if err != nil {
		return nil, err
	}

	if len(events) == 0 {
		return nil, nil
	}

	start, session, opened := fromNewestOpener(events)
	if !opened {
		if isStatus(lastEnd, model.Cancelled) {
			return nil, sessionError(nodeName, ErrSessionAfterCancel)
		}

		start = events[0].CreatedAt
	}

	if start.IsZero() {
		return nil, sessionError(nodeName, errSessionStartTime)
	}

	return &Session{Start: start, Events: session}, nil
}

// fromNewestOpener returns the createdAt of the newest Quarantined event and the events
// stored at or after it. fault-quarantine writes Quarantined only when it starts a session,
// so a Quarantined event newer than the start that Find read first shows a session that
// started between the two reads. ok is false, and events are returned as they are, when
// no event is Quarantined.
func fromNewestOpener(
	events []datastore.HealthEventWithStatus,
) (time.Time, []datastore.HealthEventWithStatus, bool) {
	for i := len(events) - 1; i >= 0; i-- {
		if !isStatus(&events[i], model.Quarantined) {
			continue
		}

		opener := events[i].CreatedAt

		first := i
		for first > 0 && !events[first-1].CreatedAt.Before(opener) {
			first--
		}

		return opener, events[first:], true
	}

	return time.Time{}, events, false
}

// readEvents reads the events that the query selects, oldest first. The batched read is
// oldest first on both datastores, and it fills createdAt. The plain FindHealthEventsByQuery
// does neither on PostgreSQL.
func readEvents(
	ctx context.Context, store EventFinder, nodeName string, builder datastore.QueryBuilder,
) ([]datastore.HealthEventWithStatus, error) {
	var events []datastore.HealthEventWithStatus

	err := store.FindHealthEventsByQueryBatched(ctx, builder, sessionBatchSize,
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

	return events, nil
}

func isStatus(event *datastore.HealthEventWithStatus, status model.Status) bool {
	if event == nil || event.HealthEventStatus.NodeQuarantined == nil {
		return false
	}

	return string(*event.HealthEventStatus.NodeQuarantined) == string(status)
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

// sessionEventsQuery selects the Quarantined and AlreadyQuarantined events stored at or
// after the session start. Greater-than-or-equal keeps an event that shares the start
// time, such as another event of the same batch.
func sessionEventsQuery(nodeName string, start time.Time) datastore.QueryBuilder {
	return query.New().Build(query.And(
		query.Eq(fieldNodeName, nodeName),
		query.Gte(fieldCreatedAt, start),
		query.In(fieldNodeQuarantined, sessionEventStatuses()),
	))
}

// eventsAfterEndQuery selects the Quarantined and AlreadyQuarantined events stored after
// lastEnd, or all of them when lastEnd is nil. Greater-than leaves out an event that shares
// the time of lastEnd, because such an event can belong to the session that lastEnd closed.
func eventsAfterEndQuery(nodeName string, lastEnd *datastore.HealthEventWithStatus) datastore.QueryBuilder {
	conditions := []query.Condition{query.Eq(fieldNodeName, nodeName)}
	if lastEnd != nil {
		conditions = append(conditions, query.Gt(fieldCreatedAt, lastEnd.CreatedAt))
	}

	conditions = append(conditions, query.In(fieldNodeQuarantined, sessionEventStatuses()))

	return query.New().Build(query.And(conditions...))
}

func sessionMarkerStatuses() []any {
	return []any{
		string(model.Quarantined),
		string(model.UnQuarantined),
		string(model.Cancelled),
	}
}

func sessionEventStatuses() []any {
	return []any{
		string(model.Quarantined),
		string(model.AlreadyQuarantined),
	}
}

func sessionError(nodeName string, err error) error {
	return fmt.Errorf("find quarantine session for node %s: %w", nodeName, err)
}
