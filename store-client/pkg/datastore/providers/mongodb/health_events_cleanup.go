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
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/store-client/pkg/client"
)

const (
	operatorOr                  = "$or"
	envCleanupEnabled           = "MONGODB_HEALTH_EVENTS_CLEANUP_ENABLED"
	retentionFile               = "/etc/nvsentinel/health-events/retention-seconds"
	healthEventsCleanupInterval = time.Hour
	cleanupBatchSize            = 1000
	cleanupMaxBatches           = 100
	// Each query gets its own limit. A batch runs up to three lookups for every node in it,
	// so a limit on the batch would fail the same large batch on every retry.
	cleanupQueryTimeout = time.Minute

	fieldNodeQuarantined = "healtheventstatus.nodequarantined"
	fieldDrainStatus     = "healtheventstatus.userpodsevictionstatus.status"
	operatorIn           = "$in"
)

var (
	quarantineOpenStatuses  = []string{string(model.Quarantined), string(model.AlreadyQuarantined)}
	quarantineEndedStatuses = []string{string(model.UnQuarantined), string(model.Cancelled)}
)

// expiredHealthEvent has only the fields that the cleanup rules read, so a malformed value
// in any other field does not stop the decode.
type expiredHealthEvent struct {
	ID          any       `bson:"_id"`
	CreatedAt   time.Time `bson:"createdAt"`
	HealthEvent struct {
		NodeName string `bson:"nodename"`
	} `bson:"healthevent"`
	Status struct {
		NodeQuarantined        *string `bson:"nodequarantined"`
		UserPodsEvictionStatus struct {
			Status string `bson:"status"`
		} `bson:"userpodsevictionstatus"`
		DrainFinishTimestamp *timestamppb.Timestamp `bson:"drainfinishtimestamp"`
		FaultRemediated      any                    `bson:"faultremediated"`
	} `bson:"healtheventstatus"`
}

type healthEventsCleaner struct {
	db         client.DatabaseClient
	deleter    client.DocumentDeleter
	expiryFile string
	retention  time.Duration
	next       batchedQueryPosition
	cancel     context.CancelFunc
	done       chan struct{}
}

// The old expiry variable is present even on clients of self-managed databases.
// Only the chart-managed fault-quarantine workload takes over from the TTL index.
func startHealthEventsCleaner(ctx context.Context, db client.DatabaseClient, path string) *healthEventsCleaner {
	if os.Getenv(envCleanupEnabled) != "true" {
		return nil
	}

	deleter, ok := db.(client.DocumentDeleter)
	if !ok {
		slog.Warn("This MongoDB client cannot delete documents; health events cleanup disabled")
		return nil
	}

	ctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	c := &healthEventsCleaner{db: db, deleter: deleter, expiryFile: path, cancel: cancel, done: make(chan struct{})}

	go c.loop(ctx)

	slog.Info("MongoDB health events cleanup enabled", "interval", healthEventsCleanupInterval)

	return c
}

// Use the projected ConfigMap on every batch. An unreadable or invalid value must never
// turn into an immediate expiry, or fall back to an old value from the environment.
func readRetention(path string) (time.Duration, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // The chart mounts the file at a fixed path.
	if err != nil {
		return 0, fmt.Errorf("read health event retention: %w", err)
	}

	seconds, err := strconv.ParseUint(strings.TrimSpace(string(raw)), 10, 31)
	if err != nil {
		return 0, fmt.Errorf("invalid health event retention: %w", err)
	}

	return time.Duration(seconds) * time.Second, nil
}

func (c *healthEventsCleaner) loop(ctx context.Context) {
	defer close(c.done)

	for {
		_, err := c.run(ctx, time.Now())
		delay := healthEventsCleanupInterval

		switch {
		case ctx.Err() != nil:
			return
		case err != nil:
			slog.Warn("MongoDB health events cleanup failed; ending run", "error", err)

			delay = time.Minute
		case c.next.set:
			// A backlog needs another bounded pass, without waiting a full hour.
			delay = time.Minute
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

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

// Advance past every examined event, including protected events at the front of the index.
// A failed batch starts at the same position on the next run.
func (c *healthEventsCleaner) run(ctx context.Context, now time.Time) (int64, error) {
	var total int64

	for batch := range cleanupMaxBatches {
		if err := ctx.Err(); err != nil {
			return total, err
		}

		if c.expiryFile != "" {
			retention, err := readRetention(c.expiryFile)
			if err != nil {
				return total, err
			}

			if batch == 0 || retention != c.retention {
				slog.Info("Using MongoDB health event retention", "seconds", int64(retention/time.Second))
			}

			c.retention = retention
		}

		deleted, err := c.deleteBatch(ctx, now.Add(-c.retention))
		total += deleted

		if err != nil {
			return total, err
		}

		if !c.next.set {
			break
		}
	}

	if total > 0 {
		slog.Info("Deleted expired health events", "documents", total)
	}

	return total, nil
}

func (c *healthEventsCleaner) deleteBatch(ctx context.Context, cutoff time.Time) (int64, error) {
	events, next, err := c.findExpired(ctx, cutoff)
	if err != nil {
		return 0, err
	}

	deleted, err := c.deleteEvents(ctx, events, cutoff)
	if err != nil {
		return deleted, err
	}

	c.next = next

	return deleted, nil
}

// findExpired reads one batch, oldest first, and returns the position after a full batch.
// An event that cannot be decoded stays in the store, and the position moves past it.
func (c *healthEventsCleaner) findExpired(
	ctx context.Context, cutoff time.Time,
) ([]expiredHealthEvent, batchedQueryPosition, error) {
	ctx, cancel := context.WithTimeout(ctx, cleanupQueryTimeout)
	defer cancel()

	filter := c.next.filter(map[string]any{fieldCreatedAt: map[string]any{"$lt": cutoff}})
	limit := int64(cleanupBatchSize)

	cursor, err := c.db.Find(ctx, filter, &client.FindOptions{
		Sort:  bson.D{{Key: fieldCreatedAt, Value: 1}, {Key: fieldDocumentID, Value: 1}},
		Limit: &limit,
	})
	if err != nil {
		return nil, batchedQueryPosition{}, fmt.Errorf("find expired health events: %w", err)
	}

	defer cursor.Close(ctx)

	// The sort key decodes on its own, so the position can move past an event that does not.
	var (
		events []expiredHealthEvent
		read   int
		last   struct {
			ID        any       `bson:"_id"`
			CreatedAt time.Time `bson:"createdAt"`
		}
	)

	for cursor.Next(ctx) {
		if err := cursor.Decode(&last); err != nil {
			return nil, batchedQueryPosition{}, fmt.Errorf("read expired health events: %w", err)
		}

		read++

		var event expiredHealthEvent
		if err := cursor.Decode(&event); err != nil {
			slog.Warn("Keeping an expired health event that cannot be decoded", "id", last.ID, "error", err)

			continue
		}

		events = append(events, event)
	}

	if err := cursor.Err(); err != nil {
		return nil, batchedQueryPosition{}, fmt.Errorf("read expired health events: %w", err)
	}

	if read < cleanupBatchSize {
		return events, batchedQueryPosition{}, nil
	}

	return events, batchedQueryPosition{createdAt: last.CreatedAt, id: last.ID, set: true}, nil
}

// Group candidates by the state that made them eligible. A worker may have opened
// a quarantine or advanced a drain since Find. Leave changed records for the next pass.
type cleanupState struct {
	quarantine string
	drain      string
}

func (event expiredHealthEvent) state() cleanupState {
	state := cleanupState{drain: event.Status.UserPodsEvictionStatus.Status}
	if event.Status.NodeQuarantined != nil {
		state.quarantine = *event.Status.NodeQuarantined
	}

	return state
}

type cleanupGroups map[cleanupState][]any

func (groups cleanupGroups) add(event expiredHealthEvent) {
	state := event.state()
	groups[state] = append(groups[state], event.ID)
}

// The same unset status is stored as a missing key, null or an empty string.
func storedStatus(value string) any {
	if value == "" {
		return map[string]any{operatorIn: []any{"", nil}}
	}

	return value
}

// remove deletes the grouped events of a batch. first and last are the createdAt bounds of
// that batch, so the delete scans only its part of the createdAt index.
func (c *healthEventsCleaner) remove(
	ctx context.Context, groups cleanupGroups, first, last time.Time,
) (int64, error) {
	if len(groups) == 0 {
		return 0, nil
	}

	matches := make([]any, 0, len(groups))
	for state, ids := range groups {
		matches = append(matches, map[string]any{
			fieldDocumentID:      map[string]any{operatorIn: ids},
			fieldNodeQuarantined: storedStatus(state.quarantine),
			fieldDrainStatus:     storedStatus(state.drain),
		})
	}

	if c.expiryFile != "" {
		current, err := readRetention(c.expiryFile)
		if err != nil {
			return 0, err
		}

		if current != c.retention {
			return 0, fmt.Errorf("health event retention changed from %s to %s during cleanup", c.retention, current)
		}
	}

	ctx, cancel := context.WithTimeout(ctx, cleanupQueryTimeout)
	defer cancel()

	deleted, err := c.deleter.DeleteManyDocuments(ctx, map[string]any{
		fieldCreatedAt: map[string]any{"$gte": first, "$lte": last}, operatorOr: matches,
	})
	if err != nil {
		return 0, fmt.Errorf("delete expired health events: %w", err)
	}

	return deleted, nil
}

// Remove the session's events before its end marker. A partial delete or a status
// change must not make a closed session appear active to node-drainer on restart.
func (c *healthEventsCleaner) deleteEvents(
	ctx context.Context, events []expiredHealthEvent, cutoff time.Time,
) (int64, error) {
	if len(events) == 0 {
		return 0, nil
	}

	candidates := cleanupGroups{}

	var ends []expiredHealthEvent

	sessions := map[string]quarantineSession{}

	for _, event := range events {
		state := event.state()
		switch {
		case state.drain == string(model.StatusInProgress):
			continue
		case slices.Contains(quarantineEndedStatuses, state.quarantine):
			ends = append(ends, event)
			continue
		case slices.Contains(quarantineOpenStatuses, state.quarantine):
			keep, err := c.keepQuarantined(ctx, sessions, event, cutoff)
			if err != nil {
				return 0, err
			}

			if keep {
				continue
			}
		}

		candidates.add(event)
	}

	first, last := events[0].CreatedAt, events[len(events)-1].CreatedAt

	deleted, err := c.remove(ctx, candidates, first, last)
	if err != nil || len(ends) == 0 {
		return deleted, err
	}

	n, err := c.deleteEnds(ctx, ends, first, last)

	return deleted + n, err
}

type quarantineSession struct {
	ended  time.Time
	recent bool
}

// An old fault on a quiet node can have finished draining only moments ago.
// node-drainer writes drainfinishtimestamp in the same update as its successful status.
// Give fault-remediation one retention from that handoff, bounded even if the node disappears.
func (event expiredHealthEvent) pendingHandoff(cutoff time.Time) bool {
	status := event.Status
	drain := status.UserPodsEvictionStatus.Status

	return (drain == string(model.StatusSucceeded) || drain == string(model.AlreadyDrained)) &&
		status.FaultRemediated == nil && status.DrainFinishTimestamp != nil &&
		!status.DrainFinishTimestamp.AsTime().Before(cutoff)
}

func (c *healthEventsCleaner) keepQuarantined(ctx context.Context, sessions map[string]quarantineSession,
	event expiredHealthEvent, cutoff time.Time) (bool, error) {
	node := event.HealthEvent.NodeName

	session, ok := sessions[node]
	if !ok {
		ended, err := c.eventTime(ctx, map[string]any{
			fieldHealthEventNodeName: node,
			fieldNodeQuarantined:     map[string]any{operatorIn: quarantineEndedStatuses},
		}, -1)
		if err != nil {
			return false, err
		}

		recent, err := c.eventTime(ctx, map[string]any{
			fieldHealthEventNodeName: node, fieldCreatedAt: map[string]any{"$gte": cutoff},
		}, 0)
		if err != nil {
			return false, err
		}

		session = quarantineSession{ended: ended, recent: !recent.IsZero()}
		sessions[node] = session
	}

	return !session.ended.After(event.CreatedAt) && (session.recent || event.pendingHandoff(cutoff)), nil
}

// Cold start needs each later end marker while an older drain is InProgress.
// Check for a surviving quarantine record too, including one skipped by the delete guard.
func (c *healthEventsCleaner) deleteEnds(
	ctx context.Context, ends []expiredHealthEvent, first, last time.Time,
) (int64, error) {
	oldest := map[string]time.Time{}
	candidates := cleanupGroups{}

	for _, end := range ends {
		node := end.HealthEvent.NodeName

		first, ok := oldest[node]
		if !ok {
			t, err := c.eventTime(ctx, map[string]any{
				fieldHealthEventNodeName: node,
				operatorOr: []any{
					map[string]any{fieldDrainStatus: string(model.StatusInProgress)},
					map[string]any{fieldNodeQuarantined: map[string]any{operatorIn: quarantineOpenStatuses}},
				},
			}, 1)
			if err != nil {
				return 0, err
			}

			first = t
			oldest[node] = first
		}

		if first.IsZero() || !first.Before(end.CreatedAt) {
			candidates.add(end)
		}
	}

	return c.remove(ctx, candidates, first, last)
}

func (c *healthEventsCleaner) eventTime(ctx context.Context, filter map[string]any, order int) (time.Time, error) {
	var opts *client.FindOneOptions
	if order != 0 {
		opts = &client.FindOneOptions{Sort: map[string]any{fieldCreatedAt: order}}
	}

	var event struct {
		CreatedAt time.Time `bson:"createdAt"`
	}

	ctx, cancel := context.WithTimeout(ctx, cleanupQueryTimeout)
	defer cancel()

	result, err := c.db.FindOne(ctx, filter, opts)
	if err == nil {
		err = result.Decode(&event)
	}

	if client.IsNoDocumentsError(err) {
		return time.Time{}, nil
	}

	if err != nil {
		return time.Time{}, fmt.Errorf("find a health event of node %s: %w", filter[fieldHealthEventNodeName], err)
	}

	return event.CreatedAt, nil
}
