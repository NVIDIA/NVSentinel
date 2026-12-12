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

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/store-client/pkg/client"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

const (
	operatorOr                  = "$or"
	envCleanupEnabled           = "MONGODB_HEALTH_EVENTS_CLEANUP_ENABLED"
	retentionFile               = "/etc/nvsentinel/health-events/retention-seconds"
	healthEventsCleanupInterval = time.Hour
	cleanupBatchSize            = 1000
	cleanupMaxBatches           = 100
	cleanupBatchTimeout         = time.Minute

	fieldNodeQuarantined = "healtheventstatus.nodequarantined"
	fieldDrainStatus     = "healtheventstatus.userpodsevictionstatus.status"
	operatorIn           = "$in"
)

var (
	quarantineOpenStatuses  = []string{string(model.Quarantined), string(model.AlreadyQuarantined)}
	quarantineEndedStatuses = []string{string(model.UnQuarantined), string(model.Cancelled)}
)

type expiredHealthEvent struct {
	ID          any       `bson:"_id"`
	CreatedAt   time.Time `bson:"createdAt"`
	HealthEvent struct {
		NodeName string `bson:"nodename"`
	} `bson:"healthevent"`
	Status datastore.HealthEventStatus `bson:"healtheventstatus"`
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

		batchCtx, cancel := context.WithTimeout(ctx, cleanupBatchTimeout)
		deleted, err := c.deleteBatch(batchCtx, now.Add(-c.retention))

		cancel()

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
	filter := c.next.filter(map[string]any{fieldCreatedAt: map[string]any{"$lt": cutoff}})
	limit := int64(cleanupBatchSize)

	cursor, err := c.db.Find(ctx, filter, &client.FindOptions{
		Sort:  bson.D{{Key: fieldCreatedAt, Value: 1}, {Key: fieldDocumentID, Value: 1}},
		Limit: &limit,
	})
	if err != nil {
		return 0, fmt.Errorf("find expired health events: %w", err)
	}

	var events []expiredHealthEvent
	if err := cursor.All(ctx, &events); err != nil {
		return 0, fmt.Errorf("read expired health events: %w", err)
	}

	deleted, err := c.deleteEvents(ctx, events, cutoff)
	if err != nil {
		return deleted, err
	}

	c.next = batchedQueryPosition{}

	if len(events) == cleanupBatchSize {
		last := events[len(events)-1]
		c.next = batchedQueryPosition{createdAt: last.CreatedAt, id: last.ID, set: true}
	}

	return deleted, nil
}

// Group candidates by the state that made them eligible. A worker may have opened
// a quarantine or advanced a drain since Find. Leave changed records for the next pass.
type cleanupState struct {
	quarantine string
	drain      string
}

func (event expiredHealthEvent) state() cleanupState {
	state := cleanupState{drain: string(event.Status.UserPodsEvictionStatus.Status)}
	if event.Status.NodeQuarantined != nil {
		state.quarantine = string(*event.Status.NodeQuarantined)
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

func (c *healthEventsCleaner) remove(ctx context.Context, groups cleanupGroups, cutoff time.Time) (int64, error) {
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

	deleted, err := c.deleter.DeleteManyDocuments(ctx, map[string]any{
		fieldCreatedAt: map[string]any{"$lt": cutoff}, operatorOr: matches,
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

	deleted, err := c.remove(ctx, candidates, cutoff)
	if err != nil || len(ends) == 0 {
		return deleted, err
	}

	n, err := c.deleteEnds(ctx, ends, cutoff)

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

	return (drain == datastore.Status(model.StatusSucceeded) || drain == datastore.Status(model.AlreadyDrained)) &&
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
	ctx context.Context, ends []expiredHealthEvent, cutoff time.Time,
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

	return c.remove(ctx, candidates, cutoff)
}

func (c *healthEventsCleaner) eventTime(ctx context.Context, filter map[string]any, order int) (time.Time, error) {
	var opts *client.FindOneOptions
	if order != 0 {
		opts = &client.FindOneOptions{Sort: map[string]any{fieldCreatedAt: order}}
	}

	var event struct {
		CreatedAt time.Time `bson:"createdAt"`
	}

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
