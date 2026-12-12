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
	"maps"
	"os"
	"slices"
	"strconv"
	"time"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/store-client/pkg/client"
)

// The health events cleanup deletes the HealthEvents documents stored more than
// collectionExpirySeconds ago, the cutoff of the TTL index on createdAt. Unlike the TTL, it keeps
// the events that the PostgreSQL cleanup keeps (postgresql/health_events_cleanup.go): the event of
// a drain in progress, the event that ended the quarantine of such a drain, and the events of a
// quarantine that has not ended. The setup Job drops the TTL index when fault-quarantine is
// enabled; while the index exists, it deletes every event first.

const (
	envCollectionExpirySeconds  = "MONGODB_COLLECTION_EXPIRY_SECONDS"
	healthEventsCleanupInterval = time.Hour

	fieldNodeQuarantined = "healtheventstatus.nodequarantined"
	fieldDrainStatus     = "healtheventstatus.userpodsevictionstatus.status"
	operatorIn           = "$in"
)

var (
	quarantineOpenStatuses  = []string{string(model.Quarantined), string(model.AlreadyQuarantined)}
	quarantineEndedStatuses = []string{string(model.UnQuarantined), string(model.Cancelled)}
)

// healthEventsDrainInProgress matches an event whose drain node-drainer is running: its cold start
// resumes it, and node-drainer loads it again before each pass of a drain that waits for pods.
var healthEventsDrainInProgress = map[string]any{fieldDrainStatus: string(model.StatusInProgress)}

// expiredHealthEvent is what the cleanup reads of an expired event that can keep other events.
type expiredHealthEvent struct {
	CreatedAt   time.Time `bson:"createdAt"`
	HealthEvent struct {
		NodeName string `bson:"nodename"`
	} `bson:"healthevent"`
	Status struct {
		NodeQuarantined string `bson:"nodequarantined"`
		Drain           struct {
			Status string `bson:"status"`
		} `bson:"userpodsevictionstatus"`
	} `bson:"healtheventstatus"`
}

type healthEventsCleaner struct {
	db        client.DatabaseClient
	deleter   client.DocumentDeleter
	retention time.Duration
	interval  time.Duration
	cancel    context.CancelFunc
	done      chan struct{}
}

// startHealthEventsCleaner starts the cleanup when the chart's expiry reaches the component. It
// returns nil without it, so a client started outside the chart deletes nothing.
func startHealthEventsCleaner(ctx context.Context, db client.DatabaseClient) *healthEventsCleaner {
	raw := os.Getenv(envCollectionExpirySeconds)
	if raw == "" {
		return nil
	}

	seconds, err := strconv.Atoi(raw)
	if err != nil || seconds < 0 {
		slog.Warn("Invalid health events expiry; cleanup disabled", "variable", envCollectionExpirySeconds, "value", raw)

		return nil
	}

	deleter, ok := db.(client.DocumentDeleter)
	if !ok {
		slog.Warn("This MongoDB client cannot delete documents; health events cleanup disabled")

		return nil
	}

	ctx, cancel := context.WithCancel(context.WithoutCancel(ctx))

	c := &healthEventsCleaner{
		db: db, deleter: deleter,
		retention: time.Duration(seconds) * time.Second, interval: healthEventsCleanupInterval,
		cancel: cancel, done: make(chan struct{}),
	}
	go c.loop(ctx)

	slog.Info("MongoDB health events cleanup enabled", "retention", c.retention, "interval", c.interval)

	return c
}

func (c *healthEventsCleaner) loop(ctx context.Context) {
	defer close(c.done)

	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()

	for {
		if _, err := c.run(ctx, time.Now()); err != nil && ctx.Err() == nil {
			slog.Warn("MongoDB health events cleanup failed; ending run", "error", err)
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// stop cancels the cleaner and waits for its run to end, so the client is not closed under it.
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

// run deletes the events stored before now minus the retention, except the kept ones. Every
// component that opens the store runs it. The runs need no lock between them: each deletes by
// the same rules, so a second run finds the events of the first already gone.
func (c *healthEventsCleaner) run(ctx context.Context, now time.Time) (int64, error) {
	cutoff := now.Add(-c.retention)

	kept, err := c.keptEvents(ctx, cutoff)
	if err != nil {
		return 0, err
	}

	// The server checks the drain status of each event as it deletes it, so a drain that starts
	// during the run is kept.
	deleted, err := c.deleter.DeleteManyDocuments(ctx, map[string]any{
		fieldCreatedAt: map[string]any{"$lt": cutoff},
		"$nor":         kept,
	})
	if err != nil {
		return 0, fmt.Errorf("delete expired health events: %w", err)
	}

	if deleted > 0 {
		slog.Info("Deleted expired health events", "documents", deleted, "created_before", cutoff)
	}

	return deleted, nil
}

// keptEvents returns the filters of the expired events to keep. Only two kinds of expired events
// can keep an event, a drain in progress and a quarantined event, so it reads those and builds one
// filter for each node they name.
func (c *healthEventsCleaner) keptEvents(ctx context.Context, cutoff time.Time) ([]any, error) {
	drainSince, quarantined, err := c.expiredDrainsAndQuarantines(ctx, cutoff)
	if err != nil {
		return nil, err
	}

	kept := []any{healthEventsDrainInProgress}

	// An UnQuarantined or Cancelled event of a node whose kept drain started before it. A drain can
	// stay InProgress after its quarantine ended, as when node-drainer restarts before it stores
	// the cancellation. Its cold start then cancels the drain only while this later event exists.
	for _, node := range slices.Sorted(maps.Keys(drainSince)) {
		kept = append(kept, map[string]any{
			fieldHealthEventNodeName: node,
			fieldNodeQuarantined:     map[string]any{operatorIn: quarantineEndedStatuses},
			fieldCreatedAt:           map[string]any{operatorGreaterThan: drainSince[node]},
		})
	}

	for _, node := range quarantined {
		open, err := c.openQuarantine(ctx, node, cutoff)
		if err != nil {
			return nil, err
		}

		if open != nil {
			kept = append(kept, open)
		}
	}

	return kept, nil
}

// expiredDrainsAndQuarantines reads the expired events that can keep others. It returns, by node,
// when the earliest drain in progress was stored, and the nodes that have a quarantined event.
func (c *healthEventsCleaner) expiredDrainsAndQuarantines(
	ctx context.Context, cutoff time.Time,
) (map[string]time.Time, []string, error) {
	cursor, err := c.db.Find(ctx, map[string]any{
		fieldCreatedAt: map[string]any{"$lt": cutoff},
		"$or": []any{
			healthEventsDrainInProgress,
			map[string]any{fieldNodeQuarantined: map[string]any{operatorIn: quarantineOpenStatuses}},
		},
	}, nil)
	if err != nil {
		return nil, nil, fmt.Errorf("find expired drains and quarantines: %w", err)
	}

	var events []expiredHealthEvent
	if err := cursor.All(ctx, &events); err != nil {
		return nil, nil, fmt.Errorf("read expired drains and quarantines: %w", err)
	}

	drainSince := map[string]time.Time{}
	quarantined := map[string]struct{}{}

	for _, event := range events {
		node := event.HealthEvent.NodeName

		if event.Status.Drain.Status == string(model.StatusInProgress) {
			if since, ok := drainSince[node]; !ok || event.CreatedAt.Before(since) {
				drainSince[node] = event.CreatedAt
			}
		}

		if slices.Contains(quarantineOpenStatuses, event.Status.NodeQuarantined) {
			quarantined[node] = struct{}{}
		}
	}

	return drainSince, slices.Sorted(maps.Keys(quarantined)), nil
}

// openQuarantine returns the filter of the Quarantined and AlreadyQuarantined events of a node
// whose quarantine has not ended: those with no later UnQuarantined or Cancelled event.
// fault-remediation's pending remediations are such events, and it drops one whose document is
// gone, leaving the node quarantined. A quarantined node that is deleted gets no end event, so its
// events are kept only while the node has an event newer than the cutoff: a deleted node's events
// expire one retention after its last. It returns nil when the node has no such event.
func (c *healthEventsCleaner) openQuarantine(
	ctx context.Context, node string, cutoff time.Time,
) (map[string]any, error) {
	_, alive, err := c.findOne(ctx, map[string]any{
		fieldHealthEventNodeName: node,
		fieldCreatedAt:           map[string]any{"$gte": cutoff},
	}, nil)
	if err != nil || !alive {
		return nil, err
	}

	open := map[string]any{
		fieldHealthEventNodeName: node,
		fieldNodeQuarantined:     map[string]any{operatorIn: quarantineOpenStatuses},
	}

	ended, found, err := c.findOne(ctx, map[string]any{
		fieldHealthEventNodeName: node,
		fieldNodeQuarantined:     map[string]any{operatorIn: quarantineEndedStatuses},
	}, &client.FindOneOptions{Sort: map[string]any{fieldCreatedAt: -1}})
	if err != nil {
		return nil, err
	}

	if found {
		open[fieldCreatedAt] = map[string]any{"$gte": ended.CreatedAt}
	}

	return open, nil
}

func (c *healthEventsCleaner) findOne(
	ctx context.Context, filter map[string]any, options *client.FindOneOptions,
) (expiredHealthEvent, bool, error) {
	var event expiredHealthEvent

	result, err := c.db.FindOne(ctx, filter, options)
	if err == nil {
		err = result.Decode(&event)
	}

	if client.IsNoDocumentsError(err) {
		return event, false, nil
	}

	if err != nil {
		return event, false, fmt.Errorf("find a health event of node %s: %w", filter[fieldHealthEventNodeName], err)
	}

	return event, true, nil
}
