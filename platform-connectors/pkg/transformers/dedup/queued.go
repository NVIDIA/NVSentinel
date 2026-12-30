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

package dedup

import (
	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/platform-connectors/pkg/pipeline"
)

// Snapshot just the keys the batch visits. A healthy report can clear
// multiple keys, so it also reads the matching check's bucket.
type queuedDedup struct {
	shared  *tracker
	local   *tracker
	before  map[eventKey]snapshot
	scanned map[checkKey]bool
}

type snapshot struct {
	seen    seenEvent
	present bool
}

func (d *Deduplicator) beginBatch() pipeline.QueuedDedup {
	local := newTracker(d.tracker.ttl, withMaxEntries(d.tracker.maxEntries))
	local.now = d.tracker.now

	return &queuedDedup{
		shared:  d.tracker,
		local:   local,
		before:  make(map[eventKey]snapshot),
		scanned: make(map[checkKey]bool),
	}
}

func (q *queuedDedup) forEvent(event *pb.HealthEvent) *tracker {
	key := keyWithHealthState(event, false)

	q.shared.mu.RLock()
	defer q.shared.mu.RUnlock()

	if !event.GetIsHealthy() {
		q.load(key)
	} else if check := key.check(); !q.scanned[check] {
		for k := range q.shared.seen[check] {
			q.load(k)
		}

		q.scanned[check] = true
	}

	return q.local
}

func (q *queuedDedup) load(k eventKey) {
	if _, loaded := q.before[k]; loaded {
		return
	}

	// If this check was already scanned, a missing key was absent then.
	// A concurrent insert must fail validation even if a later event uses it.
	if q.scanned[k.check()] {
		q.before[k] = snapshot{}

		return
	}

	seen, ok := q.shared.lookup(k)
	q.before[k] = snapshot{seen, ok}

	if ok {
		q.local.add(k, seen)
	}
}

func (q *queuedDedup) LockUnchanged(wait bool) bool {
	if wait {
		q.shared.mu.Lock()
	} else if !q.shared.mu.TryLock() {
		return false
	}

	if !q.unchanged() {
		q.Unlock()

		return false
	}

	return true
}

func (q *queuedDedup) Unlock() { q.shared.mu.Unlock() }

func (q *queuedDedup) unchanged() bool {
	for k, old := range q.before {
		if seen, ok := q.shared.lookup(k); ok != old.present || seen != old.seen {
			return false
		}
	}

	// A concurrent insert can change what a wildcard clear must remove.
	for check := range q.scanned {
		for k := range q.shared.seen[check] {
			if _, loaded := q.before[k]; !loaded {
				return false
			}
		}
	}

	return true
}

func (q *queuedDedup) Commit() {
	for k, old := range q.before {
		seen, ok := q.local.lookup(k)
		if !ok {
			q.shared.remove(k)
		} else if !old.present || seen != old.seen {
			q.shared.mark(k, seen)
		}
	}
}
