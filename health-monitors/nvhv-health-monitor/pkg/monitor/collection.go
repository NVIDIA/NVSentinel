// Copyright (c) 2026, NVIDIA CORPORATION.  All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package monitor

import (
	"context"
	"strings"

	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/verdict"
)

// collectionFailureName gives each kind of check (the verdict's category) its
// own check name and node condition, such as NVHVXIDCollectionFailure.
func collectionFailureName(category string) string {
	return CheckNamePrefix + strings.ToUpper(category) + "CollectionFailure"
}

// isCollectionFailure reports whether a result says its check's data could not
// be collected (a sensor timeout, a driver or permission failure, or a source
// stuck in a call), not that the node is faulty: NVHV's first remediation step
// is retry_collection or check_collection, whatever the severity.
func isCollectionFailure(r verdict.Result) bool {
	actions := r.RemediationActions

	return len(actions) > 0 && (actions[0] == "retry_collection" || actions[0] == "check_collection")
}

// handleCollection raises and clears the NVHV<kind>CollectionFailure events of
// one verdict.
func (m *Monitor) handleCollection(ctx context.Context, v *verdict.Verdict) {
	failed, collecting := collectionByCategory(v)

	// Xid detection off: ignore Xid collection failures, and clear one raised
	// while it was on.
	if !m.cfg.Xid.Enabled {
		delete(failed, verdict.CategoryXid)
		collecting[verdict.CategoryXid] = true
	}

	m.endCollectionEpisodes(ctx, failed, collecting)
	m.raiseCollectionFailures(ctx, failed)
}

// collectionByCategory returns, per category, the first result that failed to
// collect, and whether any result of the category was evaluated.
func collectionByCategory(v *verdict.Verdict) (failed map[string]verdict.Result, collecting map[string]bool) {
	failed = map[string]verdict.Result{}
	collecting = map[string]bool{}

	for _, r := range v.Results {
		switch {
		case r.Skipped:
		case isCollectionFailure(r):
			if _, ok := failed[r.Category]; !ok {
				failed[r.Category] = r
			}
		case evaluated(r):
			collecting[r.Category] = true
		}
	}

	return failed, collecting
}

// endCollectionEpisodes ends the episode of each kind that no longer fails: one
// never sent is dropped, and a sent one gets its healthy event once the kind
// collects again. A kind missing from the verdict, or only UNKNOWN, has not.
func (m *Monitor) endCollectionEpisodes(
	ctx context.Context, failed map[string]verdict.Result, collecting map[string]bool,
) {
	for category, ep := range m.collection {
		if _, ok := failed[category]; ok {
			continue
		}

		if !ep.sent {
			delete(m.collection, category)

			continue
		}

		if !collecting[category] {
			continue
		}

		if m.publishOne(ctx, m.outageEvent(collectionFailureName(category), "NVHV collects the data again", true)) {
			delete(m.collection, category)
			m.saveState()
		}
	}
}

// raiseCollectionFailures starts an episode for each kind that fails, and sends
// its unhealthy event once the kind has failed for longer than the threshold,
// unless NVHVUnreachable is raised.
func (m *Monitor) raiseCollectionFailures(ctx context.Context, failed map[string]verdict.Result) {
	now := m.cfg.Now()

	for category, first := range failed {
		ep := m.collection[category]
		if ep == nil {
			ep = &collectionEpisode{since: now}
			m.collection[category] = ep
		}

		if ep.sent || m.unreachableSent || now.Sub(ep.since) < m.cfg.CollectionFailureAfter {
			continue
		}

		msg := strings.Join(first.Messages, "; ")
		if m.publishOne(ctx, m.outageEvent(collectionFailureName(category), msg, false)) {
			ep.sent = true

			m.saveState()
		}
	}
}
