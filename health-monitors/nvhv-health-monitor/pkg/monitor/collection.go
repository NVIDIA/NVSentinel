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
	"log/slog"
	"maps"
	"slices"
	"strings"

	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/metrics"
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

// skippedCheck is a check that NVHV skipped, and why.
type skippedCheck struct {
	id, category, reason string
}

// updateSkippedChecks counts the checks that this verdict skipped, by category
// and reason, and logs their names when they change.
func (m *Monitor) updateSkippedChecks(v *verdict.Verdict) {
	skipped := map[skippedCheck]bool{}

	for _, r := range v.Skipped {
		skipped[skippedCheck{r.CheckID, r.Category, r.SkipReason}] = true
	}

	for _, r := range v.Results {
		if r.Skipped {
			skipped[skippedCheck{r.CheckID, r.Category, r.SkipReason}] = true
		}
	}

	if maps.Equal(skipped, m.skipped) {
		return
	}

	m.skipped = skipped

	metrics.SkippedChecks.Reset()

	names := make([]string, 0, len(skipped))
	for c := range skipped {
		metrics.SkippedChecks.WithLabelValues(m.cfg.NodeName, c.category, c.reason).Inc()

		names = append(names, c.id+"="+c.reason)
	}

	slices.Sort(names)
	slog.Info("The checks that NVHV skips changed", "count", len(names), "checks", names)
}

// Track non-DCGM collection failures and evaluations by category. A disabled
// check can clear a category only if no non-skipped result is present.
func (m *Monitor) collectionByCategory(
	v *verdict.Verdict,
) (failed map[string]verdict.Result, collecting, disabledOnly map[string]bool) {
	failed = map[string]verdict.Result{}
	collecting = map[string]bool{}
	disabledOnly = m.disabledCategories(v)

	for _, r := range v.Results {
		if m.handledByDCGM(r) || r.Skipped {
			continue
		}

		delete(disabledOnly, r.Category)

		switch {
		case isCollectionFailure(r):
			if _, ok := failed[r.Category]; !ok {
				failed[r.Category] = r
			}
		case evaluated(r):
			collecting[r.Category] = true
		}
	}

	// Xid detection off: ignore Xid collection failures, and clear one raised
	// while it was on.
	if !m.cfg.Xid.Enabled {
		delete(failed, verdict.CategoryXid)
		collecting[verdict.CategoryXid] = true
	}

	return failed, collecting, disabledOnly
}

func (m *Monitor) disabledCategories(v *verdict.Verdict) map[string]bool {
	disabled := map[string]bool{}

	for _, r := range v.Skipped {
		if !m.handledByDCGM(r) && r.SkipReason == verdict.SkipReasonCheckDisabled {
			disabled[r.Category] = true
		}
	}

	for _, r := range v.Results {
		if !m.handledByDCGM(r) && r.Skipped && r.SkipReason == verdict.SkipReasonCheckDisabled {
			disabled[r.Category] = true
		}
	}

	return disabled
}

// endCollectionEpisodes publishes recoveries after replacement faults. A missing
// category or an UNKNOWN result alone does not confirm recovery.
func (m *Monitor) endCollectionEpisodes(
	ctx context.Context, failed map[string]verdict.Result, collecting, disabledOnly map[string]bool,
) {
	for category := range m.collection {
		if _, ok := failed[category]; ok {
			continue
		}

		if !collecting[category] && !disabledOnly[category] {
			continue
		}

		msg := "NVHV collects the data again"
		if !collecting[category] {
			msg = "Checks for this category are disabled in NVHV configuration"
		}

		if m.publishOne(ctx, m.outageEvent(collectionFailureName(category), msg, true)) {
			delete(m.collection, category)
			m.saveState()
		}
	}
}

// raiseCollectionFailures starts an episode for each kind that fails, and sends
// its unhealthy event once the kind has failed for longer than the threshold,
// unless NVHVUnreachable is raised.
func (m *Monitor) raiseCollectionFailures(ctx context.Context, failed map[string]verdict.Result) {
	// Reset interrupted timers before an unrelated batch can fail to publish.
	maps.DeleteFunc(m.collection, func(category string, ep *collectionEpisode) bool {
		_, failing := failed[category]

		return !ep.sent && !failing
	})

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
