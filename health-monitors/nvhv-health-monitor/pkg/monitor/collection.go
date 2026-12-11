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

// collectionByCategory returns, per category, the first result that failed to
// collect, whether any result of the category was evaluated, and whether every
// non-DCGM check of the category in the verdict was explicitly disabled
// (CHECK_DISABLED) with no non-skipped result present. dcgm_health_* checks
// (and DCGM collection_source_busy when DCGM handling is enabled) bypass
// generic collection-failure tracking so DCGM outages raise only
// NVHVDcgmConnectivityFailure or NVHVGpuDcgmCollectionFailure.
func (m *Monitor) collectionByCategory(
	v *verdict.Verdict,
) (failed map[string]verdict.Result, collecting, disabledOnly map[string]bool) {
	failed = map[string]verdict.Result{}
	collecting = map[string]bool{}
	present := map[string]bool{}
	disabled := m.disabledCategories(v)

	for _, r := range v.Results {
		if m.handledByDCGM(r) || r.Skipped {
			continue
		}

		present[r.Category] = true

		switch {
		case isCollectionFailure(r):
			if _, ok := failed[r.Category]; !ok {
				failed[r.Category] = r
			}
		case evaluated(r):
			collecting[r.Category] = true
		}
	}

	disabledOnly = map[string]bool{}

	for category := range disabled {
		if !present[category] {
			disabledOnly[category] = true
		}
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

// endCollectionEpisodes ends the episode of each kind that no longer fails: one
// never sent is dropped, and a sent one gets its healthy event once the kind
// collects again or its remaining checks are explicitly disabled (for example
// after upgrading from a release that ran continuous DCGM metric checks in the
// "gpu" category). A kind missing from the verdict, or only UNKNOWN, has not.
func (m *Monitor) endCollectionEpisodes(
	ctx context.Context, failed map[string]verdict.Result, collecting, disabledOnly map[string]bool,
) {
	for category, ep := range m.collection {
		if _, ok := failed[category]; ok {
			continue
		}

		if !ep.sent {
			delete(m.collection, category)

			continue
		}

		if !collecting[category] && !disabledOnly[category] {
			continue
		}

		msg := "NVHV collects the data again"
		if !collecting[category] && disabledOnly[category] {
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
