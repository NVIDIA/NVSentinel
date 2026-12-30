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

	ctrl "sigs.k8s.io/controller-runtime"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/common"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/events"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

// shouldSkipEvent runs both skip checks: noRemediationNeeded, then handleUnsupportedAction when
// groupConfig is nil.
func (r *FaultRemediationReconciler) shouldSkipEvent(ctx context.Context,
	healthEventWithStatus model.HealthEventWithStatus,
	recordID string,
	groupConfig *common.EquivalenceGroupConfig,
) (bool, error) {
	if noRemediationNeeded(ctx, healthEventWithStatus) {
		return true, nil
	}

	if groupConfig != nil {
		return false, nil
	}

	return true, r.handleUnsupportedAction(ctx, healthEventWithStatus, recordID,
		model.GetEffectiveActionName(healthEventWithStatus.HealthEvent))
}

// trySkipEvent runs trySkipNoRemediationNeeded, then trySkipUnsupportedAction. It returns
// (result, err, true) when the event should be skipped; otherwise (zero, nil, false).
func (r *FaultRemediationReconciler) trySkipEvent(
	ctx context.Context,
	healthEventWithStatus *events.HealthEventDoc,
	groupConfig *common.EquivalenceGroupConfig,
	eventWithToken datastore.EventWithToken,
	watcherInstance datastore.ChangeStreamWatcher,
	healthEventStore datastore.HealthEventStore,
	nodeName string,
) (ctrl.Result, error, bool) {
	if res, err, done := r.trySkipNoRemediationNeeded(ctx, healthEventWithStatus, eventWithToken,
		watcherInstance, nodeName); done {
		return res, err, done
	}

	return r.trySkipUnsupportedAction(ctx, healthEventWithStatus, groupConfig, eventWithToken, watcherInstance,
		healthEventStore, nodeName)
}
