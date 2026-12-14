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

package statemanager

import (
	"context"
	"log/slog"
)

// dryRunStateManager sets no node state label, as fault-quarantine sets none of its labels in dry run.
type dryRunStateManager struct {
	StateManager
}

// NewDryRunStateManager wraps manager for dry run. A set does not write. It logs the value that it would write, and
// returns that the node was not modified, with no error, as for a label that already had the value. Removals still
// run, so a cancellation or the end of a quarantine still clears a state label that was written outside dry run. A
// drain or remediation that ends in dry run leaves such a label as it is. On a node without the label, a removal
// changes nothing.
func NewDryRunStateManager(manager StateManager) StateManager {
	return dryRunStateManager{StateManager: manager}
}

func (m dryRunStateManager) UpdateNVSentinelStateNodeLabel(ctx context.Context, nodeName string,
	newStateLabelValue NVSentinelStateLabelValue, removeStateLabel bool) (bool, error) {
	if removeStateLabel {
		return m.StateManager.UpdateNVSentinelStateNodeLabel(ctx, nodeName, newStateLabelValue, removeStateLabel)
	}

	logDryRunLabel(ctx, nodeName, newStateLabelValue)

	return false, nil
}

func (m dryRunStateManager) UpdateNVSentinelStateNodeLabelIfMatch(ctx context.Context, nodeName string,
	newStateLabelValue NVSentinelStateLabelValue, _ ...NVSentinelStateLabelValue) (bool, error) {
	logDryRunLabel(ctx, nodeName, newStateLabelValue)

	return false, nil
}

func logDryRunLabel(ctx context.Context, nodeName string, value NVSentinelStateLabelValue) {
	slog.InfoContext(ctx, "Not setting node state label in dry run",
		"node", nodeName,
		"label", NVSentinelStateLabelKey,
		"value", value)
}
