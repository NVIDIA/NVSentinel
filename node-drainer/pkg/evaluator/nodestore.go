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

package evaluator

import (
	"context"
	"fmt"

	v1 "k8s.io/api/core/v1"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
)

// EvaluateFault decides a fault that a quarantine session holds and that node-drainer has not decided yet (ADR-067
// step 2). It runs the steps of database mode for an event with no record, in the order of ADR-064 "The drain
// decision". That order is the skip, the stop rule sets, the check for a drain that covers the event, and the method.
// It returns an early result for a skip (ActionMarkAlreadyDrained), a stop (ActionStop) or a wait (ActionWait).
// Otherwise it returns the decision of a drain: its scope, and the drain method.
//
// joins reports whether the fault joins a drain record of the session with its scope. Such a fault gets its decision
// with no check of the method, as database mode marks a covered event AlreadyDrained before it selects a method. A
// Running record checks its method again in each step of its drain. method and ruleSet are the method and the rule set
// of the session, or "" when the session has no method yet; then the configuration chooses it now. It writes nothing
// and evaluates no pod, so the caller records the decision before any drain.
//
// node is the live Node that the pass read before it decides. The stop rule sets, the method rule sets and
// customDrain.nodeSelector read it, so a fault needs no Node read of its own. A Node cache that lags cannot
// choose the method of the session.
func (e *NodeDrainEvaluator) EvaluateFault(ctx context.Context, event *protos.HealthEvent, node *v1.Node,
	method, ruleSet string, joins func(scope *protos.Entity) bool) (*protos.DrainDecision, *DrainActionResult, error) {
	if event.GetDrainOverrides().GetSkip() {
		return nil, &DrainActionResult{Action: ActionMarkAlreadyDrained, Status: model.AlreadyDrained,
			DrainSucceededFrom: drainSkippedFrom}, nil
	}

	healthEvent := model.HealthEventWithStatus{HealthEvent: event} // no status: no recorded decision

	scope, err := e.eventDrainScope(healthEvent)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to find the partial drain entity for node %s: %w", event.GetNodeName(), err)
	}

	live := &passNode{node: node, done: true}

	stop, err := e.evaluateStop(ctx, healthEvent, scope, recordNothing, live)
	if err != nil || stop != nil {
		return nil, stop, err
	}

	if joins(scope) {
		return &protos.DrainDecision{Method: method, RuleSet: ruleSet, Scope: scope}, nil, nil
	}

	if method != "" {
		decision := &protos.DrainDecision{Method: method, RuleSet: ruleSet, Scope: scope}
		if wait := e.guardRecordedDrainMethod(ctx, event.GetNodeName(), decision); wait != nil {
			return nil, wait, nil
		}

		return decision, nil, nil
	}

	decision, _, wait, err := e.selectDrainMethod(ctx, healthEvent, scope, live)

	return decision, wait, err
}

// recordNothing is the recorder of evaluateStop in Kubernetes mode, where the loop records a stop in its section.
func recordNothing(context.Context, *protos.DrainDecision) error { return nil }

// EvaluateRecordedDrain returns the next step of a Running drain record of Kubernetes mode (ADR-067 step 3). A recorded
// method that the configuration cannot run waits and counts, as in database mode. A built-in drain gets the next
// eviction step of database mode for the scope, or ActionUpdateStatus when no selected pod is left. As in database
// mode, that check can force-delete overdue pods, so call it only after the record exists.
//
// A custom drain gets ActionCreateCR with its scope. The caller checks the custom drain by the name in its record. It
// lists the namespaces of the pods only before a create, as database mode does. event gives the node and
// drainOverrides.force.
func (e *NodeDrainEvaluator) EvaluateRecordedDrain(ctx context.Context, event *protos.HealthEvent,
	decision *protos.DrainDecision) (*DrainActionResult, error) {
	if wait := e.guardRecordedDrainMethod(ctx, event.GetNodeName(), decision); wait != nil {
		return wait, nil
	}

	if decision.GetMethod() != model.DrainMethodCustom {
		return e.evaluateUserNamespaceActions(ctx, model.HealthEventWithStatus{HealthEvent: event}, decision.GetScope())
	}

	return &DrainActionResult{Action: ActionCreateCR, PartialDrainEntity: decision.GetScope(), DrainDecision: decision},
		nil
}
