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

package evaluator

import (
	"context"
	"errors"
	"time"

	v1 "k8s.io/api/core/v1"

	"github.com/nvidia/nvsentinel/commons/pkg/ruleset"
	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/config"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/informers"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/queue"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

type DrainEvaluator interface {
	// Database-agnostic method
	EvaluateEventWithDatabase(context.Context, model.HealthEventWithStatus, queue.DataStore,
		datastore.HealthEventStore, RecordDrainDecisionFunc) (*DrainActionResult, error)
	// EvaluateFault and EvaluateRecordedDrain serve the NodeStore loop of Kubernetes mode (ADR-067).
	EvaluateFault(ctx context.Context, event *protos.HealthEvent, node *v1.Node, method, ruleSet string,
		joins func(scope *protos.Entity) bool) (*protos.DrainDecision, *DrainActionResult, error)
	EvaluateRecordedDrain(ctx context.Context, event *protos.HealthEvent,
		decision *protos.DrainDecision) (*DrainActionResult, error)
}

// RecordDrainDecisionFunc stores the drain decision that a pass chooses for an event with no
// record. The evaluator calls it before any drain action and returns no action when it fails.
type RecordDrainDecisionFunc func(context.Context, *protos.DrainDecision) error

// ErrDrainDecisionNotRecorded wraps every failure to store a new drain decision.
var ErrDrainDecisionNotRecorded = errors.New("drain decision not recorded")

// ErrQuarantineSessionLookup wraps every failure to read the drain method of the quarantine session.
var ErrQuarantineSessionLookup = errors.New("quarantine session lookup failed")

type NodeDrainEvaluator struct {
	config            config.TomlConfig
	informers         InformersInterface
	customDrainClient CustomDrainClientInterface
	podPolicies       *config.PodPolicyMatcher
	customDrainNodes  *config.CustomDrainNodeMatcher
	stopRules         *ruleset.Evaluator[config.DrainRuleSet]
	methodRules       *ruleset.Evaluator[config.DrainRuleSet]
	// knownRuleSets names every configured rule set, including a disabled one.
	// A recorded BuiltIn rule set outside this set has left the configuration.
	knownRuleSets map[string]struct{}
}

type InformersInterface interface {
	GetNamespacesMatchingPattern(context.Context, string, string, string) ([]string, error)
	CheckIfAllPodsAreEvictedInImmediateMode(context.Context, []string, string, time.Duration,
		*protos.Entity, ...informers.PodFilter) bool
	CheckIfObservedPodsAreEvictedInImmediateMode(context.Context, []string, string, time.Duration,
		*protos.Entity, []*v1.Pod, ...informers.PodFilter) bool
	FindEvictablePodsInNamespaceAndNode(context.Context, string, string, *protos.Entity,
		...informers.PodFilter) ([]*v1.Pod, error)
	GetNode(string) (*v1.Node, error)
	GetLiveNode(context.Context, string) (*v1.Node, error)
	NodeDeleted(context.Context, string) (bool, error)
}

type CustomDrainClientInterface interface {
	DrainsForNode(ctx context.Context, nodeName string) (inProgress bool, completed []string, err error)
	GetCRStatus(ctx context.Context, crName string) (found bool, complete bool, err error)
}

type DrainAction int

const (
	ActionSkip DrainAction = iota
	ActionWait
	ActionCreateCR
	ActionEvictImmediate
	ActionEvictWithTimeout
	ActionCheckCompletion
	ActionMarkAlreadyDrained
	ActionUpdateStatus
	ActionCancel
	ActionStop
)

type DrainActionResult struct {
	Action             DrainAction
	Namespaces         []string
	Timeout            time.Duration
	WaitDelay          time.Duration // For ActionWait
	Status             model.Status  // For ActionUpdateStatus and ActionCancel
	PartialDrainEntity *protos.Entity
	PodFilter          informers.PodFilter
	// DrainDecision is the decision this action records or follows. It is nil when no decision
	// applies, as for a skip, a healthy event, or a wait for the node cache. A covered
	// AlreadyDrained result carries a decision with only Scope set. A nil Scope is a drain of
	// the full node.
	DrainDecision *protos.DrainDecision
	// NodeDeleted marks the cancellation of an event whose node was deleted or has no quarantine
	// annotation. A DrainRequest the event created can no longer complete for the node it was made
	// for, so the cancellation also deletes it and ends the node's drain.
	NodeDeleted bool
	// DrainSucceededFrom lists the node state label values that move to drain-succeeded.
	// It is set for completed drains and DrainOverrides.Skip.
	// Other AlreadyDrained results, such as a healthy event, leave the label as it is.
	DrainSucceededFrom []statemanager.NVSentinelStateLabelValue
	// drainedByOtherCR marks an AlreadyDrained result that comes from the CR of another event.
	// This event records only the drain scope, not a method. A result from the CR of this
	// event still records the method.
	drainedByOtherCR bool
}

var drainActionNames = map[DrainAction]string{
	ActionSkip:               "Skip",
	ActionWait:               "Wait",
	ActionCreateCR:           "CreateCR",
	ActionEvictImmediate:     "EvictImmediate",
	ActionEvictWithTimeout:   "EvictWithTimeout",
	ActionCheckCompletion:    "CheckCompletion",
	ActionMarkAlreadyDrained: "MarkAlreadyDrained",
	ActionUpdateStatus:       "UpdateStatus",
	ActionCancel:             "Cancel",
	ActionStop:               "Stop",
}

func (a DrainAction) String() string {
	if name, ok := drainActionNames[a]; ok {
		return name
	}

	return "Unknown"
}

type namespaces struct {
	immediateEvictionNamespaces  []string
	allowCompletionNamespaces    []string
	deleteAfterTimeoutNamespaces []string
	podFilters                   map[config.EvictMode]informers.PodFilter
}
