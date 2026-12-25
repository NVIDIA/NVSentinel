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

package annotation

import (
	"context"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
)

const (
	// AnnotationKey is the key for the node annotation that tracks remediation state
	AnnotationKey = "latestFaultRemediationState"
)

// NodeAnnotationManagerInterface defines the interface for managing node annotations
type NodeAnnotationManagerInterface interface {
	GetRemediationState(ctx context.Context, nodeName string) (*RemediationStateAnnotation, *corev1.Node, error)
	UpdateRemediationState(ctx context.Context, nodeName string, group string, crName string, actionName string,
		tier *EscalationTier) error
	RecordEscalationTier(ctx context.Context, nodeName string, tier EscalationTier, crName, group string) error
	RecordPendingRequest(ctx context.Context, nodeName string, tier EscalationTier, crName, group string) error
	EndEscalation(ctx context.Context, nodeName string, key string) error
	ClearEscalation(ctx context.Context, nodeName string, key string) error
	RecordRemediationAttempt(ctx context.Context, nodeName string, group string) (int, error)
	ClearRemediationState(ctx context.Context, nodeName string) error
	ClearRemediationStateBefore(ctx context.Context, nodeName string, cutoff time.Time) error
	KeepAttemptsForValidation(ctx context.Context, nodeName string) error
	KeepAttemptsForValidationBefore(ctx context.Context, nodeName string, cutoff time.Time) error
	PrepareRemediationAttempt(ctx context.Context, nodeName string) (*RemediationStateAnnotation, error)
	RemoveGroupsFromState(ctx context.Context, nodeName string, groups []string) error
}

// RemediationStateAnnotation represents the structure of the node annotation
type RemediationStateAnnotation struct {
	EquivalenceGroups map[string]EquivalenceGroupState `json:"equivalenceGroups"`

	// ValidationAttempts holds the attempt counts of a quarantine session that ended by handing
	// the node to post-remediation validation. See KeepAttemptsForValidation.
	ValidationAttempts map[string]int `json:"validationAttempts,omitempty"`
	// ValidationRequests names the ValidationRequests in the node's validation session at the
	// hand-off. The counts continue only while one of them is still in the session.
	ValidationRequests []string `json:"validationRequests,omitempty"`

	// Escalations holds the escalation of each fault along its ladder (ADR-083), keyed by the key of the fault.
	Escalations map[string]EscalationState `json:"escalations,omitempty"`
}

// hasSession reports whether the state holds the CR of a group or the escalation of a fault.
func (s *RemediationStateAnnotation) hasSession() bool {
	return len(s.EquivalenceGroups) > 0 || len(s.Escalations) > 0
}

// empty reports whether the state holds nothing, so that the annotation can be removed.
func (s *RemediationStateAnnotation) empty() bool {
	return len(s.EquivalenceGroups) == 0 && len(s.ValidationAttempts) == 0 && len(s.Escalations) == 0
}

// EscalationState is the escalation of one fault along its ladder.
type EscalationState struct {
	// Ladder is the tiers that fault-remediation runs, after it dropped the tiers it cannot run. fault-remediation
	// reads it once, from the event of the first tier, so a later event with another ladder does not change it.
	Ladder []string `json:"ladder"`

	// Tier is the current tier, from 1.
	Tier int `json:"tier"`

	// Requests are the maintenance CRs of the tiers, in order. The entry of a CONTACT_SUPPORT tier is empty.
	Requests []string `json:"requests,omitempty"`

	// Group is the equivalence group of the CR of the current tier. The CR is read with this group, not with a group
	// computed again from a later event, which can list the entities of the fault in another order.
	Group string `json:"group,omitempty"`

	// Ended is true when the ladder ended: its last tier failed, or it reached CONTACT_SUPPORT. The fault then stays
	// remediation-failed until a healthy event clears it, or until a deleted ExternalRemediationRequest starts its tier
	// again.
	Ended bool `json:"ended,omitempty"`

	// Pending is the CR of the next request of the ladder, recorded before the CR is created. Until the record of
	// the tier replaces it, the CR can exist although the tier above does not name it: the write of the record
	// failed after the CR was created.
	Pending *EscalationRequest `json:"pending,omitempty"`
}

// EscalationRequest is a maintenance CR of a tier of a ladder.
type EscalationRequest struct {
	// Tier is the tier of the CR, from 1.
	Tier int `json:"tier"`

	// Request is the name of the CR.
	Request string `json:"request"`

	// Group is the equivalence group of the CR.
	Group string `json:"group,omitempty"`
}

// WithRequest returns the state with the request as the CR of the current tier. It keeps the ladder of the state
// when the state has one.
func (s EscalationState) WithRequest(ladder []string, request EscalationRequest) EscalationState {
	if s.Tier == 0 {
		s.Ladder = slices.Clone(ladder)
	}

	s.Tier = request.Tier
	s.Requests = slices.Clone(s.Requests)

	for len(s.Requests) < request.Tier {
		s.Requests = append(s.Requests, "")
	}

	s.Requests[request.Tier-1] = request.Request
	s.Group = request.Group
	s.Pending = nil
	// A new request means that the ladder runs again, for example after a failed external request was deleted.
	s.Ended = false

	return s
}

// Action returns the action of the current tier.
func (s EscalationState) Action() string {
	return s.Ladder[s.Tier-1]
}

// Request returns the maintenance CR of the current tier, empty when the tier has none.
func (s EscalationState) Request() string {
	if s.Tier > len(s.Requests) {
		return ""
	}

	return s.Requests[s.Tier-1]
}

// EscalationTier is a tier of a fault that fault-remediation starts.
type EscalationTier struct {
	// Key is the key of the fault.
	Key string

	// Ladder is the ladder of the fault, after the tiers that fault-remediation cannot run were dropped.
	Ladder []string

	// Tier is the tier, from 1.
	Tier int

	// Follows is the maintenance CR of the tier before this request, or of the same tier when the tier runs again. It
	// is empty for the first request of the first tier. The CR of the request is named after it, so every health event
	// that reaches the same step of the ladder gives the CR the same name.
	Follows string
}

// Action returns the action of the tier.
func (t EscalationTier) Action() string {
	return t.Ladder[t.Tier-1]
}

// EquivalenceGroupState represents the state of a single equivalence group
type EquivalenceGroupState struct {
	MaintenanceCR string    `json:"maintenanceCR"`
	CreatedAt     time.Time `json:"createdAt"`

	// Action that created the CR (e.g., "RESTART_BM")
	// Required to look up the corresponding MaintenanceResource from the TomlConfig
	ActionName string `json:"actionName"`

	// AttemptCount tracks how many remediation attempts have been made for this equivalence
	// group in the current quarantine session. It is persisted in the node annotation so it
	// survives pod restarts, and is cleared when the node returns to service.
	AttemptCount int `json:"attemptCount,omitempty"`

	// SessionTime records the owning quarantine session's fault timestamp (or attempt time)
	// so cancellation cleanup can distinguish ended sessions from newer ones even for
	// counter-only entries or CRs recorded after the cancellation event.
	SessionTime time.Time `json:"sessionTime,omitempty"`
}
