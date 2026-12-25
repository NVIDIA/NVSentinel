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

// Package annotation provides functionality for managing node remediation state
// through Kubernetes node annotations. It enables tracking of ongoing remediation
// actions across equivalence groups.
package annotation

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	annotationutil "github.com/nvidia/nvsentinel/commons/pkg/annotation"
)

// conflictBackoff is a custom retry backoff for annotation read-modify-write
// operations under concurrent access. The default retry (5 steps, 10ms, no
// exponential increase) is insufficient when multiple goroutines update the
// same node's annotations concurrently.
var conflictBackoff = wait.Backoff{
	Steps:    10,
	Duration: 20 * time.Millisecond,
	Factor:   2.0,
	Jitter:   0.1,
}

// NodeAnnotationManager manages node annotations for tracking remediation state.
type NodeAnnotationManager struct {
	client client.Client
}

// NewNodeAnnotationManager creates a new NodeAnnotationManager.
func NewNodeAnnotationManager(client client.Client) *NodeAnnotationManager {
	return &NodeAnnotationManager{
		client: client,
	}
}

// GetRemediationState retrieves the current remediation state from node annotation
func (m *NodeAnnotationManager) GetRemediationState(
	ctx context.Context,
	nodeName string,
) (*RemediationStateAnnotation, *corev1.Node, error) {
	node := &corev1.Node{}

	err := m.client.Get(ctx, types.NamespacedName{
		Name: nodeName,
	}, node)
	if err != nil {
		return nil, node, fmt.Errorf("failed to get node %s: %w", nodeName, err)
	}
	// TODO: maybe split this up so it's not returning both node and state

	annotationValue, exists := node.Annotations[AnnotationKey]
	if !exists {
		// No annotation means no active remediations
		return &RemediationStateAnnotation{
			EquivalenceGroups: make(map[string]EquivalenceGroupState),
		}, node, nil
	}

	var state RemediationStateAnnotation
	if err = json.Unmarshal([]byte(annotationValue), &state); err != nil {
		slog.ErrorContext(ctx, "Failed to unmarshal annotation", "node", nodeName, "error", err)
		// Return empty state if unmarshal fails
		return &RemediationStateAnnotation{
			EquivalenceGroups: make(map[string]EquivalenceGroupState),
		}, node, nil
	}

	if state.EquivalenceGroups == nil {
		state.EquivalenceGroups = make(map[string]EquivalenceGroupState)
	}

	return &state, node, nil
}

type sessionTimeContextKey struct{}

// WithSessionTime attaches the owning quarantine session's fault timestamp to ctx so
// RecordRemediationAttempt and UpdateRemediationState can bind group entries to it.
func WithSessionTime(ctx context.Context, sessionTime time.Time) context.Context {
	if sessionTime.IsZero() {
		return ctx
	}

	return context.WithValue(ctx, sessionTimeContextKey{}, sessionTime.UTC())
}

// SessionTimeFromContext returns the quarantine session timestamp from ctx, or zero if unset.
func SessionTimeFromContext(ctx context.Context) time.Time {
	if ctx == nil {
		return time.Time{}
	}

	sessionTime, _ := ctx.Value(sessionTimeContextKey{}).(time.Time)

	return sessionTime
}

// UpdateRemediationState updates the node annotation with new remediation state
//
// With a tier, the same write records crName as the maintenance CR of that tier of the fault.
func (m *NodeAnnotationManager) UpdateRemediationState(ctx context.Context, nodeName string,
	group string, crName string, actionName string, tier *EscalationTier) error {
	err := retry.RetryOnConflict(conflictBackoff, func() error {
		// Get current state
		state, node, err := m.GetRemediationState(ctx, nodeName)
		if err != nil {
			slog.WarnContext(ctx, "Failed to get current remediation state", "node", nodeName, "error", err)
			return err
		}

		// Preserve the attempt count: it is owned by RecordRemediationAttempt, which runs
		// before the CR is created so that failed creations are counted too.
		sessionTime := SessionTimeFromContext(ctx)
		if sessionTime.IsZero() {
			sessionTime = state.EquivalenceGroups[group].SessionTime
		}

		// Update state for the group
		state.EquivalenceGroups[group] = EquivalenceGroupState{
			MaintenanceCR: crName,
			CreatedAt:     time.Now().UTC(),
			ActionName:    actionName,
			AttemptCount:  state.EquivalenceGroups[group].AttemptCount,
			SessionTime:   sessionTime,
		}

		if tier != nil {
			setEscalationTier(state, *tier, crName, group)
		}

		// Marshal to JSON
		stateJSON, err := json.Marshal(state)
		if err != nil {
			return err
		}

		updatedNode := node.DeepCopy()
		if updatedNode.Annotations == nil {
			updatedNode.Annotations = map[string]string{}
		}

		updatedNode.Annotations[AnnotationKey] = string(stateJSON)

		if err = m.client.Update(ctx, updatedNode); err != nil {
			return err
		}

		slog.InfoContext(ctx, "Updated remediation state annotation for node",
			"node", nodeName,
			"group", group,
			"crName", crName)

		return nil
	})
	if err != nil {
		return fmt.Errorf("failed to update remediation state for node %s: %w", nodeName, err)
	}

	return nil
}

// RecordRemediationAttempt increments the attempt counter for a group and returns the new
// value. It is called before the maintenance CR is created so that attempts which never
// produce a CR (missing CRD, RBAC denial, rejecting webhook) are still counted and cannot
// loop past the configured cap. The group entry is created if absent; MaintenanceCR and
// ActionName stay empty until UpdateRemediationState records the CR that was created.
func (m *NodeAnnotationManager) RecordRemediationAttempt(ctx context.Context, nodeName string,
	group string) (int, error) {
	attemptCount := 0

	err := retry.RetryOnConflict(conflictBackoff, func() error {
		state, node, err := m.GetRemediationState(ctx, nodeName)
		if err != nil {
			return err
		}

		resumeValidationAttempts(state, node)

		// A missing key yields the zero struct, so this also covers the first attempt.
		groupState := state.EquivalenceGroups[group]
		groupState.AttemptCount++

		if groupState.SessionTime.IsZero() {
			if sessionTime := SessionTimeFromContext(ctx); !sessionTime.IsZero() {
				groupState.SessionTime = sessionTime
			} else {
				groupState.SessionTime = time.Now().UTC()
			}
		}

		attemptCount = groupState.AttemptCount
		state.EquivalenceGroups[group] = groupState

		stateJSON, err := json.Marshal(state)
		if err != nil {
			return err
		}

		updatedNode := node.DeepCopy()
		if updatedNode.Annotations == nil {
			updatedNode.Annotations = map[string]string{}
		}

		updatedNode.Annotations[AnnotationKey] = string(stateJSON)

		if err = m.client.Update(ctx, updatedNode); err != nil {
			return err
		}

		slog.InfoContext(ctx, "Recorded remediation attempt for node",
			"node", nodeName,
			"group", group,
			"attemptCount", attemptCount)

		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("failed to record remediation attempt for node %s: %w", nodeName, err)
	}

	return attemptCount, nil
}

// ClearRemediationState removes the remediation state annotation from a node
func (m *NodeAnnotationManager) ClearRemediationState(ctx context.Context, nodeName string) error {
	err := retry.RetryOnConflict(conflictBackoff, func() error {
		node := &corev1.Node{}

		if err := m.client.Get(ctx, types.NamespacedName{
			Name: nodeName,
		}, node); err != nil {
			return err
		}

		return m.removeStateAnnotation(ctx, node)
	})
	if err != nil {
		return fmt.Errorf("failed to clear remediation state for node %s: %w", nodeName, err)
	}

	return nil
}

// ClearRemediationStateBefore removes equivalence group entries belonging to a session at or
// before cutoff, preserving any entries created after cutoff for a newer quarantine session.
func (m *NodeAnnotationManager) ClearRemediationStateBefore(
	ctx context.Context,
	nodeName string,
	cutoff time.Time,
) error {
	return m.clearRemediationStateBefore(ctx, nodeName, cutoff, false)
}

// KeepAttemptsForValidationBefore removes equivalence group entries at or before cutoff while
// preserving their attempt counts in ValidationAttempts if a ValidationRequest still holds the node.
func (m *NodeAnnotationManager) KeepAttemptsForValidationBefore(
	ctx context.Context,
	nodeName string,
	cutoff time.Time,
) error {
	return m.clearRemediationStateBefore(ctx, nodeName, cutoff, true)
}

func (m *NodeAnnotationManager) clearRemediationStateBefore(
	ctx context.Context,
	nodeName string,
	cutoff time.Time,
	keepForValidation bool,
) error {
	if cutoff.IsZero() {
		if keepForValidation {
			return m.KeepAttemptsForValidation(ctx, nodeName)
		}

		return m.ClearRemediationState(ctx, nodeName)
	}

	err := retry.RetryOnConflict(conflictBackoff, func() error {
		state, node, err := m.GetRemediationState(ctx, nodeName)
		if err != nil {
			return err
		}

		var validationSession []string
		if keepForValidation {
			validationSession = validationSessionRequests(node)
		}

		if !hasRemediationAnnotation(node) || !removeGroupsAtOrBefore(state, cutoff, validationSession) {
			return nil
		}

		return m.persistRemediationStateUpdate(ctx, nodeName, node, state, cutoff)
	})
	if err != nil {
		return fmt.Errorf("failed to clear remediation state before %s for node %s: %w", cutoff, nodeName, err)
	}

	return nil
}

func hasRemediationAnnotation(node *corev1.Node) bool {
	if node == nil || node.Annotations == nil {
		return false
	}

	_, exists := node.Annotations[AnnotationKey]

	return exists
}

// EffectiveSessionTime returns the group's SessionTime when set, falling back to CreatedAt
// for entries written before SessionTime was introduced.
func EffectiveSessionTime(groupState EquivalenceGroupState) time.Time {
	if !groupState.SessionTime.IsZero() {
		return groupState.SessionTime
	}

	return groupState.CreatedAt
}

func removeGroupsAtOrBefore(
	state *RemediationStateAnnotation,
	cutoff time.Time,
	validationSession []string,
) bool {
	removed := false

	for group, groupState := range state.EquivalenceGroups {
		sessionTime := EffectiveSessionTime(groupState)
		isLegacyCounterOnly := sessionTime.IsZero() && groupState.MaintenanceCR == ""

		if !isLegacyCounterOnly && (sessionTime.IsZero() || sessionTime.After(cutoff)) {
			continue
		}

		if len(validationSession) > 0 && groupState.AttemptCount > 0 {
			if state.ValidationAttempts == nil {
				state.ValidationAttempts = make(map[string]int)
			}

			state.ValidationAttempts[group] = max(state.ValidationAttempts[group], groupState.AttemptCount)
			state.ValidationRequests = validationSession
		}

		delete(state.EquivalenceGroups, group)

		removed = true
	}

	return removed
}

func (m *NodeAnnotationManager) persistRemediationStateUpdate(
	ctx context.Context,
	nodeName string,
	node *corev1.Node,
	state *RemediationStateAnnotation,
	cutoff time.Time,
) error {
	updatedNode := node.DeepCopy()

	if len(state.EquivalenceGroups) == 0 && len(state.ValidationAttempts) == 0 {
		delete(updatedNode.Annotations, AnnotationKey)
	} else {
		stateJSON, err := json.Marshal(state)
		if err != nil {
			return err
		}

		updatedNode.Annotations[AnnotationKey] = string(stateJSON)
	}

	if err := m.client.Update(ctx, updatedNode); err != nil {
		return err
	}

	slog.InfoContext(ctx, "Cleared remediation state entries at or before cutoff for node",
		"node", nodeName, "cutoff", cutoff)

	return nil
}

// removeStateAnnotation drops the remediation state from the Node, which ends its quarantine session.
func (m *NodeAnnotationManager) removeStateAnnotation(ctx context.Context, node *corev1.Node) error {
	if node.Annotations == nil {
		return nil
	}

	updatedNode := node.DeepCopy()
	delete(updatedNode.Annotations, AnnotationKey)

	if err := m.client.Update(ctx, updatedNode); err != nil {
		return err
	}

	slog.InfoContext(ctx, "Cleared remediation state annotation for node", "node", node.Name)

	return nil
}

// KeepAttemptsForValidation ends the quarantine session like ClearRemediationState, but keeps the
// attempt counts bound to the ValidationRequests that hold the node at this point: fault-quarantine
// also ends the session when it hands the node to post-remediation validation, and the node stays
// out of service until validation releases it. resumeValidationAttempts decides at the next fault
// whether the counts carry over. With no request in the session, the state is cleared as before.
func (m *NodeAnnotationManager) KeepAttemptsForValidation(ctx context.Context, nodeName string) error {
	err := retry.RetryOnConflict(conflictBackoff, func() error {
		state, node, err := m.GetRemediationState(ctx, nodeName)
		if err != nil {
			return err
		}

		session := validationSessionRequests(node)
		if len(session) == 0 {
			return m.removeStateAnnotation(ctx, node)
		}

		// Without new attempts, keep the counts bound to the requests of the earlier hand-off,
		// so a later, independent validation does not take them over. The escalations end with the session.
		if !state.hasSession() {
			return nil
		}

		state.ValidationAttempts = make(map[string]int)
		state.ValidationRequests = session

		for group, groupState := range state.EquivalenceGroups {
			if groupState.AttemptCount > 0 {
				state.ValidationAttempts[group] = groupState.AttemptCount
			}
		}

		updatedNode := node.DeepCopy()

		if len(state.ValidationAttempts) == 0 {
			delete(updatedNode.Annotations, AnnotationKey)
		} else {
			stateJSON, err := json.Marshal(RemediationStateAnnotation{
				EquivalenceGroups:  map[string]EquivalenceGroupState{},
				ValidationAttempts: state.ValidationAttempts,
				ValidationRequests: state.ValidationRequests,
			})
			if err != nil {
				return err
			}

			updatedNode.Annotations[AnnotationKey] = string(stateJSON)
		}

		if err := m.client.Update(ctx, updatedNode); err != nil {
			return err
		}

		slog.InfoContext(ctx, "Kept remediation attempts for post-remediation validation",
			"node", nodeName,
			"attempts", state.ValidationAttempts)

		return nil
	})
	if err != nil {
		return fmt.Errorf("failed to keep remediation attempts for node %s: %w", nodeName, err)
	}

	return nil
}

// PrepareRemediationAttempt resolves the counts kept by KeepAttemptsForValidation before the cap is
// checked, and returns the resulting state. The decision is persisted, so the Node's
// resourceVersion rejects a decision made from a stale cache, and a quarantine that resumed the
// counts stays capped when validation finishes later.
func (m *NodeAnnotationManager) PrepareRemediationAttempt(ctx context.Context,
	nodeName string) (*RemediationStateAnnotation, error) {
	var state *RemediationStateAnnotation

	err := retry.RetryOnConflict(conflictBackoff, func() error {
		var (
			node *corev1.Node
			err  error
		)

		state, node, err = m.GetRemediationState(ctx, nodeName)
		if err != nil || len(state.ValidationAttempts) == 0 {
			return err
		}

		resumeValidationAttempts(state, node)

		updatedNode := node.DeepCopy()

		if state.empty() {
			delete(updatedNode.Annotations, AnnotationKey)
		} else {
			stateJSON, err := json.Marshal(state)
			if err != nil {
				return err
			}

			updatedNode.Annotations[AnnotationKey] = string(stateJSON)
		}

		return m.client.Update(ctx, updatedNode)
	})
	if err != nil {
		return nil, fmt.Errorf("failed to prepare remediation attempt for node %s: %w", nodeName, err)
	}

	return state, nil
}

// resumeValidationAttempts moves the counts kept by KeepAttemptsForValidation back into the
// session while validation still holds the node for the same hand-off: one of the requests
// recorded at the hand-off is still in the node's validation session. Otherwise validation has
// released the node, and the counts are dropped.
func resumeValidationAttempts(state *RemediationStateAnnotation, node *corev1.Node) {
	if len(state.ValidationAttempts) == 0 {
		return
	}

	session := validationSessionRequests(node)
	held := slices.ContainsFunc(state.ValidationRequests, func(name string) bool {
		return slices.Contains(session, name)
	})

	if held {
		for group, count := range state.ValidationAttempts {
			groupState := state.EquivalenceGroups[group]
			groupState.AttemptCount = max(groupState.AttemptCount, count)

			if EffectiveSessionTime(groupState).IsZero() {
				groupState.SessionTime = time.Now().UTC()
			}

			state.EquivalenceGroups[group] = groupState
		}
	}

	state.ValidationAttempts = nil
	state.ValidationRequests = nil
}

// validationSessionRequests returns the names of the ValidationRequests that hold the node.
func validationSessionRequests(node *corev1.Node) []string {
	entries, err := annotationutil.ParseValidationSession(node.Annotations[annotationutil.ValidationSessionKey])
	if err != nil {
		slog.Warn("Cannot read validation session; treating the node as released by validation",
			"node", node.Name, "error", err)

		return nil
	}

	var names []string

	for _, entry := range entries {
		if entry.Name != "" {
			names = append(names, entry.Name)
		}
	}

	return names
}

// endGroupSessions clears the CR reference of each named group while keeping its attempt
// budget, and drops groups that never recorded an attempt.
func endGroupSessions(state *RemediationStateAnnotation, groups []string) {
	for _, group := range groups {
		groupState, exists := state.EquivalenceGroups[group]
		if !exists {
			continue
		}

		if groupState.AttemptCount == 0 {
			delete(state.EquivalenceGroups, group)
			continue
		}

		sessionTime := EffectiveSessionTime(groupState)
		if sessionTime.IsZero() {
			sessionTime = time.Now().UTC()
		}

		state.EquivalenceGroups[group] = EquivalenceGroupState{
			AttemptCount: groupState.AttemptCount,
			SessionTime:  sessionTime,
		}
	}
}

// RemoveGroupsFromState ends the remediation session for multiple groups in a single atomic
// read-modify-write operation. This avoids the race condition that occurs when removing groups
// one at a time in a loop.
//
// The CR reference is dropped so a new remediation may start, but AttemptCount is carried over:
// groups are removed precisely when their CR failed or vanished, which is the case the attempt
// cap exists to stop. Deleting the count here would reset the budget on every failure and the
// cap could never be reached. The count is cleared when the node returns to service.
func (m *NodeAnnotationManager) RemoveGroupsFromState(ctx context.Context, nodeName string, groups []string) error {
	err := retry.RetryOnConflict(conflictBackoff, func() error {
		state, node, err := m.GetRemediationState(ctx, nodeName)
		if err != nil {
			return err
		}

		// Drop the CR reference but keep the attempt budget for this session.
		endGroupSessions(state, groups)

		// If nothing remains, clear the entire annotation
		if state.empty() {
			updatedNode := node.DeepCopy()
			if updatedNode.Annotations != nil {
				delete(updatedNode.Annotations, AnnotationKey)
			}

			if err = m.client.Update(ctx, updatedNode); err != nil {
				return err
			}

			slog.InfoContext(ctx, "Cleared remediation state annotation for node", "node", nodeName)

			return nil
		}

		stateJSON, err := json.Marshal(state)
		if err != nil {
			return err
		}

		updatedNode := node.DeepCopy()
		if updatedNode.Annotations == nil {
			updatedNode.Annotations = map[string]string{}
		}

		updatedNode.Annotations[AnnotationKey] = string(stateJSON)

		if err = m.client.Update(ctx, updatedNode); err != nil {
			return err
		}

		slog.InfoContext(ctx, "Removed groups from remediation state for node", "node", nodeName, "groups", groups)

		return nil
	})
	if err != nil {
		return fmt.Errorf("failed to remove groups from remediation state for node %s: %w", nodeName, err)
	}

	return nil
}

// setEscalationTier records the tier as the current tier of its fault, with crName as its maintenance CR and group as
// the equivalence group of the CR. It replaces the pending request of the fault.
func setEscalationTier(state *RemediationStateAnnotation, tier EscalationTier, crName, group string) {
	if state.Escalations == nil {
		state.Escalations = make(map[string]EscalationState)
	}

	state.Escalations[tier.Key] = state.Escalations[tier.Key].WithRequest(tier.Ladder,
		EscalationRequest{Tier: tier.Tier, Request: crName, Group: group})
}

// RecordEscalationTier records the tier as the current tier of its fault, with crName as its maintenance CR and group
// as the equivalence group of the CR. A CONTACT_SUPPORT tier has no CR, and crName is empty.
func (m *NodeAnnotationManager) RecordEscalationTier(ctx context.Context, nodeName string, tier EscalationTier,
	crName, group string) error {
	err := m.updateState(ctx, nodeName, func(state *RemediationStateAnnotation) bool {
		setEscalationTier(state, tier, crName, group)
		return true
	})
	if err != nil {
		return fmt.Errorf("failed to record escalation tier %d of node %s: %w", tier.Tier, nodeName, err)
	}

	slog.InfoContext(ctx, "Recorded escalation tier", "node", nodeName, "fault", tier.Key, "tier", tier.Tier,
		"action", tier.Action(), "crName", crName)

	return nil
}

// RecordPendingRequest records crName as the pending request of the fault of the tier, before the CR is created.
func (m *NodeAnnotationManager) RecordPendingRequest(ctx context.Context, nodeName string, tier EscalationTier,
	crName, group string) error {
	err := m.updateState(ctx, nodeName, func(state *RemediationStateAnnotation) bool {
		escalation, ok := state.Escalations[tier.Key]
		if !ok {
			return false
		}

		escalation.Pending = &EscalationRequest{Tier: tier.Tier, Request: crName, Group: group}
		state.Escalations[tier.Key] = escalation

		return true
	})
	if err != nil {
		return fmt.Errorf("failed to record the pending request of escalation tier %d of node %s: %w", tier.Tier,
			nodeName, err)
	}

	return nil
}

// EndEscalation records that the ladder of the fault with the key ended.
func (m *NodeAnnotationManager) EndEscalation(ctx context.Context, nodeName string, key string) error {
	err := m.updateState(ctx, nodeName, func(state *RemediationStateAnnotation) bool {
		escalation, ok := state.Escalations[key]
		if !ok || escalation.Ended {
			return false
		}

		escalation.Ended = true
		state.Escalations[key] = escalation

		return true
	})
	if err != nil {
		return fmt.Errorf("failed to end an escalation of node %s: %w", nodeName, err)
	}

	return nil
}

// ClearEscalation removes the escalation of the fault with the key.
func (m *NodeAnnotationManager) ClearEscalation(ctx context.Context, nodeName string, key string) error {
	err := m.updateState(ctx, nodeName, func(state *RemediationStateAnnotation) bool {
		if _, ok := state.Escalations[key]; !ok {
			return false
		}

		delete(state.Escalations, key)

		return true
	})
	if err != nil {
		return fmt.Errorf("failed to clear an escalation of node %s: %w", nodeName, err)
	}

	slog.InfoContext(ctx, "Cleared escalation", "node", nodeName, "fault", key)

	return nil
}

// updateState applies change to the state of the node and writes it, unless change reports no change. A state that
// holds nothing removes the annotation.
func (m *NodeAnnotationManager) updateState(ctx context.Context, nodeName string,
	change func(*RemediationStateAnnotation) bool) error {
	return retry.RetryOnConflict(conflictBackoff, func() error {
		state, node, err := m.GetRemediationState(ctx, nodeName)
		if err != nil {
			return err
		}

		if !change(state) {
			return nil
		}

		updatedNode := node.DeepCopy()
		if updatedNode.Annotations == nil {
			updatedNode.Annotations = map[string]string{}
		}

		if state.empty() {
			delete(updatedNode.Annotations, AnnotationKey)
		} else {
			stateJSON, err := json.Marshal(state)
			if err != nil {
				return err
			}

			updatedNode.Annotations[AnnotationKey] = string(stateJSON)
		}

		return m.client.Update(ctx, updatedNode)
	})
}
