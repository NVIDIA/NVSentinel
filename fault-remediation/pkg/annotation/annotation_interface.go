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
	UpdateRemediationState(ctx context.Context, nodeName string, group string, crName string, actionName string) error
	RecordRemediationAttempt(ctx context.Context, nodeName string, group string) (int, error)
	ClearRemediationState(ctx context.Context, nodeName string) error
	ClearRemediationStateBefore(ctx context.Context, nodeName string, cutoff time.Time) error
	KeepAttemptsForValidation(ctx context.Context, nodeName string) error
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
}
