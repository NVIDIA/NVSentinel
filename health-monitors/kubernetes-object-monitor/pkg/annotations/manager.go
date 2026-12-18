// Copyright (c) 2025, NVIDIA CORPORATION.  All rights reserved.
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

package annotations

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	monitorFieldManager = "kubernetes-object-monitor"
	AnnotationKey       = "nvsentinel.nvidia.com/k8s-object-monitor-policy-matches"

	// loadPageSize is the number of nodes in each page of the startup load.
	loadPageSize = 500
)

type PolicyMatchState map[string]string

// ErrTargetChanged means that the node selected before publication is gone or terminating.
var ErrTargetChanged = errors.New("target node changed")

type Manager struct {
	client   client.Client
	live     client.Reader
	recovery client.ObjectKey
}

func NewManager(c client.Client) *Manager {
	return NewManagerWithReader(c, c)
}

// NewManagerWithReader uses an uncached reader for a change of node association.
func NewManagerWithReader(c client.Client, live client.Reader) *Manager {
	return &Manager{client: c, live: live}
}

// LiveTarget returns the node that can receive a replacement match.
func (m *Manager) LiveTarget(ctx context.Context, nodeName string) (*v1.Node, error) {
	node, err := m.liveNode(ctx, nodeName)
	if err != nil {
		return nil, err
	}

	if _, err := checkedMatches(node); err != nil {
		return nil, err
	}

	return node, nil
}

func (m *Manager) liveNode(ctx context.Context, nodeName string) (*v1.Node, error) {
	node := &v1.Node{}
	if err := m.live.Get(ctx, client.ObjectKey{Name: nodeName}, node); err != nil {
		return nil, fmt.Errorf("read target node %s: %w", nodeName, err)
	}

	if !node.DeletionTimestamp.IsZero() {
		return nil, fmt.Errorf("node %s is terminating: %w", nodeName, ErrTargetChanged)
	}

	return node, nil
}

func (m *Manager) AddMatch(ctx context.Context, nodeName, stateKey, targetNode string) error {
	return m.AddMatchForUID(ctx, nodeName, stateKey, targetNode, "")
}

// AddMatchForUID checks the target UID on every attempt. An empty UID preserves
// the usual handling of a node deleted before its annotation update.
func (m *Manager) AddMatchForUID(
	ctx context.Context, nodeName, stateKey, targetNode string, uid types.UID,
) error {
	slog.Debug("Adding match state to annotation", "node", nodeName, "stateKey", stateKey, "targetNode", targetNode)

	return m.updateAnnotation(ctx, nodeName, uid, func(state PolicyMatchState) (PolicyMatchState, bool) {
		if _, exists := state[stateKey]; exists {
			return state, false
		}

		state[stateKey] = targetNode

		return state, true
	})
}

func (m *Manager) RemoveMatch(ctx context.Context, nodeName, stateKey string) error {
	slog.Debug("Removing match state from annotation", "node", nodeName, "stateKey", stateKey)

	return m.RemoveMatchForUID(ctx, nodeName, stateKey, "")
}

func (m *Manager) RemoveMatchForUID(ctx context.Context, nodeName, stateKey string, uid types.UID) error {
	err := m.updateAnnotation(ctx, nodeName, uid, func(state PolicyMatchState) (PolicyMatchState, bool) {
		if _, exists := state[stateKey]; !exists {
			return state, false
		}

		delete(state, stateKey)

		return state, true
	})
	if apierrors.IsNotFound(err) || errors.Is(err, ErrTargetChanged) {
		return nil
	}

	return err
}

func (m *Manager) GetMatches(ctx context.Context, nodeName string) (PolicyMatchState, error) {
	node := &v1.Node{}
	if err := m.client.Get(ctx, types.NamespacedName{Name: nodeName}, node); err != nil {
		if apierrors.IsNotFound(err) {
			return make(PolicyMatchState), nil
		}

		return make(PolicyMatchState), fmt.Errorf("failed to get node: %w", err)
	}

	return parseMatches(node.Annotations[AnnotationKey])
}

// LoadAllMatches returns the last node seen per resource for single-target callers.
// Use LoadMatchesByResource to retain pending recoveries after a node change.
func (m *Manager) LoadAllMatches(ctx context.Context, reader client.Reader) (map[string]string, error) {
	matches, err := m.LoadMatchesByResource(ctx, reader)
	if err != nil {
		return nil, err
	}

	result := make(map[string]string, len(matches))
	for key, nodes := range matches {
		for _, node := range nodes {
			if node.PendingOn == "" {
				result[key] = node.Name
			}
		}
	}

	return result, nil
}

// LoadMatchesByResource reads the match state from each node before the cache
// starts. Use the uncached reader. Read only node metadata, one page at a time.
func (m *Manager) LoadMatchesByResource(ctx context.Context, reader client.Reader) (map[string][]Match, error) {
	allMatches := make(map[string][]Match)
	continueToken := ""

	for {
		nodeList := &metav1.PartialObjectMetadataList{}
		nodeList.SetGroupVersionKind(v1.SchemeGroupVersion.WithKind("NodeList"))

		if err := reader.List(ctx, nodeList, client.Limit(loadPageSize), client.Continue(continueToken)); err != nil {
			return nil, fmt.Errorf("failed to list nodes: %w", err)
		}

		for i := range nodeList.Items {
			loadNodeMatches(&nodeList.Items[i], allMatches)
		}

		continueToken = nodeList.GetContinue()
		if continueToken == "" {
			if err := m.loadRecovery(ctx, allMatches); err != nil {
				return nil, err
			}

			return allMatches, nil
		}
	}
}

func parseMatches(annotationStr string) (PolicyMatchState, error) {
	if annotationStr == "" {
		return make(PolicyMatchState), nil
	}

	var state PolicyMatchState
	if err := json.Unmarshal([]byte(annotationStr), &state); err != nil || state == nil {
		return state, errors.New("invalid policy matches")
	}

	for key, name := range state {
		if key == "" || name == "" {
			return state, errors.New("invalid policy match")
		}
	}

	return state, nil
}

// A damaged marker can hide an unconfirmed report or clear. Recheck the live
// annotations before relying on a restored match or writing either annotation.
func checkedMatches(node *v1.Node) (PolicyMatchState, error) {
	state, err := parseMatches(node.Annotations[AnnotationKey])
	if err != nil {
		return nil, fmt.Errorf("node %s has invalid annotation %s", node.Name, AnnotationKey)
	}

	if _, err := parseMoves(node.Annotations[PendingKey]); err != nil {
		return nil, fmt.Errorf("node %s has invalid annotation %s", node.Name, PendingKey)
	}

	return state, nil
}

func (m *Manager) nodeForUpdate(ctx context.Context, nodeName string, uid types.UID) (*v1.Node, error) {
	if uid != "" {
		node, err := m.liveNode(ctx, nodeName)
		if err != nil {
			return nil, err
		}

		if node.UID != uid {
			return nil, fmt.Errorf("node %s was replaced: %w", nodeName, ErrTargetChanged)
		}

		return node, nil
	}

	node := &v1.Node{}
	if err := m.client.Get(ctx, types.NamespacedName{Name: nodeName}, node); err != nil {
		if apierrors.IsNotFound(err) {
			slog.Warn("Node not found, assuming deleted", "node", nodeName)
			return nil, nil
		}

		return nil, fmt.Errorf("failed to get node: %w", err)
	}

	return node, nil
}

func (m *Manager) updateAnnotation(ctx context.Context,
	nodeName string, uid types.UID,
	updateFn func(PolicyMatchState) (PolicyMatchState, bool),
) error {
	slog.Debug("Updating annotation", "node", nodeName)

	return retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		node, err := m.nodeForUpdate(ctx, nodeName, uid)
		if err != nil || node == nil {
			return err
		}

		if node.Annotations == nil {
			node.Annotations = make(map[string]string)
		}

		state, err := checkedMatches(node)
		if err != nil {
			return err
		}

		updatedState, changed := updateFn(state)
		if !changed {
			return nil
		}

		if len(updatedState) == 0 {
			delete(node.Annotations, AnnotationKey)
		} else {
			annotationBytes, err := json.Marshal(updatedState)
			if err != nil {
				return fmt.Errorf("failed to marshal state: %w", err)
			}

			node.Annotations[AnnotationKey] = string(annotationBytes)
		}

		return m.client.Update(ctx, node, &client.UpdateOptions{
			FieldManager: monitorFieldManager,
		})
	})
}
