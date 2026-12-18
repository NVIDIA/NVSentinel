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

package annotations

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// A pending report may have reached the connector before the monitor stopped.
// It needs a clear on recovery but cannot authorize release of the previous node.
const PendingKey = "nvsentinel.nvidia.com/k8s-object-monitor-pending-matches"

type Match struct {
	Name      string
	UID       types.UID
	PendingOn string
}

type pendingMoves map[string]map[string]types.UID

// Decode each target independently. Startup keeps valid entries alongside the
// error. A writer must never persist that partial view over the original.
func parseMoves(raw string) (pendingMoves, error) {
	moves := pendingMoves{}
	if raw == "" {
		return moves, nil
	}

	var entries map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &entries); err != nil || entries == nil {
		return nil, errors.New("invalid pending policy matches")
	}

	var invalid error

	for key, data := range entries {
		if err := moves.loadTargets(key, data); err != nil {
			invalid = err
		}
	}

	return moves, invalid
}

func (moves pendingMoves) loadTargets(key string, data json.RawMessage) error {
	var targets map[string]json.RawMessage
	if key == "" || json.Unmarshal(data, &targets) != nil || len(targets) == 0 {
		return errors.New("invalid pending policy matches")
	}

	var invalid error

	for target, encoded := range targets {
		var uid types.UID
		if len(validation.IsDNS1123Subdomain(target)) > 0 || json.Unmarshal(encoded, &uid) != nil || uid == "" {
			invalid = errors.New("invalid pending policy target")

			continue
		}

		moves.update(key, Match{Name: target, UID: uid}, true)
	}

	return invalid
}

func loadNodeMatches(node *metav1.PartialObjectMetadata, matches map[string][]Match) {
	saved, err := parseMatches(node.Annotations[AnnotationKey])
	if err != nil {
		slog.Warn("Invalid policy match annotation", "node", node.Name, "key", AnnotationKey)
	}

	for key, target := range saved {
		if key != "" && target == node.Name {
			matches[key] = append(matches[key], Match{Name: target, UID: node.UID})
		}
	}

	loadPendingMatches(node.Name, node.Annotations[PendingKey], matches)
}

func loadPendingMatches(owner, raw string, matches map[string][]Match) {
	moves, err := parseMoves(raw)
	if err != nil {
		slog.Warn("Invalid policy match annotation", "node", owner, "key", PendingKey)
	}

	moves.restore(owner, matches)
}

func (moves pendingMoves) restore(owner string, matches map[string][]Match) {
	for key, targets := range moves {
		for target, uid := range targets {
			matches[key] = append(matches[key], Match{Name: target, UID: uid, PendingOn: owner})
		}
	}
}

// PrepareMove records the intent on the destination. The recovery ConfigMap
// survives deletion of the source when the destination has no annotation space.
func (m *Manager) PrepareMove(
	ctx context.Context, key string, target Match, nodes map[string]Match,
) (Match, error) {
	target.PendingOn = target.Name

	err := m.updateMove(ctx, key, target, target.UID, true)
	if m.recovery.Name != "" && annotationLimit(err) {
		target.PendingOn = recoveryOwner
		return target, m.updateRecovery(ctx, key, target, true)
	}

	// Preserve the previous path for installations without the chart's ConfigMap.
	if m.recovery.Name == "" && apierrors.IsInvalid(err) {
		for _, source := range nodes {
			if source.Name != target.Name && source.PendingOn == "" {
				target.PendingOn = source.Name
				err = m.updateMove(ctx, key, target, source.UID, true)

				break
			}
		}
	}

	return target, err
}

func (m *Manager) FinishMove(ctx context.Context, key string, target Match) error {
	if target.PendingOn == "" {
		return nil
	}

	if target.PendingOn == recoveryOwner {
		return m.updateRecovery(ctx, key, target, false)
	}

	err := m.updateMove(ctx, key, target, "", false)
	if TargetGone(err) {
		return nil
	}

	return err
}

func (m *Manager) updateMove(ctx context.Context, key string, target Match, owner types.UID, add bool) error {
	return retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		node, err := m.LiveTarget(ctx, target.PendingOn)
		if err != nil {
			return err
		}

		if owner != "" && node.UID != owner {
			return ErrTargetChanged
		}

		moves, err := parseMoves(node.Annotations[PendingKey])
		if err != nil {
			return err
		}

		if !moves.update(key, target, add) {
			return nil
		}

		if len(moves) == 0 {
			delete(node.Annotations, PendingKey)
		} else {
			raw, err := json.Marshal(moves)
			if err != nil {
				return fmt.Errorf("marshal pending moves: %w", err)
			}

			if node.Annotations == nil {
				node.Annotations = make(map[string]string)
			}

			node.Annotations[PendingKey] = string(raw)
		}

		return m.client.Update(ctx, node, &client.UpdateOptions{FieldManager: monitorFieldManager})
	})
}

func TargetGone(err error) bool {
	return apierrors.IsNotFound(err) || errors.Is(err, ErrTargetChanged)
}

func (m *Manager) SameTarget(ctx context.Context, match Match) (bool, error) {
	live, err := m.LiveTarget(ctx, match.Name)
	if TargetGone(err) {
		return false, nil
	}

	if err != nil {
		return false, err
	}

	return live.UID == match.UID, nil
}

func (moves pendingMoves) update(key string, target Match, add bool) bool {
	if add {
		if moves[key] == nil {
			moves[key] = make(map[string]types.UID)
		}

		if moves[key][target.Name] == target.UID {
			return false
		}

		moves[key][target.Name] = target.UID

		return true
	}

	if moves[key][target.Name] != target.UID {
		return false
	}

	delete(moves[key], target.Name)

	if len(moves[key]) == 0 {
		delete(moves, key)
	}

	return true
}
