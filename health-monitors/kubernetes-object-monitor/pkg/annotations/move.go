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

func parseMoves(raw string) (pendingMoves, error) {
	moves := pendingMoves{}
	if raw != "" {
		if err := json.Unmarshal([]byte(raw), &moves); err != nil || moves == nil {
			return nil, errors.New("invalid pending policy matches")
		}
	}

	return moves, nil
}

func loadNodeMatches(node *metav1.PartialObjectMetadata, matches map[string][]Match) error {
	saved, err := parseMatches(node.Annotations[AnnotationKey])
	if err != nil {
		slog.Warn("Failed to load matches from node", "node", node.Name, "error", err)
	}

	for key, target := range saved {
		if target == node.Name {
			matches[key] = append(matches[key], Match{Name: target, UID: node.UID})
		}
	}

	moves, err := parseMoves(node.Annotations[PendingKey])
	if err != nil {
		return fmt.Errorf("read pending moves on %s: %w", node.Name, err)
	}

	for key, targets := range moves {
		for target, uid := range targets {
			if target == "" || uid == "" {
				return fmt.Errorf("invalid pending target on %s", node.Name)
			}

			matches[key] = append(matches[key], Match{Name: target, UID: uid, PendingOn: node.Name})
		}
	}

	return nil
}

// PrepareMove records the intent on the destination. If its annotation budget
// is exhausted, the old node can still retain the obligation to clear it.
func (m *Manager) PrepareMove(
	ctx context.Context, key string, target Match, nodes map[string]Match,
) (Match, error) {
	target.PendingOn = target.Name

	err := m.updateMove(ctx, key, target, target.UID, true)
	if apierrors.IsInvalid(err) {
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

		return m.client.Update(ctx, node, &client.UpdateOptions{FieldManager: "kubernetes-object-monitor"})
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
