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

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	recoveryOwner = "/configmap" // A slash cannot appear in a Node name.
	recoveryKey   = "pending.json"
)

// SetRecoveryConfigMap enables the chart's dedicated overflow store. Configure it
// before loading matches. Older deployments do not grant access to a ConfigMap.
func (m *Manager) SetRecoveryConfigMap(key client.ObjectKey) error {
	if key.Name == "" || key.Namespace == "" {
		return errors.New("recovery ConfigMap requires both a namespace and a name")
	}

	m.recovery = key

	return nil
}

// RecoveryEnabled identifies installations that can persist a first report even on a full Node.
func (m *Manager) RecoveryEnabled() bool {
	return m != nil && m.recovery.Name != ""
}

func annotationLimit(err error) bool {
	cause, found := apierrors.StatusCause(err, metav1.CauseTypeTooLong)
	return found && cause.Field == "metadata.annotations"
}

func (m *Manager) recoveryMap(ctx context.Context) (*v1.ConfigMap, error) {
	cm := new(v1.ConfigMap)
	if err := m.live.Get(ctx, m.recovery, cm); err != nil {
		return nil, fmt.Errorf("read recovery ConfigMap %s: %w", m.recovery, err)
	}

	if !cm.DeletionTimestamp.IsZero() {
		return nil, fmt.Errorf("recovery ConfigMap %s is terminating", m.recovery)
	}

	return cm, nil
}

func (m *Manager) loadRecovery(ctx context.Context, matches map[string][]Match) error {
	if m.recovery.Name == "" {
		return nil
	}

	cm, err := m.recoveryMap(ctx)
	if err != nil {
		return err
	}

	moves, err := parseMoves(cm.Data[recoveryKey])
	if err != nil {
		slog.Warn("Invalid pending matches in recovery ConfigMap", "configMap", m.recovery, "key", recoveryKey)
	}

	// A previous Node's intent must not hide a live match. Resolve collisions
	// with a fresh read because the Node list and ConfigMap are separate reads.
	for key, targets := range moves {
		for _, saved := range matches[key] {
			uid := targets[saved.Name]
			if uid == "" || saved.UID == uid {
				continue
			}

			if err := m.discardReplaced(ctx, key, Match{Name: saved.Name, UID: uid}, moves); err != nil {
				return err
			}
		}
	}

	moves.restore(recoveryOwner, matches)

	return nil
}

func (m *Manager) discardReplaced(ctx context.Context, key string, pending Match, moves pendingMoves) error {
	node, err := m.liveNode(ctx, pending.Name)
	if err != nil && !TargetGone(err) {
		return err
	}

	if err == nil && node.UID == pending.UID {
		return nil
	}

	moves.update(key, pending, false)

	// A malformed sibling prevents a safe rewrite. Leave the original bytes for repair.
	if err := m.updateRecovery(ctx, key, pending, false); err != nil {
		slog.Warn("Could not prune stale recovery intent", "configMap", m.recovery, "node", pending.Name)
	}

	return nil
}

// Only an intent that did not fit on the target goes here. A write failure
// leaves the previous match in place and prevents an untracked publication.
func (m *Manager) updateRecovery(ctx context.Context, key string, target Match, add bool) error {
	err := retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		cm, err := m.recoveryMap(ctx)
		if err != nil {
			return err
		}

		moves, err := parseMoves(cm.Data[recoveryKey])
		if err != nil {
			return err
		}

		if !moves.update(key, target, add) {
			return nil
		}

		if len(moves) == 0 {
			delete(cm.Data, recoveryKey)
		} else {
			raw, err := json.Marshal(moves)
			if err != nil {
				return fmt.Errorf("marshal pending matches: %w", err)
			}

			if cm.Data == nil {
				cm.Data = make(map[string]string)
			}

			cm.Data[recoveryKey] = string(raw)
		}

		return m.client.Update(ctx, cm, &client.UpdateOptions{FieldManager: monitorFieldManager})
	})
	if err != nil {
		return fmt.Errorf("update recovery ConfigMap %s: %w", m.recovery, err)
	}

	return nil
}
