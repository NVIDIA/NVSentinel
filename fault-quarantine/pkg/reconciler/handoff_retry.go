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

package reconciler

import (
	"context"
	"log/slog"
	"slices"
	"sync"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"

	"github.com/nvidia/nvsentinel/commons/pkg/annotation"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/coldstart"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/eventwatcher"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/validation"
)

type handoffRetry struct {
	node       string
	uid        types.UID
	recovery   string
	statusOnly bool
}

func (r *Reconciler) watchWithHandoffRetries(ctx context.Context, w *eventwatcher.EventWatcher) error {
	if !r.validationClient.UsesHandoff() {
		return w.Start(ctx)
	}

	r.handoffQueue = newRetryQueue[handoffRetry]()
	defer r.handoffQueue.ShutDown() // also covers a failed cold start

	return w.StartWithWorker(ctx, func(ctx context.Context) {
		// CREATE skips the event backlog, not work already staged on a Node.
		nodes, err := r.k8sClient.NodeInformer.ListNodes()
		if err != nil {
			slog.ErrorContext(ctx, "Cannot list pending validation handoffs", "error", err)
		}

		for _, node := range nodes {
			r.enqueueHandoff(node, "")
		}

		runRetryQueue(ctx, r.handoffQueue, "validation handoff", func(ctx context.Context, key handoffRetry) error {
			if key.statusOnly {
				return w.CompleteHandoff(ctx, key.recovery)
			}

			done, err := r.retryHandoff(coldstart.WithRecoveryContext(ctx), key)
			if coldstart.IsPermanentError(err) {
				slog.ErrorContext(ctx, "Invalid validation handoff, keeping quarantine", "node", key.node, "error", err)

				return nil
			}

			if !done || err != nil {
				return err
			}

			// Only retry the status write once the Node patch succeeded.
			if err := w.CompleteHandoff(ctx, key.recovery); err != nil {
				slog.WarnContext(ctx, "Retrying handoff status write", "node", key.node, "error", err)
				key.statusOnly = true
				r.handoffQueue.AddRateLimited(key)
			}

			return nil
		})
	})
}

// Only a durable, fully recovered snapshot can take the place of stream replay.
func pendingHandoffs(node *corev1.Node) []annotation.Handoff {
	q := node.Annotations[common.QuarantineHealthEventAnnotationKey]
	if q == "" || node.Annotations[common.QuarantineValidationHealthEventAnnotationKey] == "" {
		return nil
	}

	h, err := annotation.ReadHandoffs(node.Annotations[annotation.HandoffKey])
	if err != nil {
		return nil
	}

	pending := slices.DeleteFunc(h.Entries, func(e annotation.Handoff) bool { return e.State == annotation.Confirmed })
	for _, e := range pending {
		if e.State != annotation.Creating || e.NodeUID != node.UID || e.Snapshot != annotation.Snapshot(q) ||
			e.CurrentRecovery() != pending[0].CurrentRecovery() {
			return nil
		}
	}

	return pending
}

func (r *Reconciler) enqueueHandoff(node *corev1.Node, recovery string) bool {
	pending := pendingHandoffs(node)
	if len(pending) == 0 || (recovery != "" && pending[0].CurrentRecovery() != recovery) {
		return false
	}

	key := handoffRetry{node: node.Name, uid: node.UID, recovery: pending[0].CurrentRecovery()}
	r.handoffQueue.AddAfter(key, cancelRetryBaseDelay)

	return true
}

func (r *Reconciler) retryHandoff(ctx context.Context, key handoffRetry) (bool, error) {
	if halt, err := r.checkCircuitBreakerAndHalt(ctx); halt {
		return false, err
	}

	node, err := r.k8sClient.NodeInformer.GetNodeDirect(ctx, key.node)
	if apierrors.IsNotFound(err) {
		return false, nil
	}

	if err != nil {
		return false, err
	}

	pending := pendingHandoffs(node)
	if node.UID != key.uid || len(pending) == 0 || pending[0].CurrentRecovery() != key.recovery ||
		r.handoffCancelled(node) {
		return false, nil
	}

	confirm, err := r.validationClient.RetryHandoff(ctx, node, pending)
	if err != nil {
		return false, err
	}

	// Serialize only the final patch with the stream's read/modify sequence.
	// A slow admission webhook must not block a new fault on this same node.
	unlock := r.lockHandoff(key.node)
	defer unlock()

	guard := func(live *corev1.Node) error {
		if r.handoffCancelled(live) {
			return validation.ErrObsoleteRecovery
		}

		return confirm(live)
	}

	event := &protos.HealthEvent{NodeName: key.node, Id: key.recovery, IsHealthy: true}
	held, err := r.finishRecovery(ctx, event, quarantineAnnotationsOf(node), func() (bool, validation.Cleanup, error) {
		return true, guard, nil
	})

	return !held, err
}

func (r *Reconciler) lockHandoff(name string) func() {
	value, _ := r.handoffLocks.LoadOrStore(name, &sync.Mutex{})
	mu := value.(*sync.Mutex)
	mu.Lock()

	return mu.Unlock
}

func (r *Reconciler) handoffCancelled(node *corev1.Node) bool {
	_, pending := r.pendingCancels.get(node.Name)

	return pending || r.sessionEnded(node)
}
