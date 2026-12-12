// Copyright (c) 2026, NVIDIA CORPORATION. All rights reserved.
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
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"

	"github.com/nvidia/nvsentinel/commons/pkg/eventutil"
	"github.com/nvidia/nvsentinel/commons/pkg/kubeclient"
	"github.com/nvidia/nvsentinel/commons/pkg/tracing"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/healthEventsAnnotation"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/informer"
	"github.com/nvidia/nvsentinel/store-client/pkg/client"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	"github.com/nvidia/nvsentinel/store-client/pkg/query"
)

func hasValidationQuarantine(node *corev1.Node) bool {
	return node.Annotations[common.QuarantineHealthEventAnnotationKey] != "" &&
		node.Annotations[common.QuarantineValidationHealthEventAnnotationKey] != ""
}

func (r *Reconciler) watchValidationRegistration(ctx context.Context,
	store datastore.HealthEventStore, db client.DatabaseClient) error {
	if r.validationClient == nil || r.config.DryRun {
		return nil
	}

	queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[string]())
	observe := func(obj any) {
		node, ok := obj.(*corev1.Node)
		if !ok || !hasValidationQuarantine(node) {
			return
		}

		queue.Add(node.Name)
	}

	_, err := r.k8sClient.NodeInformer.GetInformer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    observe,
		UpdateFunc: func(_, next any) { observe(next) },
	})
	if err != nil {
		queue.ShutDown()
		return err
	}

	context.AfterFunc(ctx, queue.ShutDown)

	go func() {
		for {
			name, shutdown := queue.Get()
			if shutdown {
				return
			}

			attempt, cancel := context.WithTimeout(ctx, 10*time.Second)
			err := r.finishRegisteredHandoff(attempt, name, store, db)

			cancel()

			if err != nil && ctx.Err() == nil {
				slog.WarnContext(ctx, "Retrying validation handoff", "node", name, "error", err)
				queue.AddRateLimited(name)
			} else {
				queue.Forget(name)
			}

			queue.Done(name)
		}
	}()

	return nil
}

func (r *Reconciler) finishRegisteredHandoff(ctx context.Context, name string,
	store datastore.HealthEventStore, db client.DatabaseClient) error {
	if halt, err := r.checkCircuitBreakerAndHalt(ctx); halt {
		return err
	}

	node, err := r.k8sClient.NodeInformer.GetNodeDirect(ctx, name)
	if apierrors.IsNotFound(err) {
		return nil
	}

	if err != nil {
		return err
	}

	if !hasValidationQuarantine(node) {
		return nil
	}

	return r.finishObservedSession(ctx, node, store, db)
}

func (r *Reconciler) finishObservedSession(ctx context.Context, node *corev1.Node,
	store datastore.HealthEventStore, db client.DatabaseClient) error {
	quarantine := node.Annotations[common.QuarantineHealthEventAnnotationKey]
	validationSources := node.Annotations[common.QuarantineValidationHealthEventAnnotationKey]

	recoveryID, hold, err := r.validationClient.ObserveRegisteredHandoff(ctx, node)
	if err != nil || hold == nil {
		return err
	}

	raw := node.Annotations[common.ValidationHandoffKey]

	recoveryID, err = currentRecovery(raw, recoveryID)
	if err != nil || recoveryID == "" {
		return err
	}

	event, err := findRecoveryEvent(ctx, store, recoveryID, node.Name)
	if err != nil {
		return err
	}

	final, err := resolvesCurrentQuarantine(quarantine, validationSources, event, raw != "")
	if err != nil || !final {
		return err
	}

	return r.completeRegisteredHandoff(ctx, node, recoveryID, event, hold, db)
}

func findRecoveryEvent(ctx context.Context, store datastore.HealthEventStore,
	recoveryID, nodeName string) (*protos.HealthEvent, error) {
	rows, err := store.FindHealthEventsByQuery(ctx, query.New().Build(query.Eq("_id", recoveryID)))
	if err != nil {
		return nil, err
	}

	if len(rows) != 1 {
		return nil, fmt.Errorf("expected one recovery event %s, found %d", recoveryID, len(rows))
	}

	doc := rows[0].RawEvent
	if doc == nil {
		doc = datastore.Event{"healthevent": rows[0].HealthEvent, "healtheventstatus": rows[0].HealthEventStatus}
	}

	record, err := eventutil.ParseHealthEventFromEvent(doc)
	if err != nil {
		return nil, err
	}

	event := record.HealthEvent
	if !event.GetIsHealthy() || event.GetNodeName() != nodeName {
		return nil, fmt.Errorf("recovery event does not match node %s", nodeName)
	}

	return event, nil
}

func resolvesCurrentQuarantine(quarantine, validationSources string,
	event *protos.HealthEvent, authorized bool) (bool, error) {
	active, err := decodeQuarantineAnnotation(quarantine)
	if err != nil {
		return false, err
	}

	if !authorized {
		ok, err := allFaultsContributedTests(active, validationSources)
		if err != nil || !ok {
			return false, err
		}
	}

	return active.RemoveEvent(event) > 0 && active.IsEmpty(), nil
}

func allFaultsContributedTests(active *healthEventsAnnotation.HealthEventsAnnotationMap,
	validationSources string) (bool, error) {
	var sources []common.HealthEventWithTests
	if err := json.Unmarshal([]byte(validationSources), &sources); err != nil {
		return false, err
	}

	ids := make(map[string]bool)

	for _, s := range sources {
		if s.HealthEvent != nil && len(s.Tests) > 0 {
			ids[s.GetId()] = true
		}
	}

	for _, fault := range active.Events {
		if fault.GetId() == "" || !ids[fault.GetId()] {
			return false, nil
		}
	}

	return true, nil
}

func (r *Reconciler) completeRegisteredHandoff(ctx context.Context, node *corev1.Node, recoveryID string,
	event *protos.HealthEvent, hold informer.NodeCleanupGuard, db client.DatabaseClient) error {
	// Ignore the normal cordon, taint and label additions during validation handoff.
	remove, labelKeys, err := r.validationHandoffCleanup(event, node.Annotations)
	if err != nil {
		return err
	}

	guard := func(ctx context.Context, live *corev1.Node) error {
		if live.ResourceVersion != node.ResourceVersion {
			return fmt.Errorf("node changed since handoff check")
		}

		return hold(ctx, live)
	}
	if err := guard(ctx, node); err != nil {
		return err
	}

	spanID := tracing.SpanIDFromSpan(tracing.SpanFromContext(ctx))
	if err := client.UpdateHealthEventNodeQuarantineStatus(
		ctx, db, recoveryID, string(model.UnQuarantined), spanID); err != nil {
		return err
	}

	if err := r.k8sClient.UnQuarantineNodeAndRemoveAnnotations(ctx, node.Name, nil, false, remove, labelKeys,
		nil, guard); err != nil {
		return err
	}

	return nil
}

func (r *Reconciler) validationHandoffCleanup(
	event *protos.HealthEvent, annotations map[string]string,
) ([]string, []string, error) {
	params, err := r.prepareUncordonParams(event, annotations)
	if err != nil {
		return nil, nil, err
	}

	params.annotationsToRemove = append(params.annotationsToRemove,
		common.QuarantineHealthEventAnnotationKey, common.QuarantineValidationHealthEventAnnotationKey,
		common.ValidationHandoffKey)

	return params.annotationsToRemove, r.buildUncordonLabelsToRemove(params.labelsToRemove, true), nil
}

// The first ID anchors the single VR. Only the latest final
// recovery may clean the Node. Keep superseded IDs until cleanup so replay cannot rearm them.
type pendingHandoff struct {
	Session  string   `json:"session"`
	IDs      []string `json:"recoveries"`
	Active   bool     `json:"active"`
	Creating bool     `json:"creating,omitempty"`
}

func currentRecovery(raw, anchor string) (string, error) {
	if raw == "" {
		return anchor, nil
	}

	state, err := readHandoff(raw)
	if err != nil || !state.Active || state.IDs[0] != anchor {
		return "", err
	}

	return state.IDs[len(state.IDs)-1], nil
}

func readHandoff(raw string) (pendingHandoff, error) {
	var state pendingHandoff

	err := json.Unmarshal([]byte(raw), &state)
	if err == nil && (state.Session == "" || len(state.IDs) == 0 || state.IDs[0] == "") {
		err = fmt.Errorf("invalid pending validation handoff")
	}

	return state, err
}

func (s pendingHandoff) encode() string {
	raw, _ := json.Marshal(s) // only strings and a boolean
	return string(raw)
}

func (r *Reconciler) authorizeFinalRecovery(ctx context.Context, node *corev1.Node, annotations map[string]string,
	session string, event *protos.HealthEvent) (pendingHandoff, error) {
	q := annotations[common.QuarantineHealthEventAnnotationKey]
	sources := annotations[common.QuarantineValidationHealthEventAnnotationKey]

	id := event.GetId()

	matches, err := resolvesCurrentQuarantine(q, sources, event, true)
	if err != nil || !matches {
		return pendingHandoff{}, errors.Join(common.ErrValidationHandoffPending, err)
	}

	var authorized pendingHandoff

	err = r.k8sClient.UpdateHandoffNode(ctx, node.Name, func(live *corev1.Node) error {
		if live.UID != node.UID || live.Annotations[common.QuarantineHealthEventAnnotationKey] != q ||
			live.Annotations[common.QuarantineValidationHealthEventAnnotationKey] != sources {
			return common.ErrValidationHandoffPending
		}

		state, err := nextHandoff(live.Annotations[common.ValidationHandoffKey], session, id)
		if err != nil {
			return err
		}

		authorized = state
		live.Annotations[common.ValidationHandoffKey] = state.encode()

		return nil
	})

	// Without a durable authorization or request, only replay can resume the handoff.
	if isTransientAuthorizationError(err) {
		return pendingHandoff{}, errors.Join(common.ErrValidationHandoffPending, common.ErrValidationRequestNotPersisted, err)
	}

	return authorized, err
}

func isTransientAuthorizationError(err error) bool {
	return err != nil && (kubeclient.IsRetryableNodePatchError(err) ||
		apierrors.IsInternalError(err) || errors.Is(err, context.DeadlineExceeded))
}

// Creation and the Node patch are separate writes. Only flip Creating once the
// API has returned the request, and never overwrite a concurrent fault or recovery.
func (r *Reconciler) recordPersistedRequest(ctx context.Context, node *corev1.Node,
	state pendingHandoff) (string, error) {
	state.Creating = false
	err := r.k8sClient.UpdateHandoffNode(ctx, node.Name, func(live *corev1.Node) error {
		raw := live.Annotations[common.ValidationHandoffKey]
		if live.UID != node.UID || raw == "" {
			return common.ErrValidationHandoffPending
		}

		current, err := readHandoff(raw)
		if err != nil {
			return err
		}

		if current.Session != state.Session || current.IDs[0] != state.IDs[0] {
			return common.ErrValidationHandoffPending
		}

		current.Creating = false
		live.Annotations[common.ValidationHandoffKey] = current.encode()

		return nil
	})

	// Cleanup must still match the original authorization, not a concurrent recovery.
	return state.encode(), err
}

func nextHandoff(raw, session, id string) (pendingHandoff, error) {
	state := pendingHandoff{Session: session, Creating: true}
	if id == "" {
		return state, common.ErrValidationHandoffPending
	}

	if raw != "" {
		old, err := readHandoff(raw)
		if err != nil {
			return state, err
		}

		if old.Session == session {
			state = old
		}
	}

	if state.Active {
		if state.IDs[len(state.IDs)-1] == id {
			return state, nil
		}

		if !state.Creating {
			return state, common.ErrValidationHandoffPending
		}
	}

	if slices.Contains(state.IDs, id) {
		return state, common.ErrValidationHandoffPending
	}

	state.Active = true
	state.IDs = append(state.IDs, id)

	return state, nil
}
