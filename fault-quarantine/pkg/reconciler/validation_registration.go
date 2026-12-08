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
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/tools/cache"

	"github.com/nvidia/nvsentinel/commons/pkg/eventutil"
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

var errRetryRegistrationIO = errors.New("retry validation handoff I/O")

func (r *Reconciler) watchValidationRegistration(ctx context.Context,
	store datastore.HealthEventStore, db client.DatabaseClient) error {
	if r.validationClient == nil || r.config.DryRun {
		return nil
	}

	observe := func(obj any) {
		node, ok := obj.(*corev1.Node)
		if !ok || node.Annotations[common.QuarantineHealthEventAnnotationKey] == "" ||
			node.Annotations[common.QuarantineValidationHealthEventAnnotationKey] == "" {
			return
		}

		opCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()

		var err error

		backoff := wait.Backoff{Steps: 3, Duration: 100 * time.Millisecond, Factor: 2}

		_ = wait.ExponentialBackoffWithContext(opCtx, backoff, func(ctx context.Context) (bool, error) {
			err = r.finishRegisteredHandoff(ctx, node, store, db)
			return !errors.Is(err, errRetryRegistrationIO), nil
		})
		if err != nil && !apierrors.IsNotFound(err) {
			slog.WarnContext(ctx, "Could not finish validation handoff", "node", node.Name, "error", err)
		}
	}
	_, err := r.k8sClient.NodeInformer.GetInformer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    observe,
		UpdateFunc: func(_, next any) { observe(next) },
	})

	return err
}

func (r *Reconciler) finishRegisteredHandoff(ctx context.Context, notification *corev1.Node,
	store datastore.HealthEventStore, db client.DatabaseClient) error {
	if halt, err := r.checkCircuitBreakerAndHalt(ctx); halt {
		return err
	}

	node, err := r.k8sClient.NodeInformer.GetNodeDirect(ctx, notification.Name)
	if err != nil {
		return err
	}

	quarantine := node.Annotations[common.QuarantineHealthEventAnnotationKey]
	validationSources := node.Annotations[common.QuarantineValidationHealthEventAnnotationKey]

	if node.UID != notification.UID || quarantine != notification.Annotations[common.QuarantineHealthEventAnnotationKey] {
		return nil
	}

	recoveryID, hold, err := r.validationClient.ObserveRegisteredHandoff(ctx, node)
	if err != nil || hold == nil {
		return err
	}

	event, err := findRecoveryEvent(ctx, store, recoveryID, node.Name)
	if err != nil {
		return err
	}

	final, err := resolvesCurrentQuarantine(quarantine, validationSources, event)
	if err != nil || !final {
		return err
	}

	return r.completeRegisteredHandoff(ctx, node, recoveryID, event, hold, db)
}

func findRecoveryEvent(ctx context.Context, store datastore.HealthEventStore,
	recoveryID, nodeName string) (*protos.HealthEvent, error) {
	rows, err := store.FindHealthEventsByQuery(ctx, query.New().Build(query.Eq("_id", recoveryID)))
	if err != nil {
		return nil, errors.Join(errRetryRegistrationIO, err)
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

func resolvesCurrentQuarantine(quarantine, validationSources string, event *protos.HealthEvent) (bool, error) {
	active := healthEventsAnnotation.NewHealthEventsAnnotationMap()
	if err := json.Unmarshal([]byte(quarantine), active); err != nil {
		return false, err
	}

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

	return active.RemoveEvent(event) > 0 && active.IsEmpty(), nil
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
		return errors.Join(errRetryRegistrationIO, err)
	}

	if err := r.k8sClient.UnQuarantineNodeAndRemoveAnnotations(ctx, node.Name, nil, false, remove, labelKeys,
		nil, guard); err != nil {
		return errors.Join(errRetryRegistrationIO, err)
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
		common.QuarantineHealthEventAnnotationKey, common.QuarantineValidationHealthEventAnnotationKey)

	return params.annotationsToRemove, r.buildUncordonLabelsToRemove(params.labelsToRemove, true), nil
}
