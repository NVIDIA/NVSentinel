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
	"fmt"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"

	datamodels "github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/health-events-analyzer/pkg/celquery"
	"github.com/nvidia/nvsentinel/health-events-analyzer/pkg/config"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	"github.com/nvidia/nvsentinel/store-client/pkg/query"
)

const recoveryGreaterThan = "$gt"

func derivedQuery(rule config.HealthEventsAnalyzerRule, node string) datastore.AnalyzerEventQuery {
	return datastore.AnalyzerEventQuery{NodeName: node, CheckName: rule.Name}
}

// scanDerived reads the derived events that q selects from the datastore. A malformed record fails this request.
// The annotation remains available for retry and the controller reports a Warning Event; no per-record holdbacks.
func (r *Reconciler) scanDerived(ctx context.Context, q datastore.AnalyzerEventQuery,
	visit func(*datamodels.HealthEventWithStatus) error) error {
	err := r.datastore.HealthEventStore().ScanAnalyzerHealthEvents(ctx, q,
		func(stored datastore.AnalyzerHealthEvent) error {
			if stored.HealthEvent == nil {
				return fmt.Errorf("derived record is missing its health event")
			}

			if err := stored.HealthEvent.GeneratedTimestamp.CheckValid(); err != nil {
				return fmt.Errorf("invalid derived generation time: %w", err)
			}

			return visit(&datamodels.HealthEventWithStatus{CreatedAt: stored.CreatedAt, HealthEvent: stored.HealthEvent})
		})
	if err != nil {
		return fmt.Errorf("read derived events: %w", err)
	}

	return nil
}

func (r *Reconciler) derivedStatesForNode(ctx context.Context, rule config.HealthEventsAnalyzerRule,
	node string) (map[string]*datamodels.HealthEventWithStatus, error) {
	states := make(map[string]*datamodels.HealthEventWithStatus)
	err := r.scanDerived(ctx, derivedQuery(rule, node), func(candidate *datamodels.HealthEventWithStatus) error {
		identity, ok := recoveryIdentityForEvent(rule, candidate.HealthEvent)
		if !ok {
			return nil
		}

		// Downstream recovery distinguishes component class and event version.
		// Keep each active variant even when a rule uses the same entity scope.
		key := fmt.Sprintf("%s|%d:%s|%d", identity.key, len(candidate.HealthEvent.ComponentClass),
			candidate.HealthEvent.ComponentClass, candidate.HealthEvent.Version)

		current := states[key]
		if current == nil || derivedAfter(candidate, current) {
			states[key] = candidate
		}

		return nil
	})

	return states, err
}

func derivedAfter(a, b *datamodels.HealthEventWithStatus) bool {
	at, bt := a.HealthEvent.GeneratedTimestamp.AsTime(), b.HealthEvent.GeneratedTimestamp.AsTime()
	return at.After(bt) || (at.Equal(bt) && a.CreatedAt.After(b.CreatedAt))
}

func (r *Reconciler) recoveryStored(ctx context.Context, event *protos.HealthEvent,
	rule config.HealthEventsAnalyzerRule, identity recoveryIdentity) (bool, error) {
	q := derivedQuery(rule, event.NodeName)
	q.HealthyOnly = true
	q.Metadata = map[string]string{annotationRequestKey: event.Metadata[annotationRequestKey]}
	found := false
	err := r.scanDerived(ctx, q, func(candidate *datamodels.HealthEventWithStatus) error {
		other, ok := recoveryIdentityForEvent(rule, candidate.HealthEvent)
		if ok && other.key == identity.key && candidate.HealthEvent.ComponentClass == event.ComponentClass &&
			candidate.HealthEvent.Version == event.Version {
			found = true
		}

		return nil
	})

	return found, err
}

func (r *Reconciler) latestRecoveryTime(ctx context.Context, rule config.HealthEventsAnalyzerRule,
	identity recoveryIdentity) (time.Time, error) {
	if r.nodeRecovery == nil {
		return time.Time{}, fmt.Errorf("annotation recovery requires a synchronized node cache")
	}

	node, err := r.nodeRecovery.nodes.Get(identity.nodeName)
	if apierrors.IsNotFound(err) {
		return time.Time{}, nil
	}

	if err != nil {
		return time.Time{}, err
	}

	q := derivedQuery(rule, identity.nodeName)
	q.HealthyOnly = true
	q.Metadata = map[string]string{
		annotationNodeUIDKey:  string(node.UID),
		annotationMetadataKey: rule.Recovery.AnnotationKey,
	}

	var latest time.Time

	err = r.scanDerived(ctx, q, func(candidate *datamodels.HealthEventWithStatus) error {
		other, ok := recoveryIdentityForEvent(rule, candidate.HealthEvent)
		if !ok || other.key != identity.key {
			return nil
		}

		verified, err := time.Parse(time.RFC3339Nano, candidate.HealthEvent.Metadata[annotationVerifiedAtKey])
		if err != nil {
			return fmt.Errorf("invalid stored recovery verification time: %w", err)
		}

		if verified.Before(node.CreationTimestamp.Time) || verified.After(candidate.HealthEvent.GeneratedTimestamp.AsTime()) {
			return fmt.Errorf("stored recovery verification time is outside node lifetime or publication time")
		}

		if verified.After(latest) {
			latest = verified
		}

		return nil
	})

	return latest, err
}

// recoveryBoundary returns the recovered identity of event and the time of its latest verified recovery, which is
// zero when it has none. ok is false when the event has no recovered identity, and then the history has no
// boundary.
func (r *Reconciler) recoveryBoundary(ctx context.Context, rule config.HealthEventsAnalyzerRule,
	event *protos.HealthEvent) (identity recoveryIdentity, verified time.Time, ok bool, err error) {
	identity, ok = recoveryIdentityForEvent(rule, event)
	if !ok {
		return recoveryIdentity{}, time.Time{}, false, nil
	}

	verified, err = r.latestRecoveryTime(ctx, rule, identity)
	if err != nil {
		return recoveryIdentity{}, time.Time{}, false, err
	}

	return identity, verified, true, nil
}

// portableRecoveryBoundary is the history boundary of a portable rule with recovery, as a condition that the
// store adds to the rule's filter. It is nil when the rule has no recovery or the event no recovered identity.
// recovered reports that the event itself is at or before the latest verified recovery of its identity: the
// rule must not match it, as a stage rule cannot, because its boundary leaves the event out of the history.
func (r *Reconciler) portableRecoveryBoundary(ctx context.Context, rule config.HealthEventsAnalyzerRule,
	event *protos.HealthEvent) (boundary query.Condition, recovered bool, err error) {
	if rule.Recovery == nil {
		return nil, false, nil
	}

	identity, verified, ok, err := r.recoveryBoundary(ctx, rule, event)
	if err != nil || !ok {
		return nil, false, err
	}

	return celquery.RecoveryBoundary(identity.entities, verified), triggerRecovered(event, verified), nil
}

// triggerRecovered reports whether the event was generated at or before verified, the time of a verified
// recovery. A zero verified means no recovery.
func triggerRecovered(event *protos.HealthEvent, verified time.Time) bool {
	return !verified.IsZero() && !event.GetGeneratedTimestamp().AsTime().After(verified)
}

func (r *Reconciler) applyRecoveryBoundary(ctx context.Context, rule config.HealthEventsAnalyzerRule,
	event *protos.HealthEvent, pipeline []map[string]any) error {
	identity, verified, ok, err := r.recoveryBoundary(ctx, rule, event)
	if err != nil || !ok {
		return err
	}

	addStageRecoveryBoundary(pipeline, identity.entities, verified)

	return nil
}

// addStageRecoveryBoundary adds the history boundary of an annotation recovery to the first $match of a stage
// pipeline: the events that have every entity of entities and, when verified is not zero, that were stored and
// generated after it.
func addStageRecoveryBoundary(pipeline []map[string]any, entities []*protos.Entity, verified time.Time) {
	match := pipeline[0]["$match"].(map[string]any)

	if len(entities) > 0 {
		all := make([]any, 0, len(entities))
		for _, entity := range entities {
			all = append(all, map[string]any{"$elemMatch": map[string]any{
				"entitytype": entity.EntityType, "entityvalue": entity.EntityValue,
			}})
		}

		match["healthevent.entitiesimpacted"] = map[string]any{"$all": all}
	}

	if !verified.IsZero() {
		match["createdAt"] = map[string]any{recoveryGreaterThan: verified}
		match["$and"] = []any{map[string]any{"$or": []any{
			map[string]any{"healthevent.generatedtimestamp.seconds": map[string]any{recoveryGreaterThan: verified.Unix()}},
			map[string]any{
				"healthevent.generatedtimestamp.seconds": verified.Unix(),
				"healthevent.generatedtimestamp.nanos":   map[string]any{recoveryGreaterThan: verified.Nanosecond()},
			},
		}}}
	}
}
