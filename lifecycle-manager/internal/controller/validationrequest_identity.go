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

package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/nvidia/nvsentinel/lifecycle-manager/api/v1alpha1"
)

type validationProvider struct {
	Provider                string `json:"provider"`
	metav1.GroupVersionKind `json:",inline"`
}

func (r *ValidationRequestReconciler) resolvedProviders(vr *v1alpha1.ValidationRequest) map[string]validationProvider {
	resolved := make(map[string]validationProvider)

	for _, test := range resolveValidationRequestTests(vr, r.Config) {
		key := r.Config.Validation.Spec.Tests[test].Provider
		gvk := providerGVK(r.Config.Validation.Spec.Providers[key])
		resolved[test] = validationProvider{Provider: key, GroupVersionKind: metav1.GroupVersionKind(gvk)}
	}

	return resolved
}

// A provider CREATE can succeed before the first status write. Record its identity before claiming nodes.
func (r *ValidationRequestReconciler) saveProviders(ctx context.Context, vr *v1alpha1.ValidationRequest) error {
	if _, recorded := vr.Annotations[v1alpha1.ValidationProvidersAnnotation]; recorded {
		return nil
	}

	value, err := json.Marshal(r.resolvedProviders(vr))
	if err != nil {
		return fmt.Errorf("encode providers for request %q: %w", vr.Name, err)
	}

	// Persist only the annotation, not the handoff tests resolved locally in spec.
	updated := vr.DeepCopy()
	if updated.Annotations == nil {
		updated.Annotations = make(map[string]string)
	}

	updated.Annotations[v1alpha1.ValidationProvidersAnnotation] = string(value)

	patch := client.MergeFromWithOptions(vr, client.MergeFromWithOptimisticLock{})
	if err := r.Patch(ctx, updated, patch); err != nil {
		return fmt.Errorf("record providers for request %q: %w", vr.Name, err)
	}

	if updated.Annotations[v1alpha1.ValidationProvidersAnnotation] != string(value) {
		return fmt.Errorf("request %q did not retain its validation providers", vr.Name)
	}

	vr.Annotations, vr.ResourceVersion = updated.Annotations, updated.ResourceVersion

	return nil
}

// A failed request can still own terminating objects. A group that never created an object
// (for example, BatchMinimumNotMet) does not need its provider to remain configured.
func failedRequestProviders(vr *v1alpha1.ValidationRequest) map[string]bool {
	if vr.Status.Phase != v1alpha1.PhaseFailed || vr.DeletionTimestamp.IsZero() {
		return nil
	}

	providers := make(map[string]bool)

	for i := range vr.Status.TestGroups {
		group := &vr.Status.TestGroups[i]
		if len(cancellationObjectNames(vr, group)) != 0 {
			providers[group.Provider] = true
		}
	}

	return providers
}

// A legacy request has only its original session and group keys. For a new request, a changed provider
// must not turn a lookup of an owned object into a miss. Cancellation can use another configured key
// for the same resource. No value supplied in an annotation authorizes a provider type.
func (r *ValidationRequestReconciler) originalProviders(
	vr *v1alpha1.ValidationRequest,
) (map[string]schema.GroupVersionKind, error) {
	value, recorded := vr.Annotations[v1alpha1.ValidationProvidersAnnotation]
	attempted := failedRequestProviders(vr)

	if !recorded || (vr.Status.Phase != v1alpha1.PhaseRunning &&
		vr.Status.Phase != v1alpha1.PhasePending && len(attempted) == 0) {
		return nil, nil
	}

	var bindings map[string]validationProvider
	if err := json.Unmarshal([]byte(value), &bindings); err != nil {
		return nil, fmt.Errorf("read providers for request %q: %w", vr.Name, err)
	}

	if len(bindings) == 0 {
		return nil, fmt.Errorf("request %q has no recorded providers", vr.Name)
	}

	if vr.Status.Phase == v1alpha1.PhasePending && vr.DeletionTimestamp.IsZero() &&
		!maps.Equal(bindings, r.resolvedProviders(vr)) {
		return nil, fmt.Errorf("restore original tests and providers of pending request %q before retrying", vr.Name)
	}

	return r.trustedProviderKinds(vr, bindings, attempted)
}

func (r *ValidationRequestReconciler) trustedProviderKinds(vr *v1alpha1.ValidationRequest,
	bindings map[string]validationProvider, attempted map[string]bool) (map[string]schema.GroupVersionKind, error) {
	providers := make(map[string]schema.GroupVersionKind)

	for _, binding := range bindings {
		if attempted != nil && !attempted[binding.Provider] {
			continue
		}

		key, target := binding.Provider, schema.GroupVersionKind(binding.GroupVersionKind)
		cfg, ok := r.Config.Validation.Spec.Providers[key]

		if (!ok || providerGVK(cfg) != target) && (vr.DeletionTimestamp.IsZero() || !r.configuredProviderKind(target)) {
			return nil, fmt.Errorf("request %q holds its nodes: restore provider %q for %s", vr.Name, key, target)
		}

		if prior, found := providers[key]; found && prior != target {
			return nil, fmt.Errorf("request %q records conflicting identities for provider %q", vr.Name, key)
		}

		providers[key] = target
	}

	return providers, nil
}

func (r *ValidationRequestReconciler) configuredProviderKind(target schema.GroupVersionKind) bool {
	for _, cfg := range r.Config.Validation.Spec.Providers {
		if providerGVK(cfg) == target {
			return true
		}
	}

	return false
}
