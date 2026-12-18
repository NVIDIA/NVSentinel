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

package controller

import (
	"bytes"
	"context"
	"fmt"
	"hash/fnv"
	"path/filepath"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	sigsyaml "sigs.k8s.io/yaml"

	annotationutil "github.com/nvidia/nvsentinel/commons/pkg/annotation"
	"github.com/nvidia/nvsentinel/lifecycle-manager/api/v1alpha1"
)

type TemplateContext struct {
	ValidationRequestName string
	TestGroupName         string
	Namespace             string
	TimeoutSeconds        int64
	Nodes                 []NodeTemplateContext
	Tests                 []TestTemplateContext
	Image                 string
	Command               []string
	Env                   []corev1.EnvVar
	Tolerations           []TolerationTemplateContext
}

type NodeTemplateContext struct {
	NodeName string
}

type TestTemplateContext struct {
	Name          string
	BandwidthGBps *string
	GoodputRatio  *string
}

type TolerationTemplateContext struct {
	Key      string
	Value    string
	Operator string
	Effect   string
}

func (r *ValidationRequestReconciler) createTestGroupObject(ctx context.Context, vr *v1alpha1.ValidationRequest,
	group *v1alpha1.TestGroupStatus, objectName string) error {
	u, err := r.renderTestGroupObject(vr, group, objectName)
	if err != nil {
		return err
	}

	if err := ctrl.SetControllerReference(vr, u, r.Scheme); err != nil {
		return fmt.Errorf("set owner reference: %w", err)
	}

	if err := r.Create(ctx, u); err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("create provider resource %q: %w", objectName, err)
	}

	return nil
}

func (r *ValidationRequestReconciler) deleteTestGroupObject(ctx context.Context, group *v1alpha1.TestGroupStatus,
	objectName string) error {
	providerCfg := r.Config.Validation.Spec.Providers[group.Provider]

	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(providerGVK(providerCfg))
	u.SetName(objectName)
	u.SetNamespace(r.Namespace)

	deleteOpt := client.PropagationPolicy(metav1.DeletePropagationForeground)
	if err := r.Delete(ctx, u, deleteOpt); client.IgnoreNotFound(err) != nil {
		return fmt.Errorf("delete provider resource %q: %w", objectName, err)
	}

	return nil
}

// Provider creation precedes the status update. A failed write can leave one unrecorded attempt
// per group. The first such write also persists the groups, so a Pending request has no names yet.
func (r *ValidationRequestReconciler) cancelProviders(ctx context.Context,
	vr *v1alpha1.ValidationRequest) (bool, error) {
	providers, err := r.originalProviders(vr)
	if err != nil {
		return false, err
	}

	if vr.Status.Phase == v1alpha1.PhasePending {
		return r.cancelInitialProviders(ctx, vr, providers)
	}

	pending := false

	for i := range vr.Status.TestGroups {
		group := &vr.Status.TestGroups[i]

		gvk, ok := providers[group.Provider]
		if providers == nil {
			cfg, configured := r.Config.Validation.Spec.Providers[group.Provider]
			gvk, ok = providerGVK(cfg), configured
		}

		if !ok {
			if vr.Status.Phase == v1alpha1.PhaseRunning {
				return false, fmt.Errorf("cannot cancel running request %q: provider %q is not configured",
					vr.Name, group.Provider)
			}

			// A removed provider has no GVK. Leave terminal requests' objects to owner garbage collection.
			continue
		}

		for _, name := range cancellationObjectNames(vr, group) {
			gone, err := r.cancelProviderObject(ctx, vr, gvk, name)
			if err != nil {
				return false, err
			}

			pending = pending || !gone
		}
	}

	return pending, nil
}

func cancellationObjectNames(vr *v1alpha1.ValidationRequest, group *v1alpha1.TestGroupStatus) []string {
	var names []string

	// A retry cannot start until the previous attempt's provider object is gone.
	count := len(group.Attempts)
	if count > 0 && group.Attempts[count-1].ObjectName != "" {
		names = append(names, group.Attempts[count-1].ObjectName)
	}

	if vr.Status.Phase == v1alpha1.PhaseRunning && (group.Phase == v1alpha1.PhasePending ||
		group.Phase == v1alpha1.PhaseRunning) {
		names = append(names, attemptObjectName(vr.Name, group.Name, count+1))
	}

	return names
}

// cancelInitialProviders only needs discovery if the controller had already claimed a node.
// Rebuilding group names from today's nodes can miss work when a batch member has disappeared.
func (r *ValidationRequestReconciler) cancelInitialProviders(ctx context.Context,
	vr *v1alpha1.ValidationRequest, providers map[string]schema.GroupVersionKind) (bool, error) {
	for _, target := range vr.Spec.Nodes {
		var node corev1.Node
		if err := r.APIReader.Get(ctx, client.ObjectKey{Name: target.Name}, &node); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}

			return false, fmt.Errorf("check validation claim on node %q: %w", target.Name, err)
		}

		if node.Annotations[annotationActiveValidationRequest] == vr.Name {
			if providers != nil {
				return r.cancelProviderKinds(ctx, vr, providers)
			}

			// Legacy requests only have the session's test names.
			entries, err := annotationutil.ParseValidationSession(node.Annotations[annotationutil.ValidationSessionKey])
			if err != nil {
				return false, fmt.Errorf("read validation session on node %q: %w", target.Name, err)
			}

			for _, entry := range entries {
				if entry.Name == vr.Name {
					return r.cancelClaimedProviders(ctx, vr, entry.Tests)
				}
			}

			return false, fmt.Errorf("node %q has an active claim for %q without a session", target.Name, vr.Name)
		}
	}

	return false, nil
}

func (r *ValidationRequestReconciler) cancelClaimedProviders(ctx context.Context,
	vr *v1alpha1.ValidationRequest, tests []string) (bool, error) {
	providers := make(map[string]schema.GroupVersionKind)

	for _, test := range tests {
		provider := r.Config.Validation.Spec.Tests[test].Provider

		cfg, ok := r.Config.Validation.Spec.Providers[provider]
		if !ok {
			return false, fmt.Errorf("cannot cancel claimed request %q: provider %q for test %q is not configured",
				vr.Name, provider, test)
		}

		providers[provider] = providerGVK(cfg)
	}

	return r.cancelProviderKinds(ctx, vr, providers)
}

func (r *ValidationRequestReconciler) cancelProviderKinds(ctx context.Context, vr *v1alpha1.ValidationRequest,
	providers map[string]schema.GroupVersionKind) (bool, error) {
	pending := false
	visited := make(map[schema.GroupVersionKind]bool)

	for _, gvk := range providers {
		if visited[gvk] {
			continue
		}

		visited[gvk] = true

		wait, err := r.cancelOwnedProviders(ctx, vr, gvk)
		if err != nil {
			return false, err
		}

		pending = pending || wait
	}

	return pending, nil
}

func (r *ValidationRequestReconciler) cancelOwnedProviders(ctx context.Context, vr *v1alpha1.ValidationRequest,
	gvk schema.GroupVersionKind) (bool, error) {
	pending := false
	page := &metav1.PartialObjectMetadataList{}
	page.SetGroupVersionKind(gvk.GroupVersion().WithKind(gvk.Kind + "List"))

	for {
		if err := r.APIReader.List(ctx, page, client.InNamespace(r.Namespace), client.Limit(100),
			client.Continue(page.GetContinue())); err != nil {
			return false, fmt.Errorf("list %s during validation cancellation: %w", gvk, err)
		}

		for i := range page.Items {
			obj := &page.Items[i]
			if !metav1.IsControlledBy(obj, vr) {
				continue
			}

			gone, err := r.cancelProviderObject(ctx, vr, gvk, obj.Name)
			if err != nil {
				return false, err
			}

			pending = pending || !gone
		}

		if page.GetContinue() == "" {
			return pending, nil
		}
	}
}

// cancelProviderObject returns true once the request no longer owns the named provider object.
func (r *ValidationRequestReconciler) cancelProviderObject(ctx context.Context, vr *v1alpha1.ValidationRequest,
	gvk schema.GroupVersionKind, name string) (bool, error) {
	key := client.ObjectKey{Namespace: r.Namespace, Name: name}

	obj, err := r.ownedProviderObject(ctx, vr, key, gvk)
	if err != nil || obj == nil {
		return obj == nil, err
	}

	if obj.GetDeletionTimestamp() != nil {
		return false, nil
	}

	uid, version := obj.GetUID(), obj.GetResourceVersion()
	preconditions := client.Preconditions{UID: &uid, ResourceVersion: &version}
	foreground := client.PropagationPolicy(metav1.DeletePropagationForeground)

	if err := r.Delete(ctx, obj, foreground, preconditions); client.IgnoreNotFound(err) != nil {
		return false, fmt.Errorf("delete provider resource %q: %w", key.Name, err)
	}

	remaining, err := r.ownedProviderObject(ctx, vr, key, gvk)

	return remaining == nil, err
}

// A cache miss cannot confirm deletion. The name can also belong to a different request after replacement.
func (r *ValidationRequestReconciler) ownedProviderObject(ctx context.Context, vr *v1alpha1.ValidationRequest,
	key client.ObjectKey, gvk schema.GroupVersionKind) (*unstructured.Unstructured, error) {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(gvk)

	if err := r.APIReader.Get(ctx, key, obj); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}

		return nil, fmt.Errorf("get provider resource %q during cancellation: %w", key.Name, err)
	}

	if !metav1.IsControlledBy(obj, vr) {
		return nil, nil
	}

	return obj, nil
}

func (r *ValidationRequestReconciler) checkTestGroupObjectDeleted(ctx context.Context, group *v1alpha1.TestGroupStatus,
	objectName string) (bool, error) {
	providerCfg := r.Config.Validation.Spec.Providers[group.Provider]

	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(providerGVK(providerCfg))

	if err := r.Get(ctx, types.NamespacedName{Name: objectName, Namespace: r.Namespace}, u); err != nil {
		if apierrors.IsNotFound(err) {
			return true, nil
		}

		return false, fmt.Errorf("checking provider resource %q is deleted: %w", objectName, err)
	}

	return false, nil
}

func (r *ValidationRequestReconciler) checkTestGroupObjectStatus(ctx context.Context, group *v1alpha1.TestGroupStatus,
	objectName string) (succeeded bool, failed bool, err error) {
	providerCfg := r.Config.Validation.Spec.Providers[group.Provider]

	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(providerGVK(providerCfg))

	// This is the only place we do a consistent read to avoid a race condition between reconciling the ValidationRequest
	// after updating its status with the newly created test provider resource and checking the status of this resource.
	// Specifically, there could be a race condition where our local cache does not have the newly created test provider
	// resource which we would interpret as the resource being deleted. Alternative options would be to treat a not
	// found error as retryable within a timeout or by polling that the object exists immediately after creation in the
	// same reconcile loop.
	if err := r.APIReader.Get(ctx, types.NamespacedName{Name: objectName, Namespace: r.Namespace}, u); err != nil {
		if apierrors.IsNotFound(err) {
			return false, true, nil
		}

		return false, false, err
	}

	conditions, _, err := unstructured.NestedSlice(u.Object, "status", "conditions")
	if err != nil {
		return false, false, fmt.Errorf("read status.conditions of provider resource %q: %w", objectName, err)
	}

	for _, raw := range conditions {
		cond, ok := raw.(map[string]any)
		if !ok {
			continue
		}

		condType, _ := cond["type"].(string)
		condStatusStr, _ := cond["status"].(string)
		condStatus := metav1.ConditionStatus(condStatusStr)

		switch {
		case condType == providerCfg.SuccessfulCondition.Type && condStatus == providerCfg.SuccessfulCondition.Status:
			return true, false, nil
		case condType == providerCfg.FailedCondition.Type && condStatus == providerCfg.FailedCondition.Status:
			return false, true, nil
		}
	}

	return false, false, nil
}

/*
Each TemplateContext field is populated from the following sources:
- ValidationRequestName = vr.Name
- TestGroupName         = group.Name
- Namespace             = r.Namespace
- TimeoutSeconds        = r.Config.Validation.Spec.Providers[group.Provider].Timeout
- Nodes                 = group.Nodes
- Tests                 = group.Tests, each paired with its BandwidthGBps/GoodputRatio from
r.Config.Validation.Spec.Tests[name]
- Image, Command, Env   = r.Config.Validation.Spec.Tests[group.Tests[0]]
- Tolerations           = a fixed toleration for the unschedulable taint and one per taint in
r.Config.Validation.Spec.SchedulingGate.Taints

If a given test provider supports batching and we batch multiple tests, we will consume settings from the
first test configuration. This relates to the image, command, and env test settings. In the future, we could choose to
reject test configurations which set different values for these fields if their test provider supports test batching.
In general, these 3 fields should not be set if a test provider supports test batching. Additionally, if a test does
support batching, it will likely need to template the tests field above because the tests to run cannot be derived
directly from the test provider template. In other words, the test provider which supports test batching will need
knowledge of which subset of tests it supports to run.
*/
func (r *ValidationRequestReconciler) renderTestGroupObject(vr *v1alpha1.ValidationRequest,
	group *v1alpha1.TestGroupStatus, objectName string) (*unstructured.Unstructured, error) {
	providerCfg := r.Config.Validation.Spec.Providers[group.Provider]
	tmpl := r.Config.Templates[providerCfg.TemplateFile]

	nodeContext := make([]NodeTemplateContext, len(group.Nodes))
	for i, n := range group.Nodes {
		nodeContext[i] = NodeTemplateContext{NodeName: n}
	}

	testContext := make([]TestTemplateContext, len(group.Tests))
	for i, name := range group.Tests {
		testCfg := r.Config.Validation.Spec.Tests[name]
		testContext[i] = TestTemplateContext{
			Name:          name,
			BandwidthGBps: testCfg.BandwidthGBps,
			GoodputRatio:  testCfg.GoodputRatio,
		}
	}

	var (
		image   string
		command []string
		env     []corev1.EnvVar
	)

	if len(group.Tests) > 0 {
		testCfg := r.Config.Validation.Spec.Tests[group.Tests[0]]
		image = testCfg.Image
		command = testCfg.Command
		env = testCfg.Env
	}

	tolerations := []TolerationTemplateContext{
		{
			Key:      corev1.TaintNodeUnschedulable,
			Operator: string(corev1.TolerationOpExists),
			Effect:   string(corev1.TaintEffectNoSchedule),
		},
	}

	if schedulingGate := r.Config.Validation.Spec.SchedulingGate; schedulingGate != nil {
		for _, t := range schedulingGate.Taints {
			operator := string(corev1.TolerationOpExists)
			if t.Value != "" {
				operator = string(corev1.TolerationOpEqual)
			}

			tolerations = append(tolerations, TolerationTemplateContext{
				Key:      t.Key,
				Value:    t.Value,
				Operator: operator,
				Effect:   string(t.Effect),
			})
		}
	}

	template := TemplateContext{
		ValidationRequestName: vr.Name,
		TestGroupName:         group.Name,
		Namespace:             r.Namespace,
		TimeoutSeconds:        providerCfg.TimeoutSeconds,
		Nodes:                 nodeContext,
		Tests:                 testContext,
		Image:                 image,
		Command:               command,
		Env:                   env,
		Tolerations:           tolerations,
	}

	var buf bytes.Buffer
	if err := tmpl.ExecuteTemplate(&buf, filepath.Base(providerCfg.TemplateFile), template); err != nil {
		return nil, fmt.Errorf("render template %q: %w", providerCfg.TemplateFile, err)
	}

	var obj map[string]any
	if err := sigsyaml.Unmarshal(buf.Bytes(), &obj); err != nil {
		return nil, fmt.Errorf("parse rendered template: %w", err)
	}

	u := &unstructured.Unstructured{Object: obj}
	if expected := providerGVK(providerCfg); u.GroupVersionKind() != expected {
		return nil, fmt.Errorf("provider %q rendered %s, expected %s", group.Provider, u.GroupVersionKind(), expected)
	}

	u.SetName(objectName)
	u.SetNamespace(r.Namespace)

	return u, nil
}

/*
attemptObjectName builds a valid K8s object name that adheres to DNS1123. This function ensures uniqueness of
TestGroup object names within the same ValidationRequest as well as across ValidationRequests. In general, object
names will follow this format: <validationRequestName>-<testGroupName>-<attemptNumber>

Recall that the TestGroup name is constructed from the list of tests covered by the group along with an index.
If the resulting name exceeds the DNS1123 label limit, we will use it to generate an 8 character hash and include
that within the attemptObjectName while trimming the original name to meet our limit.

1. No hash needed
Input: tests: ["dcgm-level4", "nccl-loopback"], vrName: "vr-8f3a2b", attempt 1
groupName   = dcgm-level4-nccl-loopback-group-1
attemptName = vr-8f3a2b-dcgm-level4-nccl-loopback-group-1-1

2. Hash required
Input: tests: ["multi-node-nccl-all-reduce-benchmark", "nemotron4-15b-goodput-check"], vrName: "vr-8f3a2b", attempt 1
groupName   = multi-node-nccl-all-reduce-benchmark-nemotron4-15b-goodput-check-group-2
attemptName = vr-8f3a2b-multi-node-nccl-all-reduce-benchmark-nemot-517b70b0-1
*/
func attemptObjectName(vrName, grpName string, attemptNumber int) string {
	attemptSuffix := fmt.Sprintf("-%d", attemptNumber)
	baseObjectName := fmt.Sprintf("%s-%s", vrName, grpName)
	maxBaseObjectName := validation.DNS1123LabelMaxLength - len(attemptSuffix)

	return hashTruncate(baseObjectName, maxBaseObjectName) + attemptSuffix
}

func hashTruncate(base string, maxBase int) string {
	return hashTruncateTrimmed(base, maxBase, "")
}

// hashTruncateTrimmed is hashTruncate that also strips any trailing cutset
// characters from the kept prefix, for name formats where a separator directly
// before the "-<hash>" suffix is invalid. An empty cutset must keep the output
// identical to hashTruncate: existing ValidationRequest object names depend on it.
func hashTruncateTrimmed(base string, maxBase int, cutset string) string {
	if len(base) <= maxBase {
		return base
	}

	h := fnv.New32a()
	h.Write([]byte(base))
	hash := fmt.Sprintf("%08x", h.Sum32())

	if maxBase <= len(hash) {
		return hash[:maxBase]
	}

	return fmt.Sprintf("%s-%s", strings.TrimRight(base[:maxBase-len(hash)-1], cutset), hash)
}

func providerGVK(p v1alpha1.ProviderConfig) schema.GroupVersionKind {
	return schema.GroupVersionKind{
		Group:   p.APIGroup,
		Version: p.Version,
		Kind:    p.Kind,
	}
}
