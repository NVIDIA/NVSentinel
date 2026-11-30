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

package remediation

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"text/template"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	crdtemplates "github.com/nvidia/nvsentinel/commons/pkg/templates"
	"github.com/nvidia/nvsentinel/commons/pkg/tracing"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/annotation"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/common"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/config"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/crstatus"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/events"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/metrics"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

const (
	logCollectorNodeLabel              = "dgxc.nvidia.com/node-name"
	logCollectorEventLabel             = "dgxc.nvidia.com/event-id"
	jobMetricsAlreadyCountedAnnotation = "dgxc.nvidia.com/logcollector-metrics-recorded"
	trueStringVal                      = "true"
	controllerRequeueDuration          = 10 * time.Second
	labelValueCharactersLimit          = 63

	// Environment variable names
	LogCollectorManifestPathEnv = "LOG_COLLECTOR_MANIFEST_PATH"
)

type FaultRemediationClient struct {
	client     client.Client
	dryRunMode []string

	// Multi-template support
	remediationConfig config.TomlConfig
	templates         map[string]*template.Template // map from template file name to parsed template
	templateMountPath string

	annotationManager annotation.NodeAnnotationManagerInterface
	statusChecker     *crstatus.CRStatusChecker
}

func NewRemediationClient(
	client client.Client,
	dryRun bool,
	remediationConfig config.TomlConfig,
) (*FaultRemediationClient, error) {
	// Determine template mount path
	templateMountPath := remediationConfig.Template.MountPath
	if templateMountPath == "" {
		return nil, fmt.Errorf("template mount path is not configured")
	}

	// Pre-load and parse all templates
	templates := make(map[string]*template.Template)

	// Load templates for multi-template actions
	for actionName, maintenanceResource := range remediationConfig.RemediationActions {
		if maintenanceResource.TemplateFileName == "" {
			return nil, fmt.Errorf("remediation action %s is missing template file configuration", actionName)
		}

		tmpl, err := crdtemplates.LoadTemplate(templateMountPath, maintenanceResource.TemplateFileName, actionName)
		if err != nil {
			return nil, fmt.Errorf("failed to load template for action %s: %w", actionName, err)
		}

		templates[actionName] = tmpl
	}

	// Validate namespace configuration for namespaced resources
	for actionName, maintenanceResource := range remediationConfig.RemediationActions {
		if maintenanceResource.Scope == "Namespaced" && maintenanceResource.Namespace == "" {
			return nil, fmt.Errorf("remediation action %s is namespaced but missing namespace configuration", actionName)
		}
	}

	ctrlRuntimeRemediationClient := &FaultRemediationClient{
		client:            client,
		templates:         templates,
		templateMountPath: templateMountPath,
		remediationConfig: remediationConfig,
	}

	if dryRun {
		ctrlRuntimeRemediationClient.dryRunMode = []string{metav1.DryRunAll}
	} else {
		ctrlRuntimeRemediationClient.dryRunMode = []string{}
	}

	// Initialize annotation manager
	ctrlRuntimeRemediationClient.annotationManager = annotation.NewNodeAnnotationManager(client)

	ctrlRuntimeRemediationClient.statusChecker = crstatus.NewCRStatusChecker(
		client,
		remediationConfig.RemediationActions,
		dryRun,
	)

	return ctrlRuntimeRemediationClient, nil
}

func (c *FaultRemediationClient) GetAnnotationManager() annotation.NodeAnnotationManagerInterface {
	return c.annotationManager
}

func (c *FaultRemediationClient) GetStatusChecker() crstatus.CRStatusCheckerInterface {
	return c.statusChecker
}

func (c *FaultRemediationClient) CreateMaintenanceResource(ctx context.Context, healthEventData *events.HealthEventData,
	groupConfig *common.EquivalenceGroupConfig) (string, error) {
	healthEvent := healthEventData.HealthEvent
	healthEventID := healthEventData.ID

	ctx, span := tracing.StartSpan(ctx, "fault_remediation.create_maintenance_resource")
	defer span.End()

	// Generate CR name
	crName := fmt.Sprintf("maintenance-%s-%s", healthEvent.NodeName, healthEventID)

	// Skip custom resource creation if dry-run is enabled
	if len(c.dryRunMode) > 0 {
		slog.InfoContext(ctx, "DRY-RUN: Skipping custom resource creation", "node", healthEvent.NodeName)
		span.SetAttributes(
			attribute.String("fault_remediation.cr_creation_skipped_reason", "dry run is enabled"),
		)

		return crName, nil
	}

	recommendedActionName := model.GetEffectiveActionName(healthEvent)

	maintenanceResource, selectedTemplate, actionKey, err :=
		c.selectRemediationActionAndTemplate(ctx, recommendedActionName, healthEvent.NodeName)
	if err != nil {
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("fault_remediation.error.type", "remediation_action_and_template_selection_error"),
			attribute.String("fault_remediation.error.message", err.Error()),
		)

		return "", fmt.Errorf("error selecting remediation action and template: %w", err)
	}

	node, err := c.getNodeForOwnerReference(ctx, healthEvent.NodeName)
	if err != nil {
		slog.WarnContext(ctx, "Failed to get node for owner reference, skipping CR creation",
			"node", healthEvent.NodeName,
			"error", err)

		span.AddEvent("Failed to get node for owner reference, skipping CR creation", trace.WithAttributes(
			attribute.String("fault_remediation.error.type", "node_owner_reference_error"),
			attribute.String("fault_remediation.error.message", err.Error()),
		))

		return "", fmt.Errorf("failed to get node for owner reference: %w", err)
	}

	traceID := tracing.TraceIDFromMetadata(healthEvent.GetMetadata())
	templateData := templateDataFromEvent(healthEvent, healthEventID, traceID, tracing.SpanIDFromSpan(span),
		recommendedActionName, groupConfig.ImpactedEntityScopeValue, maintenanceResource)

	actualCRName, err := c.createMaintenanceCR(ctx, selectedTemplate, templateData, actionKey,
		groupConfig.EffectiveEquivalenceGroup, node, healthEventData)
	if err != nil {
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("fault_remediation.error.type", "create_maintenance_cr_error"),
			attribute.String("fault_remediation.error.message", err.Error()),
		)

		return "", err
	}

	if err := c.updateRemediationAnnotationIfNeeded(ctx, healthEvent.NodeName, groupConfig.EffectiveEquivalenceGroup,
		actualCRName, recommendedActionName); err != nil {
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("fault_remediation.error.type", "update_remediation_annotation_error"),
			attribute.String("fault_remediation.error.message", err.Error()),
		)

		return "", err
	}

	span.SetAttributes(
		attribute.String("fault_remediation.cr.name", actualCRName),
		attribute.String("fault_remediation.cr.template", actionKey),
	)

	return actualCRName, nil
}

// CheckMaintenanceCRName reads the CR that holds the name this event would create, before an attempt is counted. It
// returns nil if no CR holds the name or the CR has the rendered target. A CR for another target returns
// ErrMaintenanceCRTargetMismatch, and a CR that cannot be read returns ErrMaintenanceCRUnverified. A CR that cannot be
// rendered returns nil, so that CreateMaintenanceResource reports the error as a failed attempt.
func (c *FaultRemediationClient) CheckMaintenanceCRName(ctx context.Context, healthEventData *events.HealthEventData,
	groupConfig *common.EquivalenceGroupConfig,
) error {
	if len(c.dryRunMode) > 0 {
		return nil
	}

	desired, rendered := c.renderForNameCheck(ctx, healthEventData, groupConfig)
	if !rendered {
		return nil
	}

	existing := &unstructured.Unstructured{}
	existing.SetGroupVersionKind(desired.GroupVersionKind())

	err := c.client.Get(ctx, types.NamespacedName{Namespace: desired.GetNamespace(), Name: desired.GetName()}, existing)
	if apierrors.IsNotFound(err) {
		return nil
	}

	if err != nil {
		return fmt.Errorf("%w: reading maintenance CR %s: %w", ErrMaintenanceCRUnverified, desired.GetName(), err)
	}

	return checkExistingMaintenanceCR(ctx, desired, existing)
}

// renderForNameCheck renders the CR that CreateMaintenanceResource would create, with its equivalence group marker. It
// returns false if the action has no template or the template fails, because CreateMaintenanceResource reports those
// errors and counts the attempt.
func (c *FaultRemediationClient) renderForNameCheck(ctx context.Context, healthEventData *events.HealthEventData,
	groupConfig *common.EquivalenceGroupConfig,
) (*unstructured.Unstructured, bool) {
	healthEvent := healthEventData.HealthEvent
	recommendedActionName := model.GetEffectiveActionName(healthEvent)

	maintenanceResource, selectedTemplate, _, err :=
		c.selectRemediationActionAndTemplate(ctx, recommendedActionName, healthEvent.NodeName)
	if err != nil {
		return nil, false
	}

	templateData := templateDataFromEvent(healthEvent, healthEventData.ID,
		tracing.TraceIDFromMetadata(healthEvent.GetMetadata()), "", recommendedActionName,
		groupConfig.ImpactedEntityScopeValue, maintenanceResource)

	desired, _, err := crdtemplates.Render(selectedTemplate, templateData)
	if err != nil {
		return nil, false
	}

	setEquivalenceGroupMarker(desired, groupConfig.EffectiveEquivalenceGroup)

	return desired, true
}

// templateDataFromEvent builds TemplateData from health event and maintenance resource.
func templateDataFromEvent(healthEvent *protos.HealthEvent, healthEventID, traceID, spanID, recommendedActionName,
	impactedEntityScopeValue string, maintenanceResource config.MaintenanceResource,
) TemplateData {
	return TemplateData{
		NodeName:                 healthEvent.NodeName,
		HealthEventID:            healthEventID,
		TraceID:                  traceID,
		SpanID:                   spanID,
		RecommendedAction:        healthEvent.RecommendedAction,
		RecommendedActionName:    recommendedActionName,
		ImpactedEntityScopeValue: impactedEntityScopeValue,
		HealthEvent:              healthEvent,
		ApiGroup:                 maintenanceResource.ApiGroup,
		Version:                  maintenanceResource.Version,
		Kind:                     maintenanceResource.Kind,
		Namespace:                maintenanceResource.Namespace,
	}
}

// createMaintenanceCR renders the template, sets owner ref, and creates the maintenance CR.
func (c *FaultRemediationClient) createMaintenanceCR(ctx context.Context, selectedTemplate *template.Template,
	templateData TemplateData, actionKey string, group string, node *corev1.Node,
	healthEventData *events.HealthEventData,
) (string, error) {
	ctx, span := tracing.StartSpan(ctx, "fault_remediation.create_maintenance_cr")
	defer span.End()

	slog.InfoContext(ctx, "Creating maintenance CR",
		"node", healthEventData.HealthEvent.NodeName,
		"template", actionKey,
		"nodeUID", node.UID)

	maintenance, yamlStr, err := crdtemplates.Render(selectedTemplate, templateData)
	if err != nil {
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("fault_remediation.error.type", "render_maintenance_template_error"),
			attribute.String("fault_remediation.error.message", err.Error()),
		)
		slog.ErrorContext(ctx, "Failed to render maintenance template", "template", actionKey, "error", err)

		return "", fmt.Errorf("error rendering maintenance template: %w", err)
	}

	slog.DebugContext(ctx, "Generated YAML from template", "template", actionKey, "yaml", yamlStr)
	crdtemplates.SetNodeOwnerRef(maintenance, node)
	setEquivalenceGroupMarker(maintenance, group)

	created, err := c.createOrReuseMaintenanceCR(ctx, maintenance)
	if err != nil {
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("fault_remediation.error.type", "create_maintenance_cr_error"),
			attribute.String("fault_remediation.error.message", err.Error()),
		)

		return "", err
	}

	if !created {
		return maintenance.GetName(), nil
	}

	if healthEventData.HealthEventStatus != nil && healthEventData.HealthEventStatus.DrainFinishTimestamp != nil {
		duration := time.Since(healthEventData.HealthEventStatus.DrainFinishTimestamp.AsTime()).Seconds()
		if duration > 0 {
			slog.InfoContext(ctx, "Fault remediation CR generation duration",
				"duration", duration,
				"node", healthEventData.HealthEvent.NodeName)
			metrics.CRGenerationDuration.Observe(duration)
		}
	}

	slog.InfoContext(ctx, "Created Maintenance CR successfully",
		"crName", maintenance.GetName(), "node", healthEventData.HealthEvent.NodeName, "template", actionKey)

	return maintenance.GetName(), nil
}

// setEquivalenceGroupMarker records on the CR the equivalence group that it remediates. The CR name comes from the
// node and the event ID only, so a later CR can take the name of a deleted CR for another group. The marker lets the
// CR status checks reject a group reference that the new CR does not serve.
func setEquivalenceGroupMarker(maintenance *unstructured.Unstructured, group string) {
	if group == "" {
		return
	}

	annotations := maintenance.GetAnnotations()
	if annotations == nil {
		annotations = map[string]string{}
	}

	annotations[crstatus.EquivalenceGroupAnnotationKey] = group
	maintenance.SetAnnotations(annotations)
}

// ErrMaintenanceCRTargetMismatch reports that a maintenance CR with the generated name already exists
// but does not have the spec that this attempt rendered. The CR name comes from the node and the event ID
// only, so a CR that an earlier version created for another device of the same event can hold the name.
// Callers leave the event unresolved and keep that CR intact.
var ErrMaintenanceCRTargetMismatch = errors.New("existing maintenance CR targets another node or device")

// ErrMaintenanceCRUnverified reports that a maintenance CR with the generated name exists, or existed, but
// could not be read to check its target. Callers handle it like ErrMaintenanceCRTargetMismatch.
var ErrMaintenanceCRUnverified = errors.New("existing maintenance CR could not be verified")

// IsMaintenanceCRCollision reports whether err means that another CR holds, or may hold, the generated name.
// Such an attempt created no CR and observed no failure, so the event stays unresolved and is retried.
func IsMaintenanceCRCollision(err error) bool {
	return errors.Is(err, ErrMaintenanceCRTargetMismatch) || errors.Is(err, ErrMaintenanceCRUnverified)
}

// maxMaintenanceCRCreates bounds the create calls of one attempt. The CR that holds the name can be deleted between
// the create that reports AlreadyExists and the read that verifies it, so the create runs once more.
const maxMaintenanceCRCreates = 2

// createOrReuseMaintenanceCR creates the maintenance CR, or reuses an existing CR with the same name and target. It
// reports whether it created the CR. A CR for another target returns ErrMaintenanceCRTargetMismatch, and a CR that
// cannot be read returns ErrMaintenanceCRUnverified.
func (c *FaultRemediationClient) createOrReuseMaintenanceCR(ctx context.Context,
	maintenance *unstructured.Unstructured,
) (bool, error) {
	for range maxMaintenanceCRCreates {
		err := c.client.Create(ctx, maintenance)
		if err == nil {
			return true, nil
		}

		if !apierrors.IsAlreadyExists(err) {
			return false, fmt.Errorf("failed to create maintenance CR: %w", err)
		}

		existing := &unstructured.Unstructured{}
		existing.SetGroupVersionKind(maintenance.GroupVersionKind())

		key := types.NamespacedName{Namespace: maintenance.GetNamespace(), Name: maintenance.GetName()}

		err = c.client.Get(ctx, key, existing)
		if apierrors.IsNotFound(err) {
			slog.InfoContext(ctx, "Maintenance CR was deleted after the create found it, creating it again",
				"CR", maintenance.GetName())

			continue
		}

		if err != nil {
			return false, fmt.Errorf("%w: reading maintenance CR %s: %w", ErrMaintenanceCRUnverified,
				maintenance.GetName(), err)
		}

		return false, checkExistingMaintenanceCR(ctx, maintenance, existing)
	}

	return false, fmt.Errorf("%w: maintenance CR %s was deleted again before it could be read",
		ErrMaintenanceCRUnverified, maintenance.GetName())
}

// checkExistingMaintenanceCR accepts an existing CR with the generated name only when it has the rendered target and,
// if it carries an equivalence group marker, the same group. Otherwise it keeps the CR and returns
// ErrMaintenanceCRTargetMismatch.
func checkExistingMaintenanceCR(ctx context.Context, desired, existing *unstructured.Unstructured) error {
	desiredGroup := desired.GetAnnotations()[crstatus.EquivalenceGroupAnnotationKey]
	existingGroup := existing.GetAnnotations()[crstatus.EquivalenceGroupAnnotationKey]
	sameGroup := existingGroup == "" || existingGroup == desiredGroup

	if !sameGroup || !targetMatches(desired, existing) {
		slog.WarnContext(ctx, "Maintenance CR already exists for another target; keeping it and leaving the event unresolved",
			"CR", desired.GetName(), "group", desiredGroup, "existingGroup", existingGroup)

		return fmt.Errorf("%w: CR %s does not have the rendered spec of group %s", ErrMaintenanceCRTargetMismatch,
			desired.GetName(), desiredGroup)
	}

	slog.InfoContext(ctx, "Maintenance CR with the generated name has the same target",
		"CR", desired.GetName(), "group", desiredGroup)

	return nil
}

// targetMatches compares the target of the rendered CR with the existing CR. A GPUReset targets its node and its
// complete GPU selector. For other kinds, the rendered spec is the target.
func targetMatches(desired, existing *unstructured.Unstructured) bool {
	if desired.GetKind() == gpuResetKind {
		return gpuResetTargetMatches(desired.Object["spec"], existing.Object["spec"])
	}

	return specMatches(desired.Object["spec"], existing.Object["spec"])
}

const gpuResetKind = "GPUReset"

// gpuResetTargetMatches reports whether two GPUReset specs name the same node and the same GPU selector. Janitor resets
// every UUID and PCI bus ID in the selector, and an omitted or empty selector means all GPUs. The selectors must
// therefore hold the same sets of UUIDs and PCI bus IDs.
func gpuResetTargetMatches(desired, existing any) bool {
	desiredSpec, _ := desired.(map[string]any)
	existingSpec, _ := existing.(map[string]any)

	nodeName, ok := desiredSpec["nodeName"].(string)
	if !ok || nodeName == "" || nodeName != existingSpec["nodeName"] {
		return false
	}

	desiredUUIDs, desiredPCIBusIDs, ok := gpuResetSelector(desiredSpec["selector"])
	if !ok {
		return false
	}

	existingUUIDs, existingPCIBusIDs, ok := gpuResetSelector(existingSpec["selector"])

	return ok && slices.Equal(desiredUUIDs, existingUUIDs) && slices.Equal(desiredPCIBusIDs, existingPCIBusIDs)
}

// gpuResetSelector returns the sorted UUIDs and PCI bus IDs of a GPUReset selector. An omitted selector is empty. It
// returns false for a selector it cannot read, including one with other fields.
func gpuResetSelector(selector any) ([]string, []string, bool) {
	if selector == nil {
		return nil, nil, true
	}

	fields, ok := selector.(map[string]any)
	if !ok {
		return nil, nil, false
	}

	for key := range fields {
		if key != "uuids" && key != "pciBusIDs" {
			return nil, nil, false
		}
	}

	uuids, uuidsOK := stringSet(fields["uuids"])
	pciBusIDs, pciBusIDsOK := stringSet(fields["pciBusIDs"])

	return uuids, pciBusIDs, uuidsOK && pciBusIDsOK
}

// stringSet returns the sorted, unique strings of a list. An omitted list is empty.
func stringSet(value any) ([]string, bool) {
	if value == nil {
		return nil, true
	}

	items, ok := value.([]any)
	if !ok {
		return nil, false
	}

	set := make([]string, 0, len(items))

	for _, item := range items {
		text, ok := item.(string)
		if !ok {
			return nil, false
		}

		set = append(set, text)
	}

	slices.Sort(set)

	return slices.Compact(set), true
}

// specMatches reports whether every leaf of the desired spec equals the value at the same path in the existing spec.
// Fields that only the existing spec has, such as CRD defaults, are ignored. A list matches only a list of the same
// length whose items match in order, so a selector for GPUs A and B does not match a selector for A.
func specMatches(desired, existing any) bool {
	switch typed := desired.(type) {
	case map[string]any:
		return specMapMatches(typed, existing)
	case []any:
		return specListMatches(typed, existing)
	default:
		return scalarsEqual(typed, existing)
	}
}

func specMapMatches(desired map[string]any, existing any) bool {
	existingMap, ok := existing.(map[string]any)
	if !ok {
		return false
	}

	for key, value := range desired {
		if !specMatches(value, existingMap[key]) {
			return false
		}
	}

	return true
}

func specListMatches(desired []any, existing any) bool {
	existingList, ok := existing.([]any)
	if !ok || len(existingList) != len(desired) {
		return false
	}

	for i := range desired {
		if !specMatches(desired[i], existingList[i]) {
			return false
		}
	}

	return true
}

// maxExactNumber is the largest magnitude at which a float64 holds every integer exactly.
const maxExactNumber = 1 << 53

// scalarsEqual compares two leaf values. The rendered template decodes numbers as float64 and the API server returns
// integers as int64, so numbers compare by value. A number with a magnitude above 2^53 can lose digits in the
// rendered template, so it never matches.
func scalarsEqual(desired, existing any) bool {
	desiredNumber, desiredIsNumber := numberValue(desired)
	existingNumber, existingIsNumber := numberValue(existing)

	if desiredIsNumber || existingIsNumber {
		return desiredIsNumber && existingIsNumber && math.Abs(desiredNumber) <= maxExactNumber &&
			math.Abs(existingNumber) <= maxExactNumber && desiredNumber == existingNumber
	}

	return desired == existing
}

// numberValue returns a number as float64. An integer above 2^53 in magnitude is returned as +Inf, so that its
// conversion cannot round it into the exact range.
func numberValue(value any) (float64, bool) {
	switch typed := value.(type) {
	case int:
		return integerValue(int64(typed)), true
	case int32:
		return float64(typed), true
	case int64:
		return integerValue(typed), true
	case float64:
		return typed, true
	default:
		return 0, false
	}
}

func integerValue(value int64) float64 {
	if value > maxExactNumber || value < -maxExactNumber {
		return math.Inf(1)
	}

	return float64(value)
}

// updateRemediationAnnotationIfNeeded updates node remediation state when equivalence group
// and annotation manager are set.
func (c *FaultRemediationClient) updateRemediationAnnotationIfNeeded(ctx context.Context, nodeName string,
	effectiveEquivalenceGroup string, actualCRName, recommendedActionName string,
) error {
	if effectiveEquivalenceGroup == "" || c.annotationManager == nil {
		return nil
	}

	ctx, span := tracing.StartSpan(ctx, "fault_remediation.update_remediation_annotation")
	defer span.End()

	span.SetAttributes(
		attribute.String("fault_remediation.node", nodeName),
		attribute.String("fault_remediation.equivalence_group", effectiveEquivalenceGroup),
		attribute.String("fault_remediation.cr.name", actualCRName),
	)

	err := c.annotationManager.UpdateRemediationState(ctx, nodeName, effectiveEquivalenceGroup,
		actualCRName, recommendedActionName)
	if err != nil {
		slog.WarnContext(ctx, "Failed to update node annotation", "node", nodeName, "error", err)
		tracing.RecordError(span, err)
		span.SetAttributes(attribute.String("fault_remediation.error.type", "update_node_annotation_error"))
		span.SetAttributes(attribute.String("fault_remediation.error.message", err.Error()))

		return fmt.Errorf("failed to update node annotation: %w", err)
	}

	return nil
}

func (c *FaultRemediationClient) selectRemediationActionAndTemplate(
	ctx context.Context,
	recommendedActionName string,
	nodeName string,
) (config.MaintenanceResource, *template.Template, string, error) {
	resource, exists := c.remediationConfig.RemediationActions[recommendedActionName]
	if !exists {
		slog.ErrorContext(ctx, "No remediation configuration found for action",
			"action", recommendedActionName,
			"node", nodeName,
			"availableActions", func() []string {
				actions := make([]string, 0, len(c.remediationConfig.RemediationActions))
				for action := range c.remediationConfig.RemediationActions {
					actions = append(actions, action)
				}

				return actions
			}())

		return config.MaintenanceResource{}, nil, "", fmt.Errorf("no remediation config for action")
	}

	tmpl := c.templates[recommendedActionName]
	if tmpl == nil {
		slog.ErrorContext(ctx, "No template available for remediation action",
			"action", recommendedActionName,
			"node", nodeName)

		return config.MaintenanceResource{}, nil, "", fmt.Errorf("no template available for remediation action")
	}

	return resource, tmpl, recommendedActionName, nil
}

// getNodeForOwnerReference retrieves the node for setting owner reference on the CR.
func (c *FaultRemediationClient) getNodeForOwnerReference(
	ctx context.Context,
	nodeName string,
) (*corev1.Node, error) {
	ctx, span := tracing.StartSpan(ctx, "fault_remediation.get_node_for_owner_reference")
	defer span.End()

	node := &corev1.Node{}

	err := c.client.Get(ctx, types.NamespacedName{
		Name: nodeName,
	}, node)
	if err != nil {
		if apierrors.IsNotFound(err) {
			slog.DebugContext(ctx, "Node no longer exists, skipping CR creation", "node", nodeName)
			tracing.RecordError(span, err)
			span.SetAttributes(attribute.String("fault_remediation.error.type", "node_not_found"))
			span.SetAttributes(attribute.String("fault_remediation.error.message", err.Error()))

			return nil, fmt.Errorf("node not found: %w", err)
		}

		slog.ErrorContext(ctx, "Failed to get node", "node", nodeName, "error", err)
		tracing.RecordError(span, err)
		span.SetAttributes(attribute.String("fault_remediation.error.type", "get_node_error"))
		span.SetAttributes(attribute.String("fault_remediation.error.message", err.Error()))

		return nil, fmt.Errorf("failed to get node: %w", err)
	}

	return node, nil
}

// RunLogCollectorJob creates a log collector Job and waits for completion.
func (c *FaultRemediationClient) RunLogCollectorJob(
	ctx context.Context,
	nodeName string,
	eventUID string,
) (ctrl.Result, error) {
	if len(c.dryRunMode) > 0 {
		slog.InfoContext(ctx, "DRY-RUN: Skipping log collector job for node", "node", nodeName)
		return ctrl.Result{}, nil
	}

	job, result, err := c.launchLogCollectorJob(ctx, nodeName, eventUID)
	if err != nil || !result.IsZero() {
		return result, err
	}

	return c.checkLogCollectorStatus(ctx, nodeName, job)
}

// logCollectorNodeLabelValue returns nodeName if it fits in a label value. Node names can be up to
// 253 characters, so longer names are truncated and suffixed with a hash of the full name, which
// keeps the value unique, deterministic, and ending in an alphanumeric character.
func logCollectorNodeLabelValue(nodeName string) string {
	if len(nodeName) <= labelValueCharactersLimit {
		return nodeName
	}

	sum := sha256.Sum256([]byte(nodeName))
	suffix := hex.EncodeToString(sum[:])[:8]
	prefix := strings.TrimRight(nodeName[:labelValueCharactersLimit-len(suffix)-1], "-_.")

	return prefix + "-" + suffix
}

func (c *FaultRemediationClient) launchLogCollectorJob(
	ctx context.Context,
	nodeName string,
	eventUID string,
) (batchv1.Job, ctrl.Result, error) {
	ctx, span := tracing.StartSpan(ctx, "fault_remediation.launch_log_collector_job")
	defer span.End()

	// Read Job manifest
	manifestPath := os.Getenv(LogCollectorManifestPathEnv)
	if manifestPath == "" {
		manifestPath = filepath.Join(c.templateMountPath, "log-collector-job.yaml")
	}

	// G703: manifestPath is operator-supplied (env var or the chart-mounted
	// template directory), not derived from health-event or user input.
	content, err := os.ReadFile(manifestPath) //nolint:gosec
	if err != nil {
		tracing.RecordError(span, err)
		span.SetAttributes(attribute.String("fault_remediation.error.type", "manifest_read_error"))
		span.SetAttributes(attribute.String("fault_remediation.error.message", err.Error()))
		metrics.LogCollectorErrors.WithLabelValues("manifest_read_error", nodeName).Inc()

		return batchv1.Job{}, ctrl.Result{}, fmt.Errorf("failed to read log collector manifest: %w", err)
	}

	// Create Job from manifest using strong types
	job := &batchv1.Job{}
	if err = yaml.Unmarshal(content, job); err != nil {
		tracing.RecordError(span, err)
		span.SetAttributes(attribute.String("fault_remediation.error.type", "manifest_unmarshal_error"))
		span.SetAttributes(attribute.String("fault_remediation.error.message", err.Error()))
		metrics.LogCollectorErrors.WithLabelValues("manifest_unmarshal_error", nodeName).Inc()

		return batchv1.Job{}, ctrl.Result{}, fmt.Errorf("failed to unmarshal Job manifest: %w", err)
	}

	// Set target node
	job.Spec.Template.Spec.NodeName = nodeName
	if job.Labels == nil {
		job.Labels = map[string]string{}
	}

	labels := map[string]string{
		logCollectorNodeLabel:  logCollectorNodeLabelValue(nodeName),
		logCollectorEventLabel: eventUID,
	}
	maps.Copy(job.Labels, labels)

	// Get job if exists otherwise create
	existingJobs := &batchv1.JobList{}

	err = c.client.List(
		ctx,
		existingJobs,
		client.MatchingLabels(labels),
		client.InNamespace(job.GetNamespace()),
	)
	if err != nil {
		tracing.RecordError(span, err)
		span.SetAttributes(attribute.String("fault_remediation.error.type", "list_log_collector_jobs_error"))
		span.SetAttributes(attribute.String("fault_remediation.error.message", err.Error()))

		return batchv1.Job{}, ctrl.Result{}, err
	}

	// There should not be multiple jobs for same event, in this case return error
	// this will then requeue and wait until the jobs clear
	if len(existingJobs.Items) > 1 {
		err := fmt.Errorf("expecting zero or one log collector job per event per node, found %v", len(existingJobs.Items))
		tracing.RecordError(span, err)
		span.SetAttributes(attribute.String("fault_remediation.error.type", "multiple_log_collector_jobs_error"))
		span.SetAttributes(attribute.String("fault_remediation.error.message", err.Error()))

		return batchv1.Job{}, ctrl.Result{}, err
	}

	if len(existingJobs.Items) == 0 {
		err = c.client.Create(ctx, job)
		if err != nil {
			tracing.RecordError(span, err)
			span.SetAttributes(attribute.String("fault_remediation.error.type", "create_log_collector_job_error"))
			span.SetAttributes(attribute.String("fault_remediation.error.message", err.Error()))

			return batchv1.Job{}, ctrl.Result{}, err
		}
		// if created, requeue to check status later
		return batchv1.Job{}, ctrl.Result{RequeueAfter: controllerRequeueDuration}, nil
	}

	return existingJobs.Items[0], ctrl.Result{}, nil
}

func (c *FaultRemediationClient) checkLogCollectorStatus(
	ctx context.Context,
	nodeName string,
	job batchv1.Job,
) (ctrl.Result, error) {
	// convert to metav1 condition
	conditions := make([]metav1.Condition, len(job.Status.Conditions))
	for i, jc := range job.Status.Conditions {
		conditions[i] = metav1.Condition{
			Type:   string(jc.Type),
			Status: metav1.ConditionStatus(jc.Status),
			Reason: jc.Reason,
		}
	}

	found, err := c.checkLogCollectorComplete(ctx, nodeName, job, conditions)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to check log collector status: %w", err)
	}

	if found {
		return ctrl.Result{}, nil
	}

	found, err = c.checkLogCollectorFailed(ctx, nodeName, job, conditions)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to check log collector status: %w", err)
	}

	if found {
		return ctrl.Result{}, nil
	}

	found, err = c.checkLogCollectorTimedOut(ctx, nodeName, job)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to check log collector status: %w", err)
	}

	if found {
		return ctrl.Result{}, nil
	}

	return ctrl.Result{RequeueAfter: controllerRequeueDuration}, nil
}

func (c *FaultRemediationClient) checkLogCollectorComplete(
	ctx context.Context,
	nodeName string,
	job batchv1.Job,
	conditions []metav1.Condition,
) (bool, error) {
	completeCondition := meta.FindStatusCondition(conditions, string(batchv1.JobComplete))
	if completeCondition == nil || completeCondition.Status != metav1.ConditionTrue {
		return false, nil
	}

	slog.InfoContext(ctx, "Log collector job completed successfully", "job", job.Name)
	// Use job's actual duration instead of custom tracking
	// reconciliation can be called multiple times so use annotation to make sure we're not duplicate recording metrics
	if job.Annotations == nil || job.Annotations[jobMetricsAlreadyCountedAnnotation] != trueStringVal {
		updateJob := job.DeepCopy()
		if updateJob.Annotations == nil {
			updateJob.Annotations = map[string]string{}
		}

		updateJob.Annotations[jobMetricsAlreadyCountedAnnotation] = trueStringVal

		err := c.client.Update(ctx, updateJob)
		if err != nil {
			return false, err
		}

		metrics.LogCollectorJobs.WithLabelValues(nodeName, "success").Inc()

		if job.Status.StartTime != nil {
			duration := job.Status.CompletionTime.Sub(job.Status.StartTime.Time).Seconds()
			metrics.LogCollectorJobDuration.WithLabelValues(nodeName, "success").Observe(duration)

			span := tracing.SpanFromContext(ctx)
			span.SetAttributes(
				attribute.String("fault_remediation.log_collector.job_name", job.Name),
				attribute.String("fault_remediation.log_collector.result", "success"),
				attribute.Float64("fault_remediation.log_collector.duration_seconds", duration),
			)
		}
	}

	return true, nil
}

func (c *FaultRemediationClient) checkLogCollectorFailed(
	ctx context.Context,
	nodeName string,
	job batchv1.Job,
	conditions []metav1.Condition,
) (bool, error) {
	// check if failed
	failedCondition := meta.FindStatusCondition(conditions, string(batchv1.JobFailed))
	if failedCondition == nil || failedCondition.Status != metav1.ConditionTrue {
		return false, nil
	}

	slog.InfoContext(ctx, "Log collector job failed", "job", job.Name)

	// reconciliation can be called multiple times so use annotation to make sure we're not duplicate recording metrics
	if job.Annotations == nil || job.Annotations[jobMetricsAlreadyCountedAnnotation] != trueStringVal {
		if err := c.recordLogCollectorFailureMetrics(ctx, job, nodeName); err != nil {
			return false, err
		}
	}

	// dont return error so reconciliation can continue
	return true, nil
}

// recordLogCollectorFailureMetrics updates the job annotation and records failure metrics.
func (c *FaultRemediationClient) recordLogCollectorFailureMetrics(
	ctx context.Context,
	job batchv1.Job,
	nodeName string,
) error {
	updateJob := job.DeepCopy()
	if updateJob.Annotations == nil {
		updateJob.Annotations = map[string]string{}
	}

	updateJob.Annotations[jobMetricsAlreadyCountedAnnotation] = trueStringVal

	if err := c.client.Update(ctx, updateJob); err != nil {
		return err
	}

	var duration float64

	switch {
	case job.Status.StartTime == nil:
		duration = 0
	case job.Status.CompletionTime != nil:
		duration = job.Status.CompletionTime.Sub(job.Status.StartTime.Time).Seconds()
	default:
		duration = time.Since(job.Status.StartTime.Time).Seconds()
	}

	metrics.LogCollectorJobs.WithLabelValues(nodeName, "failure").Inc()
	metrics.LogCollectorJobDuration.WithLabelValues(nodeName, "failure").Observe(duration)

	span := tracing.SpanFromContext(ctx)
	span.SetAttributes(
		attribute.String("fault_remediation.log_collector.job_name", job.Name),
		attribute.String("fault_remediation.log_collector.outcome", "failure"),
		attribute.Float64("fault_remediation.log_collector.duration_seconds", duration),
	)

	return nil
}

func (c *FaultRemediationClient) checkLogCollectorTimedOut(
	ctx context.Context,
	nodeName string,
	job batchv1.Job,
) (bool, error) {
	timeout := 10 * time.Minute // Default timeout: 10 minutes

	if timeoutEnv := os.Getenv("LOG_COLLECTOR_TIMEOUT"); timeoutEnv != "" {
		if parsed, err := time.ParseDuration(timeoutEnv); err == nil {
			timeout = parsed
		} else {
			slog.WarnContext(ctx, "Invalid LOG_COLLECTOR_TIMEOUT value, using default 10m",
				"timeout-value", timeoutEnv, "error", err)
		}
	}

	// check timeout
	if time.Since(job.CreationTimestamp.Time) <= timeout {
		return false, nil
	}

	slog.InfoContext(ctx, "Log collector job past timeout", "job", job.Name, "timeout", timeout)

	if job.Annotations == nil || job.Annotations[jobMetricsAlreadyCountedAnnotation] != trueStringVal {
		updateJob := job.DeepCopy()
		if updateJob.Annotations == nil {
			updateJob.Annotations = map[string]string{}
		}

		updateJob.Annotations[jobMetricsAlreadyCountedAnnotation] = trueStringVal

		err := c.client.Update(ctx, updateJob)
		if err != nil {
			return false, err
		}

		metrics.LogCollectorJobs.WithLabelValues(nodeName, "timeout").Inc()
		metrics.LogCollectorJobDuration.WithLabelValues(nodeName, "timeout").Observe(timeout.Seconds())

		span := tracing.SpanFromContext(ctx)
		span.SetAttributes(
			attribute.String("fault_remediation.log_collector.job_name", job.Name),
			attribute.String("fault_remediation.log_collector.result", "timeout"),
			attribute.Float64("fault_remediation.log_collector.duration_seconds", timeout.Seconds()),
		)
	}

	return true, nil
}

func (c *FaultRemediationClient) GetConfig() *config.TomlConfig {
	return &c.remediationConfig
}
