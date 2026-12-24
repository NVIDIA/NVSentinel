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
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"strconv"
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
	"k8s.io/apimachinery/pkg/util/validation"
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
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/escalation"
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

	recommendedActionName := healthEventData.Action
	if recommendedActionName == "" {
		recommendedActionName = model.GetEffectiveActionName(healthEvent)
	}

	// The template of a tier sees the action of the tier, not the ladder.
	if healthEventData.Escalation != nil {
		healthEvent = escalation.TierEvent(healthEvent, recommendedActionName)
	}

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

	if err := c.recordPendingRequest(ctx, healthEventData, groupConfig); err != nil {
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("fault_remediation.error.type", "record_pending_request_error"),
			attribute.String("fault_remediation.error.message", err.Error()),
		)

		return "", err
	}

	actualCRName, err := c.createMaintenanceCR(ctx, selectedTemplate, templateData, actionKey, node, healthEventData)
	if err != nil {
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("fault_remediation.error.type", "create_maintenance_cr_error"),
			attribute.String("fault_remediation.error.message", err.Error()),
		)

		return "", err
	}

	if err := c.updateRemediationAnnotationIfNeeded(ctx, healthEvent.NodeName, groupConfig.EffectiveEquivalenceGroup,
		actualCRName, recommendedActionName, healthEventData.Escalation); err != nil {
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

// templateDataFromEvent builds TemplateData from health event and maintenance resource.
func templateDataFromEvent(healthEvent *protos.HealthEvent, healthEventID, traceID, spanID, recommendedActionName,
	impactedEntityScopeValue string, maintenanceResource config.MaintenanceResource,
) TemplateData {
	return TemplateData{
		NodeName:                 healthEvent.NodeName,
		HealthEventID:            healthEventID,
		TraceID:                  traceID,
		SpanID:                   spanID,
		RecommendedAction:        actionCode(recommendedActionName),
		RecommendedActionName:    recommendedActionName,
		ImpactedEntityScopeValue: impactedEntityScopeValue,
		HealthEvent:              healthEvent,
		ApiGroup:                 maintenanceResource.ApiGroup,
		Version:                  maintenanceResource.Version,
		Kind:                     maintenanceResource.Kind,
		Namespace:                maintenanceResource.Namespace,
	}
}

// actionCode returns the RecommendedAction value of the selected action, for templates that branch on
// .RecommendedAction. A rule set or an escalation tier can select an action other than the action of the event, so
// the code comes from the name, not from the event. A custom action is CUSTOM.
func actionCode(actionName string) protos.RecommendedAction {
	if value, ok := protos.RecommendedAction_value[actionName]; ok {
		return protos.RecommendedAction(value)
	}

	return protos.RecommendedAction_CUSTOM
}

// createMaintenanceCR renders the template, sets owner ref, and creates the maintenance CR.
func (c *FaultRemediationClient) createMaintenanceCR(ctx context.Context, selectedTemplate *template.Template,
	templateData TemplateData, actionKey string, node *corev1.Node,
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

	legacy, err := c.nameRequest(ctx, maintenance, templateData, healthEventData)
	if err != nil {
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("fault_remediation.error.type", "read_legacy_maintenance_cr_error"),
			attribute.String("fault_remediation.error.message", err.Error()),
		)

		return "", err
	}

	if legacy {
		slog.InfoContext(ctx, "Reusing the maintenance CR that an earlier version created for the event",
			"CR", maintenance.GetName(), "node", healthEventData.HealthEvent.NodeName)

		return maintenance.GetName(), nil
	}

	crdtemplates.SetNodeOwnerRef(maintenance, node)

	// The name identifies the request (see RequestCRName), so a CR that already has it is the CR of this request.
	err = c.client.Create(ctx, maintenance)
	if apierrors.IsAlreadyExists(err) {
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("fault_remediation.error.type", "maintenance_cr_already_exists_error"),
			attribute.String("fault_remediation.error.message", err.Error()),
		)

		slog.InfoContext(ctx, "Maintenance CR already exists for node, treating as success",
			"CR", maintenance.GetName(), "node", healthEventData.HealthEvent.NodeName)

		return maintenance.GetName(), nil
	}

	if err != nil {
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("fault_remediation.error.type", "create_maintenance_cr_error"),
			attribute.String("fault_remediation.error.message", err.Error()),
		)

		return "", fmt.Errorf("failed to create maintenance CR: %w", err)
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

// recordPendingRequest records the CR of a request that follows another CR of its ladder as the pending request of the
// fault, before the CR is created. The name of such a CR does not depend on the event, so it is known before the
// create. If the record of the tier fails after the create, a later event still finds the CR through this record.
func (c *FaultRemediationClient) recordPendingRequest(ctx context.Context, healthEventData *events.HealthEventData,
	groupConfig *common.EquivalenceGroupConfig) error {
	follows := requestFollows(healthEventData)
	if follows == "" || c.annotationManager == nil {
		return nil
	}

	crName := tierRequestCRName(follows, groupConfig.ImpactedEntityScopeValue, healthEventData.Escalation.Tier)

	return c.annotationManager.RecordPendingRequest(ctx, healthEventData.HealthEvent.GetNodeName(),
		*healthEventData.Escalation, crName, groupConfig.EffectiveEquivalenceGroup)
}

// nameRequest sets the name of the maintenance CR of the request. It reports true when a CR that an earlier version
// created for the event exists under the rendered name, which the request then reuses.
func (c *FaultRemediationClient) nameRequest(ctx context.Context, maintenance *unstructured.Unstructured,
	templateData TemplateData, healthEventData *events.HealthEventData) (bool, error) {
	tier := requestTier(healthEventData)
	target := templateData.ImpactedEntityScopeValue

	switch {
	// Kubernetes mode creates each maintenance CR under the name of its record, so the next pass finds it by that name.
	case healthEventData.RequestName != "":
		maintenance.SetName(healthEventData.RequestName)

		return false, nil
	// The name of the CR that the request follows, not of the event, so another event for the same step of the
	// ladder finds this CR under the same name, also when the record of the CR on the node failed.
	case requestFollows(healthEventData) != "":
		maintenance.SetName(tierRequestCRName(requestFollows(healthEventData), target, tier))

		return false, nil
	}

	legacy, err := c.legacyCRExists(ctx, maintenance, tier)
	if err != nil || legacy {
		return legacy, err
	}

	maintenance.SetName(tierRequestCRName(maintenance.GetName(), target, tier))

	return false, nil
}

// legacyCRExists reports whether a CR exists under the name that the template rendered, with no hash of the request.
// Earlier versions created each CR under that name, and in database mode they recorded it on the node only after the
// create. If that record failed before an upgrade, the retry of the event finds no recorded CR. It then reuses the CR
// under the rendered name, as earlier versions did, so the request does not get a second CR. Remove this in a later
// release.
//
// Earlier versions ran no tier of an escalation ladder past the first, so a CR of a later tier never has that name.
func (c *FaultRemediationClient) legacyCRExists(ctx context.Context,
	maintenance *unstructured.Unstructured, tier int,
) (bool, error) {
	if tier != firstEscalationTier {
		return false, nil
	}

	existing := &unstructured.Unstructured{}
	existing.SetGroupVersionKind(maintenance.GroupVersionKind())

	key := types.NamespacedName{Namespace: maintenance.GetNamespace(), Name: maintenance.GetName()}

	err := c.client.Get(ctx, key, existing)
	if apierrors.IsNotFound(err) {
		return false, nil
	}

	if err != nil {
		return false, fmt.Errorf("failed to read maintenance CR %s of an earlier version: %w", key.Name, err)
	}

	return true, nil
}

// updateRemediationAnnotationIfNeeded updates node remediation state when equivalence group
// and annotation manager are set.
func (c *FaultRemediationClient) updateRemediationAnnotationIfNeeded(ctx context.Context, nodeName string,
	effectiveEquivalenceGroup string, actualCRName, recommendedActionName string, tier *annotation.EscalationTier,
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
		actualCRName, recommendedActionName, tier)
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
	return boundName(nodeName, labelValueCharactersLimit)
}

// boundName returns name when it has at most limit characters. Else it truncates name and adds a hash of the full name,
// so the result stays unique, deterministic and ends in an alphanumeric character.
func boundName(name string, limit int) string {
	if len(name) <= limit {
		return name
	}

	sum := sha256.Sum256([]byte(name))
	suffix := hex.EncodeToString(sum[:])[:8]
	prefix := strings.TrimRight(name[:limit-len(suffix)-1], "-_.")

	return prefix + "-" + suffix
}

// firstEscalationTier is the tier of a fault without an escalation ladder, and of the first tier of a ladder.
const firstEscalationTier = 1

// requestTier returns the tier of the escalation ladder that the request is for.
func requestTier(healthEventData *events.HealthEventData) int {
	if healthEventData.Escalation == nil {
		return firstEscalationTier
	}

	return healthEventData.Escalation.Tier
}

// requestFollows returns the maintenance CR that the request follows on its escalation ladder, or empty for none.
func requestFollows(healthEventData *events.HealthEventData) string {
	if healthEventData.Escalation == nil {
		return ""
	}

	return healthEventData.Escalation.Follows
}

// requestSuffixLength is the number of hex characters of the hash that RequestCRName appends.
const requestSuffixLength = 8

// RequestCRName returns the name of the maintenance CR of a request: the name that the template rendered, then a dash
// and a hash of the rendered name, the target and the escalation tier. The template names the CR after the node and
// the event, and one event can lead to more than one request: the target changes when an upgrade or a configuration
// change selects another entity, and each tier of an escalation ladder is a request of its own. With the hash, a CR
// that already has the name is the CR of the same request. When the name is too long, the rendered part is shortened
// (see boundName) and the hash is kept. The hash covers the whole rendered name, so two rendered names never share a
// CR name.
func RequestCRName(rendered, target string) string {
	return tierRequestCRName(rendered, target, firstEscalationTier)
}

// tierRequestCRName is RequestCRName for a tier of an escalation ladder.
func tierRequestCRName(rendered, target string, tier int) string {
	sum := sha256.Sum256([]byte(rendered + "\x00" + target + "\x00" + strconv.Itoa(tier)))
	suffix := hex.EncodeToString(sum[:])[:requestSuffixLength]

	return boundName(rendered, validation.DNS1123SubdomainMaxLength-len(suffix)-1) + "-" + suffix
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

// RequestName returns the name of the maintenance CR for the event and the action actionName. It is the
// metadata.name of the rendered template, with no trace ID and no span ID. It creates nothing. Kubernetes mode keeps
// the name in the remediation record and creates the maintenance CR under it (HealthEventData.RequestName). A template
// that renders no name is an error, because fault-remediation finds each request by its name after a restart
// (ADR-067). A name that changes with the trace ID or the span ID is also an error. With no IDs, such a name is not the
// name of one fault: it can be the same for each fault of the node, or not a valid name.
//
// The API server refuses an object name of more than 253 characters, and the event ID of Kubernetes mode is long. So a
// name of more than 253 characters gets a hash of the full name in place of its end (see boundName). Each try of the
// fault then gets the same name. A name that is not a valid object name after that is an error, so dry run fails as
// live mode does.
func (c *FaultRemediationClient) RequestName(ctx context.Context, actionName string, healthEvent *protos.HealthEvent,
	healthEventID string, groupConfig *common.EquivalenceGroupConfig) (string, error) {
	resource, tmpl, _, err := c.selectRemediationActionAndTemplate(ctx, actionName, healthEvent.NodeName)
	if err != nil {
		return "", fmt.Errorf("error selecting remediation action and template: %w", err)
	}

	data := templateDataFromEvent(healthEvent, healthEventID, "", "", actionName, groupConfig.ImpactedEntityScopeValue,
		resource)

	obj, _, err := crdtemplates.Render(tmpl, data)
	if err != nil {
		return "", fmt.Errorf("error rendering maintenance template: %w", err)
	}

	if obj.GetName() == "" {
		return "", fmt.Errorf("the maintenance template of action %s renders no metadata.name", actionName)
	}

	data.TraceID, data.SpanID = requestNameTraceID, requestNameSpanID

	traced, _, err := crdtemplates.Render(tmpl, data)
	if err != nil {
		return "", fmt.Errorf("error rendering maintenance template: %w", err)
	}

	if traced.GetName() != obj.GetName() {
		return "", fmt.Errorf("the maintenance template of action %s renders metadata.name from the trace ID or the "+
			"span ID", actionName)
	}

	name := RequestCRName(obj.GetName(), groupConfig.ImpactedEntityScopeValue)
	if errs := validation.IsDNS1123Subdomain(name); len(errs) > 0 {
		return "", fmt.Errorf("the maintenance template of action %s renders the invalid metadata.name %q: %s",
			actionName, name, strings.Join(errs, "; "))
	}

	return name, nil
}

// requestNameTraceID and requestNameSpanID are the IDs of the second render of RequestName, in the W3C trace context
// format. A name that differs from the first render, which has no IDs, depends on them.
const (
	requestNameTraceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	requestNameSpanID  = "00f067aa0ba902b7"
)
