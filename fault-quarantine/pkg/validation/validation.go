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

package validation

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"text/template"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/nvidia/nvsentinel/commons/pkg/drain"
	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/commons/pkg/templates"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/config"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/evaluator"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/informer"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

// maxQuarantineValidationHealthEvents bounds how many entries the quarantineValidationHealthEvent annotation can
// hold. When exceeded, the oldest entries are dropped.
const maxQuarantineValidationHealthEvents = 10

// FullyDrained reports whether the drains of a node let a ValidationRequest run for the events of its quarantine
// session.
type FullyDrained func(ctx context.Context, nodeName string, events []*protos.HealthEvent) (bool, error)

type ValidationClient struct {
	k8sClient       *informer.FaultQuarantineClient
	fullyDrained    FullyDrained
	nodeSessionMode bool

	validationRuleSets        []evaluator.RuleSetEvaluatorIface
	validationRuleSetTestsMap map[string][]string

	resourceTemplate *template.Template
	resourceGVR      schema.GroupVersionResource
}

type templateData struct {
	NodeName  string
	SessionID string
	Tests     []string
	TraceID   string
	SpanID    string
}

func (c *ValidationClient) UsesEventHandoff() bool {
	return c.usesEventHandoff(c.resourceGVR)
}

// NewNodeStoreValidationClient releases a NodeHealth session without a database recovery event.
func NewNodeStoreValidationClient(cfg config.TomlConfig, k8sClient *informer.FaultQuarantineClient,
	fullyDrained FullyDrained) (*ValidationClient, error) {
	c, err := NewValidationClientWithDrainCheck(cfg, k8sClient, fullyDrained)
	if c != nil {
		c.nodeSessionMode = true
	}

	return c, err
}

// NewValidationClient returns a client that reads the drain history of the events from the datastore.
func NewValidationClient(cfg config.TomlConfig, k8sClient *informer.FaultQuarantineClient,
	healthEventStore datastore.HealthEventStore) (*ValidationClient, error) {
	check := datastoreDrainCheck{
		k8sClient:           k8sClient,
		healthEventStore:    healthEventStore,
		partialDrainEnabled: cfg.Validation.PartialDrainEnabled,
	}

	return NewValidationClientWithDrainCheck(cfg, k8sClient, check.isSessionDrained)
}

// datastoreDrainCheck is the drain check of database mode. It reads the drain history of the events from the
// datastore.
type datastoreDrainCheck struct {
	k8sClient           *informer.FaultQuarantineClient
	healthEventStore    datastore.HealthEventStore
	partialDrainEnabled bool
}

// NewValidationClientWithDrainCheck returns a client that asks fullyDrained whether a ValidationRequest can run. It
// returns nil when validation is disabled or has no rule sets.
func NewValidationClientWithDrainCheck(cfg config.TomlConfig, k8sClient *informer.FaultQuarantineClient,
	fullyDrained FullyDrained) (*ValidationClient, error) {
	if !cfg.Validation.Enabled || len(cfg.Validation.RuleSets) == 0 {
		return nil, nil
	}

	ruleSetMetas := make([]config.RuleSetMeta, len(cfg.Validation.RuleSets))
	for i, ruleSet := range cfg.Validation.RuleSets {
		ruleSetMetas[i] = ruleSet.RuleSetMeta
	}

	validationRuleSets, err := evaluator.InitializeRuleSetEvaluators(ruleSetMetas, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize validation rule set evaluators: %w", err)
	}

	validationRuleSetTestsMap := make(map[string][]string, len(cfg.Validation.RuleSets))
	for _, ruleSet := range cfg.Validation.RuleSets {
		validationRuleSetTestsMap[ruleSet.Name] = ruleSet.Tests
	}

	validationTemplate, err := templates.LoadTemplate(cfg.Validation.TemplateMountPath, cfg.Validation.TemplateFileName,
		"validation")
	if err != nil {
		return nil, fmt.Errorf("failed to load ValidationRequest template: %w", err)
	}

	gvr := schema.GroupVersionResource{
		Group:    cfg.Validation.ApiGroup,
		Version:  cfg.Validation.Version,
		Resource: cfg.Validation.Resource,
	}

	return &ValidationClient{
		validationRuleSets:        validationRuleSets,
		validationRuleSetTestsMap: validationRuleSetTestsMap,
		k8sClient:                 k8sClient,
		fullyDrained:              fullyDrained,
		resourceTemplate:          validationTemplate,
		resourceGVR:               gvr,
	}, nil
}

/*
This is called whenever a new unhealthy HealthEvent is added to the quarantineHealthEvent annotation. Specifically,
if a new HealthEvent is added to the quarantineHealthEvent annotation from either a Quarantined or AlreadyQuarantined
event, we will also evaluate if that unhealthy HealthEvent requires a validation test. If one of these events
requires one or more validation tests, we will add the event to the quarantineValidationHealthEvent annotation.

1. We inherit the same de-duping behavior which is provided by the quarantineHealthEvent annotation to only track
HealthEvents with a unique HealthEventKey (which is a subset of HealthEvent properties). In other words, even if we
process all new unhealthy HealthEvents, we will only consider it for validation tests if it resulted in us updating
our annotation on either a Quarantined or AlreadyQuarantined event. As a result, we will not capture any tests from
duplicated events which are derived from properties outside of what's included in HealthEventKey.

Recall that we do not remove events from quarantineValidationHealthEvent throughout the quarantine session compared
to the quarantineHealthEvent where we remove events as soon as a matching healthy event clears it. This could
result in us tracking duplicated events for the same HealthEventKey if an event recovers and goes back to unhealthy
as part of the same session (meaning some other unhealthy event with a different HealthEventKey also existed and
prevented an Unquarantined event). To avoid this, we would need quarantineValidationHealthEvent to maintain its own
de-duplicating on the HealthEventKey in the future. Note that if there was a single flappy error, we'd immediately
create the ValidationRequest (so this annotation build up could only occur if there was a persistent error that
occurred alongside the flapping error).

2. Related to the above, since we only track unhealthy HealthEvents which result in Quarantined or AlreadyQuarantined
events, we will not allow events to contribute tests from the validation rule-set if they do not satisfy the primary
fault-quarantine rule-set.

3. We have multiple levels of de-duplication to track
a. HealthEvent de-duplication: as discussed above, we de-duplicate HealthEvents with the same HealthEventKey by
leveraging the quarantineHealthEvent.
b. Test de-duplication within 1 HealthEvent: if a validation rule-set evaluation results in the same test being
required multiple times for the same fault, we will ensure that only unique tests are requested per event.
c. Test de-duplication across HealthEvents: this isn't relevant to the node annotation update here and is covered
in FetchValidationTestsFromQuarantineSession when the node is unquarantined. When processing all HealthEvents
which required a validation test, we will build up a unique list of tests requested across all events to include
as part of a single validation test.
*/
func (c *ValidationClient) UpdateQuarantineValidationAnnotation(ctx context.Context,
	existingQuarantineValidationAnnotation string, event *protos.HealthEvent) (string, error) {
	tests := c.getTestsForHealthEvent(ctx, event)
	if len(tests) == 0 {
		return existingQuarantineValidationAnnotation, nil
	}

	var events []common.HealthEventWithTests
	if len(existingQuarantineValidationAnnotation) != 0 {
		if err := json.Unmarshal([]byte(existingQuarantineValidationAnnotation), &events); err != nil {
			return "", fmt.Errorf("failed to parse validation annotation: %w", err)
		}
	}

	events = append(events, common.HealthEventWithTests{HealthEvent: event, Tests: tests})
	// Only keep the newest events up to a limit of maxQuarantineValidationHealthEvents
	if len(events) > maxQuarantineValidationHealthEvents {
		events = events[len(events)-maxQuarantineValidationHealthEvents:]
	}

	data, err := json.Marshal(events)
	if err != nil {
		return "", fmt.Errorf("failed to marshal validation annotation for node %s: %w", event.NodeName, err)
	}

	return string(data), nil
}

/*
When a healthy HealthEvent removes the last entry from the node's quarantineHealthEvent, which results in an
UnQuarantined event, this function is called to compute the final list of tests required for validation. If no
unhealthy events required validation tests during the quarantine session or if none of these unhealthy events
successfully completed a full drain, we will skip creating a ValidationRequest targeting the given node
and list of tests. Recall that we compute a unique set of tests across all unhealthy events during the session.

Example quarantineValidationHealthEvent annotation:

[

	{
	  "version": 1,
	  "agent": "syslog-health-monitor",
	  "componentClass": "GPU",
	  "checkName": "GpuFallenOffBus",
	  "isFatal": true,
	  "recommendedAction": 24,
	  "entitiesImpacted": [
	    { "entityType": "GPU_UUID", "entityValue": "GPU-5e6f7a8b-0000-0000-0000-000000000000" }
	  ],
	  "nodeName": "node-123",
	  "id": "70bd4fc9ffa9f5eca91c340d",
	  "generatedTimestamp": "2026-08-28T10:22:00Z",
	  "tests": ["dcgm-diag-test"]
	}

]

Resulting ValidationRequest:

	{
	  "apiVersion": "nvsentinel.nvidia.com/v1alpha1",
	  "kind": "ValidationRequest",
	  "metadata": {
	    "name": "node-123-validation-88d1268a2995",
	    "labels": {
	      "app.kubernetes.io/managed-by": "nvsentinel"
	    }
	  },
	  "spec": {
	    "nodes": [
	      { "name": "node-123" }
	    ],
	    "tests": [
	      "dcgm-diag-test"
	    ]
	  }
	}
*/
func (c *ValidationClient) FetchValidationTestsFromQuarantineSession(ctx context.Context, nodeName,
	quarantineValidationAnnotation, admittedSession string) ([]string, string, error) {
	session, err := parseValidationSession(nodeName, quarantineValidationAnnotation)
	if err != nil || session == nil {
		return nil, "", err
	}

	// The existing VR already passed the drain check; its source records may since have expired.
	if admittedSession != "" && admittedSession == session.id {
		return session.tests, session.id, nil
	}

	isDrained, err := c.fullyDrained(ctx, nodeName, session.events)
	if err != nil {
		return nil, "", err
	}

	if !isDrained {
		slog.InfoContext(ctx, "Skipping validation: no contributing event completed its drain", "node", nodeName)

		return nil, "", nil
	}

	return session.tests, session.id, nil
}

type validationSession struct {
	events []*protos.HealthEvent
	tests  []string
	id     string
}

// Both paths derive the same request from the Node. Only creation needs proof of a completed drain.
func parseValidationSession(nodeName, raw string) (*validationSession, error) {
	if raw == "" {
		return nil, nil
	}

	var eventsWithTests []common.HealthEventWithTests
	if err := json.Unmarshal([]byte(raw), &eventsWithTests); err != nil {
		return nil, fmt.Errorf("failed to parse validation annotation for node %s: %w", nodeName, err)
	}

	events := make([]*protos.HealthEvent, 0, len(eventsWithTests))
	seenTests := make(map[string]struct{})

	var tests, eventIDs []string

	for _, event := range eventsWithTests {
		if event.HealthEvent == nil {
			continue
		}

		events = append(events, event.HealthEvent)

		if len(event.Tests) == 0 {
			continue
		}

		eventIDs = append(eventIDs, event.Id)

		for _, test := range event.Tests {
			if _, ok := seenTests[test]; !ok {
				seenTests[test] = struct{}{}
				tests = append(tests, test)
			}
		}
	}

	sort.Strings(tests)
	sort.Strings(eventIDs)

	return &validationSession{events: events, tests: tests, id: sessionID(eventIDs)}, nil
}

// drainFinishedStates are the node states that follow a completed drain.
var drainFinishedStates = map[statemanager.NVSentinelStateLabelValue]bool{
	statemanager.DrainSucceededLabelValue:       true,
	statemanager.RemediatingLabelValue:          true,
	statemanager.RemediationSucceededLabelValue: true,
	statemanager.RemediationFailedLabelValue:    true,
	statemanager.RemediationStoppedLabelValue:   true,
}

// isSessionDrained reports whether an event of the quarantine session completed a full drain. An
// event of the session that is gone, as after the MongoDB TTL or the PostgreSQL retention deleted
// it, cannot show whether the node was drained. The node's state label then decides, when it can
// show a full drain (labelShowsFullDrain): a node whose drain finished is validated, so it is not
// uncordoned without its tests; a node still draining is not, so the tests do not run next to its
// pods.
func (c datastoreDrainCheck) isSessionDrained(ctx context.Context, nodeName string,
	events []*protos.HealthEvent) (bool, error) {
	isDrained, err := drain.IsNodeDrained(ctx, c.healthEventStore, nodeName, events, "", nil,
		c.partialDrainEnabled)
	if errors.Is(err, drain.ErrHealthEventNotFound) {
		if reason := labelCannotShowFullDrain(c.partialDrainEnabled, events); reason != "" {
			slog.InfoContext(ctx, "An event of the quarantine session is no longer in the datastore, and the node "+
				"state cannot show a full drain; skipping validation", "node", nodeName, "reason", reason, "error", err)

			return false, nil
		}

		return c.nodeStateShowsDrainFinished(ctx, nodeName, err)
	}

	if err != nil {
		return false, fmt.Errorf("failed to look up drain status for node %s: %w", nodeName, err)
	}

	return isDrained, nil
}

// labelCannotShowFullDrain returns why the node's state label cannot show a full drain of the
// session, or "" when it can. node-drainer also sets drain-succeeded after a partial drain, and
// after a drain that DrainOverrides.Skip skipped, and neither drains the rest of the node.
func labelCannotShowFullDrain(partialDrainEnabled bool, events []*protos.HealthEvent) string {
	if partialDrainEnabled {
		return "partial drain is enabled"
	}

	for _, event := range events {
		if event.GetDrainOverrides().GetSkip() {
			return "an event of the session skipped its drain"
		}
	}

	return ""
}

// nodeStateShowsDrainFinished reports whether the node's state label shows a finished drain. It
// decides for a quarantine session whose events are gone (notFound).
func (c datastoreDrainCheck) nodeStateShowsDrainFinished(ctx context.Context, nodeName string,
	notFound error) (bool, error) {
	node, err := c.k8sClient.NodeInformer.GetNode(nodeName)
	if err != nil {
		return false, fmt.Errorf("failed to get node %s for its drain state: %w", nodeName, err)
	}

	state := statemanager.NVSentinelStateLabelValue(node.Labels[statemanager.NVSentinelStateLabelKey])
	if !drainFinishedStates[state] {
		slog.InfoContext(ctx, "An event of the quarantine session is no longer in the datastore, and the node "+
			"state shows no finished drain; skipping validation", "node", nodeName, "state", state, "error", notFound)

		return false, nil
	}

	slog.WarnContext(ctx, "An event of the quarantine session is no longer in the datastore; validating, as "+
		"the node state shows a finished drain", "node", nodeName, "state", state, "error", notFound)

	return true, nil
}

func (c *ValidationClient) CreateValidationRequest(ctx context.Context, node *corev1.Node, tests []string, sessionID,
	traceID, spanID, recoveryID string) (informer.NodeCleanupGuard, bool, error) {
	data := templateData{
		NodeName:  node.Name,
		SessionID: sessionID,
		Tests:     tests,
		TraceID:   traceID,
		SpanID:    spanID,
	}

	validationObject, _, err := templates.Render(c.resourceTemplate, data)
	if err != nil {
		return nil, false, fmt.Errorf("failed to render ValidationRequest for node %s: %w", node.Name, err)
	}

	templates.SetNodeOwnerRef(validationObject, node)

	if c.UsesEventHandoff() {
		if recoveryID == "" {
			return nil, false, fmt.Errorf("%w: %w: missing recovery event ID", common.ErrValidationHandoffPending,
				common.ErrValidationRequestNotPersisted)
		}

		annotations := validationObject.GetAnnotations()
		if annotations == nil {
			annotations = map[string]string{}
		}

		annotations[common.ValidationRecoveryEventID] = recoveryID
		validationObject.SetAnnotations(annotations)
	}

	return c.createValidationRequestHandoff(ctx, c.resourceGVR, validationObject)
}

// ObserveRegisteredHandoff derives the request for this quarantine without creating a replacement.
func (c *ValidationClient) ObserveRegisteredHandoff(ctx context.Context,
	node *corev1.Node) (string, informer.NodeCleanupGuard, error) {
	if !c.UsesEventHandoff() {
		return "", nil, nil
	}

	session, err := parseValidationSession(node.Name,
		node.Annotations[common.QuarantineValidationHealthEventAnnotationKey])
	if err != nil || session == nil || len(session.tests) == 0 {
		return "", nil, err
	}

	expected, _, err := templates.Render(c.resourceTemplate,
		templateData{NodeName: node.Name, SessionID: session.id, Tests: session.tests})
	if err != nil {
		return "", nil, err
	}

	templates.SetNodeOwnerRef(expected, node)

	return c.observeValidationHandoff(ctx, expected)
}

func (c *ValidationClient) getTestsForHealthEvent(ctx context.Context, event *protos.HealthEvent) []string {
	seen := make(map[string]struct{})

	var tests []string

	for _, eval := range c.validationRuleSets {
		result, err := eval.Evaluate(ctx, event)
		if err != nil {
			slog.WarnContext(ctx, "Error evaluating validation ruleset", "ruleset", eval.GetName(), "error", err)
			continue
		}

		if result != common.RuleEvaluationSuccess {
			continue
		}

		for _, test := range c.validationRuleSetTestsMap[eval.GetName()] {
			if _, ok := seen[test]; ok {
				continue
			}

			seen[test] = struct{}{}

			tests = append(tests, test)
		}
	}

	return tests
}

// sessionID derives a deterministic name suffix from the sorted event IDs that contributed tests.
func sessionID(eventIDs []string) string {
	sum := sha256.Sum256([]byte(strings.Join(eventIDs, ",")))
	return hex.EncodeToString(sum[:])[:12]
}
