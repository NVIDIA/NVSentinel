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

package reconciler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"

	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	fqcommon "github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	fqannotation "github.com/nvidia/nvsentinel/fault-quarantine/pkg/healthEventsAnnotation"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/annotation"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/common"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/config"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/crstatus"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/events"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/metrics"
	"github.com/nvidia/nvsentinel/store-client/pkg/client"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

func TestUnresolvedRemediationReadyEventsQuery_OnlyCompletedDrains(t *testing.T) {
	t.Parallel()

	filter := unresolvedRemediationReadyEventsQueryUpTo("", time.Time{}).ToMongo()
	assert.Equal(t, map[string]any{
		"$in": []any{string(model.StatusSucceeded), string(model.AlreadyDrained)},
	}, filter["healtheventstatus.userpodsevictionstatus.status"])
}

// MockK8sClient is a mock implementation of K8sClient interface
type MockK8sClient struct {
	createMaintenanceResourceFn func(ctx context.Context, healthEventData *events.HealthEventData,
		groupConfig *common.EquivalenceGroupConfig) (string, error)
	runLogCollectorJobFn      func(ctx context.Context, nodeName string) (ctrl.Result, error)
	annotationManagerOverride annotation.NodeAnnotationManagerInterface
	mockStatusChecker         *mockStatusChecker
	// configOverride replaces the default configuration that GetConfig returns.
	configOverride *config.TomlConfig
}

type MockNodeReader struct {
	getFn func(ctx context.Context, key ctrlclient.ObjectKey, obj ctrlclient.Object) error
}

func newMockNodeReader(annotations map[string]string) *MockNodeReader {
	return &MockNodeReader{
		getFn: func(_ context.Context, key ctrlclient.ObjectKey, obj ctrlclient.Object) error {
			node := obj.(*corev1.Node)
			node.Name = key.Name
			node.Annotations = annotations

			return nil
		},
	}
}

func (m *MockNodeReader) Get(
	ctx context.Context,
	key ctrlclient.ObjectKey,
	obj ctrlclient.Object,
	_ ...ctrlclient.GetOption,
) error {
	return m.getFn(ctx, key, obj)
}

func (m *MockNodeReader) List(
	context.Context,
	ctrlclient.ObjectList,
	...ctrlclient.ListOption,
) error {
	return nil
}

func (m *MockK8sClient) CreateMaintenanceResource(ctx context.Context, healthEventData *events.HealthEventData, groupConfig *common.EquivalenceGroupConfig) (string, error) {
	return m.createMaintenanceResourceFn(ctx, healthEventData, groupConfig)
}

// RequestName returns the name that the shipped templates render.
func (m *MockK8sClient) RequestName(_ context.Context, _ string, healthEvent *protos.HealthEvent, healthEventID string,
	_ *common.EquivalenceGroupConfig) (string, error) {
	return "maintenance-" + healthEvent.GetNodeName() + "-" + healthEventID, nil
}

func (m *MockK8sClient) RunLogCollectorJob(ctx context.Context, nodeName string, eventId string) (ctrl.Result, error) {
	return m.runLogCollectorJobFn(ctx, nodeName)
}

func (m *MockK8sClient) GetAnnotationManager() annotation.NodeAnnotationManagerInterface {
	return m.annotationManagerOverride
}

func (m *MockK8sClient) GetStatusChecker() crstatus.CRStatusCheckerInterface {
	return m.mockStatusChecker
}

type mockStatusChecker struct {
	shouldSkip []bool
	states     []crstatus.CRState
	stateByCR  map[string]crstatus.CRState
	errByCR    map[string]error
	finishedAt map[string]time.Time
	callCount  int
}

func (statusChecker *mockStatusChecker) GetCRState(_ context.Context, _, crName, _ string) (crstatus.CRState, error) {
	if err, ok := statusChecker.errByCR[crName]; ok {
		return "", err
	}

	return statusChecker.crState(crName), nil
}

func (statusChecker *mockStatusChecker) GetCRResult(ctx context.Context, actionName, crName,
	group string) (crstatus.CRState, time.Time, error) {
	state, err := statusChecker.GetCRState(ctx, actionName, crName, group)

	return state, statusChecker.finishedAt[crName], err
}

func (statusChecker *mockStatusChecker) crState(crName string) crstatus.CRState {
	if statusChecker.stateByCR != nil {
		return statusChecker.stateByCR[crName]
	}

	if statusChecker.states != nil {
		state := statusChecker.states[statusChecker.callCount]
		if statusChecker.callCount < len(statusChecker.states)-1 {
			statusChecker.callCount++
		}

		return state
	}

	shouldSkip := statusChecker.shouldSkip[statusChecker.callCount]
	if statusChecker.callCount < len(statusChecker.shouldSkip)-1 {
		statusChecker.callCount++
	}
	if shouldSkip {
		return crstatus.CRStateInProgress
	}

	return crstatus.CRStateFailed
}

func (m *MockK8sClient) GetConfig() *config.TomlConfig {
	if m.configOverride != nil {
		return m.configOverride
	}

	return &config.TomlConfig{
		RemediationActions: map[string]config.MaintenanceResource{
			protos.RecommendedAction_RESTART_BM.String(): {
				EquivalenceGroup: "restart",
			},
			protos.RecommendedAction_COMPONENT_RESET.String(): {
				EquivalenceGroup: "restart",
			},
		},
	}
}

// MockDatabaseClient is a mock implementation of DatabaseClient
type MockDatabaseClient struct {
	updateDocumentFn func(ctx context.Context, filter any, update any) (*client.UpdateResult, error)
	countDocumentsFn func(ctx context.Context, filter any, options *client.CountOptions) (int64, error)
	findFn           func(ctx context.Context, filter any, options *client.FindOptions) (client.Cursor, error)
}

type MockCRStatusChecker struct {
	isSuccessful bool
}

func (m *MockCRStatusChecker) IsSuccessful(ctx context.Context, crName string) bool {
	return m.isSuccessful
}

type TestCRStatusChecker struct {
	mock *MockCRStatusChecker
}

func (t *TestCRStatusChecker) IsSuccessful(ctx context.Context, crName string) bool {
	return t.mock.IsSuccessful(ctx, crName)
}

type MockCRStatusCheckerWrapper struct {
	mock *MockCRStatusChecker
}

func (w *MockCRStatusCheckerWrapper) IsSuccessful(ctx context.Context, crName string) bool {
	if w.mock != nil {
		return w.mock.IsSuccessful(ctx, crName)
	}
	return false
}

type MockNodeAnnotationManager struct {
	existingCRs            map[string]string
	existingCRCreated      time.Time
	createdByGroup         map[string]time.Time
	attemptCounts          map[string]int
	nodeAnnotations        map[string]string
	nodeLabels             map[string]string
	getRemediationStateErr error
	recordAttemptErr       error
}

func (m *MockNodeAnnotationManager) node() *corev1.Node {
	return &corev1.Node{
		Annotations: m.nodeAnnotations,
		Labels:      m.nodeLabels,
	}
}

func (m *MockNodeAnnotationManager) GetRemediationState(ctx context.Context, nodeName string) (*annotation.RemediationStateAnnotation, *corev1.Node, error) {
	if m.getRemediationStateErr != nil {
		return nil, nil, m.getRemediationStateErr
	}

	if m.existingCRs == nil {
		annotationState := &annotation.RemediationStateAnnotation{
			EquivalenceGroups: make(map[string]annotation.EquivalenceGroupState),
		}
		// Counter-only entries: a group whose CR was cleared but whose attempt budget stands.
		for groupName, attempts := range m.attemptCounts {
			annotationState.EquivalenceGroups[groupName] = annotation.EquivalenceGroupState{
				AttemptCount: attempts,
			}
		}

		return annotationState, m.node(), nil
	}

	annotationState := &annotation.RemediationStateAnnotation{
		EquivalenceGroups: make(map[string]annotation.EquivalenceGroupState),
	}
	createdAt := m.existingCRCreated
	if createdAt.IsZero() {
		createdAt = time.Now()
	}
	for groupName, crName := range m.existingCRs {
		groupCreatedAt := createdAt
		if createdAtForGroup, ok := m.createdByGroup[groupName]; ok {
			groupCreatedAt = createdAtForGroup
		}
		annotationState.EquivalenceGroups[groupName] = annotation.EquivalenceGroupState{
			MaintenanceCR: crName,
			CreatedAt:     groupCreatedAt,
			AttemptCount:  m.attemptCounts[groupName],
		}
	}
	return annotationState, m.node(), nil
}

func (m *MockNodeAnnotationManager) PrepareRemediationAttempt(ctx context.Context,
	nodeName string) (*annotation.RemediationStateAnnotation, error) {
	state, _, err := m.GetRemediationState(ctx, nodeName)
	return state, err
}

func (m *MockNodeAnnotationManager) UpdateRemediationState(ctx context.Context, nodeName string,
	group string, crName string, actionName string, _ *annotation.EscalationTier) error {
	if m.existingCRs == nil {
		m.existingCRs = make(map[string]string)
	}

	m.existingCRs[group] = crName

	return nil
}

func (m *MockNodeAnnotationManager) RecordEscalationTier(context.Context, string, annotation.EscalationTier,
	string, string) error {
	return nil
}

func (m *MockNodeAnnotationManager) RecordPendingRequest(context.Context, string, annotation.EscalationTier,
	string, string) error {
	return nil
}

func (m *MockNodeAnnotationManager) EndEscalation(context.Context, string, string) error {
	return nil
}

func (m *MockNodeAnnotationManager) ClearEscalation(context.Context, string, string) error {
	return nil
}

// RecordRemediationAttempt mirrors the real manager: it increments the persisted counter and
// returns the new value, so tests exercise the same cap arithmetic as production.
func (m *MockNodeAnnotationManager) RecordRemediationAttempt(ctx context.Context, nodeName string,
	group string) (int, error) {
	if m.recordAttemptErr != nil {
		return 0, m.recordAttemptErr
	}

	if m.attemptCounts == nil {
		m.attemptCounts = make(map[string]int)
	}

	m.attemptCounts[group]++

	return m.attemptCounts[group], nil
}

func (m *MockNodeAnnotationManager) ClearRemediationState(ctx context.Context, nodeName string) error {
	m.existingCRs = nil
	m.attemptCounts = nil

	return nil
}

func (m *MockNodeAnnotationManager) ClearRemediationStateBefore(
	ctx context.Context,
	nodeName string,
	cutoff time.Time,
) error {
	if cutoff.IsZero() {
		return m.ClearRemediationState(ctx, nodeName)
	}

	for group := range m.existingCRs {
		createdAt := m.existingCRCreated
		if groupCreatedAt, ok := m.createdByGroup[group]; ok {
			createdAt = groupCreatedAt
		}

		if !createdAt.IsZero() && !createdAt.After(cutoff) {
			delete(m.existingCRs, group)
			delete(m.attemptCounts, group)
		}
	}

	return nil
}

// KeepAttemptsForValidation mirrors a node that validation does not hold: the next fault starts a
// fresh budget.
func (m *MockNodeAnnotationManager) KeepAttemptsForValidation(ctx context.Context, nodeName string) error {
	return m.ClearRemediationState(ctx, nodeName)
}

func (m *MockNodeAnnotationManager) KeepAttemptsForValidationBefore(
	ctx context.Context,
	nodeName string,
	cutoff time.Time,
) error {
	return m.ClearRemediationStateBefore(ctx, nodeName, cutoff)
}

// RemoveGroupsFromState mirrors the real manager: the CR reference is dropped but the attempt
// budget is kept, which is what makes the cap survive a failed CR.
func (m *MockNodeAnnotationManager) RemoveGroupsFromState(ctx context.Context, nodeName string, groups []string) error {
	for _, group := range groups {
		delete(m.existingCRs, group)
	}

	return nil
}

func (m *MockDatabaseClient) UpdateDocument(ctx context.Context, filter any, update any) (*client.UpdateResult, error) {
	if m.updateDocumentFn != nil {
		return m.updateDocumentFn(ctx, filter, update)
	}
	return &client.UpdateResult{ModifiedCount: 1}, nil
}

func (m *MockDatabaseClient) CountDocuments(ctx context.Context, filter any, options *client.CountOptions) (int64, error) {
	if m.countDocumentsFn != nil {
		return m.countDocumentsFn(ctx, filter, options)
	}
	return 0, nil
}

func (m *MockDatabaseClient) Find(ctx context.Context, filter any, options *client.FindOptions) (client.Cursor, error) {
	if m.findFn != nil {
		return m.findFn(ctx, filter, options)
	}
	return nil, nil
}

// Additional methods required by client.DatabaseClient interface
func (m *MockDatabaseClient) UpdateDocumentStatus(ctx context.Context, documentID string, statusPath string, status any) error {
	return nil
}

func (m *MockDatabaseClient) UpdateDocumentStatusFields(ctx context.Context, documentID string, fields map[string]any) error {
	return nil
}

func (m *MockDatabaseClient) UpsertDocument(ctx context.Context, filter any, document any) (*client.UpdateResult, error) {
	return &client.UpdateResult{ModifiedCount: 1}, nil
}

func (m *MockDatabaseClient) FindOne(ctx context.Context, filter any, options *client.FindOneOptions) (client.SingleResult, error) {
	return nil, nil
}

func (m *MockDatabaseClient) Aggregate(ctx context.Context, pipeline any) (client.Cursor, error) {
	return nil, nil
}

func (m *MockDatabaseClient) Ping(ctx context.Context) error {
	return nil
}

func (m *MockDatabaseClient) Close(ctx context.Context) error {
	return nil
}

func (m *MockDatabaseClient) DeleteResumeToken(ctx context.Context, tokenConfig client.TokenConfig) error {
	return nil
}

func (m *MockDatabaseClient) NewChangeStreamWatcher(ctx context.Context, tokenConfig client.TokenConfig, filter any) (client.ChangeStreamWatcher, error) {
	return nil, nil // Simple mock implementation
}

func getGroupConfig(equivalenceGroup string, supersedingEquivalenceGroups []string) *common.EquivalenceGroupConfig {
	return &common.EquivalenceGroupConfig{
		EffectiveEquivalenceGroup:    equivalenceGroup,
		SupersedingEquivalenceGroups: supersedingEquivalenceGroups,
	}
}

func TestNewReconciler(t *testing.T) {
	tests := []struct {
		name             string
		nodeName         string
		crCreationResult error
		dryRun           bool
	}{
		{
			name:             "Create reconciler with dry run enabled",
			nodeName:         "node1",
			crCreationResult: nil,
			dryRun:           true,
		},
		{
			name:             "Create reconciler with dry run disabled",
			nodeName:         "node2",
			crCreationResult: fmt.Errorf("test error"),
			dryRun:           false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := ReconcilerConfig{
				DataStoreConfig: datastore.DataStoreConfig{
					Provider: datastore.ProviderMongoDB,
					Connection: datastore.ConnectionConfig{
						Host:     "mongodb://localhost:27017",
						Database: "test",
					},
				},
				RemediationClient: &MockK8sClient{
					createMaintenanceResourceFn: func(ctx context.Context, healthEventDoc *events.HealthEventData,
						_ *common.EquivalenceGroupConfig) (string, error) {
						assert.Equal(t, tt.nodeName, healthEventDoc.HealthEventWithStatus.HealthEvent.NodeName)
						return "test-cr-name", tt.crCreationResult
					},
				},
			}

			r := NewFaultRemediationReconciler(nil, nil, nil, cfg, tt.dryRun)
			assert.NotNil(t, r)
			assert.Equal(t, tt.dryRun, r.dryRun)
		})
	}
}

func TestHandleEvent(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name              string
		nodeName          string
		recommendedAction protos.RecommendedAction
		expectedError     error
	}{
		{
			name:              "Successful RESTART_VM action",
			nodeName:          "node1",
			recommendedAction: protos.RecommendedAction_RESTART_BM,
			expectedError:     nil,
		},
		{
			name:              "Failed RESTART_VM action",
			nodeName:          "node2",
			recommendedAction: protos.RecommendedAction_RESTART_BM,
			expectedError:     fmt.Errorf("test error"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			k8sClient := &MockK8sClient{
				createMaintenanceResourceFn: func(ctx context.Context, healthEventDoc *events.HealthEventData,
					_ *common.EquivalenceGroupConfig) (string, error) {
					assert.Equal(t, tt.nodeName, healthEventDoc.HealthEventWithStatus.HealthEvent.NodeName)
					assert.Equal(t, tt.recommendedAction, healthEventDoc.HealthEventWithStatus.HealthEvent.RecommendedAction)
					return "test-cr-name", tt.expectedError
				},
			}

			cfg := ReconcilerConfig{
				RemediationClient: k8sClient,
			}

			r := NewFaultRemediationReconciler(nil, nil, nil, cfg, false)
			healthEventData := &events.HealthEventData{
				ID: uuid.New().String(),
				HealthEvent: &protos.HealthEvent{
					NodeName:          tt.nodeName,
					RecommendedAction: tt.recommendedAction,
				},
			}
			groupConfig := getGroupConfig("restart", nil)

			_, err := r.Config.RemediationClient.CreateMaintenanceResource(ctx, healthEventData, groupConfig)
			assert.Equal(t, tt.expectedError, err)
		})
	}

	t.Run("Successful custom action", func(t *testing.T) {
		k8sClient := &MockK8sClient{
			createMaintenanceResourceFn: func(ctx context.Context, healthEventDoc *events.HealthEventData,
				_ *common.EquivalenceGroupConfig) (string, error) {
				assert.Equal(t, "node-custom", healthEventDoc.HealthEventWithStatus.HealthEvent.NodeName)
				assert.Equal(t, protos.RecommendedAction_CUSTOM,
					healthEventDoc.HealthEventWithStatus.HealthEvent.RecommendedAction)
				assert.Equal(t, "REPLACE_DISK",
					healthEventDoc.HealthEventWithStatus.HealthEvent.CustomRecommendedAction)
				return "test-cr-custom", nil
			},
		}

		cfg := ReconcilerConfig{RemediationClient: k8sClient}
		r := NewFaultRemediationReconciler(nil, nil, nil, cfg, false)
		healthEventData := &events.HealthEventData{
			ID: uuid.New().String(),
			HealthEvent: &protos.HealthEvent{
				NodeName:                "node-custom",
				RecommendedAction:       protos.RecommendedAction_CUSTOM,
				CustomRecommendedAction: "REPLACE_DISK",
			},
		}
		groupConfig := getGroupConfig("disk-replace", nil)

		crName, err := r.Config.RemediationClient.CreateMaintenanceResource(ctx, healthEventData, groupConfig)
		assert.NoError(t, err)
		assert.Equal(t, "test-cr-custom", crName)
	})
}

func TestPerformRemediationWithUnsupportedAction(t *testing.T) {
	activeEvent := testAnnotationHealthEvent(
		"unsupported-event", "node1", protos.RecommendedAction_UNKNOWN, "GPU-test")
	k8sClient := &MockK8sClient{
		createMaintenanceResourceFn: func(ctx context.Context, healthEventDoc *events.HealthEventData,
			groupConfig *common.EquivalenceGroupConfig) (string, error) {
			t.Errorf("CreateMaintenanceResource should not be called on an unsupported action")
			return "", fmt.Errorf("test error")
		},
		annotationManagerOverride: &MockNodeAnnotationManager{
			nodeAnnotations: quarantineAnnotationForTest(t, activeEvent),
		},
	}
	count := 0
	stateManager := &statemanager.MockStateManager{
		UpdateNVSentinelStateNodeLabelFn: func(ctx context.Context, nodeName string,
			newStateLabelValue statemanager.NVSentinelStateLabelValue, removeStateLabel bool) (bool, error) {
			count++
			switch count {
			case 1:
				assert.Equal(t, "node1", nodeName)
				assert.Equal(t, statemanager.RemediationFailedLabelValue, newStateLabelValue)
				return true, nil
			}
			return true, nil
		},
	}
	cfg := ReconcilerConfig{
		RemediationClient: k8sClient,
		StateManager:      stateManager,
		NodeReader:        newMockNodeReader(quarantineAnnotationForTest(t, activeEvent)),
		UpdateMaxRetries:  2,
		UpdateRetryDelay:  1 * time.Microsecond,
	}
	healthEvent := events.HealthEventData{
		CreatedAt:   time.Now(),
		HealthEvent: activeEvent,
		HealthEventStatus: &protos.HealthEventStatus{
			NodeQuarantined:        string(model.Quarantined),
			UserPodsEvictionStatus: &protos.OperationStatus{Status: string(model.StatusSucceeded)},
			FaultRemediated:        nil,
		},
	}
	r := NewFaultRemediationReconciler(nil, nil, nil, cfg, false)

	// shouldSkipEvent should return true for UNKNOWN action
	shouldSkip, err := r.shouldSkipEvent(t.Context(), healthEvent.HealthEventWithStatus, "", nil)
	assert.NoError(t, err)
	assert.True(t, shouldSkip)
}

func TestPerformRemediationWithSuccess(t *testing.T) {
	ctx := context.Background()
	k8sClient := &MockK8sClient{
		createMaintenanceResourceFn: func(ctx context.Context, healthEventDoc *events.HealthEventData,
			_ *common.EquivalenceGroupConfig) (string, error) {
			return "test-cr-success", nil
		},
	}
	count := 0
	stateManager := &statemanager.MockStateManager{
		UpdateNVSentinelStateNodeLabelFn: func(ctx context.Context, nodeName string,
			newStateLabelValue statemanager.NVSentinelStateLabelValue, removeStateLabel bool) (bool, error) {
			count++
			switch count {
			case 1:
				assert.Equal(t, "node1", nodeName)
				assert.Equal(t, statemanager.RemediatingLabelValue, newStateLabelValue)
				return true, nil
			case 2:
				assert.Equal(t, "node1", nodeName)
				assert.Equal(t, statemanager.RemediationSucceededLabelValue, newStateLabelValue)
				return true, nil
			}
			return true, nil
		},
	}
	cfg := ReconcilerConfig{
		RemediationClient: k8sClient,
		StateManager:      stateManager,
		UpdateMaxRetries:  2,
		UpdateRetryDelay:  1 * time.Microsecond,
	}
	healthEvent := events.HealthEventData{
		CreatedAt: time.Now(),
		HealthEvent: &protos.HealthEvent{
			NodeName:          "node1",
			RecommendedAction: protos.RecommendedAction_RESTART_BM,
		},
		HealthEventStatus: &protos.HealthEventStatus{
			NodeQuarantined:        string(model.Quarantined),
			UserPodsEvictionStatus: &protos.OperationStatus{Status: string(model.StatusSucceeded)},
			FaultRemediated:        nil,
		},
	}
	cfg.NodeReader = newMockNodeReader(quarantineAnnotationForTest(t, healthEvent.HealthEvent))
	r := NewFaultRemediationReconciler(nil, nil, nil, cfg, false)
	// Convert HealthEventData to HealthEventDoc
	healthEventDoc := &events.HealthEventDoc{
		ID:                    "test-id-123",
		HealthEventWithStatus: healthEvent.HealthEventWithStatus,
	}
	groupConfig := getGroupConfig("restart", nil)

	crName, err := r.performRemediation(ctx, healthEventDoc, groupConfig)
	assert.NoError(t, err)
	assert.Equal(t, "test-cr-success", crName)
}

func TestPerformRemediationWithFailure(t *testing.T) {
	ctx := context.Background()
	k8sClient := &MockK8sClient{
		createMaintenanceResourceFn: func(ctx context.Context, healthEventDoc *events.HealthEventData,
			_ *common.EquivalenceGroupConfig) (string, error) {
			return "", errors.New("test error")
		},
	}
	count := 0
	stateManager := &statemanager.MockStateManager{
		UpdateNVSentinelStateNodeLabelFn: func(ctx context.Context, nodeName string,
			newStateLabelValue statemanager.NVSentinelStateLabelValue, removeStateLabel bool) (bool, error) {
			count++
			switch count {
			case 1:
				assert.Equal(t, "node1", nodeName)
				assert.Equal(t, statemanager.RemediatingLabelValue, newStateLabelValue)
				return true, nil
			case 2:
				assert.Equal(t, "node1", nodeName)
				assert.Equal(t, statemanager.RemediationFailedLabelValue, newStateLabelValue)
				return true, nil
			}
			return true, nil
		},
	}
	cfg := ReconcilerConfig{
		RemediationClient: k8sClient,
		StateManager:      stateManager,
		UpdateMaxRetries:  2,
		UpdateRetryDelay:  1 * time.Microsecond,
	}
	healthEvent := events.HealthEventData{
		CreatedAt: time.Now(),
		HealthEvent: &protos.HealthEvent{
			NodeName:          "node1",
			RecommendedAction: protos.RecommendedAction_RESTART_BM,
		},
		HealthEventStatus: &protos.HealthEventStatus{
			NodeQuarantined:        string(model.Quarantined),
			UserPodsEvictionStatus: &protos.OperationStatus{Status: string(model.StatusSucceeded)},
			FaultRemediated:        nil,
		},
	}
	cfg.NodeReader = newMockNodeReader(quarantineAnnotationForTest(t, healthEvent.HealthEvent))
	r := NewFaultRemediationReconciler(nil, nil, nil, cfg, false)
	// Convert HealthEventData to HealthEventDoc
	healthEventDoc := &events.HealthEventDoc{
		ID:                    "test-id-123",
		HealthEventWithStatus: healthEvent.HealthEventWithStatus,
	}
	groupConfig := getGroupConfig("restart", nil)
	crName, err := r.performRemediation(ctx, healthEventDoc, groupConfig)
	assert.ErrorContains(t, err, "test error")
	assert.Empty(t, crName)
}

// A label write of performRemediation that lands with an unexpected transition still returns an error from the state
// manager, which must not stop the remediation while the live quarantine holds the event. A remediating label written
// after the quarantine ended stops it before the CR, as does an unwritten remediating label, and an unwritten final
// label fails the attempt after the CR.
func TestPerformRemediation_LabelWrites_FailOnlyWhenNotWritten(t *testing.T) {
	type labelResult struct {
		modified bool
		err      error
	}

	transitionErr := errors.New("unexpected state transition: draining -> remediating")
	writeErr := errors.New("failed to update node")
	createErr := errors.New("failed to create maintenance CR")

	tests := []struct {
		name        string
		remediating labelResult
		final       labelResult
		createErr   error
		// quarantineEnded removes the quarantine of the event from the live node.
		quarantineEnded bool
		wantFinalLabel  statemanager.NVSentinelStateLabelValue
		wantErr         error
		wantLabelCalls  int
		wantCRName      string
		wantCreateCalls int
	}{
		{
			name:            "both labels written with an unexpected transition",
			remediating:     labelResult{modified: true, err: transitionErr},
			final:           labelResult{modified: true, err: transitionErr},
			wantFinalLabel:  statemanager.RemediationSucceededLabelValue,
			wantLabelCalls:  2,
			wantCRName:      "test-cr-label-error",
			wantCreateCalls: 1,
		},
		{
			name:            "remediating label written with an unexpected transition after the quarantine ended",
			remediating:     labelResult{modified: true, err: transitionErr},
			quarantineEnded: true,
			wantErr:         transitionErr,
			wantLabelCalls:  1,
		},
		{
			name:           "remediating label not written",
			remediating:    labelResult{modified: false, err: writeErr},
			wantErr:        writeErr,
			wantLabelCalls: 1,
		},
		{
			name:            "final label not written",
			remediating:     labelResult{modified: true},
			final:           labelResult{modified: false, err: writeErr},
			wantFinalLabel:  statemanager.RemediationSucceededLabelValue,
			wantErr:         writeErr,
			wantLabelCalls:  2,
			wantCreateCalls: 1,
		},
		{
			name:            "CR creation fails and remediation-failed is written with an unexpected transition",
			remediating:     labelResult{modified: true},
			final:           labelResult{modified: true, err: transitionErr},
			createErr:       createErr,
			wantFinalLabel:  statemanager.RemediationFailedLabelValue,
			wantErr:         createErr,
			wantLabelCalls:  2,
			wantCreateCalls: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			createCalls := 0
			k8sClient := &MockK8sClient{
				createMaintenanceResourceFn: func(context.Context, *events.HealthEventData,
					*common.EquivalenceGroupConfig) (string, error) {
					createCalls++
					if tt.createErr != nil {
						return "", tt.createErr
					}

					return "test-cr-label-error", nil
				},
			}

			labelCalls := 0
			stateManager := &statemanager.MockStateManager{
				UpdateNVSentinelStateNodeLabelFn: func(_ context.Context, nodeName string,
					newStateLabelValue statemanager.NVSentinelStateLabelValue, removeStateLabel bool) (bool, error) {
					labelCalls++
					assert.Equal(t, "node1", nodeName)
					assert.False(t, removeStateLabel)

					if labelCalls == 1 {
						assert.Equal(t, statemanager.RemediatingLabelValue, newStateLabelValue)
						return tt.remediating.modified, tt.remediating.err
					}

					assert.Equal(t, tt.wantFinalLabel, newStateLabelValue)

					return tt.final.modified, tt.final.err
				},
			}

			// fault-quarantine lists the event under its record key.
			nodeReader := newMockNodeReader(quarantineAnnotationForTest(t, testAnnotationHealthEvent(
				"test-id-123", "node1", protos.RecommendedAction_RESTART_BM, "GPU-test")))
			if tt.quarantineEnded {
				nodeReader = newMockNodeReader(nil)
			}

			cfg := ReconcilerConfig{
				RemediationClient: k8sClient,
				StateManager:      stateManager,
				NodeReader:        nodeReader,
				UpdateMaxRetries:  2,
				UpdateRetryDelay:  1 * time.Microsecond,
			}
			r := NewFaultRemediationReconciler(nil, nil, nil, cfg, false)
			healthEventDoc := &events.HealthEventDoc{
				ID: "test-id-123",
				HealthEventWithStatus: model.HealthEventWithStatus{
					CreatedAt: time.Now(),
					HealthEvent: &protos.HealthEvent{
						NodeName:          "node1",
						RecommendedAction: protos.RecommendedAction_RESTART_BM,
					},
					HealthEventStatus: &protos.HealthEventStatus{
						NodeQuarantined:        string(model.Quarantined),
						UserPodsEvictionStatus: &protos.OperationStatus{Status: string(model.AlreadyDrained)},
					},
				},
			}

			crName, err := r.performRemediation(context.Background(), healthEventDoc, getGroupConfig("restart", nil))

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Empty(t, crName)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.wantCRName, crName)
			}

			assert.Equal(t, tt.wantLabelCalls, labelCalls)
			assert.Equal(t, tt.wantCreateCalls, createCalls)
		})
	}
}

func TestShouldSkipEvent(t *testing.T) {
	mockK8sClient := &MockK8sClient{
		createMaintenanceResourceFn: func(ctx context.Context, healthEventDoc *events.HealthEventData,
			_ *common.EquivalenceGroupConfig) (string, error) {
			return "test-cr", nil
		},
	}
	stateManager := &statemanager.MockStateManager{
		UpdateNVSentinelStateNodeLabelFn: func(ctx context.Context, nodeName string,
			newStateLabelValue statemanager.NVSentinelStateLabelValue, removeStateLabel bool) (bool, error) {
			return true, nil
		},
	}

	cfg := ReconcilerConfig{
		RemediationClient: mockK8sClient,
		StateManager:      stateManager,
		NodeReader:        newMockNodeReader(nil),
	}
	r := NewFaultRemediationReconciler(nil, nil, nil, cfg, false)

	tests := []struct {
		name              string
		nodeName          string
		recommendedAction protos.RecommendedAction
		groupConfig       *common.EquivalenceGroupConfig
		shouldSkip        bool
		description       string
	}{
		{
			name:              "Skip NONE action",
			nodeName:          "test-node-1",
			recommendedAction: protos.RecommendedAction_NONE,
			groupConfig:       nil,
			shouldSkip:        true,
			description:       "NONE actions should be skipped",
		},
		{
			name:              "Process RESTART_VM action",
			nodeName:          "test-node-2",
			recommendedAction: protos.RecommendedAction_RESTART_BM,
			groupConfig:       getGroupConfig("restart", nil),
			shouldSkip:        false,
			description:       "RESTART_VM actions should not be skipped",
		},
		{
			name:              "Skip CONTACT_SUPPORT action",
			nodeName:          "test-node-3",
			recommendedAction: protos.RecommendedAction_CONTACT_SUPPORT,
			groupConfig:       nil,
			shouldSkip:        true,
			description:       "Unsupported CONTACT_SUPPORT action should be skipped",
		},
		{
			name:              "Skip unknown action",
			nodeName:          "test-node-4",
			recommendedAction: protos.RecommendedAction(999),
			groupConfig:       nil,
			shouldSkip:        true,
			description:       "Unknown actions should be skipped",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			healthEvent := &protos.HealthEvent{
				NodeName:          tt.nodeName,
				RecommendedAction: tt.recommendedAction,
			}
			healthEventWithStatus := model.HealthEventWithStatus{
				HealthEvent: healthEvent,
			}

			result, err := r.shouldSkipEvent(t.Context(), healthEventWithStatus, "", tt.groupConfig)
			assert.NoError(t, err)
			assert.Equal(t, tt.shouldSkip, result, tt.description)
		})
	}

	t.Run("Process custom action with group config", func(t *testing.T) {
		healthEvent := &protos.HealthEvent{
			NodeName:                "test-node-custom",
			RecommendedAction:       protos.RecommendedAction_CUSTOM,
			CustomRecommendedAction: "REPLACE_DISK",
		}
		healthEventWithStatus := model.HealthEventWithStatus{
			HealthEvent: healthEvent,
		}
		groupConfig := getGroupConfig("disk-replace", nil)

		result, err := r.shouldSkipEvent(t.Context(), healthEventWithStatus, "", groupConfig)
		assert.NoError(t, err)
		assert.False(t, result, "Custom actions with a matching group config should not be skipped")
	})

	t.Run("Skip custom action without group config", func(t *testing.T) {
		healthEvent := &protos.HealthEvent{
			NodeName:                "test-node-custom-unconfigured",
			RecommendedAction:       protos.RecommendedAction_CUSTOM,
			CustomRecommendedAction: "UNCONFIGURED_ACTION",
		}
		healthEventWithStatus := model.HealthEventWithStatus{
			HealthEvent: healthEvent,
		}

		result, err := r.shouldSkipEvent(t.Context(), healthEventWithStatus, "", nil)
		assert.NoError(t, err)
		assert.True(t, result, "Custom actions without a matching group config should be skipped")
	})

	t.Run("Unsupported action of an event with a producer id sets remediation-failed", func(t *testing.T) {
		const (
			nodeName = "test-node-producer-id"
			recordID = "unsupported-record"
		)

		// The event keeps the id that its producer set, and fault-quarantine lists it under its record key.
		healthEvent := testAnnotationHealthEvent("producer-uuid", nodeName, protos.RecommendedAction_CONTACT_SUPPORT,
			"GPU-test")
		listed := testAnnotationHealthEvent(recordID, nodeName, protos.RecommendedAction_CONTACT_SUPPORT, "GPU-test")

		var labels []statemanager.NVSentinelStateLabelValue
		producerReconciler := NewFaultRemediationReconciler(nil, nil, nil, ReconcilerConfig{
			RemediationClient: mockK8sClient,
			StateManager: &statemanager.MockStateManager{
				UpdateNVSentinelStateNodeLabelFn: func(_ context.Context, _ string,
					value statemanager.NVSentinelStateLabelValue, _ bool) (bool, error) {
					labels = append(labels, value)
					return true, nil
				},
			},
			NodeReader: newMockNodeReader(quarantineAnnotationForTest(t, listed)),
		}, false)

		result, err := producerReconciler.shouldSkipEvent(t.Context(),
			model.HealthEventWithStatus{HealthEvent: healthEvent}, recordID, nil)
		assert.NoError(t, err)
		assert.True(t, result, "an unsupported action is skipped")
		assert.Equal(t, []statemanager.NVSentinelStateLabelValue{statemanager.RemediationFailedLabelValue}, labels,
			"the node still quarantines the event, so it gets remediation-failed")
	})
}

func TestRunLogCollectorOnNoneActionWhenEnabled(t *testing.T) {
	ctx := context.Background()

	called := false
	k8sClient := &MockK8sClient{
		createMaintenanceResourceFn: func(ctx context.Context, healthEventDoc *events.HealthEventData,
			_ *common.EquivalenceGroupConfig) (string, error) {
			return "test-cr-name", nil
		},
		runLogCollectorJobFn: func(ctx context.Context, nodeName string) (ctrl.Result, error) {
			called = true
			assert.Equal(t, "test-node-none", nodeName)
			return ctrl.Result{}, nil
		},
	}
	stateManager := &statemanager.MockStateManager{
		UpdateNVSentinelStateNodeLabelFn: func(ctx context.Context, nodeName string,
			newStateLabelValue statemanager.NVSentinelStateLabelValue, removeStateLabel bool) (bool, error) {
			return true, nil
		},
	}

	cfg := ReconcilerConfig{
		RemediationClient:  k8sClient,
		EnableLogCollector: true,
		StateManager:       stateManager,
	}
	r := NewFaultRemediationReconciler(nil, nil, nil, cfg, false)

	he := &protos.HealthEvent{NodeName: "test-node-none", RecommendedAction: protos.RecommendedAction_NONE}
	event := model.HealthEventWithStatus{HealthEvent: he}

	// Simulate the Start loop behavior: log collector run before skipping
	if event.HealthEvent.RecommendedAction == protos.RecommendedAction_NONE && r.Config.EnableLogCollector {
		_, _ = r.Config.RemediationClient.RunLogCollectorJob(ctx, event.HealthEvent.NodeName, "")
	}
	groupConfig := getGroupConfig("restart", nil)
	shouldSkip, err := r.shouldSkipEvent(t.Context(), event, "", groupConfig)
	assert.NoError(t, err)
	assert.True(t, shouldSkip)
	assert.True(t, called, "log collector job should be invoked when enabled for NONE action")
}

func TestRunLogCollectorJobErrorScenarios(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name           string
		nodeName       string
		jobResult      bool
		expectedResult bool
		description    string
		returnedResult ctrl.Result
	}{
		{
			name:           "Log collector job succeeds",
			nodeName:       "test-node-success",
			jobResult:      true,
			expectedResult: true,
			description:    "Happy path - job completes successfully",
		},
		{
			name:           "Log collector job fails",
			nodeName:       "test-node-fail",
			jobResult:      false,
			expectedResult: false,
			description:    "Error path - job fails to complete",
		},
		{
			name:           "Log collector job return requeue",
			nodeName:       "test-node-fail",
			jobResult:      false,
			expectedResult: false,
			description:    "Error path - job fails to complete",
			returnedResult: ctrl.Result{RequeueAfter: 5 * time.Minute},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			k8sClient := &MockK8sClient{
				createMaintenanceResourceFn: func(ctx context.Context, healthEventDoc *events.HealthEventData,
					_ *common.EquivalenceGroupConfig) (string, error) {
					return "test-cr-name", nil
				},
				runLogCollectorJobFn: func(ctx context.Context, nodeName string) (ctrl.Result, error) {
					assert.Equal(t, tt.nodeName, nodeName)
					if tt.jobResult {
						return tt.returnedResult, nil
					}
					return ctrl.Result{}, fmt.Errorf("job failed")
				},
			}

			cfg := ReconcilerConfig{
				RemediationClient:  k8sClient,
				EnableLogCollector: true,
			}
			r := NewFaultRemediationReconciler(nil, nil, nil, cfg, false)

			result, err := r.Config.RemediationClient.RunLogCollectorJob(ctx, tt.nodeName, "")
			if tt.expectedResult {
				assert.NoError(t, err, tt.description)
				assert.Equal(t, tt.returnedResult, result)
			} else {
				assert.Error(t, err, tt.description)
			}
		})
	}
}

func TestRunLogCollectorJobDryRunMode(t *testing.T) {
	ctx := context.Background()

	called := false
	k8sClient := &MockK8sClient{
		createMaintenanceResourceFn: func(ctx context.Context, healthEventDoc *events.HealthEventData,
			_ *common.EquivalenceGroupConfig) (string, error) {
			return "test-cr-name", nil
		},
		runLogCollectorJobFn: func(ctx context.Context, nodeName string) (ctrl.Result, error) {
			called = true
			// In dry run mode, this should return nil without actually creating the job
			return ctrl.Result{}, nil
		},
	}

	cfg := ReconcilerConfig{
		RemediationClient:  k8sClient,
		EnableLogCollector: true,
	}
	r := NewFaultRemediationReconciler(nil, nil, nil, cfg, true)

	_, err := r.Config.RemediationClient.RunLogCollectorJob(ctx, "test-node-dry-run", "")
	assert.NoError(t, err, "Dry run should return no error")
	assert.True(t, called, "Function should be called even in dry run mode")
}

func TestLogCollectorDisabled(t *testing.T) {
	ctx := context.Background()

	logCollectorCalled := false
	k8sClient := &MockK8sClient{
		createMaintenanceResourceFn: func(ctx context.Context, healthEventDoc *events.HealthEventData,
			_ *common.EquivalenceGroupConfig) (string, error) {
			return "test-cr-name", nil
		},
		runLogCollectorJobFn: func(ctx context.Context, nodeName string) (ctrl.Result, error) {
			logCollectorCalled = true
			return ctrl.Result{}, nil
		},
	}
	stateManager := &statemanager.MockStateManager{
		UpdateNVSentinelStateNodeLabelFn: func(ctx context.Context, nodeName string,
			newStateLabelValue statemanager.NVSentinelStateLabelValue, removeStateLabel bool) (bool, error) {
			return true, nil
		},
	}

	cfg := ReconcilerConfig{
		RemediationClient:  k8sClient,
		EnableLogCollector: false, // Disabled
		StateManager:       stateManager,
	}
	r := NewFaultRemediationReconciler(nil, nil, nil, cfg, false)

	he := &protos.HealthEvent{NodeName: "test-node-disabled", RecommendedAction: protos.RecommendedAction_NONE}
	event := model.HealthEventWithStatus{HealthEvent: he}

	// Simulate the Start loop behavior: log collector should NOT run when disabled
	if event.HealthEvent.RecommendedAction == protos.RecommendedAction_NONE && r.Config.EnableLogCollector {
		_, _ = r.Config.RemediationClient.RunLogCollectorJob(ctx, event.HealthEvent.NodeName, "")
	}
	groupConfig := getGroupConfig("restart", nil)
	shouldSkip, err := r.shouldSkipEvent(t.Context(), event, "", groupConfig)
	assert.NoError(t, err)
	assert.True(t, shouldSkip)
	assert.False(t, logCollectorCalled, "log collector job should NOT be invoked when disabled")
}

func TestUpdateNodeRemediatedStatus(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name           string
		eventToken     datastore.EventWithToken
		nodeRemediated bool
		mockError      error
		expectError    bool
	}{
		{
			name: "Successful update",
			eventToken: datastore.EventWithToken{
				Event: map[string]any{
					"fullDocument": map[string]any{
						"_id": "test-id-1",
					},
				},
				ResumeToken: []byte("test-token-1"),
			},
			nodeRemediated: true,
			mockError:      nil,
			expectError:    false,
		},
		{
			name: "Failed update",
			eventToken: datastore.EventWithToken{
				Event: map[string]any{
					"fullDocument": map[string]any{
						"_id": "test-id-2",
					},
				},
				ResumeToken: []byte("test-token-2"),
			},
			nodeRemediated: false,
			mockError:      assert.AnError,
			expectError:    true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockK8sClient := &MockK8sClient{
				createMaintenanceResourceFn: func(ctx context.Context, healthEventDoc *events.HealthEventData,
					_ *common.EquivalenceGroupConfig) (string, error) {
					return "test-cr", nil
				},
			}
			cfg := ReconcilerConfig{
				RemediationClient: mockK8sClient,
				UpdateMaxRetries:  1,
				UpdateRetryDelay:  0,
			}
			r := NewFaultRemediationReconciler(nil, nil, nil, cfg, false)
			// Create mock health event store
			mockHealthStore := &MockHealthEventStore{
				UpdateHealthEventStatusFn: func(ctx context.Context, id string, status datastore.HealthEventStatus) error {
					// Validate that the right parameters are passed
					if tt.mockError != nil {
						return tt.mockError
					}
					assert.Equal(t, tt.nodeRemediated, *status.FaultRemediated)
					return nil
				},
			}

			err := r.updateNodeRemediatedStatus(ctx, mockHealthStore, tt.eventToken, tt.nodeRemediated)

			if tt.expectError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestCRBasedDeduplication(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name                      string
		existingCRs               map[string]string
		shouldSkipCRCreation      []bool // if nil we will not provide a StatusChecker instances
		crStates                  []crstatus.CRState
		crStateByName             map[string]crstatus.CRState
		groupConfig               *common.EquivalenceGroupConfig
		eventCreatedAt            time.Time
		remediationCreatedAt      time.Time
		remediationCreatedByGroup map[string]time.Time
		expectedShouldCreateCR    bool
		expectedRemediated        bool
		expectedInProgress        bool
	}{
		{
			name:                   "NoStatusChecker_AllowRemediation",
			existingCRs:            nil,
			shouldSkipCRCreation:   nil,
			groupConfig:            getGroupConfig("restart", nil),
			expectedShouldCreateCR: true,
		},
		{
			name:                   "NoCR_AllowRemediation",
			existingCRs:            nil,
			shouldSkipCRCreation:   []bool{true},
			groupConfig:            getGroupConfig("restart", nil),
			expectedShouldCreateCR: true,
		},
		{
			name:                   "CRFailed_AllowRemediation",
			existingCRs:            map[string]string{"restart": "maintenance-node-123"},
			shouldSkipCRCreation:   []bool{false},
			groupConfig:            getGroupConfig("restart", nil),
			expectedShouldCreateCR: true,
		},
		{
			// The mock maps shouldSkipCRCreation=true to CRStateInProgress, so this covers
			// the in-progress wait decision.
			name:                   "CRInProgress_WaitsForTerminalState",
			existingCRs:            map[string]string{"restart": "maintenance-node-123"},
			shouldSkipCRCreation:   []bool{true},
			groupConfig:            getGroupConfig("restart", nil),
			expectedShouldCreateCR: false,
			expectedInProgress:     true,
		},
		{
			name:                   "MultipleCRs_SkipRemediation_MultipleEquivalenceGroups_OneInProgress",
			existingCRs:            map[string]string{"restart": "maintenance-node-123", "reset-GPU-123": "maintenance-gpu-123"},
			shouldSkipCRCreation:   []bool{false, true},
			groupConfig:            getGroupConfig("restart", []string{"reset-GPU-123"}),
			expectedShouldCreateCR: false,
			expectedInProgress:     true,
		},
		{
			name:                   "MultipleCRs_AllowRemediation_MultipleEquivalenceGroups_BothCompleted",
			existingCRs:            map[string]string{"restart": "maintenance-node-123", "reset-GPU-123": "maintenance-gpu-123"},
			shouldSkipCRCreation:   []bool{false, false},
			groupConfig:            getGroupConfig("restart", []string{"reset-GPU-123"}),
			expectedShouldCreateCR: true,
		},
		{
			name:                   "MultipleCRs_AllowRemediation_MultipleEquivalenceGroups_OneInProgressNotMatching",
			existingCRs:            map[string]string{"restart": "maintenance-node-123", "reset-GPU-123": "maintenance-gpu-123"},
			shouldSkipCRCreation:   []bool{false, true},
			groupConfig:            getGroupConfig("reset", []string{"reset-GPU-123"}),
			expectedShouldCreateCR: true,
		},
		{
			name:                   "MultipleCRs_AllowRemediation_MultipleEquivalenceGroups_OneInProgressNotMatchingForSuperseding",
			existingCRs:            map[string]string{"restart": "maintenance-node-123", "reset-GPU-456": "maintenance-gpu-456"},
			shouldSkipCRCreation:   []bool{false, true},
			groupConfig:            getGroupConfig("restart", []string{"reset-GPU-123"}),
			expectedShouldCreateCR: true,
		},
		{
			name:                   "CRSucceeded_SameSession_MarksRemediated",
			existingCRs:            map[string]string{"restart": "maintenance-node-123"},
			crStates:               []crstatus.CRState{crstatus.CRStateSucceeded},
			groupConfig:            getGroupConfig("restart", nil),
			eventCreatedAt:         time.Date(2026, 5, 14, 10, 0, 0, 0, time.UTC),
			remediationCreatedAt:   time.Date(2026, 5, 14, 10, 1, 0, 0, time.UTC),
			expectedShouldCreateCR: false,
			expectedRemediated:     true,
		},
		{
			name:                   "CRSucceeded_FutureSession_AllowsRemediation",
			existingCRs:            map[string]string{"restart": "maintenance-node-123"},
			crStates:               []crstatus.CRState{crstatus.CRStateSucceeded},
			groupConfig:            getGroupConfig("restart", nil),
			eventCreatedAt:         time.Date(2026, 5, 14, 10, 10, 1, 0, time.UTC),
			remediationCreatedAt:   time.Date(2026, 5, 14, 10, 0, 0, 0, time.UTC),
			expectedShouldCreateCR: true,
			expectedRemediated:     false,
		},
		{
			name:        "MultipleMatchingGroups_NewestStateEvaluatedFirst",
			existingCRs: map[string]string{"restart": "maintenance-restart", "reset-GPU-123": "maintenance-reset"},
			crStateByName: map[string]crstatus.CRState{
				"maintenance-restart": crstatus.CRStateFailed,
				"maintenance-reset":   crstatus.CRStateInProgress,
			},
			groupConfig:            getGroupConfig("reset-GPU-123", []string{"restart"}),
			eventCreatedAt:         time.Date(2026, 5, 14, 10, 0, 0, 0, time.UTC),
			expectedShouldCreateCR: false,
			expectedRemediated:     false,
			expectedInProgress:     true,
			remediationCreatedByGroup: map[string]time.Time{
				"restart":       time.Date(2026, 5, 14, 10, 0, 0, 0, time.UTC),
				"reset-GPU-123": time.Date(2026, 5, 14, 10, 1, 0, 0, time.UTC),
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockAnnotationManager := &MockNodeAnnotationManager{
				existingCRs:       tt.existingCRs,
				existingCRCreated: tt.remediationCreatedAt,
				createdByGroup:    tt.remediationCreatedByGroup,
			}

			mockK8sClient := &MockK8sClient{
				annotationManagerOverride: mockAnnotationManager,
			}

			if tt.shouldSkipCRCreation != nil {
				mockK8sClient.mockStatusChecker = &mockStatusChecker{
					shouldSkip: tt.shouldSkipCRCreation,
				}
			}
			if tt.crStates != nil {
				mockK8sClient.mockStatusChecker = &mockStatusChecker{
					states: tt.crStates,
				}
			}
			if tt.crStateByName != nil {
				mockK8sClient.mockStatusChecker = &mockStatusChecker{
					stateByCR: tt.crStateByName,
				}
			}

			cfg := ReconcilerConfig{RemediationClient: mockK8sClient}
			r := NewFaultRemediationReconciler(nil, nil, nil, cfg, false)

			healthEvent := &protos.HealthEvent{
				NodeName: "test-node",
			}
			decision, err := r.checkExistingCRStatus(ctx, healthEvent, tt.eventCreatedAt, tt.groupConfig)
			assert.NoError(t, err)
			assert.Equal(t, tt.expectedShouldCreateCR, decision.shouldCreate)
			assert.Equal(t, tt.expectedRemediated, decision.remediated)
			assert.Equal(t, tt.expectedInProgress, decision.inProgress)
		})
	}
}

func TestSupersededGroupEventDoesNotEndSupersedingSession(t *testing.T) {
	ctx := context.Background()
	crCreatedAt := time.Date(2026, 5, 14, 10, 0, 0, 0, time.UTC)

	mockAnnotationManager := &MockNodeAnnotationManager{
		existingCRs: map[string]string{
			"restart": "maintenance-restart-1",
		},
		existingCRCreated: crCreatedAt,
	}

	mockK8sClient := &MockK8sClient{
		annotationManagerOverride: mockAnnotationManager,
		mockStatusChecker: &mockStatusChecker{
			stateByCR: map[string]crstatus.CRState{
				"maintenance-restart-1": crstatus.CRStateSucceeded,
			},
		},
	}

	cfg := ReconcilerConfig{RemediationClient: mockK8sClient}
	r := NewFaultRemediationReconciler(nil, nil, nil, cfg, false)

	healthEvent := &protos.HealthEvent{NodeName: "test-node"}

	// Event C (COMPONENT_RESET, group reset-GPU-1 with superseding group restart) arrives after
	// R1 succeeded. It is outside R1's session so it should be allowed to create its own CR,
	// without ending the superseding restart session.
	resetGroup := getGroupConfig("reset-GPU-1", []string{"restart"})
	decision, err := r.checkExistingCRStatus(ctx, healthEvent, crCreatedAt.Add(time.Minute), resetGroup)
	require.NoError(t, err)
	assert.True(t, decision.shouldCreate, "post-session superseded event should be allowed to create a new CR")
	assert.False(t, decision.remediated)
	assert.Contains(t, mockAnnotationManager.existingCRs, "restart",
		"superseded group event must not remove superseding group's succeeded session")

	// Event B (RESTART_VM, group restart) was created before R1. Because R1's session record is
	// still intact, Event B must be marked remediated instead of creating a second RebootNode CR.
	restartGroup := getGroupConfig("restart", nil)
	decision, err = r.checkExistingCRStatus(ctx, healthEvent, crCreatedAt.Add(-time.Minute), restartGroup)
	require.NoError(t, err)
	assert.False(t, decision.shouldCreate, "same-session event of superseding group must not create a second CR")
	assert.True(t, decision.remediated, "same-session event of superseding group should be marked remediated")

	// A post-session event of the restart group itself replaces the restart session.
	decision, err = r.checkExistingCRStatus(ctx, healthEvent, crCreatedAt.Add(2*time.Minute), restartGroup)
	require.NoError(t, err)
	assert.True(t, decision.shouldCreate, "post-session event of own group should be allowed to create a new CR")
	assert.NotContains(t, mockAnnotationManager.existingCRs, "restart",
		"post-session event of own group should remove the succeeded session")
}

// TestInProgressCREventRequeuedUntilTerminal is the regression test for issue #1536: an
// event that arrives while an equivalent maintenance CR is still InProgress must be
// requeued — without advancing the resume token or finalizing the event — and must be
// automatically reconsidered once the CR reaches a terminal state.
func TestInProgressCREventRequeuedUntilTerminal(t *testing.T) {
	crCreatedAt := time.Date(2026, 7, 24, 2, 38, 18, 0, time.UTC)

	tests := []struct {
		name           string
		eventCreatedAt time.Time
		terminalState  crstatus.CRState
		expectNewCR    bool
	}{
		{
			// The production incident: post-reboot events arrived while the RebootNode CR
			// was still InProgress and were silently dropped. They are post-session
			// observations and must produce a new CR once the old CR completes.
			name:           "PostSessionEvent_NewCRAfterCRSucceeds",
			eventCreatedAt: crCreatedAt.Add(5 * time.Minute),
			terminalState:  crstatus.CRStateSucceeded,
			expectNewCR:    true,
		},
		{
			name:           "SameSessionEvent_MarkedRemediatedAfterCRSucceeds",
			eventCreatedAt: crCreatedAt.Add(-time.Minute),
			terminalState:  crstatus.CRStateSucceeded,
			expectNewCR:    false,
		},
		{
			name:           "PostSessionEvent_NewCRAfterCRFails",
			eventCreatedAt: crCreatedAt.Add(5 * time.Minute),
			terminalState:  crstatus.CRStateFailed,
			expectNewCR:    true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			nodeName := "test-node"
			eventID := "post-reboot-event"

			crStates := map[string]crstatus.CRState{"maintenance-cr-1": crstatus.CRStateInProgress}
			createCalls := 0
			mockK8sClient := &MockK8sClient{
				createMaintenanceResourceFn: func(context.Context, *events.HealthEventData,
					*common.EquivalenceGroupConfig) (string, error) {
					createCalls++
					return "maintenance-cr-2", nil
				},
				annotationManagerOverride: &MockNodeAnnotationManager{
					existingCRs:       map[string]string{"restart": "maintenance-cr-1"},
					existingCRCreated: crCreatedAt,
				},
				mockStatusChecker: &mockStatusChecker{stateByCR: crStates},
			}

			cfg := ReconcilerConfig{
				RemediationClient: mockK8sClient,
				StateManager: &statemanager.MockStateManager{
					UpdateNVSentinelStateNodeLabelFn: func(context.Context, string,
						statemanager.NVSentinelStateLabelValue, bool) (bool, error) {
						return true, nil
					},
				},
				InProgressRequeueDelay: 42 * time.Millisecond,
				NodeReader:             newMockNodeReader(quarantinedNodeAnnotations(nodeName)),
			}
			r := NewFaultRemediationReconciler(nil, nil, nil, cfg, false)

			mockWatcher := &MockChangeStreamWatcher{}

			var statusWrites []datastore.HealthEventStatus
			var decisions []datastore.RemediationDecision
			mockStore := &MockHealthEventStore{
				UpdateHealthEventStatusFn: func(_ context.Context, id string, status datastore.HealthEventStatus) error {
					assert.Equal(t, eventID, id)
					if status.RemediationDecision != nil {
						decisions = append(decisions, *status.RemediationDecision)
						return nil
					}
					statusWrites = append(statusWrites, status)
					return nil
				},
			}

			healthEventDoc := &events.HealthEventDoc{
				ID:        eventID,
				CreatedAt: tt.eventCreatedAt,
				HealthEvent: &protos.HealthEvent{
					NodeName:          nodeName,
					RecommendedAction: protos.RecommendedAction_RESTART_BM,
				},
				HealthEventStatus: &protos.HealthEventStatus{
					NodeQuarantined:        string(model.AlreadyQuarantined),
					UserPodsEvictionStatus: &protos.OperationStatus{Status: string(model.AlreadyDrained)},
				},
			}
			eventWithToken := datastore.EventWithToken{
				Event:       testRawHealthEvent(eventID, nodeName, protos.RecommendedAction_RESTART_BM),
				ResumeToken: []byte("resume-token"),
			}

			// While the CR is InProgress the event must be requeued and left untouched.
			result, err := r.handleRemediationEvent(ctx, healthEventDoc, eventWithToken, mockWatcher, mockStore)
			assert.NoError(t, err)
			assert.Equal(t, cfg.InProgressRequeueDelay, result.RequeueAfter,
				"event behind an in-progress CR must be requeued")
			_, markProcessedCount, _, _ := mockWatcher.GetCallCounts()
			assert.Equal(t, 0, markProcessedCount, "resume token must not advance while waiting")
			assert.Empty(t, statusWrites, "faultremediated must stay unset while waiting")
			assert.Equal(t, 0, createCalls, "no CR may be created while an equivalent CR is in progress")

			// The CR reaches a terminal state; the requeued event must now be resolved.
			crStates["maintenance-cr-1"] = tt.terminalState

			result, err = r.handleRemediationEvent(ctx, healthEventDoc, eventWithToken, mockWatcher, mockStore)
			assert.NoError(t, err)
			assert.True(t, result.IsZero())
			_, markProcessedCount, _, _ = mockWatcher.GetCallCounts()
			assert.Equal(t, 1, markProcessedCount, "resume token must advance once the event is resolved")

			if tt.expectNewCR {
				assert.Equal(t, 1, createCalls, "a new CR must be created once the old CR is terminal")
			} else {
				assert.Equal(t, 0, createCalls, "a covered same-session event must not create a new CR")
			}

			// Both outcomes leave a durable terminal status on the event.
			if assert.Len(t, statusWrites, 1) {
				assert.NotNil(t, statusWrites[0].FaultRemediated)
				assert.True(t, *statusWrites[0].FaultRemediated)
			}

			// The decision is recorded on the first pass and not written again on the requeue.
			assert.Equal(t, []datastore.RemediationDecision{{Action: "RESTART_BM"}}, decisions)
		})
	}
}

func TestInProgressRequeueDelayDefault(t *testing.T) {
	r := NewFaultRemediationReconciler(nil, nil, nil, ReconcilerConfig{RemediationClient: &MockK8sClient{}}, false)
	assert.Equal(t, defaultInProgressRequeueDelay, r.inProgressRequeueDelay())

	r.Config.InProgressRequeueDelay = time.Second
	assert.Equal(t, time.Second, r.inProgressRequeueDelay())
}

// TestStaleEventSnapshotResolvedInStoreIsNotRemediated verifies the datastore re-check
// that guards CR creation: an event snapshot that sat in the workqueue (for example
// requeued behind an in-progress CR) must not start a remediation when its datastore
// record was meanwhile closed or its quarantine session ended. A failed-attempt record
// (faultremediated=false) with a live quarantine must stay retryable.
func TestStaleEventSnapshotResolvedInStoreIsNotRemediated(t *testing.T) {
	remediatedTrue := true
	remediatedFalse := false
	quarantined := datastore.Quarantined
	unquarantined := datastore.UnQuarantined
	cancelled := datastore.Status(string(model.Cancelled))

	tests := []struct {
		name             string
		currentStatus    datastore.HealthEventStatus
		activeQuarantine bool
		// producerID is the id that the producer of the event set, as lifecycle-manager does.
		producerID     string
		expectResolved bool
	}{
		{
			name: "RemediatedElsewhere_SkipsWithoutNewCR",
			currentStatus: datastore.HealthEventStatus{
				FaultRemediated: &remediatedTrue,
				NodeQuarantined: &quarantined,
			},
			activeQuarantine: true,
			expectResolved:   true,
		},
		{
			name:             "QuarantineSessionUnquarantined_SkipsWithoutNewCR",
			currentStatus:    datastore.HealthEventStatus{NodeQuarantined: &unquarantined},
			activeQuarantine: false,
			expectResolved:   true,
		},
		{
			name:             "QuarantineSessionCancelled_SkipsWithoutNewCR",
			currentStatus:    datastore.HealthEventStatus{NodeQuarantined: &cancelled},
			activeQuarantine: false,
			expectResolved:   true,
		},
		{
			// closeStaleEquivalentEvents writes faultremediated=false for covered events
			// when the session ends; their own quarantine status can stay stale, so the
			// live quarantine annotation is the discriminator.
			name: "ClosedByCancellationCleanup_SkipsWithoutNewCR",
			currentStatus: datastore.HealthEventStatus{
				FaultRemediated: &remediatedFalse,
				NodeQuarantined: &quarantined,
			},
			activeQuarantine: false,
			expectResolved:   true,
		},
		{
			// A failed remediation attempt writes faultremediated=false; while the
			// quarantine session is still active the event must remain retryable.
			name: "FailedAttemptStillQuarantined_ProceedsToRemediation",
			currentStatus: datastore.HealthEventStatus{
				FaultRemediated: &remediatedFalse,
				NodeQuarantined: &quarantined,
			},
			activeQuarantine: true,
			expectResolved:   false,
		},
		{
			// The event keeps the id that its producer set, while fault-quarantine lists it under its record
			// key. A failed attempt of such an event must stay retryable as well.
			name: "FailedAttemptWithProducerIDStillQuarantined_ProceedsToRemediation",
			currentStatus: datastore.HealthEventStatus{
				FaultRemediated: &remediatedFalse,
				NodeQuarantined: &quarantined,
			},
			activeQuarantine: true,
			producerID:       "producer-uuid",
			expectResolved:   false,
		},
		{
			name:             "StillUnresolved_ProceedsToRemediation",
			currentStatus:    datastore.HealthEventStatus{NodeQuarantined: &quarantined},
			activeQuarantine: true,
			expectResolved:   false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			nodeName := "test-node"
			eventID := "stale-snapshot-event"
			healthEvent := testAnnotationHealthEvent(
				eventID, nodeName, protos.RecommendedAction_RESTART_BM, "GPU-test")

			var nodeAnnotations map[string]string
			if tt.activeQuarantine {
				nodeAnnotations = quarantineAnnotationForTest(t, healthEvent)
			}

			if tt.producerID != "" {
				healthEvent = testAnnotationHealthEvent(
					tt.producerID, nodeName, protos.RecommendedAction_RESTART_BM, "GPU-test")
			}

			createCalls := 0
			mockK8sClient := &MockK8sClient{
				createMaintenanceResourceFn: func(context.Context, *events.HealthEventData,
					*common.EquivalenceGroupConfig) (string, error) {
					createCalls++
					return "maintenance-cr-new", nil
				},
				annotationManagerOverride: &MockNodeAnnotationManager{},
			}

			cfg := ReconcilerConfig{
				RemediationClient: mockK8sClient,
				StateManager: &statemanager.MockStateManager{
					UpdateNVSentinelStateNodeLabelFn: func(context.Context, string,
						statemanager.NVSentinelStateLabelValue, bool) (bool, error) {
						return true, nil
					},
				},
				NodeReader: newMockNodeReader(nodeAnnotations),
			}
			r := NewFaultRemediationReconciler(nil, nil, nil, cfg, false)

			mockWatcher := &MockChangeStreamWatcher{}

			statusWrites := 0
			mockStore := &MockHealthEventStore{
				FindHealthEventsByQueryFn: func(context.Context, datastore.QueryBuilder) (
					[]datastore.HealthEventWithStatus, error) {
					return []datastore.HealthEventWithStatus{{HealthEventStatus: tt.currentStatus}}, nil
				},
				UpdateHealthEventStatusFn: func(context.Context, string, datastore.HealthEventStatus) error {
					statusWrites++
					return nil
				},
			}

			healthEventDoc := &events.HealthEventDoc{
				ID:          eventID,
				CreatedAt:   time.Date(2026, 7, 24, 2, 43, 11, 0, time.UTC),
				HealthEvent: healthEvent,
				HealthEventStatus: &protos.HealthEventStatus{
					NodeQuarantined:        string(model.Quarantined),
					UserPodsEvictionStatus: &protos.OperationStatus{Status: string(model.StatusSucceeded)},
				},
			}
			eventWithToken := datastore.EventWithToken{
				Event:       testRawHealthEvent(eventID, nodeName, protos.RecommendedAction_RESTART_BM),
				ResumeToken: []byte("resume-token"),
			}

			result, err := r.handleRemediationEvent(ctx, healthEventDoc, eventWithToken, mockWatcher, mockStore)
			assert.NoError(t, err)
			assert.True(t, result.IsZero())
			_, markProcessedCount, _, _ := mockWatcher.GetCallCounts()
			assert.Equal(t, 1, markProcessedCount, "event must be checkpointed either way")

			if tt.expectResolved {
				assert.Equal(t, 0, createCalls, "a resolved event must not create a CR from a stale snapshot")
				assert.Equal(t, 0, statusWrites, "a resolved event must not be rewritten")
			} else {
				assert.Equal(t, 1, createCalls, "an unresolved event must proceed to remediation")
			}
		})
	}
}

// TestHandleRemediationEvent_EventOutsideLiveQuarantine_ClosedBeforeRemediation checks the live quarantine before an
// event gets a CR. fault-quarantine lists an event under its record key, also when the producer of the
// event set its own id. An event whose quarantine ended is closed without remediation in one pass, also when a later
// quarantine of the node lists another event, and a live node read that fails leaves the event open for a retry. A
// finished CR that the new CR replaces keeps its reference unless the event goes on to remediation.
func TestHandleRemediationEvent_EventOutsideLiveQuarantine_ClosedBeforeRemediation(t *testing.T) {
	const (
		nodeName = "test-node"
		recordID = "live-quarantine-event"
	)

	nodeReadErr := errors.New("failed to read node")

	tests := []struct {
		name string
		// producerID is the id that the producer of the event set, as lifecycle-manager does.
		producerID string
		// quarantine is the live quarantine of the node: the event itself when empty, "none" after the quarantine
		// ended, or "later" for a later quarantine that lists only another event.
		quarantine  string
		nodeReadErr error
		wantCR      bool
		wantClosed  bool
		wantErr     error
	}{
		{
			name:   "event listed by its record key",
			wantCR: true,
		},
		{
			name:       "event with a producer id listed by its record key",
			producerID: "producer-uuid",
			wantCR:     true,
		},
		{
			name:       "quarantine ended",
			quarantine: "none",
			wantClosed: true,
		},
		{
			name:       "quarantine ended and a later quarantine lists another event",
			quarantine: "later",
			wantClosed: true,
		},
		{
			name:        "live node read fails",
			nodeReadErr: nodeReadErr,
			wantErr:     nodeReadErr,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()

			// fault-quarantine writes the record key of an event as the id of its annotation entry.
			nodeReader := newMockNodeReader(quarantineAnnotationForTest(t, testAnnotationHealthEvent(
				recordID, nodeName, protos.RecommendedAction_RESTART_BM, "GPU-test")))

			switch tt.quarantine {
			case "none":
				nodeReader = newMockNodeReader(nil)
			case "later":
				nodeReader = newMockNodeReader(quarantineAnnotationForTest(t, testAnnotationHealthEvent(
					"later-quarantine-event", nodeName, protos.RecommendedAction_RESTART_BM, "GPU-other")))
			}

			if tt.nodeReadErr != nil {
				nodeReader = &MockNodeReader{
					getFn: func(context.Context, ctrlclient.ObjectKey, ctrlclient.Object) error {
						return tt.nodeReadErr
					},
				}
			}

			createCalls := 0
			// A reboot that finished before the event does not cover it, and the new CR would replace it.
			annotationManager := &MockNodeAnnotationManager{
				existingCRs:       map[string]string{"restart": "maintenance-cr-old"},
				existingCRCreated: time.Now().Add(-time.Hour),
			}
			mockK8sClient := &MockK8sClient{
				createMaintenanceResourceFn: func(context.Context, *events.HealthEventData,
					*common.EquivalenceGroupConfig) (string, error) {
					createCalls++
					return "maintenance-cr-new", nil
				},
				annotationManagerOverride: annotationManager,
				mockStatusChecker: &mockStatusChecker{stateByCR: map[string]crstatus.CRState{
					"maintenance-cr-old": crstatus.CRStateSucceeded,
				}},
			}

			cfg := ReconcilerConfig{
				RemediationClient: mockK8sClient,
				StateManager: &statemanager.MockStateManager{
					UpdateNVSentinelStateNodeLabelFn: func(context.Context, string,
						statemanager.NVSentinelStateLabelValue, bool) (bool, error) {
						return true, nil
					},
				},
				NodeReader: nodeReader,
			}
			r := NewFaultRemediationReconciler(nil, nil, nil, cfg, false)

			var remediated []bool

			mockStore := &MockHealthEventStore{
				FindHealthEventsByQueryFn: func(context.Context, datastore.QueryBuilder) (
					[]datastore.HealthEventWithStatus, error) {
					quarantined := datastore.Quarantined
					return []datastore.HealthEventWithStatus{{
						HealthEventStatus: datastore.HealthEventStatus{NodeQuarantined: &quarantined},
					}}, nil
				},
				UpdateHealthEventStatusFn: func(_ context.Context, id string, status datastore.HealthEventStatus) error {
					assert.Equal(t, recordID, id)
					if status.FaultRemediated != nil {
						remediated = append(remediated, *status.FaultRemediated)
					}

					return nil
				},
			}

			healthEvent := testAnnotationHealthEvent(
				tt.producerID, nodeName, protos.RecommendedAction_RESTART_BM, "GPU-test")
			healthEventDoc := &events.HealthEventDoc{
				ID:          recordID,
				CreatedAt:   time.Now(),
				HealthEvent: healthEvent,
				HealthEventStatus: &protos.HealthEventStatus{
					NodeQuarantined:        string(model.Quarantined),
					UserPodsEvictionStatus: &protos.OperationStatus{Status: string(model.AlreadyDrained)},
				},
			}
			eventWithToken := datastore.EventWithToken{
				Event:       testRawHealthEvent(recordID, nodeName, protos.RecommendedAction_RESTART_BM),
				ResumeToken: []byte("resume-token"),
			}
			mockWatcher := &MockChangeStreamWatcher{}

			_, err := r.handleRemediationEvent(ctx, healthEventDoc, eventWithToken, mockWatcher, mockStore)
			_, markProcessedCount, _, _ := mockWatcher.GetCallCounts()

			switch {
			case tt.wantErr != nil:
				require.ErrorIs(t, err, tt.wantErr)
				assert.Empty(t, remediated, "a failed node read must not close the event")
				assert.Zero(t, markProcessedCount, "a failed node read must not checkpoint the event")
			case tt.wantClosed:
				require.NoError(t, err)
				assert.Equal(t, []bool{false}, remediated, "the event should be closed without remediation")
				assert.Equal(t, 1, markProcessedCount, "the closed event should be checkpointed")
			default:
				require.NoError(t, err)
				assert.Equal(t, []bool{true}, remediated, "the event should be remediated")
			}

			if tt.wantCR {
				assert.Equal(t, 1, createCalls, "the event should get a CR")
				assert.NotContains(t, annotationManager.existingCRs, "restart",
					"the new CR replaces the finished CR")
			} else {
				assert.Zero(t, createCalls, "the event must not get a CR")
				assert.Equal(t, "maintenance-cr-old", annotationManager.existingCRs["restart"],
					"an event that is not remediated must keep the finished CR of the other events")
			}
		})
	}
}

// TestActiveQuarantineContainsEvent_RepeatWithProducerID_MatchesByKeyUnlessOlder checks a report whose producer set an
// id, as lifecycle-manager does, against a quarantine that lists an earlier report of the same key under that
// report's record key. A repeat generated at or after the listed report belongs to the quarantine. A report generated
// before it belongs to an earlier quarantine, and a report without a generation time or of another key does not match.
func TestActiveQuarantineContainsEvent_RepeatWithProducerID_MatchesByKeyUnlessOlder(t *testing.T) {
	listedAt := time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC)

	tests := []struct {
		name        string
		generatedAt *timestamppb.Timestamp
		entityValue string
		want        bool
	}{
		{
			name:        "repeat generated after the listed report",
			generatedAt: timestamppb.New(listedAt.Add(time.Minute)),
			want:        true,
		},
		{
			name:        "repeat generated with the listed report",
			generatedAt: timestamppb.New(listedAt),
			want:        true,
		},
		{
			name:        "report of an earlier quarantine",
			generatedAt: timestamppb.New(listedAt.Add(-time.Minute)),
		},
		{
			name: "report without a generation time",
		},
		{
			name:        "later report of another key",
			generatedAt: timestamppb.New(listedAt.Add(time.Minute)),
			entityValue: "GPU-other",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			listed := testAnnotationHealthEvent("listed-record", "node1", protos.RecommendedAction_RESTART_BM, "GPU-test")
			listed.GeneratedTimestamp = timestamppb.New(listedAt)

			entityValue := "GPU-test"
			if tt.entityValue != "" {
				entityValue = tt.entityValue
			}

			incoming := testAnnotationHealthEvent("producer-uuid", "node1", protos.RecommendedAction_RESTART_BM, entityValue)
			incoming.GeneratedTimestamp = tt.generatedAt

			got, err := activeQuarantineContainsEvent(quarantineAnnotationForTest(t, listed), incoming, "repeat-record")
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestCloseStaleEquivalentEvents(t *testing.T) {
	ctx := context.Background()
	nodeName := "test-node"

	tests := []struct {
		name              string
		status            model.Status
		state             *annotation.RemediationStateAnnotation
		rawEvents         []datastore.Event
		expectedUpdates   map[string]bool
		expectTimestamp   bool
		unexpectedUpdates []string
	}{
		{
			name:   "UnQuarantined closes only equivalent restart events as remediated",
			status: model.UnQuarantined,
			// This annotation is what fault-remediation writes when it creates a maintenance CR.
			// In production this means "there is/was a restart remediation covering this node".
			// When fault-quarantine later unquarantines the node, skipped stale events in the
			// same equivalence group should be closed so cold start cannot replay them.
			state: &annotation.RemediationStateAnnotation{
				EquivalenceGroups: map[string]annotation.EquivalenceGroupState{
					"restart": {MaintenanceCR: "maintenance-test-node-event-a", ActionName: "RESTART_BM"},
				},
			},
			// event-a is the stale event: it needs RESTART_BM, which maps to the restart group,
			// so the prior restart CR covers it. event-contact-support is intentionally unrelated:
			// it has no configured remediation group and must not be swept up by node-level cleanup.
			rawEvents: []datastore.Event{
				testRawHealthEvent("event-a", nodeName, protos.RecommendedAction_RESTART_BM),
				testRawHealthEvent("event-contact-support", nodeName, protos.RecommendedAction_CONTACT_SUPPORT),
			},
			expectedUpdates: map[string]bool{
				"event-a": true,
			},
			expectTimestamp:   true,
			unexpectedUpdates: []string{"event-contact-support"},
		},
		{
			name:   "UnQuarantined keeps a stopped equivalent event not remediated",
			status: model.UnQuarantined,
			// A rule set stopped event-stopped, and the stop has not closed it yet, for example
			// while its log collector runs. The end of the session must not mark it remediated,
			// as handleCancellationEvent does not for the event it handles.
			state: &annotation.RemediationStateAnnotation{
				EquivalenceGroups: map[string]annotation.EquivalenceGroupState{
					"restart": {MaintenanceCR: "maintenance-test-node-event-a", ActionName: "RESTART_BM"},
				},
			},
			rawEvents: []datastore.Event{
				testRawHealthEvent("event-a", nodeName, protos.RecommendedAction_RESTART_BM),
				testRawStoppedHealthEvent("event-stopped", nodeName, protos.RecommendedAction_RESTART_BM),
			},
			expectedUpdates: map[string]bool{
				"event-a":       true,
				"event-stopped": false,
			},
			expectTimestamp: true,
		},
		{
			name:   "Cancelled closes equivalent restart events as not remediated",
			status: model.Cancelled,
			// Cancelled is the external/manual cancellation path, for example someone
			// manually uncordoned the node. Unlike UnQuarantined, it does not prove the
			// fault was remediated. FR still needs a durable terminal value so cold start
			// does not replay the stale event, but that value must be faultremediated=false.
			state: &annotation.RemediationStateAnnotation{
				EquivalenceGroups: map[string]annotation.EquivalenceGroupState{
					"restart": {MaintenanceCR: "maintenance-test-node-event-a", ActionName: "RESTART_BM"},
				},
			},
			rawEvents: []datastore.Event{
				testRawHealthEvent("event-a", nodeName, protos.RecommendedAction_RESTART_BM),
			},
			// expectedUpdates maps event ID -> expected healtheventstatus.faultremediated value.
			// false here means "terminal, but not successfully remediated".
			expectedUpdates: map[string]bool{
				"event-a": false,
			},
		},
		{
			name:   "No remediation state does not close events",
			status: model.UnQuarantined,
			// Without a remediation annotation, FR has no equivalence-group evidence that an
			// earlier maintenance CR covered these events. The cleanup must therefore do nothing.
			state: &annotation.RemediationStateAnnotation{
				EquivalenceGroups: map[string]annotation.EquivalenceGroupState{},
			},
			rawEvents: []datastore.Event{
				testRawHealthEvent("event-a", nodeName, protos.RecommendedAction_RESTART_BM),
			},
			expectedUpdates: map[string]bool{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			updates := make(map[string]datastore.HealthEventStatus)
			mockStore := &MockHealthEventStore{
				FindHealthEventsByQueryBatchedFn: func(_ context.Context, _ datastore.QueryBuilder, _ int,
					fn func([]datastore.HealthEventWithStatus) error) error {
					batch := make([]datastore.HealthEventWithStatus, 0, len(tt.rawEvents))
					for _, rawEvent := range tt.rawEvents {
						batch = append(batch, datastore.HealthEventWithStatus{RawEvent: rawEvent})
					}

					return fn(batch)
				},
				UpdateHealthEventStatusFn: func(_ context.Context, id string, status datastore.HealthEventStatus) error {
					updates[id] = status
					return nil
				},
			}

			mockK8sClient := &MockK8sClient{}
			cfg := ReconcilerConfig{RemediationClient: mockK8sClient}
			r := NewFaultRemediationReconciler(nil, nil, mockStore, cfg, false)

			err := r.closeStaleEquivalentEvents(ctx, nodeName, tt.status, time.Time{}, tt.state, mockStore)
			assert.NoError(t, err)

			assert.Len(t, updates, len(tt.expectedUpdates))
			for id, expectedRemediated := range tt.expectedUpdates {
				status, ok := updates[id]
				assert.True(t, ok, "expected update for %s", id)
				assert.NotNil(t, status.FaultRemediated)
				assert.Equal(t, expectedRemediated, *status.FaultRemediated)
				if tt.expectTimestamp && expectedRemediated {
					assert.NotNil(t, status.LastRemediationTimestamp)
				} else {
					assert.Nil(t, status.LastRemediationTimestamp)
				}
			}

			for _, id := range tt.unexpectedUpdates {
				_, ok := updates[id]
				assert.False(t, ok, "did not expect update for %s", id)
			}
		})
	}
}

func TestUnsupportedActionSkipMarksEventTerminal(t *testing.T) {
	ctx := context.Background()
	nodeName := "test-node"
	eventID := "unsupported-event"
	updated := false

	// CONTACT_SUPPORT is not configured as a maintenance action for FR. That is an
	// intentional skip, but it still needs a durable terminal status; otherwise cold
	// start will keep replaying the same unsupported event because faultremediated is nil.
	activeEvent := testAnnotationHealthEvent(
		eventID, nodeName, protos.RecommendedAction_CONTACT_SUPPORT, "GPU-test")
	mockK8sClient := &MockK8sClient{
		annotationManagerOverride: &MockNodeAnnotationManager{
			nodeAnnotations: quarantineAnnotationForTest(t, activeEvent),
		},
	}
	cfg := ReconcilerConfig{
		RemediationClient: mockK8sClient,
		StateManager: &statemanager.MockStateManager{
			UpdateNVSentinelStateNodeLabelFn: func(context.Context, string,
				statemanager.NVSentinelStateLabelValue, bool) (bool, error) {
				return true, nil
			},
		},
		NodeReader: newMockNodeReader(quarantineAnnotationForTest(t, activeEvent)),
	}
	r := NewFaultRemediationReconciler(nil, nil, nil, cfg, false)
	mockWatcher := &MockChangeStreamWatcher{}
	mockStore := &MockHealthEventStore{
		UpdateHealthEventStatusFn: func(_ context.Context, id string, status datastore.HealthEventStatus) error {
			assert.Equal(t, eventID, id)
			assert.NotNil(t, status.FaultRemediated)
			assert.False(t, *status.FaultRemediated)
			updated = true

			return nil
		},
	}
	healthEventDoc := &events.HealthEventDoc{
		ID:                eventID,
		HealthEvent:       activeEvent,
		HealthEventStatus: &protos.HealthEventStatus{},
	}
	eventWithToken := datastore.EventWithToken{
		Event:       testRawHealthEvent(eventID, nodeName, protos.RecommendedAction_CONTACT_SUPPORT),
		ResumeToken: []byte("resume-token"),
	}

	_, err, done := r.trySkipEvent(ctx, healthEventDoc, nil, eventWithToken, mockWatcher, mockStore, nodeName)
	assert.True(t, done)
	assert.NoError(t, err)
	assert.True(t, updated)
	_, markProcessedCount, _, _ := mockWatcher.GetCallCounts()
	assert.Equal(t, 1, markProcessedCount)
}

func TestTrySkipEvent_UnsupportedReplayWithoutLiveQuarantine_MarksTerminalWithoutStateLabel(t *testing.T) {
	ctx := context.Background()
	nodeName := "recovered-node"
	eventID := "stale-unsupported-event"
	labelUpdateCalled := false
	statusUpdated := false

	mockK8sClient := &MockK8sClient{
		annotationManagerOverride: &MockNodeAnnotationManager{},
	}
	cfg := ReconcilerConfig{
		RemediationClient: mockK8sClient,
		StateManager: &statemanager.MockStateManager{
			UpdateNVSentinelStateNodeLabelFn: func(context.Context, string,
				statemanager.NVSentinelStateLabelValue, bool) (bool, error) {
				labelUpdateCalled = true

				return true, nil
			},
		},
		NodeReader: newMockNodeReader(nil),
	}
	r := NewFaultRemediationReconciler(nil, nil, nil, cfg, false)
	mockWatcher := &MockChangeStreamWatcher{}
	mockStore := &MockHealthEventStore{
		UpdateHealthEventStatusFn: func(_ context.Context, id string, status datastore.HealthEventStatus) error {
			assert.Equal(t, eventID, id)
			assert.NotNil(t, status.FaultRemediated)
			assert.False(t, *status.FaultRemediated)
			statusUpdated = true

			return nil
		},
	}
	healthEventDoc := &events.HealthEventDoc{
		ID: eventID,
		HealthEvent: &protos.HealthEvent{
			NodeName:          nodeName,
			RecommendedAction: protos.RecommendedAction_CONTACT_SUPPORT,
		},
		HealthEventStatus: &protos.HealthEventStatus{
			NodeQuarantined: string(model.Quarantined),
		},
	}
	eventWithToken := datastore.EventWithToken{
		Event:       testRawHealthEvent(eventID, nodeName, protos.RecommendedAction_CONTACT_SUPPORT),
		ResumeToken: []byte("resume-token"),
	}

	_, err, done := r.trySkipEvent(
		ctx, healthEventDoc, nil, eventWithToken, mockWatcher, mockStore, nodeName)

	assert.True(t, done)
	assert.NoError(t, err)
	assert.False(t, labelUpdateCalled,
		"a persisted quarantine status must not relabel a node whose live quarantine annotation is gone")
	assert.True(t, statusUpdated, "the stale unsupported event should still be made terminal")
	_, markProcessedCount, _, _ := mockWatcher.GetCallCounts()
	assert.Equal(t, 1, markProcessedCount)
}

func TestNodeHasActiveQuarantine_APIReaderHasMatchingEvent_ReturnsTrueWithoutCacheSync(t *testing.T) {
	nodeName := "test-node"
	activeEvent := testAnnotationHealthEvent(
		"active-event", nodeName, protos.RecommendedAction_CONTACT_SUPPORT, "GPU-test")
	liveNode := &corev1.Node{
		Name:        nodeName,
		Annotations: quarantineAnnotationForTest(t, activeEvent),
	}
	mockAnnotationManager := &MockNodeAnnotationManager{
		getRemediationStateErr: errors.New("cache should not be read"),
	}
	mockK8sClient := &MockK8sClient{
		annotationManagerOverride: mockAnnotationManager,
	}
	cfg := ReconcilerConfig{
		RemediationClient: mockK8sClient,
		NodeReader: &MockNodeReader{
			getFn: func(_ context.Context, key ctrlclient.ObjectKey, obj ctrlclient.Object) error {
				assert.Equal(t, nodeName, key.Name)
				*obj.(*corev1.Node) = *liveNode.DeepCopy()

				return nil
			},
		},
	}
	r := NewFaultRemediationReconciler(nil, nil, nil, cfg, false)

	active, err := r.nodeHasActiveQuarantine(t.Context(), activeEvent, "")

	assert.NoError(t, err)
	assert.True(t, active)
}

func TestTrySkipEvent_UnsupportedReplayDuringNewQuarantine_MarksTerminalWithoutStateLabel(t *testing.T) {
	ctx := context.Background()
	nodeName := "requarantined-node"
	staleEventID := "old-session-event"
	newSessionEvent := testAnnotationHealthEvent(
		"new-session-event", nodeName, protos.RecommendedAction_RESTART_BM, "GPU-test")
	staleEvent := testAnnotationHealthEvent(
		staleEventID, nodeName, protos.RecommendedAction_CONTACT_SUPPORT, "GPU-test")
	labelUpdateCalled := false
	statusUpdated := false

	mockK8sClient := &MockK8sClient{
		annotationManagerOverride: &MockNodeAnnotationManager{
			nodeAnnotations: quarantineAnnotationForTest(t, newSessionEvent),
		},
	}
	cfg := ReconcilerConfig{
		RemediationClient: mockK8sClient,
		StateManager: &statemanager.MockStateManager{
			UpdateNVSentinelStateNodeLabelFn: func(context.Context, string,
				statemanager.NVSentinelStateLabelValue, bool) (bool, error) {
				labelUpdateCalled = true

				return true, nil
			},
		},
		NodeReader: newMockNodeReader(quarantineAnnotationForTest(t, newSessionEvent)),
	}
	r := NewFaultRemediationReconciler(nil, nil, nil, cfg, false)
	mockWatcher := &MockChangeStreamWatcher{}
	mockStore := &MockHealthEventStore{
		UpdateHealthEventStatusFn: func(_ context.Context, id string, status datastore.HealthEventStatus) error {
			assert.Equal(t, staleEventID, id)
			assert.NotNil(t, status.FaultRemediated)
			assert.False(t, *status.FaultRemediated)
			statusUpdated = true

			return nil
		},
	}
	healthEventDoc := &events.HealthEventDoc{
		ID:          staleEventID,
		HealthEvent: staleEvent,
		HealthEventStatus: &protos.HealthEventStatus{
			NodeQuarantined: string(model.Quarantined),
		},
	}
	eventWithToken := datastore.EventWithToken{
		Event:       testRawHealthEvent(staleEventID, nodeName, protos.RecommendedAction_CONTACT_SUPPORT),
		ResumeToken: []byte("resume-token"),
	}

	_, err, done := r.trySkipEvent(
		ctx, healthEventDoc, nil, eventWithToken, mockWatcher, mockStore, nodeName)

	assert.True(t, done)
	assert.NoError(t, err)
	assert.False(t, labelUpdateCalled,
		"an event from an older session must not affect a newer quarantine with a different event ID")
	assert.True(t, statusUpdated)
	_, markProcessedCount, _, _ := mockWatcher.GetCallCounts()
	assert.Equal(t, 1, markProcessedCount)
}

func TestTrySkipEvent_LiveNodeReadFails_ReturnsErrorWithoutFinalizingEvent(t *testing.T) {
	ctx := context.Background()
	nodeName := "test-node"
	eventID := "unsupported-event"
	liveReadErr := errors.New("live API read failed")
	labelUpdateCalled := false
	statusUpdated := false
	unsupportedEvent := testAnnotationHealthEvent(
		eventID, nodeName, protos.RecommendedAction_CONTACT_SUPPORT, "GPU-test")

	mockK8sClient := &MockK8sClient{
		annotationManagerOverride: &MockNodeAnnotationManager{
			nodeAnnotations: quarantineAnnotationForTest(t, unsupportedEvent),
		},
	}
	cfg := ReconcilerConfig{
		RemediationClient: mockK8sClient,
		NodeReader: &MockNodeReader{
			getFn: func(context.Context, ctrlclient.ObjectKey, ctrlclient.Object) error {
				return liveReadErr
			},
		},
		StateManager: &statemanager.MockStateManager{
			UpdateNVSentinelStateNodeLabelFn: func(context.Context, string,
				statemanager.NVSentinelStateLabelValue, bool) (bool, error) {
				labelUpdateCalled = true

				return true, nil
			},
		},
	}
	r := NewFaultRemediationReconciler(nil, nil, nil, cfg, false)
	mockWatcher := &MockChangeStreamWatcher{}
	mockStore := &MockHealthEventStore{
		UpdateHealthEventStatusFn: func(context.Context, string, datastore.HealthEventStatus) error {
			statusUpdated = true

			return nil
		},
	}
	healthEventDoc := &events.HealthEventDoc{
		ID:          eventID,
		HealthEvent: unsupportedEvent,
	}
	eventWithToken := datastore.EventWithToken{
		Event:       testRawHealthEvent(eventID, nodeName, protos.RecommendedAction_CONTACT_SUPPORT),
		ResumeToken: []byte("resume-token"),
	}

	_, err, done := r.trySkipEvent(
		ctx, healthEventDoc, nil, eventWithToken, mockWatcher, mockStore, nodeName)

	assert.True(t, done)
	assert.ErrorIs(t, err, liveReadErr)
	assert.ErrorContains(t, err, "failed to read node test-node from the API")
	assert.False(t, labelUpdateCalled)
	assert.False(t, statusUpdated)
	_, markProcessedCount, _, _ := mockWatcher.GetCallCounts()
	assert.Equal(t, 0, markProcessedCount)
}

func TestHandleCancellationEvent_StateLabelOwnership_ClearsOnlyFaultRemediationLabels(t *testing.T) {
	tests := []struct {
		name          string
		label         string
		expectRemoval bool
	}{
		{
			name:          "remediating",
			label:         string(statemanager.RemediatingLabelValue),
			expectRemoval: true,
		},
		{
			name:          "remediation succeeded",
			label:         string(statemanager.RemediationSucceededLabelValue),
			expectRemoval: true,
		},
		{
			name:          "remediation failed",
			label:         string(statemanager.RemediationFailedLabelValue),
			expectRemoval: true,
		},
		{
			name:          "remediation stopped",
			label:         string(statemanager.RemediationStoppedLabelValue),
			expectRemoval: true,
		},
		{
			name:          "drain succeeded belongs to node drainer",
			label:         string(statemanager.DrainSucceededLabelValue),
			expectRemoval: false,
		},
		{
			name:          "state label absent",
			expectRemoval: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			nodeName := "test-node"
			eventID := "cancellation-event"
			conditionalRemoveCalls := 0
			labelRemoved := false
			nodeLabels := map[string]string{}
			if tt.label != "" {
				nodeLabels[statemanager.NVSentinelStateLabelKey] = tt.label
			}

			mockAnnotationManager := &MockNodeAnnotationManager{
				nodeLabels: nodeLabels,
			}
			mockK8sClient := &MockK8sClient{
				annotationManagerOverride: mockAnnotationManager,
			}
			cfg := ReconcilerConfig{
				RemediationClient: mockK8sClient,
				StateManager: &statemanager.MockStateManager{
					RemoveNVSentinelStateNodeLabelIfMatchFn: func(_ context.Context, gotNodeName string,
						expectedValues ...statemanager.NVSentinelStateLabelValue) (bool, error) {
						conditionalRemoveCalls++
						assert.Equal(t, nodeName, gotNodeName)
						assert.ElementsMatch(t, []statemanager.NVSentinelStateLabelValue{
							statemanager.RemediatingLabelValue,
							statemanager.RemediationSucceededLabelValue,
							statemanager.RemediationFailedLabelValue,
							statemanager.RemediationStoppedLabelValue,
						}, expectedValues)

						labelRemoved = tt.expectRemoval

						return labelRemoved, nil
					},
				},
			}
			mockStore := &MockHealthEventStore{
				UpdateHealthEventStatusFn: func(_ context.Context, id string,
					status datastore.HealthEventStatus) error {
					assert.Equal(t, eventID, id)
					assert.NotNil(t, status.FaultRemediated)
					assert.True(t, *status.FaultRemediated)

					return nil
				},
			}
			mockWatcher := &MockChangeStreamWatcher{}
			r := NewFaultRemediationReconciler(nil, mockWatcher, mockStore, cfg, false)
			eventWithToken := datastore.EventWithToken{
				Event:       testRawHealthEvent(eventID, nodeName, protos.RecommendedAction_CONTACT_SUPPORT),
				ResumeToken: []byte("resume-token"),
			}

			cancelDoc := &events.HealthEventDoc{
				ID: eventID,
				HealthEventWithStatus: model.HealthEventWithStatus{
					HealthEvent: &protos.HealthEvent{NodeName: nodeName},
					HealthEventStatus: &protos.HealthEventStatus{
						NodeQuarantined: string(model.UnQuarantined),
					},
				},
			}

			result, err := r.handleCancellationEvent(
				ctx, cancelDoc, mockWatcher, eventWithToken, mockStore)

			assert.NoError(t, err)
			assert.True(t, result.IsZero())
			assert.Equal(t, 1, conditionalRemoveCalls)
			assert.Equal(t, tt.expectRemoval, labelRemoved)
			_, markProcessedCount, _, _ := mockWatcher.GetCallCounts()
			assert.Equal(t, 1, markProcessedCount)
		})
	}
}

func TestPartialRecoveryRecomputesLabelToRemediationSucceeded(t *testing.T) {
	ctx := context.Background()
	nodeName := "test-node"
	activeEventID := "event-a"
	recoveryEventID := "event-c"
	targetLabels := make([]statemanager.NVSentinelStateLabelValue, 0)
	completionUpdated := false

	activeEvent := testAnnotationHealthEvent(activeEventID, nodeName, protos.RecommendedAction_RESTART_BM, "GPU-a")
	mockAnnotationManager := &MockNodeAnnotationManager{
		existingCRs: map[string]string{
			"restart": "maintenance-test-node-event-a",
		},
		nodeAnnotations: quarantineAnnotationForTest(t, activeEvent),
		nodeLabels: map[string]string{
			statemanager.NVSentinelStateLabelKey: string(statemanager.RemediationFailedLabelValue),
		},
	}

	cfg := ReconcilerConfig{
		RemediationClient: &MockK8sClient{annotationManagerOverride: mockAnnotationManager},
		StateManager: &statemanager.MockStateManager{
			UpdateNVSentinelStateNodeLabelIfMatchFn: func(_ context.Context, nodeName string,
				newStateLabelValue statemanager.NVSentinelStateLabelValue,
				expectedValues ...statemanager.NVSentinelStateLabelValue) (bool, error) {
				assert.Equal(t, "test-node", nodeName)
				assert.Equal(t, []statemanager.NVSentinelStateLabelValue{
					statemanager.RemediationFailedLabelValue,
				}, expectedValues)
				targetLabels = append(targetLabels, newStateLabelValue)

				// Moving away from remediation-failed is an intentional recompute and
				// may be reported as an unexpected transition after the label is updated.
				return true, fmt.Errorf("unexpected state transition")
			},
		},
	}

	mockStore := &MockHealthEventStore{
		FindHealthEventsByQueryFn: func(context.Context, datastore.QueryBuilder) ([]datastore.HealthEventWithStatus, error) {
			remediated := true

			return []datastore.HealthEventWithStatus{
				{
					HealthEventStatus: datastore.HealthEventStatus{
						FaultRemediated: &remediated,
						UserPodsEvictionStatus: datastore.OperationStatus{
							Status: datastore.StatusSucceeded,
						},
					},
				},
			}, nil
		},
		UpdateHealthEventStatusFn: func(_ context.Context, id string, status datastore.HealthEventStatus) error {
			assert.Equal(t, recoveryEventID, id)
			assert.NotNil(t, status.FaultRemediated)
			assert.True(t, *status.FaultRemediated)
			completionUpdated = true

			return nil
		},
	}

	r := NewFaultRemediationReconciler(nil, nil, mockStore, cfg, false)
	mockWatcher := &MockChangeStreamWatcher{}
	eventWithToken := datastore.EventWithToken{
		Event:       testRawHealthEvent(recoveryEventID, nodeName, protos.RecommendedAction_NONE),
		ResumeToken: []byte("resume-token"),
	}

	result, err := r.handlePartialRecoveryEvent(ctx, nodeName, mockWatcher, eventWithToken, mockStore)

	assert.NoError(t, err)
	assert.True(t, result.IsZero())
	assert.Equal(t, []statemanager.NVSentinelStateLabelValue{
		statemanager.RemediationSucceededLabelValue,
	}, targetLabels)
	assert.True(t, completionUpdated)
	_, markProcessedCount, _, _ := mockWatcher.GetCallCounts()
	assert.Equal(t, 1, markProcessedCount)
}

func TestPartialRecoveryKeepsRemediationFailedWhenUnsupportedEventRemains(t *testing.T) {
	ctx := context.Background()
	nodeName := "test-node"
	activeEventID := "event-contact-support"
	recoveryEventID := "event-c"
	targetLabels := make([]statemanager.NVSentinelStateLabelValue, 0)

	activeEvent := testAnnotationHealthEvent(activeEventID, nodeName, protos.RecommendedAction_CONTACT_SUPPORT, "GPU-b")
	mockAnnotationManager := &MockNodeAnnotationManager{
		nodeAnnotations: quarantineAnnotationForTest(t, activeEvent),
		nodeLabels: map[string]string{
			statemanager.NVSentinelStateLabelKey: string(statemanager.RemediationFailedLabelValue),
		},
	}

	cfg := ReconcilerConfig{
		RemediationClient: &MockK8sClient{annotationManagerOverride: mockAnnotationManager},
		StateManager: &statemanager.MockStateManager{
			UpdateNVSentinelStateNodeLabelIfMatchFn: func(_ context.Context, nodeName string,
				newStateLabelValue statemanager.NVSentinelStateLabelValue,
				expectedValues ...statemanager.NVSentinelStateLabelValue) (bool, error) {
				assert.Equal(t, "test-node", nodeName)
				assert.Equal(t, []statemanager.NVSentinelStateLabelValue{
					statemanager.RemediationFailedLabelValue,
				}, expectedValues)
				targetLabels = append(targetLabels, newStateLabelValue)

				return false, nil
			},
		},
	}

	mockStore := &MockHealthEventStore{
		FindHealthEventsByQueryFn: func(context.Context, datastore.QueryBuilder) ([]datastore.HealthEventWithStatus, error) {
			return []datastore.HealthEventWithStatus{
				{
					HealthEventStatus: datastore.HealthEventStatus{
						UserPodsEvictionStatus: datastore.OperationStatus{
							Status: datastore.StatusSucceeded,
						},
					},
				},
			}, nil
		},
		UpdateHealthEventStatusFn: func(_ context.Context, id string, status datastore.HealthEventStatus) error {
			assert.Equal(t, recoveryEventID, id)
			assert.NotNil(t, status.FaultRemediated)
			assert.True(t, *status.FaultRemediated)

			return nil
		},
	}

	r := NewFaultRemediationReconciler(nil, nil, mockStore, cfg, false)
	mockWatcher := &MockChangeStreamWatcher{}
	eventWithToken := datastore.EventWithToken{
		Event:       testRawHealthEvent(recoveryEventID, nodeName, protos.RecommendedAction_NONE),
		ResumeToken: []byte("resume-token"),
	}

	result, err := r.handlePartialRecoveryEvent(ctx, nodeName, mockWatcher, eventWithToken, mockStore)

	assert.NoError(t, err)
	assert.True(t, result.IsZero())
	assert.Equal(t, []statemanager.NVSentinelStateLabelValue{
		statemanager.RemediationFailedLabelValue,
	}, targetLabels)
	_, markProcessedCount, _, _ := mockWatcher.GetCallCounts()
	assert.Equal(t, 1, markProcessedCount)
}

func TestPartialRecoveryLeavesLabelWhenNoActiveCoveringCR(t *testing.T) {
	ctx := context.Background()
	nodeName := "test-node"
	recoveryEventID := "event-c"
	labelUpdateCalled := false
	completionUpdated := false

	// A supported failure is still active with FaultRemediated nil. The remediation annotation
	// lists its equivalence group, but the covering CR is no longer active (Failed). Annotation
	// membership alone must not be treated as success, and the event was not skipped behind an
	// active CR, so the normal remediation flow will retry it. Leave the current label untouched.
	activeEvent := testAnnotationHealthEvent("event-a", nodeName, protos.RecommendedAction_RESTART_BM, "GPU-a")
	mockAnnotationManager := &MockNodeAnnotationManager{
		existingCRs: map[string]string{
			"restart": "maintenance-test-node-event-a",
		},
		nodeAnnotations: quarantineAnnotationForTest(t, activeEvent),
		nodeLabels: map[string]string{
			statemanager.NVSentinelStateLabelKey: string(statemanager.RemediationFailedLabelValue),
		},
	}

	cfg := ReconcilerConfig{
		RemediationClient: &MockK8sClient{
			annotationManagerOverride: mockAnnotationManager,
			mockStatusChecker: &mockStatusChecker{
				stateByCR: map[string]crstatus.CRState{
					"maintenance-test-node-event-a": crstatus.CRStateFailed,
				},
			},
		},
		StateManager: &statemanager.MockStateManager{
			UpdateNVSentinelStateNodeLabelIfMatchFn: func(context.Context, string,
				statemanager.NVSentinelStateLabelValue, ...statemanager.NVSentinelStateLabelValue) (bool, error) {
				labelUpdateCalled = true

				return true, nil
			},
		},
	}

	mockStore := &MockHealthEventStore{
		FindHealthEventsByQueryFn: func(context.Context, datastore.QueryBuilder) ([]datastore.HealthEventWithStatus, error) {
			// Drained but remediation still pending (FaultRemediated nil).
			return []datastore.HealthEventWithStatus{
				{
					HealthEventStatus: datastore.HealthEventStatus{
						UserPodsEvictionStatus: datastore.OperationStatus{
							Status: datastore.StatusSucceeded,
						},
					},
				},
			}, nil
		},
		UpdateHealthEventStatusFn: func(_ context.Context, id string, status datastore.HealthEventStatus) error {
			assert.Equal(t, recoveryEventID, id)
			assert.NotNil(t, status.FaultRemediated)
			assert.True(t, *status.FaultRemediated)
			completionUpdated = true

			return nil
		},
	}

	r := NewFaultRemediationReconciler(nil, nil, mockStore, cfg, false)
	mockWatcher := &MockChangeStreamWatcher{}
	eventWithToken := datastore.EventWithToken{
		Event:       testRawHealthEvent(recoveryEventID, nodeName, protos.RecommendedAction_NONE),
		ResumeToken: []byte("resume-token"),
	}

	result, err := r.handlePartialRecoveryEvent(ctx, nodeName, mockWatcher, eventWithToken, mockStore)

	assert.NoError(t, err)
	assert.True(t, result.IsZero())
	assert.False(t, labelUpdateCalled,
		"must not mark remediation-succeeded when no in-progress/succeeded covering CR exists")
	assert.True(t, completionUpdated, "recovery event should still be finalized")
	_, markProcessedCount, _, _ := mockWatcher.GetCallCounts()
	assert.Equal(t, 1, markProcessedCount)
}

func TestPartialRecoveryRecomputesSucceededWhenCoveringCRInProgress(t *testing.T) {
	ctx := context.Background()
	nodeName := "test-node"
	recoveryEventID := "event-c"
	targetLabels := make([]statemanager.NVSentinelStateLabelValue, 0)

	// A supported failure is still active with FaultRemediated nil because it was skipped behind an
	// equivalent maintenance CR (handleExistingCRSkip never wrote FaultRemediated and did not
	// requeue). The covering CR is in progress, so remediation is underway for the node's remaining
	// failure; the stale remediation-failed label must be recomputed to remediation-succeeded,
	// matching the normal flow that sets the label on CR creation.
	activeEvent := testAnnotationHealthEvent("event-a", nodeName, protos.RecommendedAction_RESTART_BM, "GPU-a")
	mockAnnotationManager := &MockNodeAnnotationManager{
		existingCRs: map[string]string{
			"restart": "maintenance-test-node-event-a",
		},
		nodeAnnotations: quarantineAnnotationForTest(t, activeEvent),
		nodeLabels: map[string]string{
			statemanager.NVSentinelStateLabelKey: string(statemanager.RemediationFailedLabelValue),
		},
	}

	cfg := ReconcilerConfig{
		RemediationClient: &MockK8sClient{
			annotationManagerOverride: mockAnnotationManager,
			mockStatusChecker: &mockStatusChecker{
				stateByCR: map[string]crstatus.CRState{
					"maintenance-test-node-event-a": crstatus.CRStateInProgress,
				},
			},
		},
		StateManager: &statemanager.MockStateManager{
			UpdateNVSentinelStateNodeLabelIfMatchFn: func(_ context.Context, nodeName string,
				newStateLabelValue statemanager.NVSentinelStateLabelValue,
				expectedValues ...statemanager.NVSentinelStateLabelValue) (bool, error) {
				assert.Equal(t, "test-node", nodeName)
				assert.Equal(t, []statemanager.NVSentinelStateLabelValue{
					statemanager.RemediationFailedLabelValue,
				}, expectedValues)
				targetLabels = append(targetLabels, newStateLabelValue)

				return true, nil
			},
		},
	}

	mockStore := &MockHealthEventStore{
		FindHealthEventsByQueryFn: func(context.Context, datastore.QueryBuilder) ([]datastore.HealthEventWithStatus, error) {
			return []datastore.HealthEventWithStatus{
				{
					HealthEventStatus: datastore.HealthEventStatus{
						UserPodsEvictionStatus: datastore.OperationStatus{
							Status: datastore.StatusSucceeded,
						},
					},
				},
			}, nil
		},
		UpdateHealthEventStatusFn: func(_ context.Context, id string, status datastore.HealthEventStatus) error {
			assert.Equal(t, recoveryEventID, id)
			assert.NotNil(t, status.FaultRemediated)
			assert.True(t, *status.FaultRemediated)

			return nil
		},
	}

	r := NewFaultRemediationReconciler(nil, nil, mockStore, cfg, false)
	mockWatcher := &MockChangeStreamWatcher{}
	eventWithToken := datastore.EventWithToken{
		Event:       testRawHealthEvent(recoveryEventID, nodeName, protos.RecommendedAction_NONE),
		ResumeToken: []byte("resume-token"),
	}

	result, err := r.handlePartialRecoveryEvent(ctx, nodeName, mockWatcher, eventWithToken, mockStore)

	assert.NoError(t, err)
	assert.True(t, result.IsZero())
	assert.Equal(t, []statemanager.NVSentinelStateLabelValue{
		statemanager.RemediationSucceededLabelValue,
	}, targetLabels)
	_, markProcessedCount, _, _ := mockWatcher.GetCallCounts()
	assert.Equal(t, 1, markProcessedCount)
}

func TestPartialRecoveryLeavesLabelWhenCoveringCRCannotBeRead(t *testing.T) {
	ctx := context.Background()
	nodeName := "test-node"
	readErr := errors.New("etcdserver: request timed out")

	// Same setup as TestPartialRecoveryRecomputesSucceededWhenCoveringCRInProgress, but the covering CR
	// cannot be read. An unknown CR state must not be taken as coverage, so the label stays as it is and
	// the recompute is reported as an error.
	activeEvent := testAnnotationHealthEvent("event-a", nodeName, protos.RecommendedAction_RESTART_BM, "GPU-a")
	mockAnnotationManager := &MockNodeAnnotationManager{
		existingCRs: map[string]string{
			"restart": "maintenance-test-node-event-a",
		},
		nodeAnnotations: quarantineAnnotationForTest(t, activeEvent),
		nodeLabels: map[string]string{
			statemanager.NVSentinelStateLabelKey: string(statemanager.RemediationFailedLabelValue),
		},
	}

	cfg := ReconcilerConfig{
		RemediationClient: &MockK8sClient{
			annotationManagerOverride: mockAnnotationManager,
			mockStatusChecker: &mockStatusChecker{
				errByCR: map[string]error{"maintenance-test-node-event-a": readErr},
			},
		},
		StateManager: &statemanager.MockStateManager{
			UpdateNVSentinelStateNodeLabelIfMatchFn: func(context.Context, string, statemanager.NVSentinelStateLabelValue,
				...statemanager.NVSentinelStateLabelValue) (bool, error) {
				t.Fatal("the node label must not change when the covering CR cannot be read")
				return false, nil
			},
		},
	}

	mockStore := &MockHealthEventStore{
		FindHealthEventsByQueryFn: func(context.Context, datastore.QueryBuilder) ([]datastore.HealthEventWithStatus, error) {
			return []datastore.HealthEventWithStatus{
				{
					HealthEventStatus: datastore.HealthEventStatus{
						UserPodsEvictionStatus: datastore.OperationStatus{
							Status: datastore.StatusSucceeded,
						},
					},
				},
			}, nil
		},
	}

	r := NewFaultRemediationReconciler(nil, nil, mockStore, cfg, false)
	mockWatcher := &MockChangeStreamWatcher{}
	eventWithToken := datastore.EventWithToken{
		Event:       testRawHealthEvent("event-c", nodeName, protos.RecommendedAction_NONE),
		ResumeToken: []byte("resume-token"),
	}

	_, err := r.handlePartialRecoveryEvent(ctx, nodeName, mockWatcher, eventWithToken, mockStore)

	require.Error(t, err)
	assert.ErrorIs(t, err, readErr)
	_, markProcessedCount, _, _ := mockWatcher.GetCallCounts()
	assert.Equal(t, 0, markProcessedCount, "the event must be retried, not finalized")
}

func TestCoveredByActiveRemediationCRPrefersAConfirmedCoveringCR(t *testing.T) {
	readErr := errors.New("etcdserver: request timed out")
	remediationState := &annotation.RemediationStateAnnotation{
		EquivalenceGroups: map[string]annotation.EquivalenceGroupState{
			"restart": {MaintenanceCR: "maintenance-restart", ActionName: "restart"},
			"reset":   {MaintenanceCR: "maintenance-reset", ActionName: "reset"},
		},
	}

	tests := []struct {
		name        string
		resetState  crstatus.CRState
		wantCovered bool
		wantErr     bool
	}{
		{name: "another group's CR is in progress", resetState: crstatus.CRStateInProgress, wantCovered: true},
		{name: "another group's CR succeeded", resetState: crstatus.CRStateSucceeded, wantCovered: true},
		{name: "no other group confirms coverage", resetState: crstatus.CRStateFailed, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := ReconcilerConfig{RemediationClient: &MockK8sClient{
				mockStatusChecker: &mockStatusChecker{
					stateByCR: map[string]crstatus.CRState{"maintenance-reset": tt.resetState},
					errByCR:   map[string]error{"maintenance-restart": readErr},
				},
			}}
			r := NewFaultRemediationReconciler(nil, nil, nil, cfg, false)

			// Map iteration order varies between runs, so repeat to cover both orders.
			for range 20 {
				covered, err := r.coveredByActiveRemediationCR(context.Background(),
					getGroupConfig("restart", []string{"reset"}), remediationState)

				assert.Equal(t, tt.wantCovered, covered)
				if tt.wantErr {
					require.ErrorIs(t, err, readErr)
				} else {
					require.NoError(t, err)
				}
			}
		})
	}
}

func TestCheckExistingCRStatusReturnsCRReadError(t *testing.T) {
	readErr := errors.New("etcdserver: request timed out")
	mockAnnotationManager := &MockNodeAnnotationManager{
		existingCRs: map[string]string{"restart": "maintenance-test-node-event-a"},
	}

	cfg := ReconcilerConfig{RemediationClient: &MockK8sClient{
		annotationManagerOverride: mockAnnotationManager,
		mockStatusChecker: &mockStatusChecker{
			errByCR: map[string]error{"maintenance-test-node-event-a": readErr},
		},
	}}
	r := NewFaultRemediationReconciler(nil, nil, nil, cfg, false)

	_, err := r.checkExistingCRStatus(context.Background(), &protos.HealthEvent{NodeName: "test-node"},
		time.Now(), getGroupConfig("restart", nil))

	require.Error(t, err)
	assert.ErrorIs(t, err, readErr)
	// tryHandleExistingCR finalizes the event as stale on a NotFound error, so a read error must not look like one.
	assert.False(t, apierrors.IsNotFound(err))
}

func TestPartialRecoveryDowngradesStaleRemediationSucceeded(t *testing.T) {
	ctx := context.Background()
	nodeName := "test-node"
	activeEventID := "event-contact-support"
	recoveryEventID := "event-c"
	targetLabels := make([]statemanager.NVSentinelStateLabelValue, 0)

	// The node is currently (incorrectly) remediation-succeeded, but an unsupported
	// CONTACT_SUPPORT failure is still active. Recovering a different event must recompute
	// the label down to remediation-failed.
	activeEvent := testAnnotationHealthEvent(activeEventID, nodeName, protos.RecommendedAction_CONTACT_SUPPORT, "GPU-b")
	mockAnnotationManager := &MockNodeAnnotationManager{
		nodeAnnotations: quarantineAnnotationForTest(t, activeEvent),
		nodeLabels: map[string]string{
			statemanager.NVSentinelStateLabelKey: string(statemanager.RemediationSucceededLabelValue),
		},
	}

	cfg := ReconcilerConfig{
		RemediationClient: &MockK8sClient{annotationManagerOverride: mockAnnotationManager},
		StateManager: &statemanager.MockStateManager{
			UpdateNVSentinelStateNodeLabelIfMatchFn: func(_ context.Context, nodeName string,
				newStateLabelValue statemanager.NVSentinelStateLabelValue,
				expectedValues ...statemanager.NVSentinelStateLabelValue) (bool, error) {
				assert.Equal(t, "test-node", nodeName)
				assert.Equal(t, []statemanager.NVSentinelStateLabelValue{
					statemanager.RemediationSucceededLabelValue,
				}, expectedValues)
				targetLabels = append(targetLabels, newStateLabelValue)

				return true, nil
			},
		},
	}

	mockStore := &MockHealthEventStore{
		FindHealthEventsByQueryFn: func(context.Context, datastore.QueryBuilder) ([]datastore.HealthEventWithStatus, error) {
			return []datastore.HealthEventWithStatus{
				{
					HealthEventStatus: datastore.HealthEventStatus{
						UserPodsEvictionStatus: datastore.OperationStatus{
							Status: datastore.StatusSucceeded,
						},
					},
				},
			}, nil
		},
		UpdateHealthEventStatusFn: func(_ context.Context, id string, status datastore.HealthEventStatus) error {
			assert.Equal(t, recoveryEventID, id)
			assert.NotNil(t, status.FaultRemediated)
			assert.True(t, *status.FaultRemediated)

			return nil
		},
	}

	r := NewFaultRemediationReconciler(nil, nil, mockStore, cfg, false)
	mockWatcher := &MockChangeStreamWatcher{}
	eventWithToken := datastore.EventWithToken{
		Event:       testRawHealthEvent(recoveryEventID, nodeName, protos.RecommendedAction_NONE),
		ResumeToken: []byte("resume-token"),
	}

	result, err := r.handlePartialRecoveryEvent(ctx, nodeName, mockWatcher, eventWithToken, mockStore)

	assert.NoError(t, err)
	assert.True(t, result.IsZero())
	assert.Equal(t, []statemanager.NVSentinelStateLabelValue{
		statemanager.RemediationFailedLabelValue,
	}, targetLabels)
	_, markProcessedCount, _, _ := mockWatcher.GetCallCounts()
	assert.Equal(t, 1, markProcessedCount)
}

func TestPartialRecoverySkipsRecomputeWhenLabelNotTerminal(t *testing.T) {
	ctx := context.Background()
	nodeName := "test-node"
	recoveryEventID := "event-c"
	labelUpdateCalled := false
	findQueryCalled := false
	completionUpdated := false

	// remediating is non-terminal: the in-progress remediation flow owns the label, so a
	// partial recovery must not recompute it.
	activeEvent := testAnnotationHealthEvent("event-a", nodeName, protos.RecommendedAction_RESTART_BM, "GPU-a")
	mockAnnotationManager := &MockNodeAnnotationManager{
		nodeAnnotations: quarantineAnnotationForTest(t, activeEvent),
		nodeLabels: map[string]string{
			statemanager.NVSentinelStateLabelKey: string(statemanager.RemediatingLabelValue),
		},
	}

	cfg := ReconcilerConfig{
		RemediationClient: &MockK8sClient{annotationManagerOverride: mockAnnotationManager},
		StateManager: &statemanager.MockStateManager{
			UpdateNVSentinelStateNodeLabelIfMatchFn: func(context.Context, string,
				statemanager.NVSentinelStateLabelValue, ...statemanager.NVSentinelStateLabelValue) (bool, error) {
				labelUpdateCalled = true

				return true, nil
			},
		},
	}

	mockStore := &MockHealthEventStore{
		FindHealthEventsByQueryFn: func(context.Context, datastore.QueryBuilder) ([]datastore.HealthEventWithStatus, error) {
			findQueryCalled = true

			return nil, nil
		},
		UpdateHealthEventStatusFn: func(_ context.Context, id string, status datastore.HealthEventStatus) error {
			assert.Equal(t, recoveryEventID, id)
			assert.NotNil(t, status.FaultRemediated)
			assert.True(t, *status.FaultRemediated)
			completionUpdated = true

			return nil
		},
	}

	r := NewFaultRemediationReconciler(nil, nil, mockStore, cfg, false)
	mockWatcher := &MockChangeStreamWatcher{}
	eventWithToken := datastore.EventWithToken{
		Event:       testRawHealthEvent(recoveryEventID, nodeName, protos.RecommendedAction_NONE),
		ResumeToken: []byte("resume-token"),
	}

	result, err := r.handlePartialRecoveryEvent(ctx, nodeName, mockWatcher, eventWithToken, mockStore)

	assert.NoError(t, err)
	assert.True(t, result.IsZero())
	// The node is not in a terminal remediation state, so no recompute work should happen.
	assert.False(t, findQueryCalled, "should not scan active events when label is not terminal")
	assert.False(t, labelUpdateCalled, "should not update the label when it is not terminal")
	// The recovery event must still be finalized so cold start does not replay it.
	assert.True(t, completionUpdated, "recovery event should be marked terminal")
	_, markProcessedCount, _, _ := mockWatcher.GetCallCounts()
	assert.Equal(t, 1, markProcessedCount)
}

// checkExistingCRStatus evaluates the existing CRs of the event's equivalence group and, when a new CR is allowed,
// removes the finished CRs that it replaces, as a pass that goes on to remediation does in tryStopBeforeRemediation.
func (r *FaultRemediationReconciler) checkExistingCRStatus(ctx context.Context, healthEvent *protos.HealthEvent,
	eventCreatedAt time.Time, groupConfig *common.EquivalenceGroupConfig) (existingCRDecision, error) {
	decision, finishedGroups, err := r.evaluateExistingCRStatus(ctx, healthEvent, eventCreatedAt, groupConfig)
	if err != nil || !decision.shouldCreate {
		return decision, err
	}

	return decision, r.removeFinishedCRGroups(ctx, healthEvent.NodeName, finishedGroups)
}

func quarantineAnnotationForTest(t *testing.T, events ...*protos.HealthEvent) map[string]string {
	t.Helper()

	healthEventsMap := fqannotation.NewHealthEventsAnnotationMap()
	for _, event := range events {
		healthEventsMap.AddOrUpdateEvent(event)
	}

	annotationBytes, err := json.Marshal(healthEventsMap)
	assert.NoError(t, err)

	return map[string]string{
		fqcommon.QuarantineHealthEventAnnotationKey: string(annotationBytes),
	}
}

// quarantinedNodeAnnotations returns the quarantine annotation of a node for tests whose events come from
// createQuarantineEvent. Those events carry no agent, check or entity, so the single entry of the node, which has no
// id, matches all of them by fault-quarantine's event key.
func quarantinedNodeAnnotations(nodeName string) map[string]string {
	healthEventsMap := fqannotation.NewHealthEventsAnnotationMap()
	healthEventsMap.AddOrUpdateEvent(&protos.HealthEvent{NodeName: nodeName, IsFatal: true})

	annotationBytes, err := json.Marshal(healthEventsMap)
	if err != nil {
		panic(fmt.Sprintf("failed to marshal the quarantine annotation: %v", err))
	}

	return map[string]string{
		fqcommon.QuarantineHealthEventAnnotationKey: string(annotationBytes),
	}
}

func testAnnotationHealthEvent(
	id string,
	nodeName string,
	action protos.RecommendedAction,
	entityValue string,
) *protos.HealthEvent {
	return &protos.HealthEvent{
		Id:                id,
		Version:           1,
		Agent:             "test-agent",
		ComponentClass:    "GPU",
		CheckName:         "test-check",
		IsFatal:           true,
		IsHealthy:         false,
		RecommendedAction: action,
		NodeName:          nodeName,
		EntitiesImpacted: []*protos.Entity{
			{EntityType: "GPU_UUID", EntityValue: entityValue},
		},
	}
}

func testRawHealthEvent(id, nodeName string, action protos.RecommendedAction) datastore.Event {
	return datastore.Event{
		"_id": id,
		"healthevent": map[string]any{
			"version":           1,
			"agent":             "test-agent",
			"componentclass":    "GPU",
			"checkname":         "test-check",
			"isfatal":           true,
			"ishealthy":         false,
			"message":           "test event",
			"recommendedaction": int32(action),
			"errorcode":         []any{"REPRO"},
			"entitiesimpacted": []any{
				map[string]any{
					"entitytype":  "GPU_UUID",
					"entityvalue": "GPU-test",
				},
			},
			"nodename": nodeName,
		},
		"healtheventstatus": map[string]any{
			"nodequarantined": string(model.AlreadyQuarantined),
			"userpodsevictionstatus": map[string]any{
				"status": string(model.AlreadyDrained),
			},
		},
	}
}

// testRawStoppedHealthEvent returns testRawHealthEvent with a stop that a rule set recorded.
func testRawStoppedHealthEvent(id, nodeName string, action protos.RecommendedAction) datastore.Event {
	event := testRawHealthEvent(id, nodeName, action)
	event["healtheventstatus"].(map[string]any)["remediationdecision"] = map[string]any{
		"ruleset": "remediation-off",
		"stopped": true,
	}

	return event
}

// TestLogCollectorOnlyCalledWhenShouldCreateCR verifies that log collector is only called
// when shouldCreateCR is true (Issue #441 - prevent duplicate log-collector jobs)
// This tests the logic that log collector runs AFTER checkExistingCRStatus, not before
func TestLogCollectorOnlyCalledWhenShouldCreateCR(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name                   string
		shouldCreateCR         bool
		expectLogCollectorCall bool
		description            string
	}{
		{
			name:                   "ShouldCreateCR_True_LogCollectorCalled",
			shouldCreateCR:         true,
			expectLogCollectorCall: true,
			description:            "Log collector should be called when shouldCreateCR is true",
		},
		{
			name:                   "ShouldCreateCR_False_LogCollectorSkipped",
			shouldCreateCR:         false,
			expectLogCollectorCall: false,
			description:            "Log collector should NOT be called when shouldCreateCR is false (prevents duplicate jobs)",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logCollectorCalled := false

			mockK8sClient := &MockK8sClient{
				createMaintenanceResourceFn: func(ctx context.Context, healthEventDoc *events.HealthEventData,
					_ *common.EquivalenceGroupConfig) (string, error) {
					return "test-cr", nil
				},
				runLogCollectorJobFn: func(ctx context.Context, nodeName string) (ctrl.Result, error) {
					logCollectorCalled = true
					return ctrl.Result{}, nil
				},
			}

			cfg := ReconcilerConfig{
				RemediationClient:  mockK8sClient,
				EnableLogCollector: true,
			}
			r := NewFaultRemediationReconciler(nil, nil, nil, cfg, false)

			healthEvent := &protos.HealthEvent{
				NodeName:          "test-node",
				RecommendedAction: protos.RecommendedAction_RESTART_BM,
			}

			// Simulate the behavior in handleRemediationEvent:
			// Log collector is only called when shouldCreateCR is true
			// This is the key fix for Issue #441 - log collector moved after CR check
			shouldCreateCR := tt.shouldCreateCR

			if shouldCreateCR {
				r.runLogCollector(ctx, healthEvent, "")
			}

			assert.Equal(t, tt.expectLogCollectorCall, logCollectorCalled, tt.description)
		})
	}
}

func TestAdaptEvents_DoneChannelClosesOnInputClose(t *testing.T) {
	ctx := t.Context()

	watcher := NewMockChangeStreamWatcher()
	_, done := AdaptEvents(ctx, watcher)

	// Close the input channel to simulate change stream death
	close(watcher.EventsChan)

	select {
	case <-done:
		// done channel closed as expected
	case <-time.After(2 * time.Second):
		t.Fatal("done channel was not closed after input channel closed")
	}
}

func TestAdaptEvents_DoneChannelClosesOnContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	watcher := NewMockChangeStreamWatcher()
	_, done := AdaptEvents(ctx, watcher)

	cancel()

	select {
	case <-done:
		// done channel closed as expected
	case <-time.After(2 * time.Second):
		t.Fatal("done channel was not closed after context cancellation")
	}
}

// TestAdaptEvents_QueuesDocumentIDAndToken pins both properties the queue item exists for:
// it names the event rather than carrying the decoded change-stream document, and it keeps
// the per-event resume token so the worker can still checkpoint once the event is finalised.
func TestAdaptEvents_QueuesDocumentIDAndToken(t *testing.T) {
	ctx := t.Context()

	watcher := NewMockChangeStreamWatcher()
	out, _ := AdaptEvents(ctx, watcher)

	watcher.EventsChan <- datastore.EventWithToken{
		Event:       testRawHealthEvent("507f1f77bcf86cd799439011", "node-1", protos.RecommendedAction_RESTART_BM),
		ResumeToken: []byte("resume-token-1"),
	}

	select {
	case forwarded := <-out:
		assert.Equal(t,
			reconcileRequest{documentID: "507f1f77bcf86cd799439011", resumeToken: "resume-token-1"},
			forwarded.Object,
			"a queued live event must carry its ID and token, and no decoded document")
	case <-time.After(2 * time.Second):
		t.Fatal("event was not forwarded through AdaptEvents")
	}

	assert.Empty(t, watcher.MarkProcessedTokens(),
		"queueing an event must not checkpoint it: the worker checkpoints once it is finalised")
}

// TestAdaptEvents_SameDocumentQueuesEveryToken proves two updates to one document stay two
// items, each carrying its own change-stream position. Keying the item by document ID alone
// would collapse them and leave one token unacknowledged, so this pins the distinction.
func TestAdaptEvents_SameDocumentQueuesEveryToken(t *testing.T) {
	ctx := t.Context()

	watcher := NewMockChangeStreamWatcher()
	out, _ := AdaptEvents(ctx, watcher)

	documentID := "507f1f77bcf86cd799439011"
	for _, token := range []string{"resume-token-1", "resume-token-2"} {
		watcher.EventsChan <- datastore.EventWithToken{
			Event:       testRawHealthEvent(documentID, "node-1", protos.RecommendedAction_RESTART_BM),
			ResumeToken: []byte(token),
		}
	}

	var queued []reconcileRequest

	for range 2 {
		select {
		case forwarded := <-out:
			queued = append(queued, forwarded.Object)
		case <-time.After(2 * time.Second):
			t.Fatal("both updates to the same document must be forwarded")
		}
	}

	assert.Equal(t, []reconcileRequest{
		{documentID: documentID, resumeToken: "resume-token-1"},
		{documentID: documentID, resumeToken: "resume-token-2"},
	}, queued, "each update must keep its own resume token so neither position is lost")
}

// TestReconcileRoundTripsResumeToken proves the []byte-to-string-to-[]byte trip the workqueue's
// comparable key forces on the token is lossless, including for bytes that are not valid UTF-8.
// A corrupted token would resume the change stream from the wrong position.
func TestReconcileRoundTripsResumeToken(t *testing.T) {
	token := []byte{0x00, 0xff, 0xfe, 'a', 0x80}

	watcher := NewMockChangeStreamWatcher()
	store := &MockHealthEventStore{
		FindHealthEventsByQueryFn: func(context.Context, datastore.QueryBuilder) (
			[]datastore.HealthEventWithStatus, error,
		) {
			return nil, nil
		},
	}
	r := &FaultRemediationReconciler{healthEventStore: store, Watcher: watcher}

	// A missing document is terminal, and terminal drops checkpoint, so this exercises the
	// token path without needing a full remediation.
	_, err := r.Reconcile(context.Background(), reconcileRequest{
		documentID:  "507f1f77bcf86cd799439011",
		resumeToken: string(token),
	})
	require.NoError(t, err)

	assert.Equal(t, [][]byte{token}, watcher.MarkProcessedTokens(),
		"the token must reach MarkProcessed byte-for-byte")
}

// TestAdaptEvents_DropsAndCheckpointsEventWithoutDocumentID proves a document that can never
// be fetched is not queued, and does not wedge the change-stream position behind it.
func TestAdaptEvents_DropsAndCheckpointsEventWithoutDocumentID(t *testing.T) {
	ctx := t.Context()

	watcher := NewMockChangeStreamWatcher()
	out, _ := AdaptEvents(ctx, watcher)

	token := []byte("resume-token-1")
	watcher.EventsChan <- datastore.EventWithToken{
		Event:       datastore.Event{"healthevent": map[string]any{"nodename": "node-1"}},
		ResumeToken: token,
	}

	require.Eventually(t, func() bool {
		return len(watcher.MarkProcessedTokens()) == 1
	}, 2*time.Second, 10*time.Millisecond, "an unfetchable event must still advance the checkpoint")

	assert.Equal(t, [][]byte{token}, watcher.MarkProcessedTokens())

	select {
	case forwarded := <-out:
		t.Fatalf("event without a document ID must not be queued, got %+v", forwarded.Object)
	case <-time.After(100 * time.Millisecond):
	}
}

// TestReconcileHandlesFetchResults verifies that invalid and missing requests are
// dropped, while a datastore lookup error is returned so controller-runtime requeues
// and retries the request.
func TestReconcileHandlesFetchResults(t *testing.T) {
	t.Run("empty document ID is terminal", func(t *testing.T) {
		r := &FaultRemediationReconciler{}

		result, err := r.Reconcile(context.Background(), reconcileRequest{})

		assert.NoError(t, err)
		assert.True(t, result.IsZero())
	})

	t.Run("missing document is terminal", func(t *testing.T) {
		store := &MockHealthEventStore{
			FindHealthEventsByQueryFn: func(_ context.Context, builder datastore.QueryBuilder) (
				[]datastore.HealthEventWithStatus, error,
			) {
				assert.NotPanics(t, func() {
					_ = builder.ToMongo()
				})

				return nil, nil
			},
		}
		r := &FaultRemediationReconciler{healthEventStore: store}

		result, err := r.Reconcile(context.Background(), reconcileRequest{
			documentID: "507f1f77bcf86cd799439011",
		})

		assert.NoError(t, err)
		assert.True(t, result.IsZero())
	})

	t.Run("datastore failure is retryable", func(t *testing.T) {
		store := &MockHealthEventStore{
			FindHealthEventsByQueryFn: func(context.Context, datastore.QueryBuilder) (
				[]datastore.HealthEventWithStatus, error,
			) {
				return nil, errors.New("temporary datastore failure")
			},
		}
		r := &FaultRemediationReconciler{healthEventStore: store}

		_, err := r.Reconcile(context.Background(), reconcileRequest{
			documentID: "event-1",
		})

		assert.ErrorContains(t, err, "temporary datastore failure")
	})
}

func TestHandleColdStartQueuesDocumentIDs(t *testing.T) {
	rawEvent := testRawHealthEvent("event-1", "node-1", protos.RecommendedAction_RESTART_BM)
	store := &MockHealthEventStore{
		FindHealthEventsByQueryBatchedFn: func(
			_ context.Context,
			_ datastore.QueryBuilder,
			_ int,
			fn func([]datastore.HealthEventWithStatus) error,
		) error {
			return fn([]datastore.HealthEventWithStatus{{RawEvent: rawEvent}})
		},
	}
	r := &FaultRemediationReconciler{
		healthEventStore: store,
		coldStartCh:      make(chan event.TypedGenericEvent[reconcileRequest], 1),
	}

	r.HandleColdStart(context.Background())

	queued := <-r.coldStartCh
	assert.Equal(t, reconcileRequest{documentID: "event-1"}, queued.Object)
}

func nodeNotFoundErr(nodeName string) error {
	return apierrors.NewNotFound(schema.GroupResource{Group: "", Resource: "nodes"}, nodeName)
}

func TestDeletedNodeRemediationEventMarkedTerminal(t *testing.T) {
	ctx := context.Background()
	nodeName := "deleted-node"
	eventID := "stale-event-id"
	updated := false

	mockAnnotation := &MockNodeAnnotationManager{
		getRemediationStateErr: nodeNotFoundErr(nodeName),
	}
	mockK8sClient := &MockK8sClient{
		annotationManagerOverride: mockAnnotation,
	}
	cfg := ReconcilerConfig{RemediationClient: mockK8sClient}
	r := NewFaultRemediationReconciler(nil, nil, nil, cfg, false)

	mockWatcher := &MockChangeStreamWatcher{}
	mockStore := &MockHealthEventStore{
		UpdateHealthEventStatusFn: func(_ context.Context, id string, status datastore.HealthEventStatus) error {
			assert.Equal(t, eventID, id)
			if status.RemediationDecision != nil {
				return nil
			}
			assert.NotNil(t, status.FaultRemediated)
			assert.False(t, *status.FaultRemediated)
			updated = true
			return nil
		},
	}

	healthEventDoc := &events.HealthEventDoc{
		ID: eventID,
		HealthEvent: &protos.HealthEvent{
			NodeName:          nodeName,
			RecommendedAction: protos.RecommendedAction_RESTART_BM,
		},
		HealthEventStatus: &protos.HealthEventStatus{},
	}
	eventWithToken := datastore.EventWithToken{
		Event:       testRawHealthEvent(eventID, nodeName, protos.RecommendedAction_RESTART_BM),
		ResumeToken: []byte("resume-token"),
	}

	result, err := r.handleRemediationEvent(ctx, healthEventDoc, eventWithToken, mockWatcher, mockStore)
	assert.NoError(t, err)
	assert.True(t, result.IsZero())
	assert.True(t, updated, "expected faultRemediated=false to be written")
	_, markProcessedCount, _, _ := mockWatcher.GetCallCounts()
	assert.Equal(t, 1, markProcessedCount, "expected resume token to be marked processed")
}

func TestDeletedNodeCancellationEventMarkedTerminal(t *testing.T) {
	ctx := context.Background()
	nodeName := "deleted-node"
	eventID := "stale-cancel-event-id"
	updated := false

	mockAnnotation := &MockNodeAnnotationManager{
		getRemediationStateErr: nodeNotFoundErr(nodeName),
	}
	mockK8sClient := &MockK8sClient{
		annotationManagerOverride: mockAnnotation,
	}
	cfg := ReconcilerConfig{RemediationClient: mockK8sClient}
	r := NewFaultRemediationReconciler(nil, nil, nil, cfg, false)

	mockWatcher := &MockChangeStreamWatcher{}
	mockStore := &MockHealthEventStore{
		UpdateHealthEventStatusFn: func(_ context.Context, id string, status datastore.HealthEventStatus) error {
			assert.Equal(t, eventID, id)
			assert.NotNil(t, status.FaultRemediated)
			assert.True(t, *status.FaultRemediated)
			updated = true
			return nil
		},
	}

	eventWithToken := datastore.EventWithToken{
		Event:       testRawHealthEvent(eventID, nodeName, protos.RecommendedAction_RESTART_BM),
		ResumeToken: []byte("resume-token"),
	}

	cancelDoc := &events.HealthEventDoc{
		ID: eventID,
		HealthEventWithStatus: model.HealthEventWithStatus{
			HealthEvent: &protos.HealthEvent{NodeName: nodeName},
			HealthEventStatus: &protos.HealthEventStatus{
				NodeQuarantined: string(model.Cancelled),
			},
		},
	}

	result, err := r.handleCancellationEvent(
		ctx, cancelDoc, mockWatcher, eventWithToken, mockStore)
	assert.NoError(t, err)
	assert.True(t, result.IsZero())
	assert.True(t, updated, "expected faultRemediated=true to be written")
	_, markProcessedCount, _, _ := mockWatcher.GetCallCounts()
	assert.Equal(t, 1, markProcessedCount, "expected resume token to be marked processed")
}

func TestParseHealthEventShouldNotMarkColdStartEventProcessedIfDocumentIDExtractionFails(t *testing.T) {
	ctx := context.Background()
	nodeName := "cold-start-node"
	event := testRawHealthEvent("cold-start-event", nodeName, protos.RecommendedAction_RESTART_BM)
	delete(event, "_id")

	eventWithToken := datastore.EventWithToken{Event: event}
	mockWatcher := &MockChangeStreamWatcher{}
	reconciler := &FaultRemediationReconciler{}

	_, err := reconciler.parseHealthEvent(ctx, eventWithToken, mockWatcher)

	assert.ErrorContains(t, err, "error extracting document ID")
	_, markProcessedCount, _, _ := mockWatcher.GetCallCounts()
	assert.Equal(t, 0, markProcessedCount, "expected cold-start event without resume token to not be marked processed")
}

func TestRecordRemediationDecision(t *testing.T) {
	const eventID = "decision-event-id"

	tests := []struct {
		name          string
		event         *protos.HealthEvent
		status        *protos.HealthEventStatus
		expectWrites  []datastore.RemediationDecision
		expectedSaved *protos.RemediationDecision
	}{
		{
			name:          "records the recommended action",
			event:         &protos.HealthEvent{NodeName: "node-a", RecommendedAction: protos.RecommendedAction_RESTART_BM},
			status:        &protos.HealthEventStatus{},
			expectWrites:  []datastore.RemediationDecision{{Action: "RESTART_BM"}},
			expectedSaved: &protos.RemediationDecision{Action: "RESTART_BM"},
		},
		{
			name: "records the custom action of a CUSTOM event",
			event: &protos.HealthEvent{
				NodeName:                "node-a",
				RecommendedAction:       protos.RecommendedAction_CUSTOM,
				CustomRecommendedAction: "EXTERNAL_REPAIR",
			},
			status:        &protos.HealthEventStatus{},
			expectWrites:  []datastore.RemediationDecision{{Action: "EXTERNAL_REPAIR"}},
			expectedSaved: &protos.RemediationDecision{Action: "EXTERNAL_REPAIR"},
		},
		{
			name:  "does not write a decision that is already recorded",
			event: &protos.HealthEvent{NodeName: "node-a", RecommendedAction: protos.RecommendedAction_RESTART_BM},
			status: &protos.HealthEventStatus{
				RemediationDecision: &protos.RemediationDecision{Action: "RESTART_BM"},
			},
			expectedSaved: &protos.RemediationDecision{Action: "RESTART_BM"},
		},
		{
			name:  "keeps a recorded decision that differs from the action of the event",
			event: &protos.HealthEvent{NodeName: "node-a", RecommendedAction: protos.RecommendedAction_RESTART_BM},
			status: &protos.HealthEventStatus{
				RemediationDecision: &protos.RemediationDecision{Action: "EXTERNAL_REPAIR"},
			},
			expectedSaved: &protos.RemediationDecision{Action: "EXTERNAL_REPAIR"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := NewFaultRemediationReconciler(nil, nil, nil, ReconcilerConfig{RemediationClient: &MockK8sClient{}}, false)

			var writes []datastore.RemediationDecision
			mockStore := &MockHealthEventStore{
				UpdateHealthEventStatusFn: func(_ context.Context, id string, status datastore.HealthEventStatus) error {
					assert.Equal(t, eventID, id)
					require.NotNil(t, status.RemediationDecision)
					assert.Nil(t, status.FaultRemediated, "the decision is written on its own")
					writes = append(writes, *status.RemediationDecision)
					return nil
				},
			}

			healthEventDoc := &events.HealthEventDoc{
				ID: eventID,
				HealthEventWithStatus: model.HealthEventWithStatus{
					HealthEvent:       tt.event,
					HealthEventStatus: tt.status,
				},
			}
			eventWithToken := datastore.EventWithToken{
				Event: testRawHealthEvent(eventID, tt.event.NodeName, tt.event.RecommendedAction),
			}

			err := r.recordRemediationDecision(context.Background(), mockStore, eventWithToken, healthEventDoc)
			require.NoError(t, err)
			assert.Equal(t, tt.expectWrites, writes)
			assert.Equal(t, tt.expectedSaved.GetAction(), healthEventDoc.HealthEventStatus.GetRemediationDecision().GetAction())
		})
	}
}

// The record must be on the event before fault-remediation acts, so a failed write stops the pass.
func TestRecordRemediationDecision_WriteError_StopsRemediation(t *testing.T) {
	const eventID = "decision-event-id"

	createCalls := 0
	mockK8sClient := &MockK8sClient{
		createMaintenanceResourceFn: func(context.Context, *events.HealthEventData,
			*common.EquivalenceGroupConfig) (string, error) {
			createCalls++
			return "test-cr", nil
		},
	}
	r := NewFaultRemediationReconciler(nil, nil, nil, ReconcilerConfig{RemediationClient: mockK8sClient}, false)

	writeErr := errors.New("datastore unavailable")
	mockStore := &MockHealthEventStore{
		UpdateHealthEventStatusFn: func(context.Context, string, datastore.HealthEventStatus) error {
			return writeErr
		},
	}

	healthEventDoc := &events.HealthEventDoc{
		ID: eventID,
		HealthEventWithStatus: model.HealthEventWithStatus{
			HealthEvent: &protos.HealthEvent{
				NodeName:          "node-a",
				RecommendedAction: protos.RecommendedAction_RESTART_BM,
			},
			HealthEventStatus: &protos.HealthEventStatus{},
		},
	}
	eventWithToken := datastore.EventWithToken{
		Event:       testRawHealthEvent(eventID, "node-a", protos.RecommendedAction_RESTART_BM),
		ResumeToken: []byte("resume-token"),
	}
	mockWatcher := &MockChangeStreamWatcher{}

	_, err := r.handleRemediationEvent(context.Background(), healthEventDoc, eventWithToken, mockWatcher, mockStore)
	require.ErrorIs(t, err, writeErr)
	assert.Zero(t, createCalls, "no CR may be created without the record")
	_, markProcessedCount, _, _ := mockWatcher.GetCallCounts()
	assert.Zero(t, markProcessedCount, "the event must stay unprocessed so that it is retried")
}

// Embedding preserves the existing client mock while configuring a scoped reset.
type scopedResetClient struct {
	MockK8sClient
}

func (m *scopedResetClient) GetConfig() *config.TomlConfig {
	return &config.TomlConfig{RemediationActions: map[string]config.MaintenanceResource{
		"COMPONENT_RESET": {EquivalenceGroup: "reset", ImpactedEntityScope: "GPU_UUID"},
	}}
}

func TestHandleRemediationEvent_NoValidScopedEntity_FinishedEventIsAcknowledged(t *testing.T) {
	remediated := true
	tests := []struct {
		name   string
		action protos.RecommendedAction
		status *protos.HealthEventStatus
	}{
		{"already remediated", protos.RecommendedAction_COMPONENT_RESET,
			&protos.HealthEventStatus{FaultRemediated: wrapperspb.Bool(remediated)}},
		{"recommended action none", protos.RecommendedAction_NONE, &protos.HealthEventStatus{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// A finished event needs no entity, so a missing one must not keep it retrying.
			r := NewFaultRemediationReconciler(nil, nil, nil,
				ReconcilerConfig{RemediationClient: &scopedResetClient{}}, false)
			doc := &events.HealthEventDoc{
				ID: "finished-without-scope",
				HealthEventWithStatus: model.HealthEventWithStatus{
					HealthEvent: &protos.HealthEvent{
						NodeName: "node-a", RecommendedAction: tt.action,
						EntitiesImpacted: []*protos.Entity{{EntityType: "GPU_UUID"}},
					},
					HealthEventStatus: tt.status,
				},
			}
			watcher := &MockChangeStreamWatcher{}
			store := &MockHealthEventStore{
				UpdateHealthEventStatusFn: func(context.Context, string, datastore.HealthEventStatus) error {
					t.Fatal("a finished event must not write status or a decision")
					return nil
				},
			}
			before := getCounterVecValue(t, metrics.ProcessingErrors, "impacted_entity_selection_error", "node-a")
			result, err := r.handleRemediationEvent(context.Background(), doc,
				datastore.EventWithToken{ResumeToken: []byte("finished-token")}, watcher, store)
			require.NoError(t, err)
			require.True(t, result.IsZero())
			_, processed, _, _ := watcher.GetCallCounts()
			require.Equal(t, 1, processed, "a finished event must be acknowledged once")
			after := getCounterVecValue(t, metrics.ProcessingErrors, "impacted_entity_selection_error", "node-a")
			require.Equal(t, before, after, "a finished event is not a selection error")
		})
	}
}

func TestHandleRemediationEvent_NoValidScopedEntity_EndedQuarantineIsAcknowledged(t *testing.T) {
	// fault-quarantine recovered the node, but this event's own record still reads Quarantined
	// with FaultRemediated unset. The live quarantine has ended, so the event must not retry.
	doc := &events.HealthEventDoc{
		ID: "recovered-without-scope",
		HealthEventWithStatus: model.HealthEventWithStatus{
			HealthEvent: &protos.HealthEvent{
				Id: "recovered-without-scope", NodeName: "node-a",
				RecommendedAction: protos.RecommendedAction_COMPONENT_RESET,
				EntitiesImpacted:  []*protos.Entity{{EntityType: "GPU_UUID"}},
			},
			HealthEventStatus: &protos.HealthEventStatus{},
		},
	}
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a"}}
	r := NewFaultRemediationReconciler(nil, nil, nil, ReconcilerConfig{
		RemediationClient: &scopedResetClient{},
		NodeReader:        fake.NewClientBuilder().WithObjects(node).Build(),
	}, false)
	watcher := &MockChangeStreamWatcher{}
	store := &MockHealthEventStore{
		UpdateHealthEventStatusFn: func(context.Context, string, datastore.HealthEventStatus) error {
			t.Fatal("an event whose quarantine ended must not write status or a decision")
			return nil
		},
	}
	before := getCounterVecValue(t, metrics.ProcessingErrors, "impacted_entity_selection_error", "node-a")

	result, err := r.handleRemediationEvent(context.Background(), doc,
		datastore.EventWithToken{ResumeToken: []byte("recovered-token")}, watcher, store)
	require.NoError(t, err)
	require.True(t, result.IsZero())
	_, processed, _, _ := watcher.GetCallCounts()
	require.Equal(t, 1, processed, "the event must be acknowledged once")
	require.Equal(t, before, getCounterVecValue(t, metrics.ProcessingErrors, "impacted_entity_selection_error", "node-a"))
}

func TestHandleRemediationEvent_NoValidScopedEntity_RetriesWithoutSideEffects(t *testing.T) {
	tests := []struct {
		name     string
		entities []*protos.Entity
	}{
		{"missing", nil},
		{"empty", []*protos.Entity{{EntityType: "GPU_UUID"}}},
		{"other type", []*protos.Entity{{EntityType: "PCI", EntityValue: "0000:01:00.0"}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			doc := &events.HealthEventDoc{
				ID: "missing-scope",
				HealthEventWithStatus: model.HealthEventWithStatus{
					HealthEvent: &protos.HealthEvent{
						Id: "missing-scope", NodeName: "node-a", RecommendedAction: protos.RecommendedAction_COMPONENT_RESET,
						EntitiesImpacted: tt.entities,
					},
					HealthEventStatus: &protos.HealthEventStatus{},
				},
			}
			// The node's quarantine still holds this event, so the selection failure must retry.
			node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{
				Name: "node-a", Annotations: quarantineAnnotationForTest(t, doc.HealthEvent),
			}}
			// Unconfigured methods panic if selection failure reaches any other I/O path.
			r := NewFaultRemediationReconciler(nil, nil, nil, ReconcilerConfig{
				RemediationClient: &scopedResetClient{},
				NodeReader:        fake.NewClientBuilder().WithObjects(node).Build(),
			}, false)
			watcher := &MockChangeStreamWatcher{}
			store := &MockHealthEventStore{
				UpdateHealthEventStatusFn: func(context.Context, string, datastore.HealthEventStatus) error {
					t.Fatal("selection failure must not write status or a decision")
					return nil
				},
			}
			before := getCounterVecValue(t, metrics.ProcessingErrors, "impacted_entity_selection_error", "node-a")
			for range 2 {
				// A non-empty token, so an accidental acknowledgement would be counted.
				result, err := r.handleRemediationEvent(context.Background(), doc,
					datastore.EventWithToken{ResumeToken: []byte("missing-scope-token")}, watcher, store)
				require.ErrorContains(t, err, "no non-empty impacted entity of type GPU_UUID")
				require.True(t, result.IsZero())
				require.Nil(t, doc.HealthEventStatus.RemediationDecision)
				require.Nil(t, doc.HealthEventStatus.FaultRemediated)
			}
			_, processed, _, _ := watcher.GetCallCounts()
			require.Zero(t, processed, "failed selection must not acknowledge the event")
			after := getCounterVecValue(t, metrics.ProcessingErrors, "impacted_entity_selection_error", "node-a")
			require.Equal(t, before+2, after, "each failed attempt must increment the processing error metric")
		})
	}
}

func TestHandleRemediationEvent_NoValidScopedEntity_QuarantineCheckFailureIsCountedSeparately(t *testing.T) {
	// The live quarantine cannot be read. The event retries, but the error is the API read,
	// so it must not be counted as an entity selection failure or a status recheck failure.
	notRemediated := false
	quarantined := datastore.Quarantined
	tests := []struct {
		name   string
		stored []datastore.HealthEventWithStatus
	}{
		// No stored record: trySkipFinishedEvent reads the live quarantine.
		{name: "no stored record"},
		// A failed remediation that is still quarantined: eventResolvedInStore reads it.
		{name: "stored as not remediated", stored: []datastore.HealthEventWithStatus{{
			HealthEventStatus: datastore.HealthEventStatus{
				FaultRemediated: &notRemediated,
				NodeQuarantined: &quarantined,
			},
		}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			doc := &events.HealthEventDoc{
				ID: "unreadable-node",
				HealthEventWithStatus: model.HealthEventWithStatus{
					HealthEvent: &protos.HealthEvent{
						Id: "unreadable-node", NodeName: "node-a",
						RecommendedAction: protos.RecommendedAction_COMPONENT_RESET,
						EntitiesImpacted:  []*protos.Entity{{EntityType: "GPU_UUID"}},
					},
					HealthEventStatus: &protos.HealthEventStatus{},
				},
			}
			nodeReader := fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
				Get: func(context.Context, ctrlclient.WithWatch, ctrlclient.ObjectKey, ctrlclient.Object,
					...ctrlclient.GetOption) error {
					return errors.New("api server unavailable")
				},
			}).Build()
			r := NewFaultRemediationReconciler(nil, nil, nil, ReconcilerConfig{
				RemediationClient: &scopedResetClient{},
				NodeReader:        nodeReader,
			}, false)
			watcher := &MockChangeStreamWatcher{}
			store := &MockHealthEventStore{
				FindHealthEventsByQueryFn: func(context.Context, datastore.QueryBuilder) (
					[]datastore.HealthEventWithStatus, error) {
					return tt.stored, nil
				},
				UpdateHealthEventStatusFn: func(context.Context, string, datastore.HealthEventStatus) error {
					t.Fatal("a failed quarantine check must not write status or a decision")
					return nil
				},
			}
			counter := func(errorType string) float64 {
				return getCounterVecValue(t, metrics.ProcessingErrors, errorType, "node-a")
			}
			selectionBefore := counter("impacted_entity_selection_error")
			recheckBefore := counter("status_recheck_error")
			checkBefore := counter("quarantine_state_check_error")

			result, err := r.handleRemediationEvent(context.Background(), doc,
				datastore.EventWithToken{ResumeToken: []byte("unreadable-token")}, watcher, store)
			require.ErrorContains(t, err, "api server unavailable")
			require.True(t, result.IsZero())
			_, processed, _, _ := watcher.GetCallCounts()
			require.Zero(t, processed, "a failed quarantine check must not acknowledge the event")
			require.Equal(t, selectionBefore, counter("impacted_entity_selection_error"))
			require.Equal(t, recheckBefore, counter("status_recheck_error"))
			require.Equal(t, checkBefore+1, counter("quarantine_state_check_error"))
		})
	}
}

func TestPartialRecoveryDoesNotFailRemediationForEventWithoutScopedEntity(t *testing.T) {
	ctx := context.Background()
	nodeName := "test-node"
	recoveryEventID := "event-c"
	labelUpdateCalled := false

	var requestedLabels []statemanager.NVSentinelStateLabelValue

	// The active event has no GPU_UUID value, so handleRemediationEvent retries it. The
	// recomputed label must not treat it as an unsupported action and set remediation-failed.
	activeEvent := testAnnotationHealthEvent("event-a", nodeName, protos.RecommendedAction_COMPONENT_RESET, "")
	mockAnnotationManager := &MockNodeAnnotationManager{
		nodeAnnotations: quarantineAnnotationForTest(t, activeEvent),
		nodeLabels: map[string]string{
			statemanager.NVSentinelStateLabelKey: string(statemanager.RemediationFailedLabelValue),
		},
	}

	cfg := ReconcilerConfig{
		RemediationClient: &scopedResetClient{MockK8sClient{annotationManagerOverride: mockAnnotationManager}},
		StateManager: &statemanager.MockStateManager{
			UpdateNVSentinelStateNodeLabelFn: func(context.Context, string,
				statemanager.NVSentinelStateLabelValue, bool) (bool, error) {
				labelUpdateCalled = true

				return true, nil
			},
			UpdateNVSentinelStateNodeLabelIfMatchFn: func(_ context.Context, _ string,
				newStateLabelValue statemanager.NVSentinelStateLabelValue,
				_ ...statemanager.NVSentinelStateLabelValue) (bool, error) {
				requestedLabels = append(requestedLabels, newStateLabelValue)

				return true, nil
			},
		},
	}

	mockStore := &MockHealthEventStore{
		FindHealthEventsByQueryFn: func(context.Context, datastore.QueryBuilder) ([]datastore.HealthEventWithStatus, error) {
			return []datastore.HealthEventWithStatus{
				{
					HealthEventStatus: datastore.HealthEventStatus{
						UserPodsEvictionStatus: datastore.OperationStatus{
							Status: datastore.StatusSucceeded,
						},
					},
				},
			}, nil
		},
		UpdateHealthEventStatusFn: func(_ context.Context, id string, status datastore.HealthEventStatus) error {
			assert.Equal(t, recoveryEventID, id)

			return nil
		},
	}

	r := NewFaultRemediationReconciler(nil, nil, mockStore, cfg, false)
	mockWatcher := &MockChangeStreamWatcher{}
	eventWithToken := datastore.EventWithToken{
		Event:       testRawHealthEvent(recoveryEventID, nodeName, protos.RecommendedAction_NONE),
		ResumeToken: []byte("resume-token"),
	}

	result, err := r.handlePartialRecoveryEvent(ctx, nodeName, mockWatcher, eventWithToken, mockStore)

	assert.NoError(t, err)
	assert.True(t, result.IsZero())
	assert.False(t, labelUpdateCalled, "an event that is retried must not force remediation-failed")
	assert.Empty(t, requestedLabels, "an event that is retried leaves the label to the normal remediation flow")
	_, markProcessedCount, _, _ := mockWatcher.GetCallCounts()
	assert.Equal(t, 1, markProcessedCount)
}

func TestCloseStaleEquivalentEvents_TimeScoped(t *testing.T) {
	ctx := context.Background()
	nodeName := "node-scoped"
	cancelCreatedAt := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	t.Run("query includes createdAt <= cancelCreatedAt and ignores newer UnQuarantined CRs", func(t *testing.T) {
		var capturedMongo map[string]any
		batchedCalled := false

		mockStore := &MockHealthEventStore{
			FindHealthEventsByQueryBatchedFn: func(_ context.Context, q datastore.QueryBuilder, _ int,
				fn func([]datastore.HealthEventWithStatus) error) error {
				batchedCalled = true
				capturedMongo = q.ToMongo()
				return fn(nil)
			},
		}

		r := NewFaultRemediationReconciler(nil, nil, mockStore, ReconcilerConfig{
			RemediationClient: &MockK8sClient{},
		}, false)

		// CR created after UnQuarantined belongs to a newer session, so coveredGroups is empty
		// and no datastore query is needed.
		newerOnlyState := &annotation.RemediationStateAnnotation{
			EquivalenceGroups: map[string]annotation.EquivalenceGroupState{
				"restart": {
					MaintenanceCR: "cr-new",
					CreatedAt:     cancelCreatedAt.Add(time.Minute),
					ActionName:    "RESTART_BM",
				},
			},
		}
		require.NoError(t, r.closeStaleEquivalentEvents(
			ctx, nodeName, model.UnQuarantined, cancelCreatedAt, newerOnlyState, mockStore))
		assert.False(t, batchedCalled, "should not query store when only newer-session CRs exist")

		// CR created before UnQuarantined triggers a time-bounded query (createdAt <= cancelCreatedAt).
		olderState := &annotation.RemediationStateAnnotation{
			EquivalenceGroups: map[string]annotation.EquivalenceGroupState{
				"restart": {
					MaintenanceCR: "cr-old",
					CreatedAt:     cancelCreatedAt.Add(-time.Minute),
					ActionName:    "RESTART_BM",
				},
			},
		}
		require.NoError(t, r.closeStaleEquivalentEvents(
			ctx, nodeName, model.UnQuarantined, cancelCreatedAt, olderState, mockStore))
		require.True(t, batchedCalled)

		andClauses, ok := capturedMongo["$and"].([]map[string]any)
		if !ok {
			if anyClauses, ok2 := capturedMongo["$and"].([]any); ok2 {
				for _, item := range anyClauses {
					if m, ok3 := item.(map[string]any); ok3 {
						andClauses = append(andClauses, m)
					}
				}
			}
		}
		assert.Contains(t, andClauses, map[string]any{"createdAt": map[string]any{"$lte": cancelCreatedAt}})
	})

	t.Run("Cancelled still uses CR created after fault CreatedAt", func(t *testing.T) {
		var updatedIDs []string
		oldEvent := testRawHealthEvent("old-event", nodeName, protos.RecommendedAction_RESTART_BM)

		mockStore := &MockHealthEventStore{
			FindHealthEventsByQueryBatchedFn: func(_ context.Context, _ datastore.QueryBuilder, _ int,
				fn func([]datastore.HealthEventWithStatus) error) error {
				return fn([]datastore.HealthEventWithStatus{{RawEvent: oldEvent}})
			},
			UpdateHealthEventStatusFn: func(_ context.Context, id string, status datastore.HealthEventStatus) error {
				updatedIDs = append(updatedIDs, id)
				require.NotNil(t, status.FaultRemediated)
				assert.False(t, *status.FaultRemediated)
				return nil
			},
		}

		r := NewFaultRemediationReconciler(nil, nil, mockStore, ReconcilerConfig{
			RemediationClient: &MockK8sClient{},
		}, false)

		// For Cancelled, cancelCreatedAt is the fault's CreatedAt (T0), which is earlier than CR1's CreatedAt (T1).
		state := &annotation.RemediationStateAnnotation{
			EquivalenceGroups: map[string]annotation.EquivalenceGroupState{
				"restart": {
					MaintenanceCR: "cr-session-1",
					CreatedAt:     cancelCreatedAt.Add(time.Minute),
					ActionName:    "RESTART_BM",
				},
			},
		}
		require.NoError(t, r.closeStaleEquivalentEvents(
			ctx, nodeName, model.Cancelled, cancelCreatedAt, state, mockStore))
		assert.Equal(t, []string{"old-event"}, updatedIDs)
	})
}

func TestHandleCancellationEvent_PreservesNewerSessionStateAndLabels(t *testing.T) {
	ctx := context.Background()
	nodeName := "node-session-guard"
	tCancel := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	t.Run("UnQuarantined with newer active quarantine clears only old CR and preserves label", func(t *testing.T) {
		cancelID := "unq-1"
		newFault := testAnnotationHealthEvent("fault-2", nodeName, protos.RecommendedAction_RESTART_BM, "GPU-2")
		newFault.GeneratedTimestamp = timestamppb.New(tCancel.Add(time.Minute))

		nodeAnnotations := quarantineAnnotationForTest(t, newFault)
		clearedBefore := time.Time{}
		clearAllCalled := false
		labelRemoved := false
		cancelMarkedRemediated := false

		mockAnnotationManager := &MockNodeAnnotationManager{
			existingCRs: map[string]string{
				"restart": "cr-old",
				"reset":   "cr-new",
			},
			createdByGroup: map[string]time.Time{
				"restart": tCancel.Add(-time.Minute),
				"reset":   tCancel.Add(2 * time.Minute),
			},
		}

		// Wrap MockNodeAnnotationManager via a local struct? MockNodeAnnotationManager already implements
		// ClearRemediationStateBefore; verify existingCRs after the call.
		_ = clearedBefore
		_ = clearAllCalled

		cfg := ReconcilerConfig{
			RemediationClient: &MockK8sClient{annotationManagerOverride: mockAnnotationManager},
			NodeReader:        newMockNodeReader(nodeAnnotations),
			StateManager: &statemanager.MockStateManager{
				RemoveNVSentinelStateNodeLabelIfMatchFn: func(_ context.Context, _ string,
					_ ...statemanager.NVSentinelStateLabelValue) (bool, error) {
					labelRemoved = true
					return true, nil
				},
			},
		}
		mockStore := &MockHealthEventStore{
			UpdateHealthEventStatusFn: func(_ context.Context, id string, status datastore.HealthEventStatus) error {
				assert.Equal(t, cancelID, id)
				require.NotNil(t, status.FaultRemediated)
				assert.True(t, *status.FaultRemediated)
				cancelMarkedRemediated = true
				return nil
			},
		}
		mockWatcher := &MockChangeStreamWatcher{}
		r := NewFaultRemediationReconciler(nil, mockWatcher, mockStore, cfg, false)

		cancelDoc := &events.HealthEventDoc{
			ID: cancelID,
			HealthEventWithStatus: model.HealthEventWithStatus{
				CreatedAt:   tCancel,
				HealthEvent: &protos.HealthEvent{NodeName: nodeName},
				HealthEventStatus: &protos.HealthEventStatus{
					NodeQuarantined: string(model.UnQuarantined),
				},
			},
		}
		eventWithToken := datastore.EventWithToken{
			Event:       testRawHealthEvent(cancelID, nodeName, protos.RecommendedAction_NONE),
			ResumeToken: []byte("tok-1"),
		}

		res, err := r.handleCancellationEvent(ctx, cancelDoc, mockWatcher, eventWithToken, mockStore)
		require.NoError(t, err)
		assert.True(t, res.IsZero())
		assert.False(t, labelRemoved, "must not remove nvsentinel-state label of newer quarantine")
		assert.NotContains(t, mockAnnotationManager.existingCRs, "restart", "old CR should be cleared")
		assert.Equal(t, "cr-new", mockAnnotationManager.existingCRs["reset"], "new CR must be preserved")
		assert.True(t, cancelMarkedRemediated)
		_, markProcessedCount, _, _ := mockWatcher.GetCallCounts()
		assert.Equal(t, 1, markProcessedCount)
	})

	t.Run("Cancelled with newer active quarantine clears old CR and preserves newer session", func(t *testing.T) {
		cancelID := "fault-1"
		newFault := testAnnotationHealthEvent("fault-2", nodeName, protos.RecommendedAction_RESTART_BM, "GPU-2")
		newFault.GeneratedTimestamp = timestamppb.New(tCancel.Add(time.Minute))

		nodeAnnotations := quarantineAnnotationForTest(t, newFault)
		labelRemoved := false
		cancelMarkedRemediated := false

		mockAnnotationManager := &MockNodeAnnotationManager{
			existingCRs: map[string]string{
				"restart": "cr-old-session-1",
				"reset":   "cr-new",
			},
			createdByGroup: map[string]time.Time{
				"restart": tCancel.Add(10 * time.Second),
				"reset":   tCancel.Add(2 * time.Minute),
			},
		}

		cfg := ReconcilerConfig{
			RemediationClient: &MockK8sClient{annotationManagerOverride: mockAnnotationManager},
			NodeReader:        newMockNodeReader(nodeAnnotations),
			StateManager: &statemanager.MockStateManager{
				RemoveNVSentinelStateNodeLabelIfMatchFn: func(_ context.Context, _ string,
					_ ...statemanager.NVSentinelStateLabelValue) (bool, error) {
					labelRemoved = true
					return true, nil
				},
			},
		}
		mockStore := &MockHealthEventStore{
			UpdateHealthEventStatusFn: func(_ context.Context, id string, status datastore.HealthEventStatus) error {
				assert.Equal(t, cancelID, id)
				require.NotNil(t, status.FaultRemediated)
				assert.True(t, *status.FaultRemediated)
				cancelMarkedRemediated = true
				return nil
			},
		}
		mockWatcher := &MockChangeStreamWatcher{}
		r := NewFaultRemediationReconciler(nil, mockWatcher, mockStore, cfg, false)

		cancelDoc := &events.HealthEventDoc{
			ID: cancelID,
			HealthEventWithStatus: model.HealthEventWithStatus{
				CreatedAt: tCancel,
				HealthEvent: &protos.HealthEvent{
					Id:                 cancelID,
					NodeName:           nodeName,
					GeneratedTimestamp: timestamppb.New(tCancel),
				},
				HealthEventStatus: &protos.HealthEventStatus{
					NodeQuarantined: string(model.Cancelled),
				},
			},
		}
		eventWithToken := datastore.EventWithToken{
			Event:       testRawHealthEvent(cancelID, nodeName, protos.RecommendedAction_RESTART_BM),
			ResumeToken: []byte("tok-cancel-1"),
		}

		res, err := r.handleCancellationEvent(ctx, cancelDoc, mockWatcher, eventWithToken, mockStore)
		require.NoError(t, err)
		assert.True(t, res.IsZero())
		assert.False(t, labelRemoved)
		assert.NotContains(t, mockAnnotationManager.existingCRs, "restart", "ended session CR should be cleared")
		assert.Equal(t, "cr-new", mockAnnotationManager.existingCRs["reset"], "newer session CR must be preserved")
		assert.True(t, cancelMarkedRemediated)
	})

	t.Run("Cancelled with its own event still in quarantineHealthEvent clears session", func(t *testing.T) {
		cancelID := "fault-1"
		sameFault := testAnnotationHealthEvent(cancelID, nodeName, protos.RecommendedAction_RESTART_BM, "GPU-1")
		sameFault.GeneratedTimestamp = timestamppb.New(tCancel)

		nodeAnnotations := quarantineAnnotationForTest(t, sameFault)
		labelRemoved := false

		mockAnnotationManager := &MockNodeAnnotationManager{
			existingCRs: map[string]string{
				"restart": "cr-session-1",
			},
			existingCRCreated: tCancel.Add(10 * time.Second),
		}

		cfg := ReconcilerConfig{
			RemediationClient: &MockK8sClient{annotationManagerOverride: mockAnnotationManager},
			NodeReader:        newMockNodeReader(nodeAnnotations),
			StateManager: &statemanager.MockStateManager{
				RemoveNVSentinelStateNodeLabelIfMatchFn: func(_ context.Context, _ string,
					_ ...statemanager.NVSentinelStateLabelValue) (bool, error) {
					labelRemoved = true
					return true, nil
				},
			},
		}
		mockStore := &MockHealthEventStore{
			UpdateHealthEventStatusFn: func(_ context.Context, _ string, _ datastore.HealthEventStatus) error {
				return nil
			},
		}
		mockWatcher := &MockChangeStreamWatcher{}
		r := NewFaultRemediationReconciler(nil, mockWatcher, mockStore, cfg, false)

		cancelDoc := &events.HealthEventDoc{
			ID: cancelID,
			HealthEventWithStatus: model.HealthEventWithStatus{
				CreatedAt: tCancel,
				HealthEvent: &protos.HealthEvent{
					Id:                 cancelID,
					NodeName:           nodeName,
					GeneratedTimestamp: timestamppb.New(tCancel),
				},
				HealthEventStatus: &protos.HealthEventStatus{
					NodeQuarantined: string(model.Cancelled),
				},
			},
		}
		eventWithToken := datastore.EventWithToken{
			Event:       testRawHealthEvent(cancelID, nodeName, protos.RecommendedAction_RESTART_BM),
			ResumeToken: []byte("tok-cancel-self"),
		}

		res, err := r.handleCancellationEvent(ctx, cancelDoc, mockWatcher, eventWithToken, mockStore)
		require.NoError(t, err)
		assert.True(t, res.IsZero())
		assert.True(t, labelRemoved)
		assert.Empty(t, mockAnnotationManager.existingCRs)
	})
}
