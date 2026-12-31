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

package aws

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/health"
	"github.com/aws/aws-sdk-go-v2/service/health/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/health-monitors/csp-health-monitor/pkg/config"
	"github.com/nvidia/nvsentinel/health-monitors/csp-health-monitor/pkg/datastore"
	eventpkg "github.com/nvidia/nvsentinel/health-monitors/csp-health-monitor/pkg/event"
	"github.com/nvidia/nvsentinel/health-monitors/csp-health-monitor/pkg/model"
)

const (
	testRegion    = "us-east-1"
	testService   = "EC2"
	testAccountID = "123456789012"

	testNodeName    = "test-node"
	testNodeName1   = "test-node-1"
	testNodeName2   = "test-node-2"
	testInstanceID  = "i-0123456789abcdef0"
	testInstanceID1 = "i-additional000000001"
	testInstanceID2 = "i-additional000000002"

	testEventDescription = "What do I need to do?\nWe recommend that you reboot the instance which will restart the instance."
)

var (
	pollStartTime = time.Now().Add(-24 * time.Minute)
	testEnv       *envtest.Environment
	testK8sConfig *rest.Config
	testK8sClient kubernetes.Interface
)

func TestMain(m *testing.M) {
	var err error

	testEnv = &envtest.Environment{
		ErrorIfCRDPathMissing: false,
	}

	testK8sConfig, err = testEnv.Start()
	if err != nil {
		panic(fmt.Sprintf("Failed to start test environment: %v", err))
	}

	testK8sClient, err = kubernetes.NewForConfig(testK8sConfig)
	if err != nil {
		panic(fmt.Sprintf("Failed to create Kubernetes client: %v", err))
	}

	code := m.Run()

	err = testEnv.Stop()
	if err != nil {
		panic(fmt.Sprintf("Failed to stop test environment: %v", err))
	}

	os.Exit(code)
}

type MockAWSHealthClient struct {
	mock.Mock
}

func (m *MockAWSHealthClient) DescribeEvents(
	ctx context.Context,
	params *health.DescribeEventsInput,
	optFns ...func(*health.Options),
) (*health.DescribeEventsOutput, error) {
	args := m.Called(ctx, params)
	return args.Get(0).(*health.DescribeEventsOutput), args.Error(1)
}

func (m *MockAWSHealthClient) DescribeAffectedEntities(
	ctx context.Context,
	params *health.DescribeAffectedEntitiesInput,
	optFns ...func(*health.Options),
) (*health.DescribeAffectedEntitiesOutput, error) {
	args := m.Called(ctx, params)
	return args.Get(0).(*health.DescribeAffectedEntitiesOutput), args.Error(1)
}

func (m *MockAWSHealthClient) DescribeEventDetails(
	ctx context.Context,
	params *health.DescribeEventDetailsInput,
	optFns ...func(*health.Options),
) (*health.DescribeEventDetailsOutput, error) {
	args := m.Called(ctx, params)
	return args.Get(0).(*health.DescribeEventDetailsOutput), args.Error(1)
}

func createTestClient(t *testing.T) (*AWSClient, *MockAWSHealthClient, kubernetes.Interface) {
	mockAWSClient := new(MockAWSHealthClient)

	node := &v1.Node{
		Name: testNodeName,
		Spec: v1.NodeSpec{
			ProviderID: "aws:///" + testRegion + "/" + testInstanceID,
		},
	}
	_, err := testK8sClient.CoreV1().Nodes().Create(context.Background(), node, metav1.CreateOptions{})
	assert.NoError(t, err)

	t.Cleanup(func() {
		_ = testK8sClient.CoreV1().Nodes().Delete(context.Background(), testNodeName, metav1.DeleteOptions{})
	})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)

	nodeInformer, err := NewNodeInformer(testK8sClient)
	assert.NoError(t, err)
	nodeInformer.Start(ctx)
	t.Cleanup(func() {
		nodeInformer.Stop()
	})

	require.Eventually(t, func() bool {
		instanceIDs := nodeInformer.GetInstanceIDs()
		_, exists := instanceIDs[testInstanceID]
		return exists
	}, 5*time.Second, 50*time.Millisecond, "Node should be tracked by informer")

	client := &AWSClient{
		config: config.AWSConfig{
			Region:                 testRegion,
			PollingIntervalSeconds: 60,
			Enabled:                true,
		},
		awsClient:    mockAWSClient,
		k8sClient:    testK8sClient,
		normalizer:   &eventpkg.AWSNormalizer{},
		clusterName:  "test-cluster",
		nodeInformer: nodeInformer,
	}

	return client, mockAWSClient, testK8sClient
}

func TestNewHealthAPIClient_EndpointOverride_SendsAWSJSON11(t *testing.T) {
	type capturedRequest struct {
		method, path, target, contentType string
	}

	captured := make(chan capturedRequest, 1)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case captured <- capturedRequest{
			method:      r.Method,
			path:        r.URL.Path,
			target:      r.Header.Get("X-Amz-Target"),
			contentType: r.Header.Get("Content-Type"),
		}:
		default:
		}

		w.Header().Set("Content-Type", "application/x-amz-json-1.1")

		if _, err := w.Write([]byte(`{"events":[]}`)); err != nil {
			t.Errorf("write response: %v", err)
		}
	}))
	defer server.Close()

	awsSDKConfig := aws.Config{
		Region: testRegion,
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: "AKIDEXAMPLE", SecretAccessKey: "fake-secret"}, nil
		}),
	}

	client := newHealthAPIClient(awsSDKConfig, server.URL+"/aws/health")
	_, err := client.DescribeEvents(t.Context(), &health.DescribeEventsInput{})
	require.NoError(t, err)

	got := <-captured
	assert.Equal(t, http.MethodPost, got.method)
	assert.Equal(t, "/aws/health", got.path)
	assert.Equal(t, "AWSHealth_20160804.DescribeEvents", got.target)
	assert.Equal(t, "application/x-amz-json-1.1", got.contentType)
}

func TestHandleMaintenanceEvents(t *testing.T) {
	client, mockAWSClient, _ := createTestClient(t)

	startTime := time.Now().Add(24 * time.Hour)
	endTime := startTime.Add(2 * time.Hour)
	eventArn := fmt.Sprintf("arn:aws:health:%s::event/%s/AWS_EC2_INSTANCE_REBOOT_MAINTENANCE_SCHEDULED/test-event-1", testRegion, testService)
	entityArn := fmt.Sprintf("arn:aws:ec2:%s:%s:instance/%s", testRegion, testAccountID, testInstanceID)

	// Setup AWS Health API mock responses
	mockAWSClient.On("DescribeEvents", mock.Anything, mock.Anything).Return(&health.DescribeEventsOutput{
		Events: []types.Event{
			{
				Arn:               aws.String(eventArn),
				Service:           aws.String(testService),
				EventTypeCode:     aws.String("AWS_EC2_INSTANCE_REBOOT_MAINTENANCE_SCHEDULED"),
				EventTypeCategory: types.EventTypeCategoryScheduledChange,
				EventScopeCode:    types.EventScopeCodeAccountSpecific,
				StatusCode:        types.EventStatusCodeUpcoming,
				StartTime:         aws.Time(startTime),
				EndTime:           aws.Time(endTime),
				Region:            aws.String(testRegion),
			},
		},
	}, nil)

	mockAWSClient.On("DescribeAffectedEntities", mock.Anything, mock.Anything).
		Return(&health.DescribeAffectedEntitiesOutput{
			Entities: []types.AffectedEntity{
				{
					EntityArn:       aws.String(entityArn),
					EntityValue:     aws.String(testInstanceID),
					EventArn:        aws.String(eventArn),
					StatusCode:      types.EntityStatusCodeImpaired,
					LastUpdatedTime: aws.Time(time.Now().Add(-20 * time.Second)),
				},
			},
		}, nil)

	mockAWSClient.On("DescribeEventDetails", mock.Anything, mock.Anything).Return(&health.DescribeEventDetailsOutput{
		SuccessfulSet: []types.EventDetails{
			{
				Event: &types.Event{
					Arn: aws.String(eventArn),
				},
				EventDescription: &types.EventDescription{
					LatestDescription: aws.String(testEventDescription),
				},
			},
		},
	}, nil)
	// Setup test channel and test instance IDs
	eventChan := make(chan model.MaintenanceEvent, 10)

	// Call the function being tested
	err := client.handleMaintenanceEvents(context.Background(), eventChan, pollStartTime)
	assert.NoError(t, err)

	// Verify we received an event
	select {
	case event := <-eventChan:
		assert.Equal(t, entityArn, event.EventID)
		assert.Equal(t, testNodeName, event.NodeName)
		assert.Equal(t, testInstanceID, event.ResourceID)
		assert.Equal(t, model.StatusDetected, event.Status)
		assert.Equal(t, model.TypeScheduled, event.MaintenanceType)
		assert.Equal(t, testService, event.ResourceType)
		assert.Equal(t, startTime, *event.ScheduledStartTime)
		assert.Equal(t, endTime, *event.ScheduledEndTime)
		assert.Equal(t, pb.RecommendedAction_RESTART_VM.String(), event.RecommendedAction)
	default:
		t.Error("Expected to receive an event, but none was received")
	}
}

func TestNoMaintenanceEvents(t *testing.T) {
	client, mockAWSClient, _ := createTestClient(t)

	// Setup AWS Health API mock with no events
	mockAWSClient.On("DescribeEvents", mock.Anything, mock.Anything).Return(&health.DescribeEventsOutput{
		Events: []types.Event{},
	}, nil)

	// Setup test channel and test instance IDs
	eventChan := make(chan model.MaintenanceEvent, 10)

	// Call the function being tested
	err := client.handleMaintenanceEvents(context.Background(), eventChan, pollStartTime)
	assert.NoError(t, err)

	mockAWSClient.AssertNotCalled(t, "DescribeAffectedEntities", mock.Anything, mock.Anything)
	mockAWSClient.AssertNotCalled(t, "DescribeEventDetails", mock.Anything, mock.Anything)
	// Verify no events were received
	select {
	case <-eventChan:
		t.Error("Did not expect to receive an event, but one was received")
	default:
		// This is expected, no events should be present
	}
}

// TestMultipleAffectedEntities tests that multiple instances affected by one event
// generate multiple maintenance events
func TestMultipleAffectedEntities(t *testing.T) {
	client, mockAWSClient, k8sClient := createTestClient(t)

	// Create additional nodes
	additionalNodes := []struct {
		name, instanceID string
	}{
		{testNodeName1, testInstanceID1},
		{testNodeName2, testInstanceID2},
	}

	for _, nodeData := range additionalNodes {
		node := &v1.Node{
			Name: nodeData.name,
			Spec: v1.NodeSpec{
				ProviderID: "aws:///" + testRegion + "/" + nodeData.instanceID,
			},
		}
		_, err := k8sClient.CoreV1().Nodes().Create(context.Background(), node, metav1.CreateOptions{})
		assert.NoError(t, err)

		nodeName := nodeData.name
		t.Cleanup(func() {
			_ = k8sClient.CoreV1().Nodes().Delete(context.Background(), nodeName, metav1.DeleteOptions{})
		})
	}

	require.Eventually(t, func() bool {
		instanceIDs := client.nodeInformer.GetInstanceIDs()
		return len(instanceIDs) == 3 &&
			instanceIDs[testInstanceID] == testNodeName &&
			instanceIDs[testInstanceID1] == testNodeName1 &&
			instanceIDs[testInstanceID2] == testNodeName2
	}, 5*time.Second, 50*time.Millisecond, "All 3 nodes should be tracked by informer")

	startTime := time.Now().Add(24 * time.Hour)
	endTime := startTime.Add(2 * time.Hour)
	eventArn := fmt.Sprintf("arn:aws:health:%s::event/%s/AWS_EC2_INSTANCE_REBOOT_MAINTENANCE_SCHEDULED/test-event-1", testRegion, testService)
	entityArn1 := fmt.Sprintf("arn:aws:ec2:%s:%s:instance/%s", testRegion, testAccountID, testInstanceID)
	entityArn2 := fmt.Sprintf("arn:aws:ec2:%s:%s:instance/%s", testRegion, testAccountID, testInstanceID1)
	entityArn3 := fmt.Sprintf("arn:aws:ec2:%s:%s:instance/%s", testRegion, testAccountID, testInstanceID2)

	// Setup AWS Health API mock responses
	mockAWSClient.On("DescribeEvents", mock.Anything, mock.Anything).Return(&health.DescribeEventsOutput{
		Events: []types.Event{
			{
				Arn:               aws.String(eventArn),
				Service:           aws.String(testService),
				EventTypeCode:     aws.String("AWS_EC2_INSTANCE_REBOOT_MAINTENANCE_SCHEDULED"),
				EventTypeCategory: types.EventTypeCategoryScheduledChange,
				EventScopeCode:    types.EventScopeCodeAccountSpecific,
				StatusCode:        types.EventStatusCodeUpcoming,
				StartTime:         aws.Time(startTime),
				EndTime:           aws.Time(endTime),
				Region:            aws.String(testRegion),
			},
		},
	}, nil)

	// Multiple affected instances for same event
	mockAWSClient.On("DescribeAffectedEntities", mock.Anything, mock.Anything).
		Return(&health.DescribeAffectedEntitiesOutput{
			Entities: []types.AffectedEntity{
				{
					EntityArn:   aws.String(entityArn1),
					EntityValue: aws.String(testInstanceID),
					EventArn:    aws.String(eventArn),
					StatusCode:  types.EntityStatusCodeImpaired,
				},
				{
					EntityArn:   aws.String(entityArn2),
					EntityValue: aws.String(testInstanceID1),
					EventArn:    aws.String(eventArn),
					StatusCode:  types.EntityStatusCodeImpaired,
				},
				{
					EntityArn:   aws.String(entityArn3),
					EntityValue: aws.String(testInstanceID2),
					EventArn:    aws.String(eventArn),
					StatusCode:  types.EntityStatusCodeImpaired,
				},
			},
		}, nil)

	// event with no details, default recommended action should be taken NONE
	mockAWSClient.On("DescribeEventDetails", mock.Anything, mock.Anything).Return(&health.DescribeEventDetailsOutput{
		SuccessfulSet: []types.EventDetails{},
	}, nil)

	eventChan := make(chan model.MaintenanceEvent, 10)

	err := client.handleMaintenanceEvents(context.Background(), eventChan, pollStartTime)
	assert.NoError(t, err)

	// Verify we received events for all affected instances
	receivedEvents := 0
	affectedNodes := make(map[string]bool)

	require.Eventually(t, func() bool {
		select {
		case event := <-eventChan:
			var expectedEntityArn string
			switch event.ResourceID {
			case testInstanceID:
				expectedEntityArn = entityArn1
			case testInstanceID1:
				expectedEntityArn = entityArn2
			case testInstanceID2:
				expectedEntityArn = entityArn3
			default:
				assert.Fail(t, "Unexpected resource ID: %s", event.ResourceID)
			}
			receivedEvents++
			affectedNodes[event.NodeName] = true
			assert.Equal(t, model.StatusDetected, event.Status)
			assert.Equal(t, expectedEntityArn, event.EventID)
		default:
			// No events available
		}
		return receivedEvents >= 3
	}, 5*time.Second, 50*time.Millisecond, "Should receive 3 maintenance events")

	assert.Equal(t, 3, receivedEvents, "Should have received 3 maintenance events")
	assert.Equal(t, 3, len(affectedNodes), "Should have affected 3 distinct nodes")
}

// TestPaginatedResponses tests that events and affected entities beyond the
// first page of the AWS Health API responses are read.
func TestPaginatedResponses(t *testing.T) {
	mockAWSClient := new(MockAWSHealthClient)
	client := &AWSClient{awsClient: mockAWSClient}

	onFirstPage := func(token *string) bool { return token == nil }
	onSecondPage := func(token *string) bool { return aws.ToString(token) == "page-2" }

	for _, page := range []struct {
		matches   func(*string) bool
		arn       string
		nextToken *string
	}{
		{matches: onFirstPage, arn: "arn-1", nextToken: aws.String("page-2")},
		{matches: onSecondPage, arn: "arn-2"},
	} {
		mockAWSClient.On("DescribeEvents", mock.Anything,
			mock.MatchedBy(func(in *health.DescribeEventsInput) bool { return page.matches(in.NextToken) })).
			Return(&health.DescribeEventsOutput{
				Events:    []types.Event{{Arn: aws.String(page.arn)}},
				NextToken: page.nextToken,
			}, nil).Once()
		mockAWSClient.On("DescribeAffectedEntities", mock.Anything,
			mock.MatchedBy(func(in *health.DescribeAffectedEntitiesInput) bool { return page.matches(in.NextToken) })).
			Return(&health.DescribeAffectedEntitiesOutput{
				Entities:  []types.AffectedEntity{{EntityArn: aws.String(page.arn)}},
				NextToken: page.nextToken,
			}, nil).Once()
	}

	events, err := client.pollEventsAPI(context.Background(), pollStartTime)
	require.NoError(t, err)
	require.Len(t, events, 2)
	assert.Equal(t, "arn-1", aws.ToString(events[0].Arn))
	assert.Equal(t, "arn-2", aws.ToString(events[1].Arn))

	entities, err := client.getAffectedEntities(context.Background(), "event-arn")
	require.NoError(t, err)
	require.Len(t, entities, 2)
	assert.Equal(t, "arn-1", aws.ToString(entities[0].EntityArn))
	assert.Equal(t, "arn-2", aws.ToString(entities[1].EntityArn))
}

// TestAffectedEntitiesLaterPageFails tests that a failing later page does not
// discard the entities the earlier pages returned.
func TestAffectedEntitiesLaterPageFails(t *testing.T) {
	mockAWSClient := new(MockAWSHealthClient)
	client := &AWSClient{awsClient: mockAWSClient}
	throttled := errors.New("throttled")

	mockAWSClient.On("DescribeAffectedEntities", mock.Anything, mock.Anything).
		Return(&health.DescribeAffectedEntitiesOutput{
			Entities:  []types.AffectedEntity{{EntityArn: aws.String("arn-1")}},
			NextToken: aws.String("page-2"),
		}, nil).Once()
	mockAWSClient.On("DescribeAffectedEntities", mock.Anything, mock.Anything).
		Return((*health.DescribeAffectedEntitiesOutput)(nil), throttled).Once()

	entities, err := client.getAffectedEntities(context.Background(), "event-arn")
	require.ErrorIs(t, err, throttled)
	require.Len(t, entities, 1)
}

// TestEventProcessingConcurrencyLimit tests that a large maintenance wave is
// processed by at most maxConcurrentEvents workers and that no event is skipped.
func TestEventProcessingConcurrencyLimit(t *testing.T) {
	mockAWSClient := new(MockAWSHealthClient)
	client := &AWSClient{awsClient: mockAWSClient, nodeInformer: &NodeInformer{}}

	var events []types.Event
	for i := range maxConcurrentEvents * 3 {
		events = append(events, types.Event{
			Arn:           aws.String(fmt.Sprintf("arn-%d", i)),
			EventTypeCode: aws.String(MAINTENANCE_SCHEDULED),
		})
	}

	var running, peak atomic.Int32

	mockAWSClient.On("DescribeEvents", mock.Anything, mock.Anything).
		Return(&health.DescribeEventsOutput{Events: events}, nil)
	mockAWSClient.On("DescribeEventDetails", mock.Anything, mock.Anything).
		Run(func(mock.Arguments) {
			now := running.Add(1)
			defer running.Add(-1)

			for old := peak.Load(); now > old && !peak.CompareAndSwap(old, now); old = peak.Load() {
			}

			time.Sleep(20 * time.Millisecond)
		}).
		Return(&health.DescribeEventDetailsOutput{}, nil)
	mockAWSClient.On("DescribeAffectedEntities", mock.Anything, mock.Anything).
		Return(&health.DescribeAffectedEntitiesOutput{}, nil)

	require.NoError(t, client.handleMaintenanceEvents(context.Background(), nil, pollStartTime))
	assert.LessOrEqual(t, peak.Load(), int32(maxConcurrentEvents))
	mockAWSClient.AssertNumberOfCalls(t, "DescribeAffectedEntities", len(events))
}

// TestCompletedEvent tests that completed maintenance events generate recovery health events
func TestCompletedEvent(t *testing.T) {
	client, mockAWSClient, _ := createTestClient(t)

	// Setup test data for a previously ongoing event that is now completed
	eventStartTime := time.Now().Add(-24 * time.Hour) // Started a day ago
	eventEndTime := time.Now().Add(-1 * time.Hour)    // Ended an hour ago
	lastUpdatedTime := time.Now().Add(-10 * time.Second)
	// Setup test data
	eventArn := fmt.Sprintf("arn:aws:health:%s::event/%s/AWS_EC2_INSTANCE_REBOOT_MAINTENANCE_SCHEDULED/test-event-1", testRegion, testService)

	// Setup AWS Health API mock responses
	mockAWSClient.On("DescribeEvents", mock.Anything, mock.Anything).Return(&health.DescribeEventsOutput{
		Events: []types.Event{
			{
				Arn:               aws.String(eventArn),
				Service:           aws.String(testService),
				EventTypeCode:     aws.String("AWS_EC2_INSTANCE_REBOOT_MAINTENANCE_SCHEDULED"),
				EventTypeCategory: types.EventTypeCategoryScheduledChange,
				EventScopeCode:    types.EventScopeCodeAccountSpecific,
				StatusCode:        types.EventStatusCodeClosed,
				StartTime:         aws.Time(eventStartTime),
				EndTime:           aws.Time(eventEndTime),
				Region:            aws.String(testRegion),
				LastUpdatedTime:   &lastUpdatedTime,
			},
		},
	}, nil)

	entityArn1 := fmt.Sprintf("arn:aws:ec2:%s:%s:instance/%s", testRegion, testAccountID, testInstanceID)
	entityArn2 := fmt.Sprintf("arn:aws:ec2:%s:%s:instance/%s", testRegion, testAccountID, testInstanceID1)
	entityArn3 := fmt.Sprintf("arn:aws:ec2:%s:%s:instance/%s", testRegion, testAccountID, testInstanceID2)

	// Multiple affected instances for same event
	mockAWSClient.On("DescribeAffectedEntities", mock.Anything, mock.Anything).
		Return(&health.DescribeAffectedEntitiesOutput{
			Entities: []types.AffectedEntity{
				{
					EntityArn:   aws.String(entityArn1),
					EntityValue: aws.String(testInstanceID),
					EventArn:    aws.String(eventArn),
					StatusCode:  types.EntityStatusCodeImpaired,
				},
				{
					EntityArn:   aws.String(entityArn2),
					EntityValue: aws.String(testInstanceID1),
					EventArn:    aws.String(eventArn),
					StatusCode:  types.EntityStatusCodeImpaired,
				},
				{
					EntityArn:   aws.String(entityArn3),
					EntityValue: aws.String(testInstanceID2),
					EventArn:    aws.String(eventArn),
					StatusCode:  types.EntityStatusCodeImpaired,
				},
			},
		}, nil)

	mockAWSClient.On("DescribeEventDetails", mock.Anything, mock.Anything).Return(&health.DescribeEventDetailsOutput{
		SuccessfulSet: []types.EventDetails{
			{
				Event: &types.Event{
					Arn: aws.String(eventArn),
				},
				EventDescription: &types.EventDescription{
					LatestDescription: aws.String(testEventDescription),
				},
			},
		},
	}, nil)

	node2 := &v1.Node{
		Name: testNodeName1,
		Spec: v1.NodeSpec{
			ProviderID: "aws:///" + testRegion + "/" + testInstanceID1,
		},
	}
	_, err := testK8sClient.CoreV1().Nodes().Create(context.Background(), node2, metav1.CreateOptions{})
	assert.NoError(t, err)
	defer testK8sClient.CoreV1().Nodes().Delete(context.Background(), testNodeName1, metav1.DeleteOptions{})

	node3 := &v1.Node{
		Name: testNodeName2,
		Spec: v1.NodeSpec{
			ProviderID: "aws:///" + testRegion + "/" + testInstanceID2,
		},
	}
	_, err = testK8sClient.CoreV1().Nodes().Create(context.Background(), node3, metav1.CreateOptions{})
	assert.NoError(t, err)
	defer testK8sClient.CoreV1().Nodes().Delete(context.Background(), testNodeName2, metav1.DeleteOptions{})

	require.Eventually(t, func() bool {
		instanceIDs := client.nodeInformer.GetInstanceIDs()
		return len(instanceIDs) == 3 &&
			instanceIDs[testInstanceID] == testNodeName &&
			instanceIDs[testInstanceID1] == testNodeName1 &&
			instanceIDs[testInstanceID2] == testNodeName2
	}, 5*time.Second, 50*time.Millisecond, "All 3 nodes should be tracked by informer")

	eventChan := make(chan model.MaintenanceEvent, 10)

	err = client.handleMaintenanceEvents(context.Background(), eventChan, pollStartTime)
	assert.NoError(t, err)

	// Verify we received a completed event
	select {
	case event := <-eventChan:
		var expectedEntityArn string
		var nodeName string
		switch event.ResourceID {
		case testInstanceID:
			expectedEntityArn = entityArn1
			nodeName = testNodeName
		case testInstanceID1:
			expectedEntityArn = entityArn2
			nodeName = testNodeName1
		case testInstanceID2:
			expectedEntityArn = entityArn3
			nodeName = testNodeName2
		default:
			assert.Fail(t, "Unexpected resource ID: %s", event.ResourceID)
		}
		assert.Equal(t, expectedEntityArn, event.EventID)
		assert.Equal(t, nodeName, event.NodeName)
		assert.Equal(t, model.StatusMaintenanceComplete, event.Status) // Should be maintenance complete status
		assert.NotNil(t, event.ActualEndTime, "Completed event should have ActualEndTime set")
	default:
		t.Error("Expected to receive a maintenance complete event, but none was received")
	}
}

// TestErrorScenario tests how the module handles API errors
func TestErrorScenario(t *testing.T) {
	client, mockAWSClient, _ := createTestClient(t)

	// Setup mock to return error for DescribeEvents
	mockAWSClient.On("DescribeEvents", mock.Anything, mock.Anything).Return(
		(*health.DescribeEventsOutput)(nil),
		assert.AnError, // Mock error
	)

	eventChan := make(chan model.MaintenanceEvent, 10)

	err := client.handleMaintenanceEvents(context.Background(), eventChan, pollStartTime)
	assert.Error(t, err)

	mockAWSClient.AssertNotCalled(t, "DescribeAffectedEntities", mock.Anything, mock.Anything)
	mockAWSClient.AssertNotCalled(t, "DescribeEventDetails", mock.Anything, mock.Anything)
	// Verify no events were received
	select {
	case <-eventChan:
		t.Error("Did not expect to receive an event when API returned error")
	default:
		// This is expected, no events should be present
	}
}

// noActiveEventsStore is a datastore without checkpoints or active events.
type noActiveEventsStore struct {
	datastore.Store
}

func (noActiveEventsStore) GetLastProcessedEventTimestampByCSP(
	context.Context, string, model.CSP, string,
) (time.Time, bool, error) {
	return time.Time{}, false, nil
}

func (noActiveEventsStore) FindActiveEventsByStatuses(
	context.Context, model.CSP, []string,
) ([]model.MaintenanceEvent, error) {
	return nil, nil
}

// TestFailedPollIsRetriedFromSameStartTime tests that the time window of a poll
// that could not list events is read again by the next poll.
func TestFailedPollIsRetriedFromSameStartTime(t *testing.T) {
	mockAWSClient := new(MockAWSHealthClient)
	client := &AWSClient{
		config:    config.AWSConfig{Region: testRegion, PollingIntervalSeconds: 1},
		awsClient: mockAWSClient,
		store:     noActiveEventsStore{},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var startTimes []time.Time

	recordStartTime := func(args mock.Arguments) {
		filter := args.Get(1).(*health.DescribeEventsInput).Filter
		startTimes = append(startTimes, *filter.LastUpdatedTimes[0].From)

		if len(startTimes) == 4 {
			cancel()
		}
	}

	// The initial poll and the first periodic poll fail, the later ones succeed.
	mockAWSClient.On("DescribeEvents", mock.Anything, mock.Anything).Run(recordStartTime).
		Return((*health.DescribeEventsOutput)(nil), assert.AnError).Twice()
	mockAWSClient.On("DescribeEvents", mock.Anything, mock.Anything).Run(recordStartTime).
		Return(&health.DescribeEventsOutput{}, nil)

	err := client.StartMonitoring(ctx, make(chan model.MaintenanceEvent))
	require.ErrorIs(t, err, context.Canceled)

	require.Len(t, startTimes, 4)
	assert.Equal(t, startTimes[0], startTimes[1])
	assert.Equal(t, startTimes[0], startTimes[2])
	assert.True(t, startTimes[3].After(startTimes[2]), "window should advance after a successful poll")
}

// TestTimeWindowFiltering tests that events outside polling window are not processed
func TestTimeWindowFiltering(t *testing.T) {
	client, mockAWSClient, _ := createTestClient(t)

	// Setup current time for test
	now := time.Now().UTC()

	// Set polling interval to 1 minute
	client.config.PollingIntervalSeconds = 60 // 1 minute

	pollStartTime := now.Add(-time.Duration(client.config.PollingIntervalSeconds) * time.Second)

	// Setup AWS Health API mock with an old event
	mockAWSClient.On("DescribeEvents", mock.Anything, mock.MatchedBy(func(input *health.DescribeEventsInput) bool {
		// Verify time window is set correctly
		return len(input.Filter.LastUpdatedTimes) > 0 &&
			input.Filter.LastUpdatedTimes[0].From != nil &&
			now.Sub(*input.Filter.LastUpdatedTimes[0].From) <= time.Duration(61)*time.Second // Allow 1 second margin
	})).Return(&health.DescribeEventsOutput{
		// Return empty events list since time filtering happens in AWS API
		Events: []types.Event{},
	}, nil)

	eventChan := make(chan model.MaintenanceEvent, 10)

	err := client.handleMaintenanceEvents(context.Background(), eventChan, pollStartTime)
	assert.NoError(t, err)

	// Verify no events were received (as our filter should exclude the old event)
	select {
	case <-eventChan:
		t.Error("Did not expect to receive event outside polling window")
	default:
		// This is expected, no events should be present
	}
}

// TestInstanceFiltering tests that only instances in the cluster are affected
func TestInstanceFiltering(t *testing.T) {
	client, mockAWSClient, _ := createTestClient(t)

	// Setup test data
	startTime := time.Now().Add(24 * time.Hour)
	endTime := startTime.Add(2 * time.Hour)
	eventArn := fmt.Sprintf("arn:aws:health:%s::event/%s/AWS_EC2_INSTANCE_REBOOT_MAINTENANCE_SCHEDULED/test-event-4", testRegion, testService)
	entityArn1 := fmt.Sprintf("arn:aws:ec2:%s:%s:instance/%s", testRegion, testAccountID, testInstanceID)
	entityArn2 := fmt.Sprintf("arn:aws:ec2:%s:%s:instance/%s", testRegion, testAccountID, testInstanceID1)
	entityArn3 := fmt.Sprintf("arn:aws:ec2:%s:%s:instance/%s", testRegion, testAccountID, testInstanceID2)

	// Setup AWS Health API mock responses
	mockAWSClient.On("DescribeEvents", mock.Anything, mock.Anything).Return(&health.DescribeEventsOutput{
		Events: []types.Event{
			{
				Arn:            aws.String(eventArn),
				Service:        aws.String(testService),
				EventTypeCode:  aws.String("AWS_EC2_INSTANCE_REBOOT_MAINTENANCE_SCHEDULED"),
				EventScopeCode: types.EventScopeCodeAccountSpecific,
				StatusCode:     types.EventStatusCodeUpcoming,
				StartTime:      aws.Time(startTime),
				EndTime:        aws.Time(endTime),
			},
		},
	}, nil)

	// Return affected entities including some not in our cluster
	mockAWSClient.On("DescribeAffectedEntities", mock.Anything, mock.Anything).
		Return(&health.DescribeAffectedEntitiesOutput{
			Entities: []types.AffectedEntity{
				{
					// This entity is in our cluster
					EntityValue: aws.String(testInstanceID),
					EntityArn:   &entityArn1,
					EventArn:    aws.String(eventArn),
					StatusCode:  types.EntityStatusCodeImpaired,
				},
				{
					// These entities are not in our cluster
					EntityValue: aws.String("i-external000000001"),
					EntityArn:   &entityArn2,
					EventArn:    aws.String(eventArn),
					StatusCode:  types.EntityStatusCodeImpaired,
				},
				{
					EntityValue: aws.String("i-external000000002"),
					EntityArn:   &entityArn3,
					EventArn:    aws.String(eventArn),
					StatusCode:  types.EntityStatusCodeImpaired,
				},
			},
		}, nil)

	mockAWSClient.On("DescribeEventDetails", mock.Anything, mock.Anything).Return(&health.DescribeEventDetailsOutput{
		SuccessfulSet: []types.EventDetails{
			{
				Event: &types.Event{
					Arn: aws.String(eventArn),
				},
				EventDescription: &types.EventDescription{
					LatestDescription: aws.String(
						" What do I need to do?\n'We recommend that you reboot the instance which will restart the instance.",
					),
				},
			},
		},
	}, nil)

	// Setup test channel
	eventChan := make(chan model.MaintenanceEvent, 10)

	// Note: Informer automatically tracks only the node created in createTestClient
	err := client.handleMaintenanceEvents(context.Background(), eventChan, pollStartTime)

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "instance ID not found in node map")

	receivedEvents := 0

	require.Eventually(t, func() bool {
		select {
		case event := <-eventChan:
			receivedEvents++
			// Verify it's for our cluster's instance
			assert.Equal(t, testInstanceID, event.ResourceID)
			assert.Equal(t, testNodeName, event.NodeName)
		default:
		}
		return receivedEvents >= 1
	}, 5*time.Second, 50*time.Millisecond, "Should receive event for our cluster's instance")

	assert.Equal(t, 1, receivedEvents, "Should receive event only for our cluster's instance")
}

// TestInvalidEntityData tests handling of invalid entity data
func TestInvalidEntityData(t *testing.T) {
	client, mockAWSClient, _ := createTestClient(t)

	// Setup test data
	startTime := time.Now().Add(24 * time.Hour)
	endTime := startTime.Add(2 * time.Hour)
	eventArn := fmt.Sprintf("arn:aws:health:%s::event/%s/AWS_EC2_INSTANCE_REBOOT_MAINTENANCE_SCHEDULED/test-event-5", testRegion, testService)
	entityArn1 := fmt.Sprintf("arn:aws:ec2:%s:%s:instance/%s", testRegion, testAccountID, testInstanceID)

	// Setup AWS Health API mock responses
	mockAWSClient.On("DescribeEvents", mock.Anything, mock.Anything).Return(&health.DescribeEventsOutput{
		Events: []types.Event{
			{
				Arn:            aws.String(eventArn),
				Service:        aws.String(testService),
				EventTypeCode:  aws.String("AWS_EC2_INSTANCE_REBOOT_MAINTENANCE_SCHEDULED"),
				EventScopeCode: types.EventScopeCodeAccountSpecific,
				StatusCode:     types.EventStatusCodeUpcoming,
				StartTime:      aws.Time(startTime),
				EndTime:        aws.Time(endTime),
			},
		},
	}, nil)

	// Return entities with nil values to test error handling
	mockAWSClient.On("DescribeAffectedEntities", mock.Anything, mock.Anything).
		Return(&health.DescribeAffectedEntitiesOutput{
			Entities: []types.AffectedEntity{
				{
					// Missing EntityValue
					EntityValue: nil,
					EventArn:    aws.String(eventArn),
					StatusCode:  types.EntityStatusCodeImpaired,
				},
				{
					// Missing EventArn
					EntityValue: aws.String(testInstanceID),
					EventArn:    nil,
					StatusCode:  types.EntityStatusCodeImpaired,
				},
				{
					// Valid entity
					EntityValue: aws.String(testInstanceID),
					EntityArn:   aws.String(entityArn1),
					EventArn:    aws.String(eventArn),
					StatusCode:  types.EntityStatusCodeImpaired,
				},
			},
		}, nil)

	mockAWSClient.On("DescribeEventDetails", mock.Anything, mock.Anything).Return(&health.DescribeEventDetailsOutput{
		SuccessfulSet: []types.EventDetails{
			{
				Event: &types.Event{
					Arn: aws.String(eventArn),
				},
				EventDescription: &types.EventDescription{
					LatestDescription: aws.String(
						" What do I need to do?\n'We recommend that you reboot the instance which will restart the instance.",
					),
				},
			},
		},
	}, nil)

	eventChan := make(chan model.MaintenanceEvent, 10)

	err := client.handleMaintenanceEvents(context.Background(), eventChan, pollStartTime)

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "entity with nil EntityValue")

	// Should still receive event for the valid entity (before errors occurred)
	select {
	case event := <-eventChan:
		assert.Equal(t, testInstanceID, event.ResourceID)
	default:
		t.Error("Expected to receive an event for the valid entity, but none was received")
	}
}

// Test for instance-reboot event type
func TestInstanceRebootEvent(t *testing.T) {
	client, mockAWSClient, _ := createTestClient(t)

	// Setup test data for an instance-reboot event
	startTime := time.Now().Add(24 * time.Hour)
	endTime := startTime.Add(2 * time.Hour)
	eventArn := fmt.Sprintf(
		"arn:aws:health:%s::event/%s/%s/test-event-reboot",
		testRegion, testService, INSTANCE_REBOOT_MAINTENANCE_SCHEDULED,
	)
	entityArn1 := fmt.Sprintf("arn:aws:ec2:%s:%s:instance/%s", testRegion, testAccountID, testInstanceID)

	// Setup AWS Health API mock with an instance-reboot event
	mockAWSClient.On("DescribeEvents", mock.Anything, mock.Anything).Return(&health.DescribeEventsOutput{
		Events: []types.Event{
			{
				Arn:            aws.String(eventArn),
				Service:        aws.String(testService),
				EventTypeCode:  aws.String(INSTANCE_REBOOT_MAINTENANCE_SCHEDULED), // instance-reboot event
				EventScopeCode: types.EventScopeCodeAccountSpecific,
				StatusCode:     types.EventStatusCodeUpcoming,
				StartTime:      aws.Time(startTime),
				EndTime:        aws.Time(endTime),
				// Add metadata field to include the event-code
				EventTypeCategory: types.EventTypeCategoryScheduledChange,
			},
		},
	}, nil)

	mockAWSClient.On("DescribeAffectedEntities", mock.Anything, mock.Anything).
		Return(&health.DescribeAffectedEntitiesOutput{
			Entities: []types.AffectedEntity{
				{
					EntityValue: aws.String(testInstanceID),
					EntityArn:   aws.String(entityArn1),
					EventArn:    aws.String(eventArn),
					StatusCode:  types.EntityStatusCodeImpaired,
				},
			},
		}, nil)

	mockAWSClient.On("DescribeEventDetails", mock.Anything, mock.Anything).Return(&health.DescribeEventDetailsOutput{
		SuccessfulSet: []types.EventDetails{
			{
				Event: &types.Event{
					Arn: aws.String(eventArn),
				},
				EventDescription: &types.EventDescription{
					LatestDescription: aws.String(
						" What do I need to do?\n'We recommend that you reboot the instance which will restart the instance.",
					),
				},
			},
		},
	}, nil)
	eventChan := make(chan model.MaintenanceEvent, 10)

	err := client.handleMaintenanceEvents(context.Background(), eventChan, pollStartTime)
	assert.NoError(t, err)

	// Verify we received a maintenance event with correct type
	select {
	case event := <-eventChan:
		assert.Equal(t, entityArn1, event.EventID)
		assert.Equal(t, testNodeName, event.NodeName)
		assert.Equal(t, testInstanceID, event.ResourceID)
		assert.Equal(t, model.StatusDetected, event.Status)
		assert.Contains(t, event.Metadata["eventTypeCode"], "INSTANCE_REBOOT")
		assert.Equal(t, pb.RecommendedAction_RESTART_VM.String(), event.RecommendedAction)
	default:
		t.Error("Expected to receive an instance reboot event, but none was received")
	}
}

func TestIgnoredEventTypes(t *testing.T) {
	client, mockAWSClient, k8sClient := createTestClient(t)

	startTime := time.Now().Add(24 * time.Hour)
	endTime := startTime.Add(2 * time.Hour)
	testInstanceIDIgnored := "i-0123456789abcdef1"
	testNodeNameIgnored := "test-node1"
	entityArn1 := fmt.Sprintf("arn:aws:ec2:%s:%s:instance/%s", testRegion, testAccountID, testInstanceIDIgnored)

	nodeIgnored := &v1.Node{
		Name: testNodeNameIgnored,
		Spec: v1.NodeSpec{
			ProviderID: "aws:///" + testRegion + "/" + testInstanceIDIgnored,
		},
	}
	_, err := k8sClient.CoreV1().Nodes().Create(context.Background(), nodeIgnored, metav1.CreateOptions{})
	assert.NoError(t, err)
	t.Cleanup(func() {
		_ = k8sClient.CoreV1().Nodes().Delete(context.Background(), testNodeNameIgnored, metav1.DeleteOptions{})
	})

	require.Eventually(t, func() bool {
		instanceIDs := client.nodeInformer.GetInstanceIDs()
		return len(instanceIDs) == 2 &&
			instanceIDs[testInstanceID] == testNodeName &&
			instanceIDs[testInstanceIDIgnored] == testNodeNameIgnored
	}, 5*time.Second, 50*time.Millisecond, "Both nodes should be tracked by informer")

	instanceStopEventArn := fmt.Sprintf(
		"arn:aws:health:%s::event/%s/%s/test-event-stop",
		testRegion, testService, "AWS_EC2_INSTANCE_STOP_SCHEDULED",
	)
	instanceMaintenanceEventArn := fmt.Sprintf(
		"arn:aws:health:%s::event/%s/%s/test-event-retire",
		testRegion, testService, MAINTENANCE_SCHEDULED,
	)

	mockAWSClient.On("DescribeEvents", mock.Anything, mock.Anything).Return(&health.DescribeEventsOutput{
		Events: []types.Event{
			{
				Arn:               aws.String(instanceStopEventArn),
				Service:           aws.String(testService),
				EventTypeCode:     aws.String("AWS_EC2_INSTANCE_STOP_SCHEDULED"), // Should be ignored
				EventScopeCode:    types.EventScopeCodeAccountSpecific,
				StatusCode:        types.EventStatusCodeUpcoming,
				StartTime:         aws.Time(startTime),
				EndTime:           aws.Time(endTime),
				EventTypeCategory: types.EventTypeCategoryScheduledChange,
			},
			{
				Arn:               aws.String(instanceMaintenanceEventArn),
				Service:           aws.String(testService),
				EventTypeCode:     aws.String(MAINTENANCE_SCHEDULED), // Should not be ignored
				EventScopeCode:    types.EventScopeCodeAccountSpecific,
				StatusCode:        types.EventStatusCodeUpcoming,
				StartTime:         aws.Time(startTime),
				EndTime:           aws.Time(endTime),
				EventTypeCategory: types.EventTypeCategoryScheduledChange,
			},
		},
	}, nil)

	// Expect DescribeAffectedEntities to be invoked only for the maintenance event ARN.
	mockAWSClient.On("DescribeAffectedEntities", mock.Anything, mock.MatchedBy(func(input *health.DescribeAffectedEntitiesInput) bool {
		return len(input.Filter.EventArns) == 1 && input.Filter.EventArns[0] == instanceMaintenanceEventArn
	})).
		Return(&health.DescribeAffectedEntitiesOutput{
			Entities: []types.AffectedEntity{
				{
					EntityValue: aws.String(testInstanceIDIgnored),
					EntityArn:   aws.String(entityArn1),
					EventArn:    aws.String(instanceMaintenanceEventArn),
					StatusCode:  types.EntityStatusCodeImpaired,
				},
			},
		}, nil)

	mockAWSClient.On("DescribeEventDetails", mock.Anything, mock.MatchedBy(func(input *health.DescribeEventDetailsInput) bool {
		return len(input.EventArns) == 1 && input.EventArns[0] == instanceMaintenanceEventArn
	})).
		Return(&health.DescribeEventDetailsOutput{
			SuccessfulSet: []types.EventDetails{
				{
					Event: &types.Event{
						Arn: aws.String(instanceMaintenanceEventArn),
					},
					EventDescription: &types.EventDescription{
						LatestDescription: aws.String(" What do I need to do?\n'We recommend that you reboot the instance which will restart the instance."),
					},
				},
			},
		}, nil)

	eventChan := make(chan model.MaintenanceEvent, 10)

	err = client.handleMaintenanceEvents(context.Background(), eventChan, pollStartTime)
	assert.NoError(t, err)

	// Verify no events were received (as these should be filtered out)
	select {
	case event := <-eventChan:
		assert.Equal(t, entityArn1, event.EventID)
		assert.Equal(t, testNodeNameIgnored, event.NodeName)
		assert.Equal(t, testInstanceIDIgnored, event.ResourceID)
		assert.Equal(t, model.StatusDetected, event.Status)
	default:
	}
}
