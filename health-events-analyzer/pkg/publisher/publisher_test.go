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

package publisher

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/nvidia/nvsentinel/commons/pkg/healthpub"
	protos "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/health-events-analyzer/pkg/config"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

type fakePlatformConnectorClient struct {
	events *protos.HealthEvents
	err    error
}

func (f *fakePlatformConnectorClient) HealthEventOccurredV1(
	_ context.Context, events *protos.HealthEvents, _ ...grpc.CallOption,
) (*emptypb.Empty, error) {
	f.events = events

	return &emptypb.Empty{}, f.err
}

func TestPublishRecovery_WrappedErrorPreservesRejection(t *testing.T) {
	client := &fakePlatformConnectorClient{err: status.Error(codes.InvalidArgument, "rejected test event")}
	pub := NewPublisher(client, protos.ProcessingStrategy_EXECUTE_REMEDIATION)
	event, err := pub.PublishRecovery(t.Context(), sourceEvent(time.Now()), config.HealthEventsAnalyzerRule{Name: "RecoveryTest"})
	require.Nil(t, event)
	require.ErrorContains(t, err, `publish health event for rule "RecoveryTest"`)
	require.ErrorIs(t, err, healthpub.ErrPublishRejected)
}

// sourceEvent is a detector event from the past, standing in for one replayed off a lagging
// change stream.
func sourceEvent(generated time.Time) *protos.HealthEvent {
	return &protos.HealthEvent{
		Agent:              "syslog-health-monitor",
		CheckName:          "SysLogsXIDError",
		ComponentClass:     "GPU",
		NodeName:           "node-1",
		ErrorCode:          []string{"31"},
		IsHealthy:          false,
		GeneratedTimestamp: timestamppb.New(generated),
	}
}

func TestPublish_LaggingSourceEvent_StampsPublishTimeAndKeepsSourceTimestamp(t *testing.T) {
	client := &fakePlatformConnectorClient{}
	pub := NewPublisher(client, protos.ProcessingStrategy_EXECUTE_REMEDIATION)

	sourceTime := time.Date(2026, 8, 21, 8, 27, 36, 0, time.UTC)
	before := time.Now()

	err := pub.Publish(context.Background(), sourceEvent(sourceTime),
		protos.RecommendedAction_RUN_DCGMEUD, "RepeatedXID31OnSameGPU", "run field diagnostics", nil)
	require.NoError(t, err)
	require.NotNil(t, client.events)
	require.Len(t, client.events.GetEvents(), 1)

	published := client.events.GetEvents()[0]

	// The derived event must be stamped at publish time, not inherit the source timestamp.
	require.NotNil(t, published.GetGeneratedTimestamp())
	require.False(t, published.GetGeneratedTimestamp().AsTime().Equal(sourceTime),
		"derived event inherited the source generated timestamp")
	require.False(t, published.GetGeneratedTimestamp().AsTime().Before(before.Add(-time.Second)),
		"derived event timestamp predates the publish call")

	// The source timestamp is preserved so provenance is not lost.
	require.Equal(t, sourceTime.Format(time.RFC3339Nano),
		published.GetMetadata()[sourceGeneratedTimestampMetadataKey])
}

// Asserts the wire key literally rather than through the constant, so a rename cannot
// silently change what consumers see while the tests still pass.
func TestPublish_DerivedEvent_UsesTheDocumentedMetadataKey(t *testing.T) {
	client := &fakePlatformConnectorClient{}
	pub := NewPublisher(client, protos.ProcessingStrategy_EXECUTE_REMEDIATION)

	sourceTime := time.Date(2026, 8, 21, 8, 27, 36, 0, time.UTC)

	err := pub.Publish(context.Background(), sourceEvent(sourceTime),
		protos.RecommendedAction_NONE, "XIDErrorSoloNoBurst", "no action", nil)
	require.NoError(t, err)

	published := client.events.GetEvents()[0]
	require.Equal(t, sourceTime.Format(time.RFC3339Nano),
		published.GetMetadata()["source_generated_timestamp"])
}

func TestPublish_SourceWithMetadata_PreservesExistingKeys(t *testing.T) {
	client := &fakePlatformConnectorClient{}
	pub := NewPublisher(client, protos.ProcessingStrategy_EXECUTE_REMEDIATION)

	sourceTime := time.Date(2026, 8, 21, 8, 27, 36, 0, time.UTC)
	src := sourceEvent(sourceTime)
	src.Metadata = map[string]string{"existing": "value"}

	err := pub.Publish(context.Background(), src,
		protos.RecommendedAction_NONE, "XIDErrorSoloNoBurst", "no action", nil)
	require.NoError(t, err)

	published := client.events.GetEvents()[0]
	require.Equal(t, "value", published.GetMetadata()["existing"])
	require.Equal(t, sourceTime.Format(time.RFC3339Nano),
		published.GetMetadata()[sourceGeneratedTimestampMetadataKey])
}

func TestPublish_SourceWithoutTimestamp_StampsWithoutSourceMetadata(t *testing.T) {
	client := &fakePlatformConnectorClient{}
	pub := NewPublisher(client, protos.ProcessingStrategy_EXECUTE_REMEDIATION)

	src := sourceEvent(time.Time{})
	src.GeneratedTimestamp = nil

	err := pub.Publish(context.Background(), src,
		protos.RecommendedAction_NONE, "XIDErrorSoloNoBurst", "no action", nil)
	require.NoError(t, err)

	published := client.events.GetEvents()[0]
	require.NotNil(t, published.GetGeneratedTimestamp())
	require.NotContains(t, published.GetMetadata(), sourceGeneratedTimestampMetadataKey)
}

func TestPublish_AnySourceEvent_DoesNotMutateCaller(t *testing.T) {
	client := &fakePlatformConnectorClient{}
	pub := NewPublisher(client, protos.ProcessingStrategy_EXECUTE_REMEDIATION)

	sourceTime := time.Date(2026, 8, 21, 8, 27, 36, 0, time.UTC)
	src := sourceEvent(sourceTime)

	err := pub.Publish(context.Background(), src,
		protos.RecommendedAction_RUN_DCGMEUD, "RepeatedXID31OnSameGPU", "run field diagnostics", nil)
	require.NoError(t, err)

	// Publish clones, so the caller's event must be untouched.
	require.True(t, src.GetGeneratedTimestamp().AsTime().Equal(sourceTime))
	require.Equal(t, "syslog-health-monitor", src.GetAgent())
	require.NotContains(t, src.GetMetadata(), sourceGeneratedTimestampMetadataKey)
}

// TestPublish_SourceWithIdempotencyKey_DropsTheIngestionKey: a source read
// back from the datastore carries the key the deployment platform connector
// stamped on it. The derived event must not inherit it: on the socket path
// the stored copy would collide with the source's document and be dropped
// after the analyzer was already acknowledged.
func TestPublish_SourceWithIdempotencyKey_DropsTheIngestionKey(t *testing.T) {
	client := &fakePlatformConnectorClient{}
	pub := NewPublisher(client, protos.ProcessingStrategy_EXECUTE_REMEDIATION)

	src := sourceEvent(time.Date(2026, 8, 21, 8, 27, 36, 0, time.UTC))
	src.Metadata = map[string]string{
		datastore.HealthEventIdempotencyKeyMetadataField: "pod-uid#client-key#0",
		"providerID": "aws:///us-east-1a/i-123",
	}

	err := pub.Publish(context.Background(), src,
		protos.RecommendedAction_NONE, "XIDErrorSoloNoBurst", "no action", nil)
	require.NoError(t, err)

	published := client.events.GetEvents()[0]
	require.NotContains(t, published.GetMetadata(), datastore.HealthEventIdempotencyKeyMetadataField,
		"the source document's key would collide with the derived event on the socket path")
	require.Equal(t, "aws:///us-east-1a/i-123", published.GetMetadata()["providerID"], "other metadata is kept")
	require.Equal(t, "pod-uid#client-key#0", src.GetMetadata()[datastore.HealthEventIdempotencyKeyMetadataField],
		"the caller's event is untouched")
}

// The rule names one action, so a derived event and a recovery clear must not keep the escalation ladder of the
// source: platform-connectors rejects a ladder with any other action.
func TestPublish_SourceWithLadder_PublishesNoLadder(t *testing.T) {
	tests := []struct {
		name       string
		publish    func(pub *PublisherConfig, src *protos.HealthEvent) error
		wantAction protos.RecommendedAction
	}{
		{
			name: "derived event",
			publish: func(pub *PublisherConfig, src *protos.HealthEvent) error {
				return pub.Publish(t.Context(), src, protos.RecommendedAction_RESTART_BM, "RepeatedXid", "reboot", nil)
			},
			wantAction: protos.RecommendedAction_RESTART_BM,
		},
		{
			name: "recovery clear",
			publish: func(pub *PublisherConfig, src *protos.HealthEvent) error {
				_, err := pub.PublishRecovery(t.Context(), src, config.HealthEventsAnalyzerRule{Name: "RepeatedXid"})
				return err
			},
			wantAction: protos.RecommendedAction_NONE,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := &fakePlatformConnectorClient{}
			pub := NewPublisher(client, protos.ProcessingStrategy_EXECUTE_REMEDIATION)

			src := sourceEvent(time.Now())
			src.RecommendedAction = protos.RecommendedAction_USE_ESCALATION_LADDER
			src.EscalationActions = []string{"COMPONENT_RESET", "RESTART_BM"}

			require.NoError(t, tt.publish(pub, src))

			require.NotNil(t, client.events)
			published := client.events.GetEvents()[0]
			require.Equal(t, tt.wantAction, published.GetRecommendedAction())
			require.Empty(t, published.GetEscalationActions())
			require.Equal(t, []string{"COMPONENT_RESET", "RESTART_BM"}, src.GetEscalationActions(),
				"the source event must not change")
		})
	}
}
