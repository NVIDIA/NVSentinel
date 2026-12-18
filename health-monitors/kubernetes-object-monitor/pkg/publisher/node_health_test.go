// Copyright (c) 2026, NVIDIA CORPORATION.  All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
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

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/health-monitors/kubernetes-object-monitor/pkg/config"
)

type nodeHealthRecorder struct {
	events  *pb.HealthEvents
	bounded bool
	err     error
}

func (r *nodeHealthRecorder) PublishNodeHealthV1(
	ctx context.Context, events *pb.HealthEvents, _ ...grpc.CallOption,
) (*emptypb.Empty, error) {
	r.events = events
	_, r.bounded = ctx.Deadline()
	if r.err != nil {
		return nil, r.err
	}
	return &emptypb.Empty{}, nil
}

func TestPublishHealthEvent_NodeHealth_AllExecutionMovesUseUID(t *testing.T) {
	for _, tc := range []struct {
		name                                                 string
		uid                                                  string
		nonfatal, force, healthy, storeOnly, legacy, guarded bool
	}{
		{name: "ordinary report"},
		{name: "move", uid: "uid-b", guarded: true},
		{name: "clear", uid: "uid-b", nonfatal: true, healthy: true, guarded: true},
		{name: "nonfatal eligible for promotion", uid: "uid-b", nonfatal: true, guarded: true},
		{name: "forced", uid: "uid-b", nonfatal: true, force: true, guarded: true},
		{name: "store only override", uid: "uid-b", storeOnly: true},
		{name: "without NodeHealth", uid: "uid-b", legacy: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ordinary := &fakePlatformConnectorClient{}
			guarded := &nodeHealthRecorder{}
			client := WithNodeHealth(ordinary, guarded)
			if tc.legacy {
				client = ordinary
			}
			pub := New(client, "passthrough:///platform-connector", pb.ProcessingStrategy_EXECUTE_REMEDIATION)
			t.Cleanup(pub.Close)
			policy := &config.Policy{Name: "fault", HealthEvent: config.HealthEventSpec{IsFatal: !tc.nonfatal}}
			if tc.storeOnly {
				policy.HealthEvent.ProcessingStrategy = "STORE_ONLY"
			}
			if tc.force {
				policy.HealthEvent.QuarantineOverrides = &config.BehaviourOverridesSpec{Force: true}
			}
			info := &config.ResourceInfo{TargetNodeUID: tc.uid, Kind: "ConfigMap", Version: "v1", Name: "report"}
			require.NoError(t, pub.PublishHealthEvent(t.Context(), policy, "node-b", tc.healthy, info))

			if tc.guarded {
				require.Nil(t, ordinary.events)
				require.True(t, guarded.bounded)
				require.Len(t, guarded.events.GetEvents(), 1)
				require.Equal(t, tc.uid, guarded.events.Events[0].Metadata[model.MetadataTargetNodeUID])
				require.Equal(t, tc.healthy, guarded.events.Events[0].IsHealthy)
				require.Equal(t, !tc.nonfatal, guarded.events.Events[0].IsFatal)
				require.Equal(t, pb.ProcessingStrategy_EXECUTE_REMEDIATION, guarded.events.Events[0].ProcessingStrategy)
				return
			}
			require.Nil(t, guarded.events)
			require.Len(t, ordinary.events.GetEvents(), 1)
			require.NotContains(t, ordinary.events.Events[0].Metadata, model.MetadataTargetNodeUID)
			if tc.storeOnly {
				require.Equal(t, pb.ProcessingStrategy_STORE_ONLY, ordinary.events.Events[0].ProcessingStrategy)
			}
		})
	}
}

func TestNodeHealthClient_FailedMove_NeverFallsBackToNameOnly(t *testing.T) {
	for _, tc := range []struct{ received, want codes.Code }{
		{codes.Unimplemented, codes.Unavailable},
		{codes.InvalidArgument, codes.InvalidArgument},
		{codes.DeadlineExceeded, codes.DeadlineExceeded},
	} {
		t.Run(tc.received.String(), func(t *testing.T) {
			ordinary := &fakePlatformConnectorClient{}
			guarded := &nodeHealthRecorder{err: status.Error(tc.received, "failed publish")}
			batch := &pb.HealthEvents{Events: []*pb.HealthEvent{{
				NodeName: "node-b", Metadata: map[string]string{model.MetadataTargetNodeUID: "uid-b"},
			}}}
			reply, err := WithNodeHealth(ordinary, guarded).HealthEventOccurredV1(t.Context(), batch)
			require.Equal(t, tc.want, status.Code(err))
			require.Nil(t, reply)
			require.Same(t, batch, guarded.events)
			require.Nil(t, ordinary.events)
		})
	}
}
