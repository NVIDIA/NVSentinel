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

package server

import (
	"context"
	"net"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/platform-connectors/pkg/connectors"
	"github.com/nvidia/nvsentinel/platform-connectors/pkg/pipeline"
)

// originConnector records what the context of each batch tells about it.
type originConnector struct {
	mu          sync.Mutex
	connections []uint64
	beforeDedup [][]pb.ProcessingStrategy
	stored      [][]pb.ProcessingStrategy
}

func (o *originConnector) ProcessBatch(ctx context.Context, he *pb.HealthEvents) error {
	o.mu.Lock()
	defer o.mu.Unlock()

	o.connections = append(o.connections, connectors.Connection(ctx))
	o.beforeDedup = append(o.beforeDedup, connectors.StrategiesBeforeDedup(ctx))

	var stored []pb.ProcessingStrategy
	for _, e := range he.GetEvents() {
		stored = append(stored, e.GetProcessingStrategy())
	}

	o.stored = append(o.stored, stored)

	return nil
}

// markRepeat stands in for the deduplication stage: it marks every event as a repeat.
type markRepeat struct{}

func (markRepeat) Transform(_ context.Context, e *pb.HealthEvent) error {
	e.ProcessingStrategy = pb.ProcessingStrategy_STORE_AND_ANALYSE

	return nil
}

func (markRepeat) Name() string { return pipeline.DeduplicatorStage }

// The server gives each client connection its own id, the same for every batch on it. It also gives the
// connectors the strategies of the events before the deduplication stage.
func TestHealthEventOccurredV1_TwoConnections_BatchesCarryTheirOrigin(t *testing.T) {
	recorder := &originConnector{}

	listener := bufconn.Listen(1 << 20)
	grpcServer := grpc.NewServer(grpc.StatsHandler(&ConnectionTagger{}))
	pb.RegisterPlatformConnectorServer(grpcServer, newServer(recorder, pipeline.New(markRepeat{})))

	go func() { _ = grpcServer.Serve(listener) }()
	t.Cleanup(grpcServer.Stop)

	dial := func() pb.PlatformConnectorClient {
		conn, err := grpc.NewClient("passthrough:///bufnet",
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
				return listener.DialContext(ctx)
			}),
			grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })

		return pb.NewPlatformConnectorClient(conn)
	}

	batch := &pb.HealthEvents{Events: []*pb.HealthEvent{{NodeName: "node-a", CheckName: "check"}}}
	first, second := dial(), dial()

	for _, client := range []pb.PlatformConnectorClient{first, first, second} {
		_, err := client.HealthEventOccurredV1(t.Context(), batch)
		require.NoError(t, err)
	}

	recorder.mu.Lock()
	defer recorder.mu.Unlock()

	require.Len(t, recorder.connections, 3)
	assert.NotZero(t, recorder.connections[0])
	assert.Equal(t, recorder.connections[0], recorder.connections[1], "one id for each connection")
	assert.NotEqual(t, recorder.connections[0], recorder.connections[2], "another connection, another id")

	assert.Equal(t, []pb.ProcessingStrategy{pb.ProcessingStrategy_EXECUTE_REMEDIATION}, recorder.beforeDedup[0])
	assert.Equal(t, []pb.ProcessingStrategy{pb.ProcessingStrategy_STORE_AND_ANALYSE}, recorder.stored[0],
		"the batch itself keeps the mark of the deduplication stage")
}
