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

// connectionRecorder records the connection id of each batch.
type connectionRecorder struct {
	mu          sync.Mutex
	connections []uint64
}

func (r *connectionRecorder) ProcessBatch(ctx context.Context, _ *pb.HealthEvents) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.connections = append(r.connections, connectors.Connection(ctx))

	return nil
}

// The server gives each client connection its own id, the same for every batch on it. The Kubernetes store
// connector gets its own batch, and the id with it.
func TestHealthEventOccurredV1_TwoConnections_BatchesCarryTheirConnection(t *testing.T) {
	recorder := &connectionRecorder{}

	listener := bufconn.Listen(1 << 20)
	grpcServer := grpc.NewServer(grpc.StatsHandler(&ConnectionTagger{}))
	pb.RegisterPlatformConnectorServer(grpcServer,
		&PlatformConnectorServer{Pipeline: pipeline.New(), BeforeDedup: recorder})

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
}
