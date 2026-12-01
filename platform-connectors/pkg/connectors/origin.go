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

package connectors

import (
	"context"

	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
)

// The context of ProcessBatch carries two values about the batch besides its events. They are the
// connection that sent the batch, and the processing strategy of each event before the deduplication stage.
// Only the Kubernetes store connector reads them. A ring buffer keeps them with the batch.

type (
	connectionKey            struct{}
	strategiesBeforeDedupKey struct{}
)

// WithConnection returns ctx with id, which identifies one client connection in this process. The server
// tags the context of each connection, so every batch of the connection carries the same id.
func WithConnection(ctx context.Context, id uint64) context.Context {
	return context.WithValue(ctx, connectionKey{}, id)
}

// Connection returns the connection id of ctx, or 0 when it has none.
func Connection(ctx context.Context) uint64 {
	id, _ := ctx.Value(connectionKey{}).(uint64)

	return id
}

// WithStrategiesBeforeDedup returns ctx with the processing strategy of each event before the deduplication
// stage, in the order of the batch.
func WithStrategiesBeforeDedup(ctx context.Context, strategies []pb.ProcessingStrategy) context.Context {
	return context.WithValue(ctx, strategiesBeforeDedupKey{}, strategies)
}

// StrategiesBeforeDedup returns the strategies that WithStrategiesBeforeDedup set, or nil.
func StrategiesBeforeDedup(ctx context.Context) []pb.ProcessingStrategy {
	strategies, _ := ctx.Value(strategiesBeforeDedupKey{}).([]pb.ProcessingStrategy)

	return strategies
}
