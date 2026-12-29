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

package gcp

import (
	"testing"

	"cloud.google.com/go/compute/apiv1/computepb"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestOperationSucceeded(t *testing.T) {
	tests := []struct {
		name      string
		op        *computepb.Operation
		wantReady bool
		wantErr   string
	}{
		{
			name: "running operation is not ready",
			op:   &computepb.Operation{Status: computepb.Operation_RUNNING.Enum()},
		},
		{
			name:      "finished operation is ready",
			op:        &computepb.Operation{Status: computepb.Operation_DONE.Enum()},
			wantReady: true,
		},
		{
			name: "finished operation with errors failed",
			op: &computepb.Operation{
				Name:   proto.String("operation-1"),
				Status: computepb.Operation_DONE.Enum(),
				Error: &computepb.Error{Errors: []*computepb.Errors{{
					Code:    proto.String("INTERNAL_ERROR"),
					Message: proto.String("the reset did not complete"),
				}}},
			},
			wantErr: "operation operation-1 failed: INTERNAL_ERROR: the reset did not complete",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ready, err := operationSucceeded(tt.op)
			if tt.wantErr != "" {
				require.EqualError(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			require.Equal(t, tt.wantReady, ready)
		})
	}
}
