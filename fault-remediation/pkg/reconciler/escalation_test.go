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

package reconciler

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/config"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/events"
)

func TestTryClearEscalation_DeletedNode_LeavesTheEventToTheRecoveryHandler(t *testing.T) {
	nodeName := "deleted-node"

	r := NewFaultRemediationReconciler(nil, nil, nil, ReconcilerConfig{RemediationClient: &MockK8sClient{
		annotationManagerOverride: &MockNodeAnnotationManager{getRemediationStateErr: nodeNotFoundErr(nodeName)},
		configOverride:            &config.TomlConfig{Escalation: config.Escalation{Enabled: true}},
	}}, false)

	doc := &events.HealthEventDoc{HealthEvent: &protos.HealthEvent{NodeName: nodeName, IsHealthy: true}}

	result, err := r.tryClearEscalation(context.Background(), doc)
	require.NoError(t, err)
	assert.True(t, result.IsZero())
}
