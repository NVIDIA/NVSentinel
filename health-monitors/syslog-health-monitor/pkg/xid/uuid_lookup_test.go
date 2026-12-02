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

package xid

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/health-monitors/syslog-health-monitor/pkg/cancellation"
	"github.com/nvidia/nvsentinel/health-monitors/syslog-health-monitor/pkg/xid/parser"
)

func xid48Parser() *mockParser {
	return &mockParser{parseFunc: func(string) (*parser.Response, error) {
		return &parser.Response{Success: true, Result: parser.XIDDetails{
			DecodedXIDStr: "48", Number: 48, PCIE: "0000:00:08.0", Resolution: "COMPONENT_RESET",
		}}, nil
	}}
}

// lookupFailures reads syslog_health_monitor_gpu_uuid_lookup_failures_total for node.
func lookupFailures(t *testing.T, node string) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	for _, family := range families {
		if family.GetName() != "syslog_health_monitor_gpu_uuid_lookup_failures_total" {
			continue
		}

		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == "node" && label.GetValue() == node {
					return metric.GetCounter().GetValue()
				}
			}
		}
	}

	return 0
}

func newHandlerWithoutMetadata(t *testing.T, nodeName string) (*XIDHandler, string) {
	t.Helper()

	metadataFile := filepath.Join(t.TempDir(), "gpu_metadata.json")
	h, err := NewXIDHandler(nodeName, "test-agent", "GPU", "SysLogsXIDError",
		"", metadataFile, pb.ProcessingStrategy_EXECUTE_REMEDIATION)
	require.NoError(t, err)

	h.parser = xid48Parser()

	return h, metadataFile
}

func TestProcessLine_UUIDLookupFailure_PublishesRebootWithoutDeviceEntities(t *testing.T) {
	h, _ := newHandlerWithoutMetadata(t, "uuid-failure-node")
	h.uuidLookupRetryTimeout = 0
	// A cancellation without device entities would clear every fault of the check.
	h.SetCancellationResolver(cancellation.Resolver{"48": {"31"}})

	events, err := h.ProcessLine("xid 48")
	require.NoError(t, err)
	require.Len(t, events.Events, 1, "only the fault, no cancellation or recovery")

	event := events.Events[0]
	assert.False(t, event.IsHealthy)
	assert.True(t, event.IsFatal)
	assert.Equal(t, pb.RecommendedAction_RESTART_VM, event.RecommendedAction)
	assert.Empty(t, event.EntitiesImpacted)
	assert.Equal(t, []string{"48"}, event.ErrorCode)
	assert.Equal(t, 1.0, lookupFailures(t, "uuid-failure-node"))
}

func TestProcessLine_UUIDLookupRetriesUntilMetadataAppears(t *testing.T) {
	h, metadataFile := newHandlerWithoutMetadata(t, "uuid-retry-node")
	h.uuidLookupRetryTimeout = 30 * time.Second
	h.uuidLookupRetryInterval = 10 * time.Millisecond

	written := make(chan error, 1)
	go func() {
		time.Sleep(50 * time.Millisecond)
		written <- os.WriteFile(metadataFile, []byte(testMetadataJSON), 0o600)
	}()

	events, err := h.ProcessLine("xid 48")
	require.NoError(t, err)
	require.NoError(t, <-written)
	require.Len(t, events.Events, 1)

	event := events.Events[0]
	assert.Equal(t, pb.RecommendedAction_COMPONENT_RESET, event.RecommendedAction)
	assert.Contains(t, event.EntitiesImpacted, &pb.Entity{EntityType: "GPU_UUID", EntityValue: "GPU-123"})
	assert.Equal(t, 0.0, lookupFailures(t, "uuid-retry-node"))
}

func TestProcessLine_UUIDLookupDoesNotWaitAgainAfterAFailure(t *testing.T) {
	h, metadataFile := newHandlerWithoutMetadata(t, "uuid-no-wait-node")
	h.uuidLookupRetryTimeout = 0

	_, err := h.ProcessLine("xid 48")
	require.NoError(t, err)
	require.True(t, h.uuidLookupFailing)

	// A wait now would block the test for an hour.
	h.uuidLookupRetryTimeout = time.Hour
	events, err := h.ProcessLine("xid 48")
	require.NoError(t, err)
	assert.Empty(t, events.Events[0].EntitiesImpacted)

	// Once the metadata is back, a lookup succeeds and later failures wait again.
	require.NoError(t, os.WriteFile(metadataFile, []byte(testMetadataJSON), 0o600))
	events, err = h.ProcessLine("xid 48")
	require.NoError(t, err)
	assert.NotEmpty(t, events.Events[0].EntitiesImpacted)
	assert.False(t, h.uuidLookupFailing)
}
