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

package stopchannel

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
)

// issueLine is the driver's line as logged during job teardown on a wedged GPU.
const issueLine = "NVRM: nvAssertOkFailedNoLog: Assertion failed: Call timed out [NV_ERR_TIMEOUT] (0x00000065) " +
	"returned from pRmApi->Control(pRmApi, RES_GET_CLIENT_HANDLE(pKernelChannel), " +
	"RES_GET_HANDLE(pKernelChannel), NVA06F_CTRL_CMD_STOP_CHANNEL, &stopChannelParams, " +
	"sizeof(stopChannelParams)) @ kernel_channel.c:1234"

// counterValue reads the node's series from the default registry, and fails when it is not exported.
func counterValue(t *testing.T, node string) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	for _, mf := range families {
		if mf.GetName() != "syslog_health_monitor_gpu_stop_channel_timeout_errors" {
			continue
		}

		for _, m := range mf.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "node" && l.GetValue() == node {
					return m.GetCounter().GetValue()
				}
			}
		}
	}

	require.Failf(t, "series not exported", "node %q", node)

	return 0
}

// freshCounter removes the node's series before and after the test, so the test also passes when
// it repeats in one process (go test -count=N): the counter lives in the default registry.
func freshCounter(t *testing.T, node string) {
	t.Helper()

	stopChannelTimeoutCounterMetric.DeleteLabelValues(node)
	t.Cleanup(func() { stopChannelTimeoutCounterMetric.DeleteLabelValues(node) })
}

func newTestHandler(nodeName string) *Handler {
	return NewHandler(nodeName, "syslog-health-monitor", "GPU", "SysLogsGPUStopChannelTimeout",
		pb.ProcessingStrategy_EXECUTE_REMEDIATION)
}

func TestProcessLine_ReportsStopChannelTimeout(t *testing.T) {
	h := newTestHandler("node-a")

	events, err := h.ProcessLine("[ 8123.456789] " + issueLine)
	require.NoError(t, err)
	require.NotNil(t, events)
	require.Len(t, events.Events, 1)

	e := events.Events[0]
	assert.Equal(t, "syslog-health-monitor", e.Agent)
	assert.Equal(t, "SysLogsGPUStopChannelTimeout", e.CheckName)
	assert.Equal(t, "GPU", e.ComponentClass)
	assert.Equal(t, "node-a", e.NodeName)
	assert.False(t, e.IsFatal)
	assert.False(t, e.IsHealthy)
	assert.Equal(t, pb.RecommendedAction_NONE, e.RecommendedAction)
	assert.Equal(t, []string{ErrorCode}, e.ErrorCode)
	assert.Equal(t, pb.ProcessingStrategy_EXECUTE_REMEDIATION, e.ProcessingStrategy)
	assert.Equal(t, "[ 8123.456789] "+issueLine, e.Message)
	assert.NotNil(t, e.GeneratedTimestamp)
	assert.Empty(t, e.EntitiesImpacted, "the driver's line names no GPU, so none may be attributed")
}

func TestProcessLine_AttributesGPUOnlyFromTheSameEntry(t *testing.T) {
	const uuid = "GPU-11111111-2222-3333-4444-555555555555"

	cases := []struct {
		name    string
		message string
		want    []*pb.Entity
	}{
		{
			name:    "PCI in parentheses",
			message: "NVRM: GPU0 (PCI:0000:b3:00.0): " + issueLine[len("NVRM: "):],
			want:    []*pb.Entity{{EntityType: "PCI", EntityValue: "0000:b3:00.0"}},
		},
		{
			name:    "PCI and UUID in a multi-line entry",
			message: "NVRM: GPU at PCI:0000:3b:00: " + uuid + "\n" + issueLine,
			want: []*pb.Entity{
				{EntityType: "PCI", EntityValue: "0000:3b:00"},
				{EntityType: "GPU_UUID", EntityValue: uuid},
			},
		},
		{
			name:    "no identifier",
			message: issueLine,
			want:    nil,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			events, err := newTestHandler("node-b").ProcessLine(tc.message)
			require.NoError(t, err)
			require.NotNil(t, events)
			require.Len(t, events.Events, 1)

			got := events.Events[0].EntitiesImpacted
			require.Len(t, got, len(tc.want))

			for i := range tc.want {
				assert.Equal(t, tc.want[i].EntityType, got[i].EntityType)
				assert.Equal(t, tc.want[i].EntityValue, got[i].EntityValue)
			}
		})
	}
}

func TestProcessLine_IgnoresOtherLines(t *testing.T) {
	lines := []string{
		"",
		"Some other NVRM message",
		// A timeout on another control.
		"NVRM: nvAssertOkFailedNoLog: Assertion failed: Call timed out [NV_ERR_TIMEOUT] (0x00000065) " +
			"returned from pRmApi->Control(pRmApi, hClient, hObject, NVA06F_CTRL_CMD_GPFIFO_SCHEDULE, &params, sizeof(params))",
		// Another failure of the stop-channel control.
		"NVRM: nvAssertOkFailedNoLog: Assertion failed: Invalid state [NV_ERR_INVALID_STATE] (0x00000040) " +
			"returned from pRmApi->Control(pRmApi, hClient, hObject, NVA06F_CTRL_CMD_STOP_CHANNEL, &params, sizeof(params))",
		// A longer control name that only starts with the stop-channel one.
		"NVRM: Assertion failed: Call timed out [NV_ERR_TIMEOUT] returned from NVA06F_CTRL_CMD_STOP_CHANNEL_EX",
		// The same text outside the driver's log.
		"user: Call timed out [NV_ERR_TIMEOUT] NVA06F_CTRL_CMD_STOP_CHANNEL",
		"NVRM: Xid (PCI:0000:b3:00): 109, pid=1234, name=python, Ch 00000008, errorString CTX SWITCH TIMEOUT",
	}

	freshCounter(t, "node-c")

	h := newTestHandler("node-c")

	for _, line := range lines {
		events, err := h.ProcessLine(line)
		require.NoError(t, err)
		assert.Nil(t, events, "line must not match: %q", line)
	}

	PreInitialize("node-c")
	assert.InDelta(t, 0, counterValue(t, "node-c"), 0, "no line may count")
}

func TestProcessLine_ReportsEveryOccurrence(t *testing.T) {
	freshCounter(t, "node-d")

	h := newTestHandler("node-d")

	for range 3 {
		events, err := h.ProcessLine(issueLine)
		require.NoError(t, err)
		require.NotNil(t, events)
	}

	assert.InDelta(t, 3, counterValue(t, "node-d"), 0)
}

func TestPreInitialize(t *testing.T) {
	freshCounter(t, "node-e")

	PreInitialize("node-e")
	PreInitialize("node-e")

	assert.InDelta(t, 0, counterValue(t, "node-e"), 0)

	_, err := newTestHandler("node-e").ProcessLine(issueLine)
	require.NoError(t, err)

	assert.InDelta(t, 1, counterValue(t, "node-e"), 0)
}
