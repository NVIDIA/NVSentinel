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

package syslogmonitor

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
)

const stopChannelTimeoutLine = "NVRM: nvAssertOkFailedNoLog: Assertion failed: Call timed out [NV_ERR_TIMEOUT] " +
	"(0x00000065) returned from pRmApi->Control(pRmApi, RES_GET_CLIENT_HANDLE(pKernelChannel), " +
	"RES_GET_HANDLE(pKernelChannel), NVA06F_CTRL_CMD_STOP_CHANNEL, &stopChannelParams, " +
	"sizeof(stopChannelParams))"

func newStopChannelTestMonitor(t *testing.T, checks []CheckDefinition, entries []MockJournalEntry,
	state syslogMonitorState,
) (*SyslogMonitor, *mockPlatformConnectorClient) {
	t.Helper()

	dir := t.TempDir()
	stateFilePath := filepath.Join(dir, "state.json")

	mockFactory := NewMockJournalFactory()
	for _, check := range checks {
		mockFactory.JournalsByPath[check.JournalPath] = &MockJournal{
			Entries:         entries,
			CurrentPosition: -1,
		}
	}

	stateData, err := json.Marshal(state)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(stateFilePath, stateData, 0o600))

	client := &mockPlatformConnectorClient{}
	sm, err := NewSyslogMonitorWithFactory(TEST_NODE, checks, client,
		TEST_AGENT, TEST_COMPONENT, "60s", stateFilePath, mockFactory,
		"", filepath.Join(dir, "metadata.json"), pb.ProcessingStrategy_EXECUTE_REMEDIATION,
		"", "", nil, "tcp://test", 30*time.Minute)
	require.NoError(t, err)

	return sm, client
}

// TestGPUStopChannelTimeout_ReportedNonFatalBesideXID runs the XID check and the stop-channel
// check over the same journal. The XID check reports the Xid line and ignores the assertion;
// the stop-channel check reports only the assertion, as one non-fatal event.
func TestGPUStopChannelTimeout_ReportedNonFatalBesideXID(t *testing.T) {
	checks := []CheckDefinition{
		{Name: XIDErrorCheck, JournalPath: "/journal/" + XIDErrorCheck},
		{Name: GPUStopChannelTimeoutCheck, JournalPath: "/journal/" + GPUStopChannelTimeoutCheck},
	}
	entries := []MockJournalEntry{
		{Message: "kernel: an earlier line", Cursor: "cursor-0"},
		{Message: "NVRM: Xid (PCI:0000:b3:00): 109, pid=4242, name=python3, Ch 00000010, " +
			"errorString CTX SWITCH TIMEOUT, Info 0x2c014", Cursor: "cursor-1"},
		{Message: stopChannelTimeoutLine, Cursor: "cursor-2"},
	}

	bootID, _ := fetchCurrentBootID()
	sm, client := newStopChannelTestMonitor(t, checks, entries, syslogMonitorState{
		Version:           stateFileVersion,
		BootID:            bootID,
		CheckLastCursors:  map[string]string{XIDErrorCheck: "cursor-0", GPUStopChannelTimeoutCheck: "cursor-0"},
		BootStartScanDone: true,
	})
	require.NoError(t, sm.Run(context.Background()))

	var stopChannelEvents, xidEvents []*pb.HealthEvent

	for _, batch := range client.RecordedHealthEvents {
		for _, event := range batch.GetEvents() {
			switch event.GetCheckName() {
			case GPUStopChannelTimeoutCheck:
				stopChannelEvents = append(stopChannelEvents, event)
			case XIDErrorCheck:
				xidEvents = append(xidEvents, event)
			}
		}
	}

	require.Len(t, stopChannelEvents, 1)

	e := stopChannelEvents[0]
	assert.False(t, e.GetIsFatal())
	assert.False(t, e.GetIsHealthy())
	assert.Equal(t, pb.RecommendedAction_NONE, e.GetRecommendedAction())
	assert.Equal(t, []string{"GPU_STOP_CHANNEL_TIMEOUT"}, e.GetErrorCode())
	assert.Equal(t, TEST_COMPONENT, e.GetComponentClass())
	assert.Equal(t, TEST_AGENT, e.GetAgent())
	assert.Equal(t, stopChannelTimeoutLine, e.GetMessage())

	require.Len(t, xidEvents, 1, "the XID check reports the Xid line and not the assertion")
	assert.Equal(t, []string{"109"}, xidEvents[0].GetErrorCode())
}
