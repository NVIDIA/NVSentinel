// Copyright (c) 2025, NVIDIA CORPORATION.  All rights reserved.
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
// limitations under the License.package faultdiagnostics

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

type scopedRecoveryHandler struct {
	class string
	codes []string
}

func (h *scopedRecoveryHandler) ProcessLine(string) (*pb.HealthEvents, error) { return nil, nil }

func (h *scopedRecoveryHandler) PostRebootRecovery() (string, []string) { return h.class, h.codes }

// flushAfterReboot builds a monitor with a pending post-reboot flush, gives
// the scoped check a handler with the given error codes,
// and returns the healthy events of the post-reboot flush by check name.
func flushAfterReboot(t *testing.T, codes []string) map[string][]*pb.HealthEvent {
	t.Helper()

	stateFile := filepath.Join(t.TempDir(), "state.json")
	plain := CheckDefinition{Name: "plainCheck", JournalPath: TEST_JOURNAL_PATH + "/plain"}
	scoped := CheckDefinition{Name: "scopedCheck", JournalPath: TEST_JOURNAL_PATH + "/scoped"}

	factory := NewMockJournalFactory()
	for _, c := range []CheckDefinition{plain, scoped} {
		factory.JournalsByPath[c.JournalPath] = &MockJournal{CurrentPosition: -1, TestBootID: "boot-2"}
	}

	state, err := json.Marshal(syslogMonitorState{BootID: "boot-1"})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(stateFile, state, 0o600))

	client := &mockPlatformConnectorClient{}
	sm, err := NewSyslogMonitorWithFactory(TEST_NODE, []CheckDefinition{plain, scoped}, client,
		TEST_AGENT, TEST_COMPONENT, "60s", stateFile, factory, "http://localhost:8080", "/tmp/metadata.json",
		pb.ProcessingStrategy_EXECUTE_REMEDIATION, "", "", nil, "tcp://test", 30*time.Minute)
	require.NoError(t, err)

	// Set the pending reboot directly, so the test does not depend on a
	// readable kernel boot ID; the constructor's detection is covered by TestBootIDChangeHandling.
	sm.pendingPostRebootBootID = "boot-2"
	sm.checkToHandlerMap[scoped.Name] = &scopedRecoveryHandler{class: "NIC", codes: codes}
	require.NoError(t, sm.FlushPostReboot(context.Background()))

	got := map[string][]*pb.HealthEvent{}
	for _, batch := range client.RecordedHealthEvents {
		for _, e := range batch.GetEvents() {
			if e.GetIsHealthy() {
				got[e.GetCheckName()] = append(got[e.GetCheckName()], e)
			}
		}
	}

	return got
}

func TestPostRebootFlush_ScopedCheckWithNoRebootCodesSendsNothing(t *testing.T) {
	got := flushAfterReboot(t, nil)

	assert.Len(t, got["plainCheck"], 1, "other checks still get their healthy event")
	assert.Empty(t, got["scopedCheck"], "an unscoped healthy event would clear every code of the check")
}

func TestPostRebootFlush_ScopedCheckGetsItsClassAndCodes(t *testing.T) {
	got := flushAfterReboot(t, []string{"cmd_exec_timeout"})

	require.Len(t, got["scopedCheck"], 1)
	assert.Equal(t, "NIC", got["scopedCheck"][0].GetComponentClass())
	assert.Equal(t, []string{"cmd_exec_timeout"}, got["scopedCheck"][0].GetErrorCode())

	require.Len(t, got["plainCheck"], 1)
	assert.Equal(t, TEST_COMPONENT, got["plainCheck"][0].GetComponentClass())
	assert.Empty(t, got["plainCheck"][0].GetErrorCode())
}
