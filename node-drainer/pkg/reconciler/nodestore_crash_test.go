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

package reconciler_test

import (
	"context"
	"math"
	"net/http"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/node-drainer/pkg/config"
	"github.com/nvidia/nvsentinel/store-client/api/v1alpha1"
	"github.com/nvidia/nvsentinel/store-client/pkg/testutils"
)

// node-drainer stops after it records a drain and before its first action is done. A failed request or a lost reply
// stands for the crash. The record exists before the first action. After the restart, node-drainer acts on the stored
// record. The node keeps one record with its start and its custom drain name, and gets one custom drain (ADR-067
// safety rule "Safe restarts").
func TestNodeStoreDrain_CrashAfterTheRecord_ActsOnceAfterRestart(t *testing.T) {
	tests := []struct {
		name   string
		toml   config.TomlConfig
		labels map[string]string
		// path is the API path of the first action of the drain: the eviction of the pod, or the custom drains.
		path func(node string) string
		// crash makes the first action fail as the crash does.
		crash func(f *testutils.Faults)
		// landed is true when the API server applies the first action before the crash. The restarted node-drainer
		// must then find the action with a read and must not send it again.
		landed bool
		// acted reports whether the action of the drain is done. For a built-in drain, the pod is evicted. For a custom
		// drain, the custom drain of the record is the one custom drain of the node.
		acted func(s *drainerScenario, node, request string) bool
		// finish ends the action, as the kubelet or the drain controller does.
		finish func(t *testing.T, node, request string)
	}{
		{
			name:  "built-in drain: the evictions fail until the restart",
			toml:  scenarioToml(),
			path:  func(node string) string { return scenarioEvictionPath(scenarioApps, node+"-app") },
			crash: func(f *testutils.Faults) { f.Fail.Store(math.MaxInt32) },
			acted: func(s *drainerScenario, node, _ string) bool {
				return scenarioEvicted(s, scenarioApps, node+"-app")
			},
			finish: func(t *testing.T, node, _ string) {
				scenarioDeletePod(t.Context(), t, scenarioApps, node+"-app")
			},
		},
		{
			name:   "custom drain: the create of the custom drain lands and its reply is lost",
			toml:   scenarioCustomToml(),
			labels: scenarioCustomLabels(),
			path:   func(string) string { return scenarioDrainRequestsPath },
			crash:  func(f *testutils.Faults) { f.Drop.Store(1) },
			landed: true,
			acted: func(_ *drainerScenario, node, request string) bool {
				return slices.Equal(scenarioDrainRequestNames(node), []string{request})
			},
			finish: func(t *testing.T, _, request string) {
				scenarioCompleteDrainRequest(t, request)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := scenarioNode(t, "crash", tt.labels)
			scenarioPodOn(t, node, scenarioApps, node+"-app", "")

			// Before runs in a request of node-drainer, so it reads the section with the client of the test. It sets
			// acting last, so the test reads atAct only after Before stored it.
			var (
				acting atomic.Bool
				atAct  atomic.Pointer[v1alpha1.NodeDrainerStatus]
			)

			crash := &testutils.Faults{Method: http.MethodPost, Path: tt.path(node), Before: func() {
				atAct.Store(scenarioSectionOf(context.Background(), scenarioNH, node))
				acting.Store(true)
			}}
			tt.crash(crash)
			s := startDrainer(t, drainerOptions{Toml: tt.toml, Faults: []*testutils.Faults{crash}})

			s.apply(t, scenarioFault(node))
			s.quarantine(t, node)

			require.Eventually(t, acting.Load, scenarioWait, scenarioPoll, "node-drainer reaches the first action of the drain")

			first := atAct.Load()
			require.NotNil(t, first, "node-drainer records the drain before its first action")
			require.Len(t, first.Drains, 1)

			recorded := first.Drains[0]
			require.Equal(t, v1alpha1.RecordStateRunning, recorded.State)

			if tt.landed {
				require.NotEmpty(t, recorded.Request, "the record names its custom drain before the create")
				require.Eventually(t, func() bool { return tt.acted(s, node, recorded.Request) }, scenarioWait,
					scenarioPoll, "the API server applies the first action")
			} else {
				require.False(t, tt.acted(s, node, recorded.Request), "the first action fails")
			}

			polls := &testutils.Faults{Path: tt.path(node)}
			s.restart(t, drainerOptions{Toml: tt.toml, Faults: []*testutils.Faults{polls}})

			require.Eventually(t, func() bool {
				return polls.Count(http.MethodGet)+polls.Count(http.MethodPost) > 0 && tt.acted(s, node, recorded.Request)
			}, scenarioWait, scenarioPoll, "the restarted node-drainer acts on the stored record")

			section := scenarioSection(t, s, node)
			require.Len(t, section.Drains, 1, "the restart adds no record")
			assert.True(t, section.Drains[0].StartedAt.Equal(&recorded.StartedAt), "the restart keeps the start of the drain")
			assert.Equal(t, recorded.Request, section.Drains[0].Request, "the restart keeps the custom drain name")
			assert.Equal(t, recorded.Faults, section.Drains[0].Faults)

			requests := polls.Count(http.MethodGet) + polls.Count(http.MethodPost)

			scenarioNever(t, func() bool {
				section := s.section(node)
				names := scenarioDrainRequestNames(node)

				return section == nil || len(section.Drains) != 1 || names == nil || len(names) > 1
			}, "the restarted node-drainer starts no second drain")
			assert.Greater(t, polls.Count(http.MethodGet)+polls.Count(http.MethodPost), requests,
				"the restarted node-drainer polls the drain in the window")

			if tt.landed {
				assert.Positive(t, polls.Count(http.MethodGet), "the restarted node-drainer reads the stored action")
				assert.Zero(t, polls.Count(http.MethodPost), "the restarted node-drainer does not send the action again")
			}

			tt.finish(t, node, recorded.Request)
			require.Eventually(t, func() bool {
				names := scenarioDrainRequestNames(node)

				return scenarioRecordsAre(s, node, scenarioRecord{State: v1alpha1.RecordStateSucceeded,
					Faults: recorded.Faults, Request: recorded.Request})() && names != nil && len(names) == 0
			}, scenarioWait, scenarioPoll, "the drain ends Succeeded, and no custom drain stays")
		})
	}
}
