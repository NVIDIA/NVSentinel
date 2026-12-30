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

package dedup

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/platform-connectors/pkg/pipeline"
)

func TestDedup_TargetNodeUID_SeparatesReplacementsAndClearsLegacyReports(t *testing.T) {
	for _, path := range []string{"direct", "queued", "queued before another stage"} {
		t.Run(path, func(t *testing.T) {
			d := NewDeduplicator(newTracker(time.Minute), nil)
			p := pipeline.New(d)
			if path == "queued before another stage" {
				p = pipeline.New(d, queuedLookup{})
			}

			send := func(uid string, healthy bool, expected pb.ProcessingStrategy) {
				t.Helper()

				event := &pb.HealthEvent{
					NodeName: "node-a", CheckName: "Fault", IsHealthy: healthy,
					ProcessingStrategy: pb.ProcessingStrategy_EXECUTE_REMEDIATION,
				}
				if uid != "" {
					event.Metadata = map[string]string{model.MetadataTargetNodeUID: uid}
				}

				input := []*pb.HealthEvent{event}
				if path == "direct" {
					p.ProcessBatchAndKeepBeforeDedup(t.Context(), input)
				} else {
					_, err := p.ProcessQueuedBatch(t.Context(), input)
					require.NoError(t, err)
				}

				require.Equal(t, expected, event.ProcessingStrategy, "uid %q, healthy %t", uid, healthy)
			}

			const (
				act    = pb.ProcessingStrategy_EXECUTE_REMEDIATION
				repeat = pb.ProcessingStrategy_STORE_AND_ANALYSE
			)

			// A report rejected downstream for the old Node must not suppress
			// the replacement's fault, even within the same suppression window.
			send("old", false, act)
			send("current", false, act)
			send("current", false, repeat)
			send("old", true, act)
			send("current", false, repeat)

			// Initial faults can arrive without a UID. A guarded move away
			// must release both keys before the node can receive a new fault.
			send("", false, act)
			send("", false, repeat)
			send("current", true, act)
			send("", false, act)
			send("current", false, act)
			send("", true, act)
			require.Zero(t, tracked(d.tracker))
		})
	}
}
