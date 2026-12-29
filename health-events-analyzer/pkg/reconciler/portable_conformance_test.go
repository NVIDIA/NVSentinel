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
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	protos "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/health-events-analyzer/pkg/celquery"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

// TestCompiledFilters_NullValues_CountTheSameOnEveryDatastore runs compiled filters over events without an
// error code, with an empty one, and without an entity, on MongoDB and, when NVSENTINEL_TEST_POSTGRES_URL is set,
// on PostgreSQL. In a filter, a null equals nothing, not even another null, and only a comparison with the null
// literal tests for a missing value (ADR-066, "CEL vocabulary").
func TestCompiledFilters_NullValues_CountTheSameOnEveryDatastore(t *testing.T) {
	mongo := newMongoReplayStore(newRuleTestMongoDBClient(t))
	stores := map[string]replayStore{"mongodb": mongo}

	if pg := newPostgresReplayStore(t); pg != nil {
		stores["postgresql"] = pg
	}

	node := "conformance-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	now := time.Now().Unix()

	withCode := xid(node, "48", gpuA, 60, entity("NVLINK", "14"))
	noCode := xid(node, "", gpuA, 50)
	emptyCode := xid(node, "", gpuB, 40)

	for _, store := range stores {
		for _, e := range []replayEvent{withCode, noCode, emptyCode} {
			event := e.withStatus(now)
			if e.age == 40 {
				event.HealthEvent.ErrorCode = []string{}
			}

			store.insert(t, event)
		}
	}

	trigger := func(e replayEvent) *protos.HealthEvent { return e.withStatus(now).HealthEvent }

	tests := []struct {
		name, filter string
		trigger      *protos.HealthEvent
		want         int64
	}{
		{"a missing or empty error code is null", "e.errorCode[0] == null", trigger(withCode), 2},
		{"a present error code is not null", "e.errorCode[0] != null", trigger(withCode), 1},
		{"a null error code is not equal to a value", "e.errorCode[0] != '48'", trigger(withCode), 2},
		{"a null error code of the trigger equals nothing", "e.errorCode[0] == event.errorCode[0]", trigger(noCode), 0},
		{"two missing entities are not equal", "e.entity('NVLINK') == event.entity('NVLINK')", trigger(noCode), 0},
		{"a present entity equals itself", "e.entity('NVLINK') == event.entity('NVLINK')", trigger(withCode), 1},
		{"a missing entity is null", "e.entity('NVLINK') == null", trigger(withCode), 2},
		{"exists() finds no code in a missing list", "e.errorCode.exists(c, c == '48')", trigger(withCode), 1},
		{"an entity list intersects the trigger's", "sets.intersects(e.entities('GPU_UUID'), event.entities('GPU_UUID'))",
			trigger(emptyCode), 1},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			filter, err := celquery.Compile(tc.filter)
			require.NoError(t, err)

			q := datastore.HealthEventHistoryQuery{
				NodeName: node, From: time.Unix(now-3600, 0), To: time.Unix(now, 0), Condition: filter.Bind(tc.trigger),
			}

			for name, store := range stores {
				got, err := store.history().CountHealthEvents(context.Background(), q)
				require.NoError(t, err, name)
				assert.Equal(t, tc.want, got, name)
			}
		})
	}
}
