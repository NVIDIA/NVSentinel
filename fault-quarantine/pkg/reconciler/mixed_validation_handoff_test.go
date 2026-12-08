// Copyright (c) 2026, NVIDIA CORPORATION. All rights reserved.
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
	"strings"
	"sync/atomic"
	"testing"

	"github.com/nvidia/nvsentinel/commons/pkg/eventutil"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/config"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestMixedValidationHandoff(t *testing.T) {
	for _, scenario := range []string{"mixed", "same_gpu_refault"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := t.Context()
			name := "review-" + generateShortTestID()
			const a = "GpuNvlinkWatch"
			const b = "GpuOtherFault"
			createE2ETestNode(ctx, t, name, nil, nil, nil, false)
			t.Cleanup(func() { _ = e2eTestClient.CoreV1().Nodes().Delete(context.Background(), name, metav1.DeleteOptions{}) })
			cfg := coldStartTestConfig()
			cfg.RuleSets[0].Label.Key = "nvidia.com/mixed-session-fault"
			cfg.RuleSets[0].Match.Any[0].Expression = "event.isFatal == true"
			cfg.Validation = validationConfig([]config.ValidationRuleSet{{Enabled: true, Name: "validate", Version: "1", Tests: []string{"basic"}, Match: config.Match{Any: []config.Rule{{Kind: "HealthEvent", Expression: "event.checkName == 'GpuNvlinkWatch'"}}}}})
			store := mockHealthEventStoreWithDrainStatus(t, true)
			db := &coldStartDatabaseClient{statuses: map[string]string{}}
			id, h2 := generateTestID(), generateTestID()
			var entities []*protos.Entity
			if scenario == "same_gpu_refault" {
				entities = []*protos.Entity{{EntityType: "GPU", EntityValue: "0"}}
			}
			healthyDoc := func(key string) datastore.Event {
				doc := createHealthEventBSON(key, name, b, true, false, entities, model.StatusNotStarted)["fullDocument"].(datastore.Event)
				delete(doc["healtheventstatus"].(datastore.Event), "nodequarantined")
				return doc
			}
			previous := store.findHealthEventsByQueryFn
			var sourcesExpired atomic.Bool
			store.findHealthEventsByQueryFn = func(ctx context.Context, q datastore.QueryBuilder) ([]datastore.HealthEventWithStatus, error) {
				_, args := q.ToSQL()
				if len(args) == 1 && (args[0] == id || args[0] == h2) {
					return []datastore.HealthEventWithStatus{{RawEvent: healthyDoc(args[0].(string))}}, nil
				}
				if sourcesExpired.Load() {
					return nil, nil
				}
				return previous(ctx, q)
			}
			r, w, status, _ := setupE2EReconcilerWithOptions(t, ctx, E2EReconcilerConfig{TomlConfig: cfg, HealthEventStore: store, HandoffDB: db})
			q := func() string {
				n, e := e2eTestClient.CoreV1().Nodes().Get(ctx, name, metav1.GetOptions{})
				require.NoError(t, e)
				return n.Annotations[common.QuarantineHealthEventAnnotationKey]
			}
			send := func(id, check string, healthy bool) {
				msg := createHealthEventBSON(id, name, check, healthy, !healthy, entities, model.StatusInProgress)
				if healthy {
					delete(msg["fullDocument"].(datastore.Event)["healtheventstatus"].(datastore.Event), "nodequarantined")
				}
				w.EventsChan <- &TestEvent{Data: msg}
			}
			send(generateTestID(), a, false)
			require.Eventually(t, func() bool { return strings.Contains(q(), a) }, eventuallyTimeout, eventuallyPollInterval)
			send(generateTestID(), b, false)
			require.Eventually(t, func() bool { v := q(); return strings.Contains(v, a) && strings.Contains(v, b) }, eventuallyTimeout, eventuallyPollInterval)
			send(generateTestID(), a, true)
			require.Eventually(t, func() bool { v := q(); return !strings.Contains(v, a) && strings.Contains(v, b) }, eventuallyTimeout, eventuallyPollInterval)
			send(id, b, true)
			require.Eventually(t, func() bool { return len(listValidationRequestTests(ctx, t, name)) == 1 }, eventuallyTimeout, eventuallyPollInterval)

			if scenario == "same_gpu_refault" {
				c := generateTestID()
				send(c, b, false)
				require.Eventually(t, func() bool { return status(c) != nil }, eventuallyTimeout, eventuallyPollInterval)
				sourcesExpired.Store(true)
			}
			registerLMHoldForTest(ctx, t, name)
			if scenario == "same_gpu_refault" {
				n, err := e2eTestClient.CoreV1().Nodes().Get(ctx, name, metav1.GetOptions{})
				require.NoError(t, err)
				require.NoError(t, r.finishRegisteredHandoff(ctx, name, store, db))
				require.NotEmpty(t, q())
				require.Empty(t, db.status(id))
				record, err := eventutil.ParseHealthEventFromEvent(healthyDoc(id))
				require.NoError(t, err)
				_, err = newColdStartEventProcessor(t, r, db).ProcessStoredEvent(ctx, record, id)
				require.ErrorIs(t, err, common.ErrValidationHandoffPending)
				require.NotEmpty(t, q())
				send(h2, b, true)
				require.Eventually(t, func() bool { return q() == "" }, eventuallyTimeout, eventuallyPollInterval)
				require.Eventually(t, func() bool {
					written := status(h2)
					return (written != nil && *written == model.UnQuarantined) || db.status(h2) == string(model.UnQuarantined)
				}, eventuallyTimeout, eventuallyPollInterval)
				require.Empty(t, db.status(id))
				require.Len(t, listValidationRequestTests(ctx, t, name), 1)
				final, err := e2eTestClient.CoreV1().Nodes().Get(ctx, name, metav1.GetOptions{})
				require.NoError(t, err)
				require.True(t, final.Spec.Unschedulable)
				require.Equal(t, n.Spec.Taints, final.Spec.Taints)
				require.NotContains(t, final.Annotations, common.ValidationHandoffKey)
				return
			}
			require.Eventually(t, func() bool { return q() == "" && db.status(id) == string(model.UnQuarantined) }, eventuallyTimeout, eventuallyPollInterval)
		})
	}
}
