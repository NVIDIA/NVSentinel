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
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/config"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/evaluator"
	healthEventsAnnotation "github.com/nvidia/nvsentinel/fault-quarantine/pkg/healthEventsAnnotation"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/informer"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/nodecache"
)

func ownWriteTestEvent(checkName, gpu string, isHealthy bool) *protos.HealthEvent {
	return &protos.HealthEvent{
		Version:          1,
		Agent:            "gpu-health-monitor",
		ComponentClass:   "GPU",
		CheckName:        checkName,
		NodeName:         "node",
		IsHealthy:        isHealthy,
		IsFatal:          !isHealthy,
		EntitiesImpacted: []*protos.Entity{{EntityType: "GPU", EntityValue: gpu}},
	}
}

// An event that arrives just after fault-quarantine uncordoned a node on recovery must be decided from the node as
// fault-quarantine left it, not from the informer cache, which still shows the quarantine. From the cache, a new fault
// takes the already-quarantined path: it is added to the quarantineHealthEvent annotation, but the node stays
// schedulable, and every later fault does the same.
//
// The informer gets no watch events here, so its cache keeps the quarantined node for the whole test. envtest cannot
// hold the cache back deterministically.
func TestHandleEvent_OwnUncordonNotInCache_DecidesFromLiveNode(t *testing.T) {
	recoveredCheck := ownWriteTestEvent("GpuDcgmConnectivityFailure", "0", false)

	testCases := []struct {
		name            string
		nextEvent       *protos.HealthEvent
		expectCordon    bool
		expectFaultKept string
	}{
		{
			name:            "a fault after the recovery quarantines the node again",
			nextEvent:       ownWriteTestEvent("GpuNvlinkWatch", "2", false),
			expectCordon:    true,
			expectFaultKept: "GpuNvlinkWatch",
		},
		{
			name:         "a repeated recovery leaves the node in service",
			nextEvent:    ownWriteTestEvent("GpuDcgmConnectivityFailure", "0", true),
			expectCordon: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			annotation := healthEventsAnnotation.NewHealthEventsAnnotationMap()
			require.True(t, annotation.AddOrUpdateEvent(recoveredCheck))
			annotationJSON, err := json.Marshal(annotation)
			require.NoError(t, err)

			clientset := fake.NewSimpleClientset(&corev1.Node{
				ObjectMeta: metav1.ObjectMeta{
					Name:   "node",
					Labels: map[string]string{informer.GPUNodeLabel: informer.GPUNodeLabelValue},
					Annotations: map[string]string{
						common.QuarantineHealthEventAnnotationKey:           string(annotationJSON),
						common.QuarantineHealthEventIsCordonedAnnotationKey: common.QuarantineHealthEventIsCordonedAnnotationValueTrue,
					},
				},
				Spec: corev1.NodeSpec{Unschedulable: true},
			})
			clientset.PrependWatchReactor("nodes", func(k8stesting.Action) (bool, watch.Interface, error) {
				return true, watch.NewFake(), nil
			})

			nodeInformer, err := informer.NewNodeInformer(clientset, 0, informer.GPUNodeLabel,
				informer.GPUNodeLabelValue,
				nodecache.Derive(config.TomlConfig{}, nodecache.Operational{GPUNodeLabelKey: informer.GPUNodeLabel}))
			require.NoError(t, err)
			go func() { _ = nodeInformer.Run(ctx.Done()) }()
			require.True(t, nodeInformer.WaitForSync(ctx))

			r := NewReconciler(ReconcilerConfig{},
				&informer.FaultQuarantineClient{Clientset: clientset, NodeInformer: nodeInformer}, nil)
			r.SetLabelKeys(sessionTestLabelPrefix)

			evaluators := []evaluator.RuleSetEvaluatorIface{
				&stubRuleSetEvaluator{name: "all", result: common.RuleEvaluationSuccess},
			}
			rules := rulesetsConfig{CordonConfigMap: map[string]bool{"all": true}}

			getNode := func() *corev1.Node {
				node, err := clientset.CoreV1().Nodes().Get(ctx, "node", metav1.GetOptions{})
				require.NoError(t, err)

				return node
			}

			_, err = r.handleEvent(ctx, &model.HealthEventWithStatus{
				HealthEvent: ownWriteTestEvent(recoveredCheck.CheckName, "0", true),
			}, evaluators, rules)
			require.NoError(t, err)

			node := getNode()
			require.False(t, node.Spec.Unschedulable, "the recovery should uncordon the node")
			require.NotContains(t, node.Annotations, common.QuarantineHealthEventAnnotationKey)

			cached, err := nodeInformer.GetNode("node")
			require.NoError(t, err)
			require.Contains(t, cached.Annotations, common.QuarantineHealthEventAnnotationKey,
				"the cache should still show the quarantine")

			_, err = r.handleEvent(ctx, &model.HealthEventWithStatus{HealthEvent: tc.nextEvent}, evaluators, rules)
			require.NoError(t, err)

			node = getNode()
			assert.Equal(t, tc.expectCordon, node.Spec.Unschedulable)

			if !tc.expectCordon {
				assert.NotContains(t, node.Annotations, common.QuarantineHealthEventAnnotationKey)

				return
			}

			assert.Equal(t, common.QuarantineHealthEventIsCordonedAnnotationValueTrue,
				node.Annotations[common.QuarantineHealthEventIsCordonedAnnotationKey])
			assert.Contains(t, node.Annotations[common.QuarantineHealthEventAnnotationKey], tc.expectFaultKept)
		})
	}
}
