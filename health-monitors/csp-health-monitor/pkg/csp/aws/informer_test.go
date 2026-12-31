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

package aws

import (
	"context"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
)

const (
	informerTestTimeout = 30 * time.Second
	informerTestTick    = 100 * time.Millisecond
)

func informerTestNode(name, providerID string) *v1.Node {
	return &v1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       v1.NodeSpec{ProviderID: providerID},
	}
}

func startInformerForTest(t *testing.T, client kubernetes.Interface) *NodeInformer {
	t.Helper()

	ni, err := NewNodeInformer(client)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)

	ni.Start(ctx)

	return ni
}

func createInformerTestNode(t *testing.T, name, providerID string) {
	t.Helper()

	nodes := testK8sClient.CoreV1().Nodes()

	_, err := nodes.Create(t.Context(), informerTestNode(name, providerID), metav1.CreateOptions{})
	require.NoError(t, err)

	t.Cleanup(func() {
		err := nodes.Delete(context.Background(), name, metav1.DeleteOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			t.Errorf("failed to delete node %s: %v", name, err)
		}
	})
}

func TestNodeInformer_ProviderIDSetAfterJoin_MapsNode(t *testing.T) {
	const (
		nodeName   = "informer-set-after-join"
		instanceID = "i-0a1a1a1a1a1a1a1a1"
	)

	createInformerTestNode(t, nodeName, "")

	ni := startInformerForTest(t, testK8sClient)

	_, mapped := ni.GetNodeName(instanceID)
	require.False(t, mapped)

	patch := []byte(`{"spec":{"providerID":"aws:///us-east-1a/` + instanceID + `"}}`)
	_, err := testK8sClient.CoreV1().Nodes().Patch(t.Context(), nodeName, types.MergePatchType, patch,
		metav1.PatchOptions{})
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		got, ok := ni.GetNodeName(instanceID)

		return ok && got == nodeName
	}, informerTestTimeout, informerTestTick)
}

func TestNodeInformer_UnrelatedUpdate_KeepsMapping(t *testing.T) {
	const (
		nodeName   = "informer-unrelated-update"
		instanceID = "i-0b2b2b2b2b2b2b2b2"
	)

	createInformerTestNode(t, nodeName, "aws:///us-east-1a/"+instanceID)

	ni := startInformerForTest(t, testK8sClient)

	require.Eventually(t, func() bool {
		got, ok := ni.GetNodeName(instanceID)

		return ok && got == nodeName
	}, informerTestTimeout, informerTestTick)

	patch := []byte(`{"metadata":{"labels":{"pool":"gpu"}}}`)
	_, err := testK8sClient.CoreV1().Nodes().Patch(t.Context(), nodeName, types.MergePatchType, patch,
		metav1.PatchOptions{})
	require.NoError(t, err)

	require.Never(t, func() bool {
		_, ok := ni.GetNodeName(instanceID)

		return !ok
	}, time.Second, informerTestTick)
}

func TestNodeInformer_UnsupportedProviderIDs_AreNotMapped(t *testing.T) {
	createInformerTestNode(t, "informer-gce-node", "gce://project/zone/instance")
	createInformerTestNode(t, "informer-fargate-node", "aws:///us-east-1a/fargate-ip-10-0-0-1")
	createInformerTestNode(t, "informer-late-gce-node", "")

	ni := startInformerForTest(t, testK8sClient)

	patch := []byte(`{"spec":{"providerID":"gce://project/zone/late"}}`)
	_, err := testK8sClient.CoreV1().Nodes().Patch(t.Context(), "informer-late-gce-node", types.MergePatchType, patch,
		metav1.PatchOptions{})
	require.NoError(t, err)

	require.Never(t, func() bool {
		for _, nodeName := range ni.GetInstanceIDs() {
			switch nodeName {
			case "informer-gce-node", "informer-fargate-node", "informer-late-gce-node":
				return true
			}
		}

		return false
	}, time.Second, informerTestTick)
}

func TestNodeInformer_MissedDelete_UnmapsNode(t *testing.T) {
	client := fake.NewClientset(
		informerTestNode("node-a", "aws:///us-east-1a/i-0a1a1a1a1a1a1a1a1"),
		informerTestNode("node-b", "aws:///us-east-1a/i-0b2b2b2b2b2b2b2b2"),
	)

	var (
		mu       sync.Mutex
		watchers []*watch.FakeWatcher
	)

	client.PrependWatchReactor("nodes", func(clienttesting.Action) (bool, watch.Interface, error) {
		mu.Lock()
		defer mu.Unlock()

		w := watch.NewFake()
		watchers = append(watchers, w)

		return true, w, nil
	})

	ni := startInformerForTest(t, client)

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()

		return len(watchers) == 1 && len(ni.GetInstanceIDs()) == 2
	}, informerTestTimeout, informerTestTick)

	require.NoError(t, client.Tracker().Delete(v1.SchemeGroupVersion.WithResource("nodes"), "", "node-a"))

	mu.Lock()
	first := watchers[0]
	mu.Unlock()

	first.Error(&metav1.Status{
		Status: metav1.StatusFailure,
		Code:   410,
		Reason: metav1.StatusReasonExpired,
	})

	require.Eventually(t, func() bool {
		_, ok := ni.GetNodeName("i-0a1a1a1a1a1a1a1a1")

		return !ok
	}, informerTestTimeout, informerTestTick)

	got, ok := ni.GetNodeName("i-0b2b2b2b2b2b2b2b2")
	assert.True(t, ok)
	assert.Equal(t, "node-b", got)
}

func TestHandleNodeUpdate(t *testing.T) {
	const (
		providerA = "aws:///us-east-1a/i-0a1a1a1a1a1a1a1a1"
		providerB = "aws:///us-east-1b/i-0b2b2b2b2b2b2b2b2"
	)

	tests := []struct {
		name          string
		mapped        map[string]string
		oldUID        types.UID
		newUID        types.UID
		oldProviderID string
		newProviderID string
		want          map[string]string
	}{
		{
			name:          "provider id set after join is mapped",
			mapped:        map[string]string{},
			newProviderID: providerA,
			want:          map[string]string{"i-0a1a1a1a1a1a1a1a1": "node-a"},
		},
		{
			name:          "unchanged provider id keeps the mapping",
			mapped:        map[string]string{"i-0a1a1a1a1a1a1a1a1": "node-a"},
			oldProviderID: providerA,
			newProviderID: providerA,
			want:          map[string]string{"i-0a1a1a1a1a1a1a1a1": "node-a"},
		},
		{
			name:          "other provider id set after join is not mapped",
			mapped:        map[string]string{},
			newProviderID: "gce://project/zone/instance",
			want:          map[string]string{},
		},
		{
			name:          "node replaced under the same name moves the mapping",
			mapped:        map[string]string{"i-0a1a1a1a1a1a1a1a1": "node-a"},
			oldUID:        "uid-1",
			newUID:        "uid-2",
			oldProviderID: providerA,
			newProviderID: providerB,
			want:          map[string]string{"i-0b2b2b2b2b2b2b2b2": "node-a"},
		},
		{
			name:          "node replaced before its provider id is set drops the old mapping",
			mapped:        map[string]string{"i-0a1a1a1a1a1a1a1a1": "node-a"},
			oldUID:        "uid-1",
			newUID:        "uid-2",
			oldProviderID: providerA,
			want:          map[string]string{},
		},
		{
			name:          "node replaced under the same provider id keeps the mapping",
			mapped:        map[string]string{"i-0a1a1a1a1a1a1a1a1": "node-a"},
			oldUID:        "uid-1",
			newUID:        "uid-2",
			oldProviderID: providerA,
			newProviderID: providerA,
			want:          map[string]string{"i-0a1a1a1a1a1a1a1a1": "node-a"},
		},
		{
			name:          "provider id removed drops the mapping",
			mapped:        map[string]string{"i-0a1a1a1a1a1a1a1a1": "node-a"},
			oldProviderID: providerA,
			want:          map[string]string{},
		},
		{
			name:          "provider id changed to another cloud drops the mapping",
			mapped:        map[string]string{"i-0a1a1a1a1a1a1a1a1": "node-a"},
			oldProviderID: providerA,
			newProviderID: "gce://project/zone/instance",
			want:          map[string]string{},
		},
		{
			name:          "provider id changed moves the mapping",
			mapped:        map[string]string{"i-0a1a1a1a1a1a1a1a1": "node-a"},
			oldProviderID: providerA,
			newProviderID: providerB,
			want:          map[string]string{"i-0b2b2b2b2b2b2b2b2": "node-a"},
		},
		{
			name:          "old provider id not in the map still maps the new one",
			mapped:        map[string]string{},
			oldProviderID: providerA,
			newProviderID: providerB,
			want:          map[string]string{"i-0b2b2b2b2b2b2b2b2": "node-a"},
		},
		{
			name:          "old provider id mapped to another node stays with that node",
			mapped:        map[string]string{"i-0a1a1a1a1a1a1a1a1": "node-b"},
			oldProviderID: providerA,
			newProviderID: providerB,
			want: map[string]string{
				"i-0a1a1a1a1a1a1a1a1": "node-b",
				"i-0b2b2b2b2b2b2b2b2": "node-a",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			oldNode := informerTestNode("node-a", tt.oldProviderID)
			newNode := informerTestNode("node-a", tt.newProviderID)
			oldNode.UID = tt.oldUID
			newNode.UID = tt.newUID
			ni := &NodeInformer{nodeNameToInstanceIDMap: tt.mapped}

			ni.handleNodeUpdate(oldNode, newNode)

			assert.Equal(t, tt.want, ni.nodeNameToInstanceIDMap)
		})
	}
}

// logProbe runs probe on every log call, so a test can read the map exactly where the informer logs.
type logProbe struct {
	slog.Handler
	probe func()
}

func (h logProbe) Enabled(context.Context, slog.Level) bool { return true }

func (h logProbe) Handle(context.Context, slog.Record) error {
	h.probe()

	return nil
}

func TestHandleNodeUpdate_NodeStaysMappedForReaders(t *testing.T) {
	const (
		providerA = "aws:///us-east-1a/i-0a1a1a1a1a1a1a1a1"
		providerB = "aws:///us-east-1b/i-0b2b2b2b2b2b2b2b2"
		updates   = 2000
	)

	tests := []struct {
		name        string
		providerIDs []string
		replaced    bool
	}{
		{name: "uid changes", providerIDs: []string{providerA}, replaced: true},
		{name: "provider id changes", providerIDs: []string{providerA, providerB}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			nodeAt := func(i int) *v1.Node {
				node := informerTestNode("node-a", tt.providerIDs[i%len(tt.providerIDs)])
				node.UID = "uid"

				if tt.replaced {
					node.UID = types.UID(strconv.Itoa(i))
				}

				return node
			}

			ni := &NodeInformer{nodeNameToInstanceIDMap: map[string]string{}}
			ni.handleNodeAdd(nodeAt(0))

			var missing atomic.Int64

			observe := func() {
				if len(ni.GetInstanceIDs()) != 1 {
					missing.Add(1)
				}
			}

			previous := slog.Default()
			slog.SetDefault(slog.New(logProbe{Handler: slog.DiscardHandler, probe: observe}))
			t.Cleanup(func() { slog.SetDefault(previous) })

			done := make(chan struct{})

			var reader sync.WaitGroup

			reader.Go(func() {
				for {
					select {
					case <-done:
						return
					default:
						observe()
					}
				}
			})

			for i := range updates {
				ni.handleNodeUpdate(nodeAt(i), nodeAt(i+1))
			}

			close(done)
			reader.Wait()

			assert.Zero(t, missing.Load())
		})
	}
}

func TestHandleNodeDelete(t *testing.T) {
	const (
		providerA  = "aws:///us-east-1a/i-0a1a1a1a1a1a1a1a1"
		instanceID = "i-0a1a1a1a1a1a1a1a1"
	)

	tests := []struct {
		name   string
		mapped map[string]string
		delete string
		want   map[string]string
	}{
		{
			name:   "delete of the mapped node unmaps it",
			mapped: map[string]string{instanceID: "node-a"},
			delete: "node-a",
			want:   map[string]string{},
		},
		{
			name:   "late delete of an old node keeps the instance mapped to the node that replaced it",
			mapped: map[string]string{instanceID: "node-new"},
			delete: "node-old",
			want:   map[string]string{instanceID: "node-new"},
		},
		{
			name:   "delete of a node that was never mapped changes nothing",
			mapped: map[string]string{},
			delete: "node-a",
			want:   map[string]string{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ni := &NodeInformer{nodeNameToInstanceIDMap: tt.mapped}

			ni.handleNodeDelete(informerTestNode(tt.delete, providerA))

			assert.Equal(t, tt.want, ni.nodeNameToInstanceIDMap)
		})
	}
}

func TestNodeFromDeleteEvent(t *testing.T) {
	node := informerTestNode("node-a", "aws:///us-east-1a/i-0a1a1a1a1a1a1a1a1")

	tests := []struct {
		name   string
		obj    any
		wantOK bool
	}{
		{name: "node", obj: node, wantOK: true},
		{name: "tombstone with node", obj: cache.DeletedFinalStateUnknown{Key: "node-a", Obj: node}, wantOK: true},
		{name: "tombstone with another type", obj: cache.DeletedFinalStateUnknown{Key: "x", Obj: &v1.Pod{}}},
		{name: "tombstone with nothing", obj: cache.DeletedFinalStateUnknown{Key: "x"}},
		{name: "another type", obj: &v1.Pod{}},
		{name: "nil", obj: nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := nodeFromDeleteEvent(tt.obj)

			assert.Equal(t, tt.wantOK, ok)

			if tt.wantOK {
				assert.Equal(t, node, got)
			}
		})
	}
}
