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

package nodeuid

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/metadata/fake"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
)

const (
	eventually = 5 * time.Second
	tick       = 10 * time.Millisecond
)

func nodeMeta(name, uid string) *metav1.PartialObjectMetadata {
	return &metav1.PartialObjectMetadata{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Node"},
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(uid)},
	}
}

func newFakeClient(t *testing.T, objects ...runtime.Object) *fake.FakeMetadataClient {
	t.Helper()

	scheme := runtime.NewScheme()
	require.NoError(t, metav1.AddMetaToScheme(scheme))

	return fake.NewSimpleMetadataClient(scheme, objects...)
}

// runWatcher runs w until the test ends and returns when Run has returned.
func runWatcher(t *testing.T, w *Watcher) {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)

	go func() { done <- w.Run(ctx) }()

	t.Cleanup(func() {
		cancel()

		select {
		case err := <-done:
			assert.NoError(t, err)
		case <-time.After(eventually):
			t.Error("Run did not return after cancel")
		}
	})
}

func uidIs(w *Watcher, uid string) func() bool {
	return func() bool { return w.NodeUID() == uid }
}

func TestWatcher_UnknownUntilTheNodeRegisters(t *testing.T) {
	client := newFakeClient(t)
	w := NewWatcher("node1", client)
	runWatcher(t, w)

	require.Eventually(t, func() bool { return len(client.Actions()) > 0 }, eventually, tick)
	assert.Empty(t, w.NodeUID(), "no Node object yet")

	require.NoError(t, client.Tracker().Add(nodeMeta("node1", "uid-1")))
	assert.Eventually(t, uidIs(w, "uid-1"), eventually, tick)
}

func TestWatcher_RecreatedNodeIsSeenThroughTheWatch(t *testing.T) {
	client := newFakeClient(t, nodeMeta("node1", "uid-1"))
	w := NewWatcher("node1", client)
	runWatcher(t, w)

	require.Eventually(t, uidIs(w, "uid-1"), eventually, tick)

	require.NoError(t, client.Tracker().Delete(nodesResource, "", "node1"))
	assert.Never(t, func() bool { return w.NodeUID() != "uid-1" }, 100*time.Millisecond, tick,
		"a deleted Node keeps its UID until the new one registers")

	require.NoError(t, client.Tracker().Add(nodeMeta("node1", "uid-2")))
	assert.Eventually(t, uidIs(w, "uid-2"), eventually, tick)
}

func TestWatcher_ListsAndWatchesOnlyItsOwnNode(t *testing.T) {
	client := newFakeClient(t, nodeMeta("node1", "uid-1"))
	w := NewWatcher("node1", client)
	runWatcher(t, w)

	require.Eventually(t, func() bool {
		var list, watch bool

		for _, a := range client.Actions() {
			switch action := a.(type) {
			case clienttesting.ListActionImpl:
				list = action.GetListOptions().FieldSelector == "metadata.name=node1"
			case clienttesting.WatchActionImpl:
				watch = action.GetWatchRestrictions().Fields.String() == "metadata.name=node1"
			}
		}

		return list && watch
	}, eventually, tick, "both the list and the watch are scoped to metadata.name=node1")
}

func TestWatcher_IgnoresOtherObjects(t *testing.T) {
	w := NewWatcher("node1", nil)

	w.observe(nodeMeta("node1", "uid-1"))
	w.observe(nodeMeta("node2", "uid-other"))
	w.observe(nodeMeta("node1", ""))
	w.observe("not-a-node")
	assert.Equal(t, "uid-1", w.NodeUID())

	w.observeDelete(cache.DeletedFinalStateUnknown{Key: "node1", Obj: nodeMeta("node1", "uid-1")})
	w.observeDelete(cache.DeletedFinalStateUnknown{Key: "node1", Obj: nil})
	assert.Equal(t, "uid-1", w.NodeUID(), "a delete keeps the UID")
}

func TestNodeUIDTransform(t *testing.T) {
	node := &metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{
		Name:            "node1",
		UID:             "uid-1",
		ResourceVersion: "42",
		Labels:          map[string]string{"example.com/label": "value"},
		Annotations:     map[string]string{"example.com/annotation": "value"},
		ManagedFields:   []metav1.ManagedFieldsEntry{{Manager: "kubelet"}},
	}}

	got, err := nodeUIDTransform(node)
	require.NoError(t, err)
	assert.Equal(t, &metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{
		Name:            "node1",
		UID:             "uid-1",
		ResourceVersion: "42",
	}}, got)

	tombstone := cache.DeletedFinalStateUnknown{Key: "node1", Obj: nodeMeta("node1", "uid-1")}
	got, err = nodeUIDTransform(tombstone)
	require.NoError(t, err)
	assert.Equal(t, tombstone, got)
}
