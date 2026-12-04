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

package metrics

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/cache"
)

func stoppedNode(name string) *metav1.PartialObjectMetadata {
	return &metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{Name: name}}
}

func TestRemediationStoppedNodeHandlers(t *testing.T) {
	CurrentRemediationStoppedNodes.Reset()
	t.Cleanup(CurrentRemediationStoppedNodes.Reset)

	setRemediationStoppedNode(stoppedNode("node-a"))
	setRemediationStoppedNode(stoppedNode("node-b"))
	assert.Equal(t, 2, testutil.CollectAndCount(CurrentRemediationStoppedNodes))
	assert.InDelta(t, 1, testutil.ToFloat64(CurrentRemediationStoppedNodes.WithLabelValues("node-a")), 0)

	deleteRemediationStoppedNode(stoppedNode("node-a"))
	assert.Equal(t, 1, testutil.CollectAndCount(CurrentRemediationStoppedNodes))

	// A delete that the informer missed arrives as a tombstone with the last object.
	deleteRemediationStoppedNode(cache.DeletedFinalStateUnknown{Key: "node-b", Obj: stoppedNode("node-b")})
	assert.Zero(t, testutil.CollectAndCount(CurrentRemediationStoppedNodes))

	// An object that is not node metadata changes nothing.
	setRemediationStoppedNode("not-a-node")
	deleteRemediationStoppedNode(cache.DeletedFinalStateUnknown{Key: "node-c", Obj: nil})
	assert.Zero(t, testutil.CollectAndCount(CurrentRemediationStoppedNodes))
}

func TestRemediationStoppedNodeTransform(t *testing.T) {
	node := &metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{
		Name:            "node-a",
		ResourceVersion: "42",
		Labels:          map[string]string{"example.com/label": "value"},
		Annotations:     map[string]string{"example.com/annotation": "value"},
		ManagedFields:   []metav1.ManagedFieldsEntry{{Manager: "kubelet"}},
	}}

	got, err := remediationStoppedNodeTransform(node)
	require.NoError(t, err)
	assert.Equal(t, &metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{
		Name:            "node-a",
		ResourceVersion: "42",
	}}, got)

	tombstone := cache.DeletedFinalStateUnknown{Key: "node-b", Obj: stoppedNode("node-b")}
	got, err = remediationStoppedNodeTransform(tombstone)
	require.NoError(t, err)
	assert.Equal(t, tombstone, got)
}
