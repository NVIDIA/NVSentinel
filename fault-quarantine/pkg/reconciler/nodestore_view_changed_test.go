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
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	crclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/nvidia/nvsentinel/store-client/api/v1alpha1"
	"github.com/nvidia/nvsentinel/store-client/pkg/testutils"
)

// node-drainer writes its section between the view of a cancel and the record of the cancel. So the record fails
// with ErrViewChanged. fault-quarantine does not watch the section of node-drainer, and no other input of
// fault-quarantine changes. Only the requeue after a changed view brings the node back. The next pass records
// Cancelled and removes the annotations (ADR-067, "How the consumers reconcile a node").
func TestNodeStoreLoop_CancelLosesToAnotherSection_RecordsAfterTheRequeue(t *testing.T) {
	node := scenarioNode(t, "view-changed")
	rules := scenarioRules()
	s := startNodeStore(t, nodeStoreOptions{TomlConfig: rules})

	s.apply(t, scenarioUnhealthy(node))
	scenarioWaitQuarantined(t, s, node)

	// The hook runs once, right before the first status write of the restarted fault-quarantine. It runs in
	// fault-quarantine, so it reports an error with t.Errorf.
	var drained atomic.Bool

	writes := &testutils.Faults{Method: http.MethodPatch, Path: scenarioStatusPath(node), Before: func() {
		patch := []byte(`{"status":{"nodeDrainer":{"session":1,"reportAgainUpTo":0}}}`)
		object := &v1alpha1.NodeHealth{ObjectMeta: metav1.ObjectMeta{Name: node}}

		if err := s.nh.Status().Patch(e2eTestContext, object, crclient.RawPatch(types.MergePatchType, patch)); err != nil {
			t.Errorf("write the section of node-drainer: %v", err)

			return
		}

		drained.Store(true)
	}}
	s.restart(t, nodeStoreOptions{TomlConfig: rules, Faults: []*testutils.Faults{writes}})

	// One worker runs the passes in the order of the queue. So the first pass of node ran before the pass of the
	// control node. The Node and the section agree, so that pass writes no status, and the hook waits for the cancel.
	scenarioControl(t, s)
	require.Zero(t, writes.Count(http.MethodPatch), "the first passes after the restart must write no status")

	updateTestNode(t.Context(), t, node, uncordonTestNode)

	cancelled := scenarioCancelled(1, scenarioSeq(t, s, node))
	require.Eventually(t, func() bool {
		n, section := scenarioLiveNode(node), s.section(node)

		return n != nil && !scenarioIsAnnotated(n) && section != nil && *section == cancelled
	}, eventuallyTimeout, eventuallyPollInterval, "the pass after the requeue must record the cancel and clean the node")

	assert.True(t, drained.Load(), "node-drainer must write its section before the first record of the cancel")
	assert.Equal(t, 2, writes.Count(http.MethodPatch), "the first record must fail and the second must succeed")
}
