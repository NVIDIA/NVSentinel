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
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	crclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/store-client/api/v1alpha1"
	k8sstore "github.com/nvidia/nvsentinel/store-client/pkg/datastore/providers/kubernetes"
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

// The fault clears between the view of a pass and its Node update. The live read of step 2 finds the new generation,
// so the pass quarantines nothing, and the pass after the requeue finds no open fault. Without the read, the pass
// cordons the node from the old view. The TTL controller relies on this read (deleteIfIdle in janitor/pkg/ttl).
func TestNodeStoreLoop_FaultClearsBeforeTheQuarantine_QuarantinesNothing(t *testing.T) {
	node := scenarioNode(t, "clears-first")

	nh, err := k8sstore.NewClient(e2eTestEnv.Config)
	require.NoError(t, err)

	connector := k8sstore.NewWriter(nh, 0) // a second connector, so the hook shares no writer with the test

	// The hook runs once, right before the first live read of the object. It runs in fault-quarantine, so it reports
	// an error with t.Errorf.
	var cleared atomic.Bool

	reads := &testutils.Faults{Method: http.MethodGet, Path: scenarioObjectPath(node), Before: func() {
		healthy := []*protos.HealthEvent{scenarioHealthy(node)}
		if _, err := connector.ApplyHealthEvents(context.Background(), 1, healthy); err != nil {
			t.Errorf("clear the fault: %v", err)

			return
		}

		cleared.Store(true)
	}}
	s := startNodeStore(t, nodeStoreOptions{TomlConfig: scenarioRules(), Faults: []*testutils.Faults{reads}})
	before := scenarioFootprints(t, s, node)

	s.apply(t, scenarioUnhealthy(node))
	scenarioControl(t, s)
	scenarioNeverWrites(t, s, before)

	assert.True(t, cleared.Load(), "the fault must clear right before the live read of step 2")
}
