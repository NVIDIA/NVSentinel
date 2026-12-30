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

package state

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/checks"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/config"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/statefile"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/sysfs"
)

// fakeNodeUID is a settable checks.NodeUIDSource.
type fakeNodeUID struct{ uid string }

func (f *fakeNodeUID) NodeUID() string { return f.uid }

const card0 = "0000:47:00"

// threeIBCardNode builds three same-role cards with one ACTIVE InfiniBand
// port each: taking mlx5_0's port down makes card0 a below-mode anomaly.
func threeIBCardNode() *stubNode {
	up := stubPort{state: "ACTIVE", physState: "LinkUp", linkLayer: "InfiniBand"}

	return newStubNode().
		addIB("mlx5_0", &stubDevice{pciAddress: "0000:47:00.0", numaNode: 0, ports: map[int]stubPort{1: up}}).
		addIB("mlx5_1", &stubDevice{pciAddress: "0000:48:00.0", numaNode: 0, ports: map[int]stubPort{1: up}}).
		addIB("mlx5_2", &stubDevice{pciAddress: "0000:49:00.0", numaNode: 0, ports: map[int]stubPort{1: up}})
}

func newIBCheck(
	t *testing.T, node *stubNode, reader sysfs.Reader, mgr *statefile.Manager, src *fakeNodeUID,
) *InfiniBandStateCheck {
	t.Helper()

	check := NewInfiniBandStateCheck("node1", reader, &config.Config{},
		threeCardClassifier(t, reader), pb.ProcessingStrategy_EXECUTE_REMEDIATION, mgr, mgr.BootIDChanged())
	if src != nil {
		check.SetNodeUIDSource(src)
	}

	return check
}

func unhealthyEvents(events []*pb.HealthEvent) []*pb.HealthEvent {
	var out []*pb.HealthEvent

	for _, e := range events {
		if !e.IsHealthy {
			out = append(out, e)
		}
	}

	return out
}

func eventsMentioning(events []*pb.HealthEvent, text string) []*pb.HealthEvent {
	var out []*pb.HealthEvent

	for _, e := range events {
		if strings.Contains(e.Message, text) {
			out = append(out, e)
		}
	}

	return out
}

// settle runs the first poll on a fresh state file: a baseline run, whose
// healthy baselines are expected. Nothing unhealthy may come out of it.
func settle(t *testing.T, check interface {
	Run() ([]*pb.HealthEvent, error)
},
) {
	t.Helper()

	events, err := check.Run()
	require.NoError(t, err)
	require.Empty(t, unhealthyEvents(events), "healthy node")
}

func runSilent(t *testing.T, check interface {
	Run() ([]*pb.HealthEvent, error)
}, polls int, why string,
) {
	t.Helper()

	for range polls {
		events, err := check.Run()
		require.NoError(t, err)
		require.Empty(t, events, why)
	}
}

// reportPortLoss brings the node up healthy and takes mlx5_0 port 1 down,
// returning the onset batch: the port event and the card0 FATAL.
func reportPortLoss(t *testing.T, node *stubNode, check *InfiniBandStateCheck) []*pb.HealthEvent {
	t.Helper()

	settle(t, check)

	node.ib["mlx5_0"].ports[1] = stubPort{state: "DOWN", physState: "Disabled", linkLayer: "InfiniBand"}

	events, err := check.Run()
	require.NoError(t, err)
	require.Len(t, events, 2, "port FATAL and card FATAL")
	require.Len(t, eventsMentioning(events, "Port mlx5_0 port 1"), 1)
	require.Len(t, cardEvents(events, card0), 1)
	assertNotForcePublished(t, events)

	return events
}

// assertReasserted checks one re-assertion of the port and card FATALs from
// reportPortLoss, with no check-scoped clear and nothing healthy.
func assertReasserted(t *testing.T, events []*pb.HealthEvent) {
	t.Helper()

	assert.Empty(t, checkScopedClears(events), "re-assertion must not release anything downstream")
	assert.Len(t, events, 2, "one port FATAL and one card FATAL, nothing else")

	port := eventsMentioning(events, "Port mlx5_0 port 1")
	require.Len(t, port, 1)
	assert.True(t, port[0].IsFatal)
	assert.False(t, port[0].IsHealthy)
	assert.Equal(t, pb.RecommendedAction_REPLACE_VM, port[0].RecommendedAction)

	card := cardEvents(events, card0)
	require.Len(t, card, 1)
	assert.True(t, card[0].IsFatal)
	assert.False(t, card[0].IsHealthy)

	assertForcePublished(t, events)
}

// assertForcePublished checks that every re-report is unhealthy and asks the
// platform connector to write it, so that a copy of the NodeHealth object
// that still belongs to the replaced Node cannot absorb it as a repeat. A
// re-report marked healthy would clear the fault it is meant to restore.
func assertForcePublished(t *testing.T, events []*pb.HealthEvent) {
	t.Helper()

	for _, e := range events {
		assert.False(t, e.GetIsHealthy(), "re-report %q", e.GetMessage())
		assert.Equal(t, "true", e.GetMetadata()[model.MetadataForcePublish], "re-report %q", e.GetMessage())
	}
}

// assertNotForcePublished checks that an ordinary report leaves the
// connector's repeat handling alone.
func assertNotForcePublished(t *testing.T, events []*pb.HealthEvent) {
	t.Helper()

	for _, e := range events {
		assert.NotContains(t, e.GetMetadata(), model.MetadataForcePublish, "ordinary report %q", e.GetMessage())
	}
}

// The issue scenario: faults reported to a Node object that was then deleted
// and re-registered while the host kept running. The new pod starts on the
// same boot and finds a different Node UID.
func TestIBState_NodeRecreatedAcrossRestart_ReassertsOnce(t *testing.T) {
	mgr, _, _ := newStateManagerForTest(t, "boot-1")
	node := threeIBCardNode()
	reader := node.reader()

	first := newIBCheck(t, node, reader, mgr, &fakeNodeUID{uid: "uid-1"})
	reportPortLoss(t, node, first)

	sameBoot := reloadManager(t, mgr)
	require.False(t, sameBoot.BootIDChanged())

	second := newIBCheck(t, node, reader, sameBoot, &fakeNodeUID{uid: "uid-2"})

	events, err := second.Run()
	require.NoError(t, err)
	assertReasserted(t, events)

	runSilent(t, second, 3, "re-asserted once, then silent while the port stays down")

	// The next pod on the same Node stays silent: the new UID was persisted.
	third := newIBCheck(t, node, reader, reloadManager(t, sameBoot), &fakeNodeUID{uid: "uid-2"})
	runSilent(t, third, 3, "same-boot restart on the same Node must not report again")
}

// A plain same-boot pod restart keeps the Node UID and must stay silent: an
// operator may have uncordoned the node, and a restart must not quarantine it
// again.
func TestIBState_SameNodeRestart_DoesNotReassert(t *testing.T) {
	mgr, _, _ := newStateManagerForTest(t, "boot-1")
	node := threeIBCardNode()
	reader := node.reader()

	first := newIBCheck(t, node, reader, mgr, &fakeNodeUID{uid: "uid-1"})
	reportPortLoss(t, node, first)

	second := newIBCheck(t, node, reader, reloadManager(t, mgr), &fakeNodeUID{uid: "uid-1"})
	runSilent(t, second, 3, "same Node, same boot: the still-down port is not reported again")
}

// The pod can outlive the Node object (re-registered within the pod GC
// quarantine), so a UID change seen by a running check re-asserts too.
func TestIBState_NodeRecreatedWhilePodRuns_ReassertsOnce(t *testing.T) {
	mgr, _, _ := newStateManagerForTest(t, "boot-1")
	node := threeIBCardNode()
	reader := node.reader()
	src := &fakeNodeUID{uid: "uid-1"}

	check := newIBCheck(t, node, reader, mgr, src)
	reportPortLoss(t, node, check)
	runSilent(t, check, 2, "latched")

	src.uid = "uid-2"

	events, err := check.Run()
	require.NoError(t, err)
	assertReasserted(t, events)

	runSilent(t, check, 2, "re-asserted once")
}

// Remediation safety: a healthy node whose Node object is recreated emits
// nothing at all.
func TestIBState_NodeRecreated_HealthyNodeEmitsNothing(t *testing.T) {
	mgr, _, _ := newStateManagerForTest(t, "boot-1")
	node := threeIBCardNode()
	reader := node.reader()
	src := &fakeNodeUID{uid: "uid-1"}

	check := newIBCheck(t, node, reader, mgr, src)
	settle(t, check)
	runSilent(t, check, 1, "healthy node")

	src.uid = "uid-2"
	runSilent(t, check, 2, "healthy node, new Node object: nothing to report")

	restarted := newIBCheck(t, node, reader, reloadManager(t, mgr), &fakeNodeUID{uid: "uid-3"})
	runSilent(t, restarted, 2, "healthy node, new pod and new Node object: nothing to report")
}

// A port saved DOWN that was never reported (the first-poll peer-evidence
// gate suppressed it, like an uncabled second port) stays silent when the
// Node is recreated: only reported faults are re-asserted.
func TestIBState_NodeRecreated_NeverReportedDownPortStaysSilent(t *testing.T) {
	mgr, _, _ := newStateManagerForTest(t, "boot-1")

	up := stubPort{state: "ACTIVE", physState: "LinkUp", linkLayer: "InfiniBand"}
	uncabled := stubPort{state: "DOWN", physState: "Disabled", linkLayer: "InfiniBand"}
	node := newStubNode()

	for i, pci := range []string{"0000:47:00.0", "0000:48:00.0", "0000:49:00.0"} {
		node.addIB("mlx5_"+string(rune('0'+i)), &stubDevice{
			pciAddress: pci, numaNode: 0, ports: map[int]stubPort{1: up, 2: uncabled},
		})
	}

	reader := node.reader()
	src := &fakeNodeUID{uid: "uid-1"}

	check := newIBCheck(t, node, reader, mgr, src)
	events, err := check.Run()
	require.NoError(t, err)
	require.Empty(t, unhealthyEvents(events), "every card has one port down: no peer evidence, suppressed")

	src.uid = "uid-2"
	runSilent(t, check, 2, "a never-reported DOWN port is not re-asserted")

	restarted := newIBCheck(t, node, reader, reloadManager(t, mgr), &fakeNodeUID{uid: "uid-3"})
	runSilent(t, restarted, 2, "nor by a new pod")
}

// Faults reported before the UID was known (the watch has not seen the Node yet, or a
// state file written before UIDs were tracked) adopt the first UID seen
// without reporting: the state file cannot tell which Node they went to.
// A later change of UID re-asserts them.
func TestIBState_UnknownNodeUID_AdoptedThenTracked(t *testing.T) {
	mgr, _, _ := newStateManagerForTest(t, "boot-1")
	node := threeIBCardNode()
	reader := node.reader()

	// No source at all: the state file carries no UID, as one written by an
	// older version does.
	legacy := newIBCheck(t, node, reader, mgr, nil)
	reportPortLoss(t, node, legacy)

	src := &fakeNodeUID{}
	upgraded := newIBCheck(t, node, reader, reloadManager(t, mgr), src)
	runSilent(t, upgraded, 2, "UID still unknown: nothing to compare")

	src.uid = "uid-1"
	runSilent(t, upgraded, 2, "the first known UID is adopted, not treated as a change")

	src.uid = "uid-2"

	events, err := upgraded.Run()
	require.NoError(t, err)
	assertReasserted(t, events)
}

// A fault the current poll cannot confirm waits: here the device holding the
// down port becomes unreadable (homogeneity does not run either), then
// readable again.
func TestIBState_NodeRecreated_UnreadableDeviceWaits(t *testing.T) {
	mgr, _, _ := newStateManagerForTest(t, "boot-1")
	node := threeIBCardNode()
	reader := node.reader()
	src := &fakeNodeUID{uid: "uid-1"}

	check := newIBCheck(t, node, reader, mgr, src)
	reportPortLoss(t, node, check)

	node.ib["mlx5_0"].attrReadsFail = true
	src.uid = "uid-2"

	events, err := check.Run()
	require.NoError(t, err)
	assert.Empty(t, unhealthyEvents(events), "unconfirmed this poll: nothing re-asserted yet")

	node.ib["mlx5_0"].attrReadsFail = false

	events, err = check.Run()
	require.NoError(t, err)
	assertReasserted(t, events)
}

// A re-assertion whose publication fails is retried: the new UID is staged
// with the poll and commits only after delivery.
func TestIBState_NodeRecreated_DiscardedPollRetries(t *testing.T) {
	mgr, _, _ := newStateManagerForTest(t, "boot-1")
	node := threeIBCardNode()
	reader := node.reader()
	src := &fakeNodeUID{uid: "uid-1"}

	check := newIBCheck(t, node, reader, mgr, src)
	reportPortLoss(t, node, check)

	src.uid = "uid-2"

	events, err := check.Prepare()
	require.NoError(t, err)
	assertReasserted(t, events)
	check.Discard()

	events, err = check.Prepare()
	require.NoError(t, err)
	assertReasserted(t, events)
	check.Commit()

	runSilent(t, check, 2, "delivered once, then silent")
}

// A recovery that happens together with the Node change goes out as the
// usual healthy events; nothing unhealthy is re-asserted.
func TestIBState_NodeRecreated_RecoveredFaultIsNotReasserted(t *testing.T) {
	mgr, _, _ := newStateManagerForTest(t, "boot-1")
	node := threeIBCardNode()
	reader := node.reader()

	check := newIBCheck(t, node, reader, mgr, &fakeNodeUID{uid: "uid-1"})
	reportPortLoss(t, node, check)

	node.ib["mlx5_0"].ports[1] = stubPort{state: "ACTIVE", physState: "LinkUp", linkLayer: "InfiniBand"}

	restarted := newIBCheck(t, node, reader, reloadManager(t, mgr), &fakeNodeUID{uid: "uid-2"})

	events, err := restarted.Run()
	require.NoError(t, err)
	assert.Empty(t, unhealthyEvents(events))
	assert.NotEmpty(t, events, "the port and card recoveries")
}

func TestIBState_NodeRecreated_ReassertsDeviceDisappearance(t *testing.T) {
	mgr, _, _ := newStateManagerForTest(t, "boot-1")
	node := threeIBCardNode()
	reader := node.reader()
	src := &fakeNodeUID{uid: "uid-1"}

	check := newIBCheck(t, node, reader, mgr, src)
	settle(t, check)

	delete(node.ib, "mlx5_2")

	var gone []*pb.HealthEvent

	for range deviceMissThreshold {
		events, err := check.Run()
		require.NoError(t, err)

		gone = append(gone, eventsMentioning(events, "mlx5_2 disappeared")...)
	}

	require.Len(t, gone, 1)
	assertNotForcePublished(t, gone)
	runSilent(t, check, 1, "latched")

	src.uid = "uid-2"

	events, err := check.Run()
	require.NoError(t, err)
	assert.Empty(t, checkScopedClears(events))
	require.Len(t, events, 1)
	assert.True(t, events[0].IsFatal)
	assert.Contains(t, events[0].Message, "mlx5_2 disappeared")
	assertForcePublished(t, events)

	runSilent(t, check, 2, "re-asserted once")
}

func TestIBState_NodeRecreated_ReassertsPortDisappearance(t *testing.T) {
	mgr, _, _ := newStateManagerForTest(t, "boot-1")
	node := threeIBCardNode()
	reader := node.reader()
	src := &fakeNodeUID{uid: "uid-1"}

	check := newIBCheck(t, node, reader, mgr, src)
	settle(t, check)

	// A second port on mlx5_0 is first seen healthy, then vanishes while
	// the device stays.
	node.ib["mlx5_0"].ports[2] = stubPort{state: "ACTIVE", physState: "LinkUp", linkLayer: "InfiniBand"}
	_, err := check.Run()
	require.NoError(t, err)

	delete(node.ib["mlx5_0"].ports, 2)

	events, err := check.Run()
	require.NoError(t, err)
	require.Len(t, eventsMentioning(events, "Port mlx5_0 port 2 disappeared"), 1)
	runSilent(t, check, 1, "latched")

	src.uid = "uid-2"

	events, err = check.Run()
	require.NoError(t, err)
	assert.Empty(t, checkScopedClears(events))

	gone := eventsMentioning(events, "Port mlx5_0 port 2 disappeared")
	require.Len(t, gone, 1)
	assert.True(t, gone[0].IsFatal)
	assertForcePublished(t, gone)

	runSilent(t, check, 2, "re-asserted once")
}

func TestEthState_NodeRecreatedAcrossRestart_ReassertsOnce(t *testing.T) {
	mgr, _, _ := newStateManagerForTest(t, "boot-1")
	node := threeCardNode("ACTIVE", "LinkUp")
	reader := node.reader()

	newCheck := func(m *statefile.Manager, uid string) *EthernetStateCheck {
		c := NewEthernetStateCheck("node1", reader, &config.Config{},
			threeCardClassifier(t, reader), pb.ProcessingStrategy_EXECUTE_REMEDIATION, m, m.BootIDChanged())
		c.SetNodeUIDSource(&fakeNodeUID{uid: uid})

		return c
	}

	first := newCheck(mgr, "uid-1")
	settle(t, first)

	node.ib["mlx5_0"].ports[1] = stubPort{state: "DOWN", physState: "Disabled", linkLayer: "Ethernet"}

	events, err := first.Run()
	require.NoError(t, err)
	require.Len(t, unhealthyEvents(events), 2, "port FATAL and card FATAL")
	assertNotForcePublished(t, events)

	same := newCheck(reloadManager(t, mgr), "uid-1")
	runSilent(t, same, 2, "same Node: silent")

	recreated := newCheck(reloadManager(t, mgr), "uid-2")

	events, err = recreated.Run()
	require.NoError(t, err)
	assert.Empty(t, checkScopedClears(events))
	require.Len(t, events, 2)

	port := eventsMentioning(events, "RoCE port mlx5_0 port 1")
	require.Len(t, port, 1)
	assert.True(t, port[0].IsFatal)
	assert.False(t, port[0].IsHealthy)

	card := cardEvents(events, card0)
	require.Len(t, card, 1)
	assert.True(t, card[0].IsFatal)
	assert.False(t, card[0].IsHealthy)
	assertForcePublished(t, events)

	runSilent(t, recreated, 2, "re-asserted once")
}

func TestIBCharDev_NodeRecreated_ReassertsMissingDevice(t *testing.T) {
	t.Parallel()

	mgr, _, _ := newStateManagerForTest(t, "boot-1")

	_, f := singleIBNode(t)
	f.mad = dropKind(f.mad, "umad")
	reader := f.reader()

	src := &fakeNodeUID{uid: "uid-1"}
	check := newCharDevCheckWithManager(t, f, reader, mgr, false)
	check.SetNodeUIDSource(src)

	runQuietPolls(t, check, charDevMissThreshold-1)

	events, err := check.Run()
	require.NoError(t, err)
	require.Len(t, fatalEvents(events), 1)
	assertNotForcePublished(t, events)

	same := newCharDevCheckWithManager(t, f, reader, reloadManager(t, mgr), false)
	same.SetNodeUIDSource(&fakeNodeUID{uid: "uid-1"})
	runQuietPolls(t, same, 2)

	recreated := newCharDevCheckWithManager(t, f, reader, reloadManager(t, mgr), false)
	recreated.SetNodeUIDSource(&fakeNodeUID{uid: "uid-2"})

	events, err = recreated.Run()
	require.NoError(t, err)
	require.Len(t, events, 1)
	assert.True(t, events[0].IsFatal)
	assert.Equal(t, []string{"umad"}, events[0].ErrorCode)
	assertForcePublished(t, events)

	runQuietPolls(t, recreated, 2)

	// The new UID is persisted with the latch.
	flags := reloadManager(t, mgr).MissingCharDevices()
	require.Len(t, flags, 1)

	for _, flag := range flags {
		assert.Equal(t, "uid-2", flag.ReportedNodeUID)
	}
}

// A port whose disappearance is still latched (it came back unhealthy, which
// does not consume the latch) can disappear again on the poll where the Node
// UID changes. Ordinary detection reports it then, so the re-assertion pass
// must not report it a second time.
func TestIBState_NodeRecreated_PortDisappearsAgainReportedOnce(t *testing.T) {
	mgr, _, _ := newStateManagerForTest(t, "boot-1")
	node := threeIBCardNode()
	reader := node.reader()
	src := &fakeNodeUID{uid: "uid-1"}

	check := newIBCheck(t, node, reader, mgr, src)
	settle(t, check)

	node.ib["mlx5_0"].ports[2] = stubPort{state: "ACTIVE", physState: "LinkUp", linkLayer: "InfiniBand"}
	_, err := check.Run()
	require.NoError(t, err)

	delete(node.ib["mlx5_0"].ports, 2)

	events, err := check.Run()
	require.NoError(t, err)
	require.Len(t, eventsMentioning(events, "Port mlx5_0 port 2 disappeared"), 1)
	assertNotForcePublished(t, events)

	node.ib["mlx5_0"].ports[2] = stubPort{state: "DOWN", physState: "Disabled", linkLayer: "InfiniBand"}
	_, err = check.Run()
	require.NoError(t, err)

	delete(node.ib["mlx5_0"].ports, 2)
	src.uid = "uid-2"

	events, err = check.Run()
	require.NoError(t, err)
	gone := eventsMentioning(events, "Port mlx5_0 port 2 disappeared")
	assert.Len(t, gone, 1, "one disappearance FATAL for the port in this poll")
	assertForcePublished(t, gone)

	runSilent(t, check, 2, "reported once")
}

// The same for a device: its disappearance latch survives an unhealthy
// reappearance, and the device can reach the miss threshold again on the
// poll where the Node UID changes.
func TestIBState_NodeRecreated_DeviceDisappearsAgainReportedOnce(t *testing.T) {
	mgr, _, _ := newStateManagerForTest(t, "boot-1")
	node := threeIBCardNode()
	reader := node.reader()
	src := &fakeNodeUID{uid: "uid-1"}

	check := newIBCheck(t, node, reader, mgr, src)
	settle(t, check)

	gone := node.ib["mlx5_2"]
	delete(node.ib, "mlx5_2")

	for range deviceMissThreshold {
		_, err := check.Run()
		require.NoError(t, err)
	}

	gone.ports[1] = stubPort{state: "DOWN", physState: "Disabled", linkLayer: "InfiniBand"}
	node.addIB("mlx5_2", gone)

	_, err := check.Run()
	require.NoError(t, err)

	delete(node.ib, "mlx5_2")

	for range deviceMissThreshold - 1 {
		_, err = check.Run()
		require.NoError(t, err)
	}

	src.uid = "uid-2"

	events, err := check.Run()
	require.NoError(t, err)
	reported := eventsMentioning(events, "mlx5_2 disappeared")
	assert.Len(t, reported, 1, "one disappearance FATAL for the device in this poll")
	assertForcePublished(t, reported)

	runSilent(t, check, 2, "reported once")
}

// The Node is recreated while a latched device is back, and the device then
// goes missing again. The re-assertion pass waits for the miss threshold;
// ordinary detection reports the device then, and its event must carry
// forcePublish: the platform connector's copy can still hold the old fault.
func TestIBState_NodeRecreated_DeviceMissingAgainAtThresholdIsForcePublished(t *testing.T) {
	mgr, _, _ := newStateManagerForTest(t, "boot-1")
	node := threeIBCardNode()
	reader := node.reader()
	src := &fakeNodeUID{uid: "uid-1"}

	check := newIBCheck(t, node, reader, mgr, src)
	settle(t, check)

	gone := node.ib["mlx5_2"]
	delete(node.ib, "mlx5_2")

	var first []*pb.HealthEvent

	for range deviceMissThreshold {
		events, err := check.Run()
		require.NoError(t, err)

		first = append(first, eventsMentioning(events, "mlx5_2 disappeared")...)
	}

	require.Len(t, first, 1)
	assertNotForcePublished(t, first)

	gone.ports[1] = stubPort{state: "DOWN", physState: "Disabled", linkLayer: "InfiniBand"}
	node.addIB("mlx5_2", gone)

	_, err := check.Run()
	require.NoError(t, err)

	src.uid = "uid-2"

	delete(node.ib, "mlx5_2")

	var again []*pb.HealthEvent

	for range deviceMissThreshold {
		events, err := check.Run()
		require.NoError(t, err)

		again = append(again, eventsMentioning(events, "mlx5_2 disappeared")...)
	}

	require.Len(t, again, 1, "reported at the miss threshold")
	assertForcePublished(t, again)

	runSilent(t, check, 2, "reported once")
}

// A latched device that is enumerated again but cannot be read is not
// absent: the poll does not confirm its disappearance, so it waits.
func TestIBState_NodeRecreated_ReenumeratedUnreadableDeviceWaits(t *testing.T) {
	mgr, _, _ := newStateManagerForTest(t, "boot-1")
	node := threeIBCardNode()
	reader := node.reader()
	src := &fakeNodeUID{uid: "uid-1"}

	check := newIBCheck(t, node, reader, mgr, src)
	settle(t, check)

	gone := node.ib["mlx5_2"]
	delete(node.ib, "mlx5_2")

	for range deviceMissThreshold {
		_, err := check.Run()
		require.NoError(t, err)
	}

	gone.attrReadsFail = true
	node.addIB("mlx5_2", gone)

	_, err := check.Run()
	require.NoError(t, err)

	src.uid = "uid-2"

	events, err := check.Run()
	require.NoError(t, err)
	assert.Empty(t, eventsMentioning(events, "mlx5_2 disappeared"), "unreadable, not absent")
}

// A baseline that is owed but cannot run, because a device stays unreadable,
// does not hold back re-reporting a fault on another device: each fault is
// confirmed on its own.
func TestIBState_NodeRecreated_UnreadableDeviceDoesNotBlockOthers(t *testing.T) {
	mgr, _, _ := newStateManagerForTest(t, "boot-1")
	node := threeIBCardNode()
	node.ib["mlx5_2"].attrReadsFail = true
	reader := node.reader()
	src := &fakeNodeUID{uid: "uid-1"}

	check := newIBCheck(t, node, reader, mgr, src)

	for range checks.FirstPollDeferralLimit + 1 {
		events, err := check.Run()
		require.NoError(t, err)
		require.Empty(t, unhealthyEvents(events), "healthy readable devices")
	}

	require.True(t, check.emitHealthyBaselines, "the baseline stays owed while mlx5_2 is unreadable")

	node.ib["mlx5_0"].ports[1] = stubPort{state: "DOWN", physState: "Disabled", linkLayer: "InfiniBand"}

	events, err := check.Run()
	require.NoError(t, err)
	require.Len(t, eventsMentioning(unhealthyEvents(events), "Port mlx5_0 port 1"), 1)

	src.uid = "uid-2"

	events, err = check.Run()
	require.NoError(t, err)
	assert.Empty(t, checkScopedClears(events))

	port := eventsMentioning(events, "Port mlx5_0 port 1")
	require.Len(t, port, 1, "re-reported although mlx5_2 is still unreadable")
	assert.True(t, port[0].IsFatal)

	runSilent(t, check, 2, "re-reported once")
}

// A latched device that came back and is missing again when the Node UID
// changes waits for the miss threshold, like any disappearance, and is then
// reported once.
func TestIBState_NodeRecreated_DeviceMissingAgainWaitsForThreshold(t *testing.T) {
	mgr, _, _ := newStateManagerForTest(t, "boot-1")
	node := threeIBCardNode()
	reader := node.reader()
	src := &fakeNodeUID{uid: "uid-1"}

	check := newIBCheck(t, node, reader, mgr, src)
	settle(t, check)

	gone := node.ib["mlx5_2"]
	delete(node.ib, "mlx5_2")

	for range deviceMissThreshold {
		_, err := check.Run()
		require.NoError(t, err)
	}

	gone.ports[1] = stubPort{state: "DOWN", physState: "Disabled", linkLayer: "InfiniBand"}
	node.addIB("mlx5_2", gone)

	_, err := check.Run()
	require.NoError(t, err)

	delete(node.ib, "mlx5_2")
	src.uid = "uid-2"

	for miss := 1; miss < deviceMissThreshold; miss++ {
		events, err := check.Run()
		require.NoError(t, err)
		assert.Emptyf(t, eventsMentioning(events, "mlx5_2 disappeared"),
			"miss %d of %d: the device is held, not reported", miss, deviceMissThreshold)
	}

	events, err := check.Run()
	require.NoError(t, err)
	assert.Len(t, eventsMentioning(events, "mlx5_2 disappeared"), 1, "reported at the threshold")

	runSilent(t, check, 2, "reported once")
}

// A RoCE port reported DOWN that is now INIT or ARMED is not reported again:
// Ethernet ignores those states. It is reported when it goes DOWN again.
func TestEthState_NodeRecreated_TransientStateNotReasserted(t *testing.T) {
	for _, state := range []string{"INIT", "ARMED"} {
		t.Run(state, func(t *testing.T) {
			mgr, _, _ := newStateManagerForTest(t, "boot-1")
			node := threeCardNode("ACTIVE", "LinkUp")
			reader := node.reader()
			src := &fakeNodeUID{uid: "uid-1"}

			check := NewEthernetStateCheck("node1", reader, &config.Config{},
				threeCardClassifier(t, reader), pb.ProcessingStrategy_EXECUTE_REMEDIATION, mgr, mgr.BootIDChanged())
			check.SetNodeUIDSource(src)
			settle(t, check)

			node.ib["mlx5_0"].ports[1] = stubPort{state: "DOWN", physState: "Disabled", linkLayer: "Ethernet"}

			events, err := check.Run()
			require.NoError(t, err)
			require.Len(t, eventsMentioning(events, "RoCE port mlx5_0 port 1"), 1)

			node.ib["mlx5_0"].ports[1] = stubPort{state: state, physState: "LinkUp", linkLayer: "Ethernet"}
			src.uid = "uid-2"

			for range 2 {
				events, err = check.Run()
				require.NoError(t, err)
				assert.Empty(t, eventsMentioning(events, "RoCE port mlx5_0 port 1"), "%s is not reported", state)
			}

			node.ib["mlx5_0"].ports[1] = stubPort{state: "DOWN", physState: "Disabled", linkLayer: "Ethernet"}

			events, err = check.Run()
			require.NoError(t, err)

			port := eventsMentioning(events, "RoCE port mlx5_0 port 1")
			require.Len(t, port, 1, "DOWN again is reported")
			assert.True(t, port[0].IsFatal)
			assertForcePublished(t, port)

			runSilent(t, check, 2, "reported once")
		})
	}
}

// The same for InfiniBand: INIT and ARMED are non-fatal, so they do not
// confirm a port reported FATAL.
func TestIBState_NodeRecreated_FatalPortNowInitNotReasserted(t *testing.T) {
	mgr, _, _ := newStateManagerForTest(t, "boot-1")
	node := threeIBCardNode()
	reader := node.reader()
	src := &fakeNodeUID{uid: "uid-1"}

	check := newIBCheck(t, node, reader, mgr, src)
	reportPortLoss(t, node, check)

	node.ib["mlx5_0"].ports[1] = stubPort{state: "INIT", physState: "LinkUp", linkLayer: "InfiniBand"}
	src.uid = "uid-2"

	for range 2 {
		events, err := check.Run()
		require.NoError(t, err)
		assert.Empty(t, eventsMentioning(events, "Port mlx5_0 port 1"), "INIT does not confirm a FATAL")
	}

	node.ib["mlx5_0"].ports[1] = stubPort{state: "DOWN", physState: "Disabled", linkLayer: "InfiniBand"}

	events, err := check.Run()
	require.NoError(t, err)

	port := eventsMentioning(events, "Port mlx5_0 port 1")
	require.Len(t, port, 1, "DOWN again is reported once, by the escalation path")
	assert.True(t, port[0].IsFatal)
	assertForcePublished(t, port)

	runSilent(t, check, 2, "reported once")
}

// A port reported FATAL that is now DOWN with Polling still confirms the
// FATAL: the port is DOWN, although Polling alone is not fatal.
func TestIBState_NodeRecreated_FatalPortNowPollingReasserted(t *testing.T) {
	t.Parallel()

	mgr, _, _ := newStateManagerForTest(t, "boot-1")
	node := threeIBCardNode()
	reader := node.reader()
	src := &fakeNodeUID{uid: "uid-1"}

	check := newIBCheck(t, node, reader, mgr, src)
	reportPortLoss(t, node, check)

	node.ib["mlx5_0"].ports[1] = stubPort{state: "DOWN", physState: "Polling", linkLayer: "InfiniBand"}
	runSilent(t, check, 1, "Disabled to Polling while DOWN reports nothing")

	src.uid = "uid-2"

	events, err := check.Run()
	require.NoError(t, err)

	port := eventsMentioning(events, "Port mlx5_0 port 1")
	require.Len(t, port, 1, "DOWN with Polling confirms the FATAL")
	assert.True(t, port[0].IsFatal)
	assert.Equal(t, pb.RecommendedAction_REPLACE_VM, port[0].RecommendedAction)
	assertForcePublished(t, port)

	runSilent(t, check, 2, "reported once")
}

// A port reported non-fatal is reported again, non-fatal, while it stays
// unhealthy.
func TestIBState_NodeRecreated_NonFatalPortReasserted(t *testing.T) {
	t.Parallel()

	mgr, _, _ := newStateManagerForTest(t, "boot-1")
	node := threeIBCardNode()
	reader := node.reader()
	src := &fakeNodeUID{uid: "uid-1"}

	check := newIBCheck(t, node, reader, mgr, src)
	settle(t, check)

	node.ib["mlx5_0"].ports[1] = stubPort{state: "INIT", physState: "LinkUp", linkLayer: "InfiniBand"}

	events, err := check.Run()
	require.NoError(t, err)

	port := eventsMentioning(events, "Port mlx5_0 port 1")
	require.Len(t, port, 1)
	require.False(t, port[0].IsFatal, "INIT is reported non-fatal")

	src.uid = "uid-2"

	events, err = check.Run()
	require.NoError(t, err)

	port = eventsMentioning(events, "Port mlx5_0 port 1")
	require.Len(t, port, 1, "an INIT port reported non-fatal is reported again")
	assert.False(t, port[0].IsFatal)
	assert.False(t, port[0].IsHealthy)
	assert.Equal(t, pb.RecommendedAction_NONE, port[0].RecommendedAction)
	assertForcePublished(t, port)

	runSilent(t, check, 2, "reported once")
}

// A missing character device is re-reported while the baseline is owed
// because another device is unreadable.
func TestIBCharDev_NodeRecreated_UnreadableDeviceDoesNotBlockOthers(t *testing.T) {
	t.Parallel()

	mgr, _, _ := newStateManagerForTest(t, "boot-1")

	node := newStubNode().
		addIB("mlx5_0", singleIBDevice()).
		addIB("mlx5_1", &stubDevice{pciAddress: "0000:48:00.0", numaNode: 0, ports: map[int]stubPort{
			1: {state: "ACTIVE", physState: "LinkUp", linkLayer: "InfiniBand"},
		}})
	mad, verbs := fullCharDevs(node)
	f := &charDevFixture{node: node, mad: mad, verbs: verbs}
	f.mad = dropUmadOf(f.mad, "mlx5_0")
	node.ib["mlx5_1"].attrReadsFail = true
	reader := f.reader()

	src := &fakeNodeUID{uid: "uid-1"}
	check := newCharDevCheckWithManager(t, f, reader, mgr, true)
	check.SetNodeUIDSource(src)

	var fatals []*pb.HealthEvent

	for range charDevMissThreshold + 1 {
		events, err := check.Run()
		require.NoError(t, err)
		fatals = append(fatals, fatalEvents(events)...)
	}

	require.Len(t, fatals, 1, "umad of mlx5_0 reported while mlx5_1 is unreadable")
	require.True(t, check.emitHealthyBaselines, "the baseline stays owed")

	src.uid = "uid-2"

	events, err := check.Run()
	require.NoError(t, err)
	require.Len(t, fatalEvents(events), 1, "re-reported although mlx5_1 is still unreadable")
	assert.Equal(t, []string{"umad"}, events[0].ErrorCode)

	runQuietPolls(t, check, 2)
}

// dropUmadOf removes the umad entries of one device.
func dropUmadOf(entries []madEntry, ibdev string) []madEntry {
	var out []madEntry

	for _, e := range entries {
		if e.ibdev == ibdev && strings.HasPrefix(e.name, "umad") {
			continue
		}

		out = append(out, e)
	}

	return out
}

// disappearanceCase names a disappearance latch and how to create it on a
// running check.
type disappearanceCase struct {
	name  string
	gone  string
	latch func(t *testing.T, node *stubNode, check *InfiniBandStateCheck)
}

var disappearanceCases = []disappearanceCase{
	{name: "device", gone: "mlx5_2 disappeared", latch: latchDeviceDisappearance},
	{name: "port", gone: "Port mlx5_0 port 2 disappeared", latch: latchPortDisappearance},
}

// latchDeviceDisappearance removes mlx5_2 until its disappearance is reported.
func latchDeviceDisappearance(t *testing.T, node *stubNode, check *InfiniBandStateCheck) {
	t.Helper()

	delete(node.ib, "mlx5_2")

	var gone []*pb.HealthEvent

	for range deviceMissThreshold {
		events, err := check.Run()
		require.NoError(t, err)

		gone = append(gone, eventsMentioning(events, "mlx5_2 disappeared")...)
	}

	require.Len(t, gone, 1)
}

// latchPortDisappearance adds a second port to mlx5_0, then removes it until
// its disappearance is reported.
func latchPortDisappearance(t *testing.T, node *stubNode, check *InfiniBandStateCheck) {
	t.Helper()

	node.ib["mlx5_0"].ports[2] = stubPort{state: "ACTIVE", physState: "LinkUp", linkLayer: "InfiniBand"}
	_, err := check.Run()
	require.NoError(t, err)

	delete(node.ib["mlx5_0"].ports, 2)

	events, err := check.Run()
	require.NoError(t, err)
	require.Len(t, eventsMentioning(events, "Port mlx5_0 port 2 disappeared"), 1)
}

// A reboot that also recreates the Node, with a device unreadable so that
// the baseline stays owed: a disappearance latched in the previous boot is
// not reported again. The baseline drops such a latch, because device names
// can change across a reboot, and the re-report must not assert more than
// the baseline would.
func TestIBState_NodeRecreatedAfterReboot_PreviousBootDisappearanceNotReasserted(t *testing.T) {
	for _, tc := range disappearanceCases {
		t.Run(tc.name, func(t *testing.T) {
			mgr, _, _ := newStateManagerForTest(t, "boot-1")
			node := threeIBCardNode()
			reader := node.reader()

			before := newIBCheck(t, node, reader, mgr, &fakeNodeUID{uid: "uid-1"})
			settle(t, before)
			tc.latch(t, node, before)

			node.ib["mlx5_1"].attrReadsFail = true
			after := newIBCheck(t, node, reader, rebootManager(t, mgr, "boot-2"), &fakeNodeUID{uid: "uid-2"})

			for range checks.FirstPollDeferralLimit + 1 {
				events, err := after.Run()
				require.NoError(t, err)
				assert.Empty(t, eventsMentioning(events, tc.gone), "a latch from the previous boot is not re-reported")
			}

			require.True(t, after.emitHealthyBaselines, "the baseline stays owed while mlx5_1 is unreadable")

			node.ib["mlx5_1"].attrReadsFail = false

			events, err := after.Run()
			require.NoError(t, err)
			require.NotEmpty(t, checkScopedClears(events), "the baseline runs")
			assert.Empty(t, eventsMentioning(events, tc.gone), "the baseline drops the latch too")
		})
	}
}

// While the baseline is owed, a disappearance latched in this boot is still
// reported again to a recreated Node, also from a restarted pod: its
// provenance is persisted.
func TestIBState_NodeRecreated_ThisBootDisappearanceReassertedWhileBaselineOwed(t *testing.T) {
	for _, tc := range disappearanceCases {
		t.Run(tc.name, func(t *testing.T) {
			mgr, _, _ := newStateManagerForTest(t, "boot-1")
			node := threeIBCardNode()
			node.ib["mlx5_1"].attrReadsFail = true
			reader := node.reader()

			check := newIBCheck(t, node, reader, mgr, &fakeNodeUID{uid: "uid-1"})

			for range checks.FirstPollDeferralLimit + 1 {
				events, err := check.Run()
				require.NoError(t, err)
				require.Empty(t, unhealthyEvents(events), "healthy readable devices")
			}

			require.True(t, check.emitHealthyBaselines, "the baseline stays owed while mlx5_1 is unreadable")
			tc.latch(t, node, check)

			restarted := newIBCheck(t, node, reader, reloadManager(t, mgr), &fakeNodeUID{uid: "uid-2"})

			var gone []*pb.HealthEvent

			for range checks.FirstPollDeferralLimit + 1 {
				events, err := restarted.Run()
				require.NoError(t, err)
				assert.Empty(t, checkScopedClears(events), "the baseline is still owed")

				gone = append(gone, eventsMentioning(events, tc.gone)...)
			}

			require.Len(t, gone, 1, "re-reported once")
			assert.True(t, gone[0].IsFatal)
			assertForcePublished(t, gone)
		})
	}
}

// stagedCheck is a state check that the test drives one poll at a time.
type stagedCheck interface {
	Run() ([]*pb.HealthEvent, error)
	Prepare() ([]*pb.HealthEvent, error)
	Commit()
	Discard()
}

// A recovery poll that is discarded keeps the device latch and its this-boot
// marker together, so the disappearance is still reported to a recreated
// Node when the device is missing again.
func TestState_NodeRecreated_DiscardedRecoveryKeepsDisappearanceReplay(t *testing.T) {
	cases := []struct {
		name     string
		node     func() *stubNode
		newCheck func(t *testing.T, reader sysfs.Reader, mgr *statefile.Manager, src *fakeNodeUID) stagedCheck
	}{
		{
			name: "InfiniBand",
			node: threeIBCardNode,
			newCheck: func(t *testing.T, reader sysfs.Reader, mgr *statefile.Manager, src *fakeNodeUID) stagedCheck {
				return newIBCheck(t, nil, reader, mgr, src)
			},
		},
		{
			name: "Ethernet",
			node: func() *stubNode { return threeCardNode("ACTIVE", "LinkUp") },
			newCheck: func(t *testing.T, reader sysfs.Reader, mgr *statefile.Manager, src *fakeNodeUID) stagedCheck {
				c := NewEthernetStateCheck("node1", reader, &config.Config{},
					threeCardClassifier(t, reader), pb.ProcessingStrategy_EXECUTE_REMEDIATION, mgr, mgr.BootIDChanged())
				c.SetNodeUIDSource(src)

				return c
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mgr, _, _ := newStateManagerForTest(t, "boot-1")
			node := tc.node()
			src := &fakeNodeUID{uid: "uid-1"}

			check := tc.newCheck(t, node.reader(), mgr, src)
			settle(t, check)

			gone := node.ib["mlx5_2"]
			delete(node.ib, "mlx5_2")

			var reported []*pb.HealthEvent

			for range deviceMissThreshold {
				events, err := check.Run()
				require.NoError(t, err)

				reported = append(reported, eventsMentioning(events, "mlx5_2 disappeared")...)
			}

			require.Len(t, reported, 1)

			node.addIB("mlx5_2", gone)

			events, err := check.Prepare()
			require.NoError(t, err)
			require.NotEmpty(t, healthyFor(events, "mlx5_2"), "the recovery of mlx5_2")
			check.Discard()

			delete(node.ib, "mlx5_2")
			src.uid = "uid-2"

			events, err = check.Run()
			require.NoError(t, err)

			again := eventsMentioning(events, "mlx5_2 disappeared")
			require.Len(t, again, 1, "the discarded recovery did not release the fault")
			assert.True(t, again[0].IsFatal)
			assertForcePublished(t, again)

			runSilent(t, check, 2, "reported once")
		})
	}
}

// The peer vote does not run while any device is unreadable, so a card
// anomaly waits for a complete poll even when its own card is readable. A
// port fault on a readable device does not wait.
func TestIBState_NodeRecreated_CardAnomalyWaitsWhileAnyDeviceUnreadable(t *testing.T) {
	mgr, _, _ := newStateManagerForTest(t, "boot-1")
	node := threeIBCardNode()
	reader := node.reader()
	src := &fakeNodeUID{uid: "uid-1"}

	check := newIBCheck(t, node, reader, mgr, src)
	reportPortLoss(t, node, check)

	node.ib["mlx5_2"].attrReadsFail = true
	src.uid = "uid-2"

	events, err := check.Run()
	require.NoError(t, err)
	require.Len(t, eventsMentioning(events, "Port mlx5_0 port 1"), 1, "the port on readable mlx5_0 is reported again")
	assert.Empty(t, cardEvents(events, card0), "no peer vote while mlx5_2 is unreadable")

	node.ib["mlx5_2"].attrReadsFail = false

	events, err = check.Run()
	require.NoError(t, err)
	assert.Empty(t, checkScopedClears(events))
	require.Len(t, events, 1, "only the card anomaly is still owed")

	card := cardEvents(events, card0)
	require.Len(t, card, 1)
	assert.True(t, card[0].IsFatal)
	assertForcePublished(t, card)

	runSilent(t, check, 2, "each fault reported again once")
}
