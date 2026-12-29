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
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/checks"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/config"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/sysfs"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/topology"
)

const (
	rate800 = "800 Gb/sec (4X XDR)"
	rate200 = "200 Gb/sec (4X HDR)"
	smLID16 = "0x16"
)

// pkeyPort is the partition-related sysfs content of one port.
type pkeyPort struct {
	rate     string
	smLID    string
	pkeys    []string // non-empty table entries, in index order
	unusable bool     // the pkeys directory listing fails
}

// partitionFixture layers rate, sm_lid and pkeys/* on top of a stubNode.
// Every device has a single port 1; ports holds the per-device content and
// is read live, so a test can change it between reads.
type partitionFixture struct {
	node  *stubNode
	ports map[string]*pkeyPort
	now   time.Time
}

// newRailFixture builds a node with n compute rails (mlx5_0..mlx5_<n-1>), all
// ACTIVE at 800G behind one SM, each a full member of partition 0x1100 and a
// limited member of the default partition.
func newRailFixture(n int) *partitionFixture {
	f := &partitionFixture{
		node:  newStubNode(),
		ports: make(map[string]*pkeyPort),
		now:   time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC),
	}

	for i := range n {
		f.addPort(fmt.Sprintf("mlx5_%d", i), &pkeyPort{
			rate: rate800, smLID: smLID16, pkeys: []string{"0x9100", "0x7fff"},
		})
	}

	return f
}

func (f *partitionFixture) addPort(device string, p *pkeyPort) {
	f.node.addIB(device, &stubDevice{
		pciAddress: fmt.Sprintf("0000:%02x:00.0", 0x40+len(f.ports)),
		ports: map[int]stubPort{
			1: {state: "ACTIVE", physState: "LinkUp", linkLayer: "InfiniBand"},
		},
	})
	f.ports[device] = p
}

func (f *partitionFixture) setState(device, state string) {
	f.node.ib[device].ports[1] = stubPort{state: state, physState: "LinkUp", linkLayer: "InfiniBand"}
}

func (f *partitionFixture) reader() *sysfs.MockReader {
	m := f.node.reader()
	origList := m.ListDirsFunc

	m.ListDirsFunc = func(path string) ([]string, error) {
		if dev, ok := f.portFile(path, "pkeys"); ok {
			p := f.ports[dev]
			if p.unusable {
				return nil, fmt.Errorf("list %s: %w", path, os.ErrPermission)
			}

			// The kernel lists every table slot; unused ones read 0x0000.
			names := make([]string, 0, len(p.pkeys)+2)
			for i := range len(p.pkeys) + 2 {
				names = append(names, strconv.Itoa(i))
			}

			return names, nil
		}

		return origList(path)
	}

	m.ReadFileFunc = f.readFile

	return m
}

func (f *partitionFixture) readFile(path string) (string, error) {
	if dev, ok := f.portFile(path, "rate"); ok {
		return f.ports[dev].rate + "\n", nil
	}

	if dev, ok := f.portFile(path, "sm_lid"); ok {
		return f.ports[dev].smLID, nil
	}

	dir, idx := filepath.Split(path)
	if dev, ok := f.portFile(filepath.Clean(dir), "pkeys"); ok {
		i, err := strconv.Atoi(idx)
		if err != nil {
			return "", err
		}

		if i < len(f.ports[dev].pkeys) {
			return f.ports[dev].pkeys[i], nil
		}

		return "0x0000", nil
	}

	return "", fmt.Errorf("unexpected read %s", path)
}

// portFile matches /sys/class/infiniband/<dev>/ports/1/<name> for a device
// the fixture knows.
func (f *partitionFixture) portFile(path, name string) (string, bool) {
	rest, ok := strings.CutPrefix(path, "/sys/class/infiniband/")
	if !ok {
		return "", false
	}

	dev, tail, ok := strings.Cut(rest, "/")
	if !ok || tail != "ports/1/"+name {
		return "", false
	}

	_, known := f.ports[dev]

	return dev, known
}

func (f *partitionFixture) check(t *testing.T) *InfiniBandPartitionCheck {
	t.Helper()

	compute := make([]string, 0, len(f.ports))
	for dev := range f.ports {
		compute = append(compute, dev)
	}

	return f.checkWith(t, &config.Config{}, compute)
}

// checkWith builds the check with GPU metadata that places only the compute
// devices next to a GPU (PIX); every other device is classified from its NUMA
// node alone.
func (f *partitionFixture) checkWith(t *testing.T, cfg *config.Config, compute []string) *InfiniBandPartitionCheck {
	t.Helper()

	reader := f.reader()
	topo := make(map[string][]string, len(compute))

	for _, dev := range compute {
		topo[dev] = []string{"PIX"}
	}

	classifier := buildClassifier(t, reader, []string{"0000:0f:00.0"}, topo)
	c := NewInfiniBandPartitionCheck("node1", reader, cfg, classifier, pb.ProcessingStrategy_EXECUTE_REMEDIATION)
	c.now = func() time.Time { return f.now }

	return c
}

// read advances the clock by one read interval and runs the check.
func (f *partitionFixture) read(t *testing.T, c *InfiniBandPartitionCheck) []*pb.HealthEvent {
	t.Helper()

	f.now = f.now.Add(partitionReadInterval)

	events, err := c.Run()
	require.NoError(t, err)

	return events
}

func requirePartitionEvent(t *testing.T, events []*pb.HealthEvent, device string, healthy bool) *pb.HealthEvent {
	t.Helper()

	require.Len(t, events, 1)

	evt := events[0]
	assert.Equal(t, checks.InfiniBandPartitionCheckName, evt.CheckName)
	assert.Equal(t, healthy, evt.IsHealthy)
	assert.False(t, evt.IsFatal)
	assert.Equal(t, pb.RecommendedAction_NONE, evt.RecommendedAction)
	assert.Equal(t, []string{partitionErrorCode}, evt.ErrorCode)
	assert.Equal(t, checks.PortEntities(device, 1), evt.EntitiesImpacted)

	return evt
}

// The reported case: one of eight rails is missing from partition 0x1100, and
// a 200G port the classifier also puts in the compute role carries a
// different table by design.
func TestPartitionCheck_RailMissingFromPartition(t *testing.T) {
	f := newRailFixture(8)
	f.ports["mlx5_5"].pkeys = []string{"0x7fff"}
	f.addPort("mlx5_8", &pkeyPort{rate: rate200, smLID: "0x3", pkeys: []string{"0xffff", "0x1000"}})

	c := f.check(t)

	assert.Empty(t, f.read(t, c), "first read is a candidate, not yet confirmed")

	evt := requirePartitionEvent(t, f.read(t, c), "mlx5_5", false)
	assert.Equal(t, "Device mlx5_5 port 1: not a full member of InfiniBand partition 0x1100 "+
		"(absent from its P_Key table; full member on 7 of the 8 ports in its peer group). "+
		"Partition membership is set by the subnet manager.", evt.Message)

	assert.Empty(t, f.read(t, c), "an unchanged finding is reported once")

	f.ports["mlx5_5"].pkeys = []string{"0x9100", "0x7fff"}

	evt = requirePartitionEvent(t, f.read(t, c), "mlx5_5", true)
	assert.Contains(t, evt.Message, "0x1100")

	assert.Empty(t, f.read(t, c))
}

func TestPartitionCheck_LimitedMemberIsReported(t *testing.T) {
	f := newRailFixture(4)
	f.ports["mlx5_2"].pkeys = []string{"0x1100", "0x7fff"}

	c := f.check(t)
	f.read(t, c)

	evt := requirePartitionEvent(t, f.read(t, c), "mlx5_2", false)
	assert.Contains(t, evt.Message, "0x1100 (limited member only; full member on 3 of the 4 ports")
}

func TestPartitionCheck_HealthyRailsAreSilent(t *testing.T) {
	f := newRailFixture(8)
	c := f.check(t)

	for range 3 {
		assert.Empty(t, f.read(t, c))
	}
}

func TestPartitionCheck_NoMajorityIsSilent(t *testing.T) {
	f := newRailFixture(8)
	for i := range 4 {
		f.ports[fmt.Sprintf("mlx5_%d", i)].pkeys = []string{"0x7fff"}
	}

	c := f.check(t)

	for range 3 {
		assert.Empty(t, f.read(t, c), "4 of 8 is not a majority")
	}
}

func TestPartitionCheck_PeerGroupsSplitByRateAndSMLID(t *testing.T) {
	f := newRailFixture(3)
	// Three ports behind another SM, in another partition: their own group.
	for i := 3; i < 6; i++ {
		f.addPort(fmt.Sprintf("mlx5_%d", i), &pkeyPort{rate: rate800, smLID: "0x20", pkeys: []string{"0x8a00"}})
	}
	// Three ports at another rate without 0x1100: their own group.
	for i := 6; i < 9; i++ {
		f.addPort(fmt.Sprintf("mlx5_%d", i), &pkeyPort{rate: rate200, smLID: smLID16, pkeys: []string{"0xffff"}})
	}

	c := f.check(t)

	for range 3 {
		assert.Empty(t, f.read(t, c))
	}
}

func TestPartitionCheck_GroupOfTwoIsNotCompared(t *testing.T) {
	f := newRailFixture(2)
	f.ports["mlx5_1"].pkeys = []string{"0x7fff"}

	c := f.check(t)

	for range 3 {
		assert.Empty(t, f.read(t, c))
	}
}

func TestPartitionCheck_ReadsOncePerInterval(t *testing.T) {
	f := newRailFixture(4)
	f.ports["mlx5_3"].pkeys = []string{"0x7fff"}

	c := f.check(t)
	assert.Empty(t, f.read(t, c))

	// State polls inside the interval do not read, so they cannot confirm.
	for range 5 {
		f.now = f.now.Add(partitionReadInterval / 10)

		events, err := c.Run()
		require.NoError(t, err)
		assert.Empty(t, events)
	}

	f.now = f.now.Add(partitionReadInterval / 2)

	events, err := c.Run()
	require.NoError(t, err)
	requirePartitionEvent(t, events, "mlx5_3", false)
}

func TestPartitionCheck_ChangedFindingRestartsConfirmation(t *testing.T) {
	f := newRailFixture(4)
	f.ports["mlx5_3"].pkeys = []string{"0x7fff"}

	c := f.check(t)
	assert.Empty(t, f.read(t, c))

	f.ports["mlx5_3"].pkeys = []string{"0x1100", "0x7fff"}
	assert.Empty(t, f.read(t, c), "absent → limited is a new candidate")

	evt := requirePartitionEvent(t, f.read(t, c), "mlx5_3", false)
	assert.Contains(t, evt.Message, "limited member only")

	f.ports["mlx5_3"].pkeys = []string{"0x7fff"}
	assert.Empty(t, f.read(t, c), "limited → absent is confirmed again before it is reported")

	evt = requirePartitionEvent(t, f.read(t, c), "mlx5_3", false)
	assert.Contains(t, evt.Message, "absent from its P_Key table")
}

func TestPartitionCheck_PeerCountChangeDoesNotReReport(t *testing.T) {
	f := newRailFixture(4)
	f.ports["mlx5_3"].pkeys = []string{"0x7fff"}

	c := f.check(t)
	f.read(t, c)
	requirePartitionEvent(t, f.read(t, c), "mlx5_3", false)

	f.addPort("mlx5_4", &pkeyPort{rate: rate800, smLID: smLID16, pkeys: []string{"0x9100", "0x7fff"}})

	assert.Empty(t, f.read(t, c), "4 of 5 instead of 3 of 4 is the same finding")
}

func TestPartitionCheck_UnreadablePortHoldsTheRead(t *testing.T) {
	f := newRailFixture(4)
	f.ports["mlx5_3"].pkeys = []string{"0x7fff"}

	c := f.check(t)
	f.read(t, c)

	f.ports["mlx5_0"].unusable = true
	assert.Empty(t, f.read(t, c), "a held read neither confirms nor clears")

	// A held read still counts as a read: the next state poll waits for the
	// interval instead of rescanning every table.
	f.ports["mlx5_0"].unusable = false

	events, err := c.Run()
	require.NoError(t, err)
	assert.Empty(t, events)

	// The candidate from before the held read survived it.
	requirePartitionEvent(t, f.read(t, c), "mlx5_3", false)
}

func TestPartitionCheck_InvalidPkeyHoldsTheRead(t *testing.T) {
	f := newRailFixture(4)
	f.ports["mlx5_3"].pkeys = []string{"0x7fff"}
	f.ports["mlx5_1"].pkeys = []string{"garbage"}

	c := f.check(t)

	for range 3 {
		assert.Empty(t, f.read(t, c))
	}
}

func TestPartitionCheck_PortLeavingScopeHoldsFinding(t *testing.T) {
	f := newRailFixture(4)
	f.ports["mlx5_3"].pkeys = []string{"0x7fff"}

	c := f.check(t)
	f.read(t, c)
	requirePartitionEvent(t, f.read(t, c), "mlx5_3", false)

	// The port goes DOWN (InfiniBandStateCheck reports that) and the subnet
	// manager is fixed meanwhile. A port that is not compared is not
	// recovered.
	f.setState("mlx5_3", "DOWN")
	f.ports["mlx5_3"].pkeys = []string{"0x9100", "0x7fff"}
	assert.Empty(t, f.read(t, c))

	f.setState("mlx5_3", "ACTIVE")
	requirePartitionEvent(t, f.read(t, c), "mlx5_3", true)
}

func TestPartitionCheck_ShrunkPeerGroupHoldsFinding(t *testing.T) {
	f := newRailFixture(4)
	f.ports["mlx5_3"].pkeys = []string{"0x7fff"}

	c := f.check(t)
	f.read(t, c)
	requirePartitionEvent(t, f.read(t, c), "mlx5_3", false)

	// Two peers go DOWN. The two ports left disagree, but neither is outvoted,
	// so the group is not compared and the finding is not recovered.
	f.setState("mlx5_0", "DOWN")
	f.setState("mlx5_1", "DOWN")
	assert.Empty(t, f.read(t, c))
	assert.Empty(t, f.read(t, c))

	f.setState("mlx5_0", "ACTIVE")
	f.setState("mlx5_1", "ACTIVE")
	assert.Empty(t, f.read(t, c), "still missing: the finding was held, not re-reported")
}

// A device pinned by the inclusion override is in scope whatever its role,
// but with GPU metadata loaded its role keeps it out of the compute rails'
// peer group.
func TestPartitionCheck_PinnedDeviceOfAnotherRoleIsNotARailPeer(t *testing.T) {
	f := newRailFixture(4)
	f.ports["mlx5_3"].pkeys = []string{"0x7fff"}

	c := f.checkWith(t, &config.Config{NicInclusionRegexOverride: "mlx5_.*"}, []string{"mlx5_0", "mlx5_1", "mlx5_2"})

	for range 3 {
		assert.Empty(t, f.read(t, c))
	}
}

func TestPartitionCheck_LostMajorityDoesNotRecover(t *testing.T) {
	f := newRailFixture(4)
	f.ports["mlx5_3"].pkeys = []string{"0x7fff"}

	c := f.check(t)
	f.read(t, c)
	requirePartitionEvent(t, f.read(t, c), "mlx5_3", false)

	// A holder leaves the partition: 2 of 4 is no longer a majority, but
	// mlx5_3 is still not a member, so its finding stays.
	f.ports["mlx5_0"].pkeys = []string{"0x7fff"}
	assert.Empty(t, f.read(t, c))
	assert.Empty(t, f.read(t, c))

	f.ports["mlx5_0"].pkeys = []string{"0x9100", "0x7fff"}
	assert.Empty(t, f.read(t, c), "majority back, same finding")

	f.ports["mlx5_3"].pkeys = []string{"0x9100", "0x7fff"}
	requirePartitionEvent(t, f.read(t, c), "mlx5_3", true)
}

func TestPartitionCheck_CarriedPartitionTracksMembership(t *testing.T) {
	f := newRailFixture(4)
	f.ports["mlx5_3"].pkeys = []string{"0x7fff"}

	c := f.check(t)
	f.read(t, c)
	requirePartitionEvent(t, f.read(t, c), "mlx5_3", false)

	// Without a majority, the reported partition is carried. When the port
	// becomes a limited member, that is a changed finding, reported once
	// confirmed with the peer counts it was first reported with.
	f.ports["mlx5_0"].pkeys = []string{"0x7fff"}
	f.ports["mlx5_3"].pkeys = []string{"0x1100", "0x7fff"}
	assert.Empty(t, f.read(t, c))

	evt := requirePartitionEvent(t, f.read(t, c), "mlx5_3", false)
	assert.Contains(t, evt.Message, "0x1100 (limited member only; full member on 3 of the 4 ports")
}

func TestPartitionCheck_DiscardedReadDoesNotAdvance(t *testing.T) {
	f := newRailFixture(4)
	f.ports["mlx5_3"].pkeys = []string{"0x7fff"}

	c := f.check(t)
	f.read(t, c)

	f.now = f.now.Add(partitionReadInterval)

	events, err := c.Prepare()
	require.NoError(t, err)
	requirePartitionEvent(t, events, "mlx5_3", false)

	// Publication failed: the next poll must produce the same event rather
	// than treat the finding as reported.
	c.Discard()

	events, err = c.Prepare()
	require.NoError(t, err)
	requirePartitionEvent(t, events, "mlx5_3", false)
	c.Commit()

	assert.Empty(t, f.read(t, c))
}

// buildPartitionSysfs writes, on a real temp filesystem, four InfiniBand
// rails with a full 128-slot P_Key table each, as mlx5 exposes it: the used
// slots first, every other slot 0x0000. Rail mlx5_3 is a limited member of
// the default partition only, as on the node in the report.
func buildPartitionSysfs(t *testing.T) (ibBase, netBase string) {
	t.Helper()

	root := t.TempDir()
	ibBase = filepath.Join(root, "infiniband")
	netBase = filepath.Join(root, "net")

	for i := range 4 {
		dev := fmt.Sprintf("mlx5_%d", i)
		port := filepath.Join(ibBase, dev, "ports", "1")

		writeFile(t, filepath.Join(ibBase, dev, "device", "vendor"), "0x15b3\n")
		writeFile(t, filepath.Join(port, "state"), "4: ACTIVE\n")
		writeFile(t, filepath.Join(port, "phys_state"), "5: LinkUp\n")
		writeFile(t, filepath.Join(port, "link_layer"), "InfiniBand\n")
		writeFile(t, filepath.Join(port, "rate"), rate800+"\n")
		writeFile(t, filepath.Join(port, "sm_lid"), smLID16+"\n")

		used := []string{"0x9100", "0x7fff"}
		if dev == "mlx5_3" {
			used = []string{"0x7fff"}
		}

		for slot := range 128 {
			value := "0x0000"
			if slot < len(used) {
				value = used[slot]
			}

			writeFile(t, filepath.Join(port, "pkeys", strconv.Itoa(slot)), value+"\n")
		}
	}

	require.NoError(t, os.MkdirAll(netBase, 0o755))

	return ibBase, netBase
}

// TestPartitionCheck_RealFilesystem drives the check through the production
// sysfs.Reader. The inclusion override keeps the classifier out of it, which
// also covers pinned devices being in scope without a role.
func TestPartitionCheck_RealFilesystem(t *testing.T) {
	t.Parallel()

	ibBase, netBase := buildPartitionSysfs(t)
	reader := sysfs.NewReader(ibBase, netBase)
	cfg := &config.Config{NicInclusionRegexOverride: "mlx5_.*"}
	classifier := topology.NewOverrideClassifier(reader)

	now := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	c := NewInfiniBandPartitionCheck("node1", reader, cfg, classifier, pb.ProcessingStrategy_EXECUTE_REMEDIATION)
	c.now = func() time.Time { return now }

	run := func() []*pb.HealthEvent {
		now = now.Add(partitionReadInterval)

		events, err := c.Run()
		require.NoError(t, err)

		return events
	}

	assert.Empty(t, run())

	evt := requirePartitionEvent(t, run(), "mlx5_3", false)
	assert.Contains(t, evt.Message, "0x1100 (absent from its P_Key table; full member on 3 of the 4 ports")

	// The subnet manager adds the port to the partition.
	writeFile(t, filepath.Join(ibBase, "mlx5_3", "ports", "1", "pkeys", "0"), "0x9100\n")
	writeFile(t, filepath.Join(ibBase, "mlx5_3", "ports", "1", "pkeys", "1"), "0x7fff\n")

	requirePartitionEvent(t, run(), "mlx5_3", true)
}
