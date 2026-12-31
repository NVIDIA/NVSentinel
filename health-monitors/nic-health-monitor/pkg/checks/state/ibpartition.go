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
	"log/slog"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/checks"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/config"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/discovery"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/metrics"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/sysfs"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/topology"
)

const (
	// partitionReadInterval is how often the P_Key tables are read. The
	// state loop calls the check every statePollingInterval (1s by
	// default), but a port's P_Key table is written by the subnet manager
	// and changes only when the partition configuration does, while a full
	// read costs one file per table entry (128 per port on mlx5).
	partitionReadInterval = time.Minute

	// partitionConfirmReads is how many consecutive reads must show the
	// same missing membership before it is reported, so a partition update
	// that the subnet manager is still pushing to the ports is not reported.
	partitionConfirmReads = 2

	// partitionMinPeers is the smallest peer group the check compares. A
	// group of two can never produce a finding (neither port is outvoted), so
	// comparing it could only report a recovery, and a reported port whose
	// peers went DOWN would then recover without its membership being fixed.
	// Its finding is held instead.
	partitionMinPeers = 3

	// pkeyFullMember is the membership bit of a P_Key; the low 15 bits are
	// the partition. Partition 0 is invalid and marks an unused entry.
	pkeyFullMember = 0x8000
	pkeyPartition  = 0x7fff

	// partitionErrorCode scopes this check's events downstream.
	partitionErrorCode = "PartitionMembershipMissing"
)

// pkeyTable is the membership a port holds per partition: true for full
// membership, false for limited.
type pkeyTable map[uint16]bool

// portID identifies a port across reads.
type portID struct {
	device string
	port   int
}

// partitionPort is one ACTIVE InfiniBand port the check evaluates.
type partitionPort struct {
	id    portID
	peer  peerKey
	pkeys pkeyTable
}

// peerKey groups ports that are expected to share their partition
// membership: same role, same link rate, same subnet manager. Rate and SM
// LID keep apart a port the classifier puts in the compute role but that
// belongs to another fabric or another speed class, whose P_Key table
// legitimately differs. Role keeps a device pinned by the inclusion override
// apart from the compute rails when the classifier has GPU metadata and
// places it in another role.
type peerKey struct {
	role  topology.Role
	rate  string
	smLID string
}

// missingPartition is one partition that a majority of a port's peers hold
// as full members and the port does not.
type missingPartition struct {
	partition uint16
	limited   bool // the port holds it, but only as a limited member
	holders   int
	peers     int
}

// partitionFinding is the sorted set of partitions a port is missing.
type partitionFinding []missingPartition

// identity renders the finding without the peer counts, so a change in how
// many peers hold a partition does not re-report an unchanged finding.
func (f partitionFinding) identity() string {
	parts := make([]string, 0, len(f))
	for _, m := range f {
		parts = append(parts, fmt.Sprintf("0x%04x:%t", m.partition, m.limited))
	}

	return strings.Join(parts, ",")
}

// partitionCandidate is a finding seen but not yet confirmed.
type partitionCandidate struct {
	identity string
	reads    int
}

// InfiniBandPartitionCheck reports an ACTIVE InfiniBand compute port that is
// not a full member of a partition which the majority of its peer ports hold
// as full members. The subnet manager writes each port's P_Key table; a port
// left out of a partition stays ACTIVE/LinkUp at full rate and passes every
// other check, yet cannot exchange traffic with that partition's members, and
// the counters show only timeouts on every rail once traffic flows.
//
// The check reads /sys/class/infiniband/<dev>/ports/<port>/pkeys/* and needs
// no MAD access. It cannot know the intended partition layout, so it never
// asserts one: it compares each port only with its peers on the same node
// (compute role, same link rate, same SM LID). The event is non-fatal and
// recommends no action, because per-port partitioning can be intentional and
// the fix belongs on the subnet manager, not the node.
//
// State is in memory only. After a pod restart a finding that still holds is
// reported again once confirmed; a finding that cleared while the pod was
// down emits no recovery, which leaves only the non-fatal Kubernetes Event to
// expire.
type InfiniBandPartitionCheck struct {
	nodeName           string
	reader             sysfs.Reader
	cfg                *config.Config
	classifier         *topology.Classifier
	processingStrategy pb.ProcessingStrategy
	now                func() time.Time

	lastRead   time.Time
	reported   map[portID]partitionFinding
	candidates map[portID]partitionCandidate

	// heldWarned suppresses the held-read warning after its first emission;
	// it resets when a complete read succeeds.
	heldWarned bool

	pending *partitionPollCommit
}

// partitionPollCommit stages a prepared read until Commit installs it.
type partitionPollCommit struct {
	readAt     time.Time
	reported   map[portID]partitionFinding
	candidates map[portID]partitionCandidate
}

var _ checks.TransactionalCheck = (*InfiniBandPartitionCheck)(nil)

// NewInfiniBandPartitionCheck wires the dependencies for the check.
func NewInfiniBandPartitionCheck(
	nodeName string,
	reader sysfs.Reader,
	cfg *config.Config,
	classifier *topology.Classifier,
	processingStrategy pb.ProcessingStrategy,
) *InfiniBandPartitionCheck {
	return &InfiniBandPartitionCheck{
		nodeName:           nodeName,
		reader:             reader,
		cfg:                cfg,
		classifier:         classifier,
		processingStrategy: processingStrategy,
		now:                time.Now,
		reported:           make(map[portID]partitionFinding),
		candidates:         make(map[portID]partitionCandidate),
	}
}

// Name returns the check identifier used by the orchestrator and in events.
func (c *InfiniBandPartitionCheck) Name() string { return checks.InfiniBandPartitionCheckName }

// Run executes and commits one poll for direct callers.
func (c *InfiniBandPartitionCheck) Run() ([]*pb.HealthEvent, error) {
	events, err := c.Prepare()
	if err != nil {
		return nil, err
	}

	c.Commit()

	return events, nil
}

// Prepare reads the P_Key tables when partitionReadInterval has passed since
// the last committed read, and stages the resulting state.
func (c *InfiniBandPartitionCheck) Prepare() ([]*pb.HealthEvent, error) {
	c.Discard()

	now := c.now()
	if !c.lastRead.IsZero() && now.Sub(c.lastRead) < partitionReadInterval {
		return nil, nil
	}

	ports, complete, err := c.collectPorts()
	if err != nil {
		return nil, err
	}

	if !complete {
		// A device or port could not be read. Comparing the rest would shrink
		// a peer group and could tip its majority, so this read changes no
		// finding or candidate. It still counts as a read, so a device that
		// stays unreadable is retried once per interval, not on every poll.
		if !c.heldWarned {
			c.heldWarned = true

			slog.Warn("Holding InfiniBand partition read: a device or port could not be read",
				"check", c.Name(), "node", c.nodeName)
		}

		c.pending = &partitionPollCommit{readAt: now, reported: c.reported, candidates: c.candidates}

		return nil, nil
	}

	c.heldWarned = false

	findings, evaluated := evaluatePartitions(ports)
	events, reported, candidates := c.transition(findings, evaluated)
	c.pending = &partitionPollCommit{readAt: now, reported: reported, candidates: candidates}

	return events, nil
}

// Commit installs the most recently prepared read.
func (c *InfiniBandPartitionCheck) Commit() {
	if c.pending == nil {
		return
	}

	c.lastRead = c.pending.readAt
	c.reported = c.pending.reported
	c.candidates = c.pending.candidates
	c.pending = nil
}

// Discard abandons a prepared read after check or publication failure.
func (c *InfiniBandPartitionCheck) Discard() {
	c.pending = nil
}

// collectPorts discovers the ACTIVE InfiniBand ports of eligible compute
// devices and reads their peer key and P_Key table. complete is false when
// discovery or any per-port read was incomplete.
func (c *InfiniBandPartitionCheck) collectPorts() ([]partitionPort, bool, error) {
	result, err := discovery.DiscoverDevicesWithOverride(
		c.reader, c.cfg.NicExclusionRegex, c.cfg.NicInclusionRegexOverride,
	)
	if err != nil {
		return nil, false, fmt.Errorf("device discovery failed: %w", err)
	}

	if !result.Complete || len(result.UnreadableDevices) > 0 {
		return nil, false, nil
	}

	var (
		ports   []partitionPort
		devices int
	)

	for i := range result.Devices {
		dev := &result.Devices[i]
		if !c.inScope(dev) {
			continue
		}

		devPorts, ok := c.readDevicePorts(dev)
		if !ok {
			return nil, false, nil
		}

		if len(devPorts) > 0 {
			devices++
		}

		ports = append(ports, devPorts...)
	}

	metrics.DevicesDiscovered.WithLabelValues(c.nodeName, c.Name()).Set(float64(devices))

	return ports, true, nil
}

// inScope reports whether a device's ports are compared. A device pinned by
// the inclusion override is in scope whatever its role, since without GPU
// metadata the classifier cannot place it; its role is still part of its
// peer key.
func (c *InfiniBandPartitionCheck) inScope(dev *discovery.IBDevice) bool {
	if !checks.EligibleDevice(dev, c.classifier) {
		return false
	}

	return dev.IncludedByOverride || c.classifier.RoleOf(dev.Name) == topology.RoleCompute
}

// readDevicePorts reads every ACTIVE InfiniBand port of the device. ok is
// false when any read failed.
func (c *InfiniBandPartitionCheck) readDevicePorts(dev *discovery.IBDevice) ([]partitionPort, bool) {
	var out []partitionPort

	for j := range dev.Ports {
		port := &dev.Ports[j]
		if !discovery.IsIBPort(port) || port.State != checks.IBStateActive {
			continue
		}

		pp, err := c.readPort(dev.Name, port.Port)
		if err != nil {
			slog.Debug("InfiniBand partition read failed", "device", dev.Name, "port", port.Port, "error", err)

			return nil, false
		}

		pp.peer.role = c.classifier.RoleOf(dev.Name)
		out = append(out, pp)
	}

	return out, true
}

// readPort reads the rate, SM LID and P_Key table of one port.
func (c *InfiniBandPartitionCheck) readPort(device string, port int) (partitionPort, error) {
	portDir := filepath.Join(c.reader.IBBasePath(), device, "ports", strconv.Itoa(port))
	pp := partitionPort{id: portID{device: device, port: port}}

	rate, err := c.reader.ReadFile(filepath.Join(portDir, "rate"))
	if err != nil {
		return pp, err
	}

	smLID, err := c.reader.ReadFile(filepath.Join(portDir, "sm_lid"))
	if err != nil {
		return pp, err
	}

	pp.peer = peerKey{rate: strings.TrimSpace(rate), smLID: strings.TrimSpace(smLID)}

	pp.pkeys, err = c.readPkeyTable(filepath.Join(portDir, "pkeys"))
	if err != nil {
		return pp, err
	}

	return pp, nil
}

// readPkeyTable reads every entry of a port's pkeys directory and returns
// the membership per partition. Unused entries (partition 0) are skipped. A
// partition listed both ways counts as full.
func (c *InfiniBandPartitionCheck) readPkeyTable(dir string) (pkeyTable, error) {
	entries, err := c.reader.ListDirs(dir)
	if err != nil {
		return nil, err
	}

	table := make(pkeyTable)

	for _, entry := range entries {
		raw, err := c.reader.ReadFile(filepath.Join(dir, entry))
		if err != nil {
			return nil, err
		}

		value, err := strconv.ParseUint(strings.TrimSpace(raw), 0, 16)
		if err != nil {
			return nil, fmt.Errorf("parse P_Key %q in %s: %w", raw, filepath.Join(dir, entry), err)
		}

		partition := uint16(value & pkeyPartition)
		if partition == 0 {
			continue
		}

		table[partition] = table[partition] || value&pkeyFullMember != 0
	}

	return table, nil
}

// evaluatePartitions groups the ports by peer key and returns, per port, the
// partitions the port is missing. evaluated holds the P_Key table of every
// port that was compared, including those with no finding.
func evaluatePartitions(ports []partitionPort) (map[portID]partitionFinding, map[portID]pkeyTable) {
	groups := make(map[peerKey][]partitionPort)
	for _, p := range ports {
		groups[p.peer] = append(groups[p.peer], p)
	}

	findings := make(map[portID]partitionFinding)
	evaluated := make(map[portID]pkeyTable)

	for _, group := range groups {
		if len(group) < partitionMinPeers {
			continue
		}

		majority := majorityPartitions(group)

		for _, p := range group {
			evaluated[p.id] = p.pkeys

			if f := findMissing(p, majority, len(group)); len(f) > 0 {
				findings[p.id] = f
			}
		}
	}

	return findings, evaluated
}

// majorityPartitions returns, for each partition that more than half of the
// group holds as full members, how many ports hold it.
func majorityPartitions(group []partitionPort) map[uint16]int {
	holders := make(map[uint16]int)

	for _, p := range group {
		for partition, full := range p.pkeys {
			if full {
				holders[partition]++
			}
		}
	}

	for partition, n := range holders {
		if 2*n <= len(group) {
			delete(holders, partition)
		}
	}

	return holders
}

// findMissing lists the majority partitions the port does not hold as a full
// member, sorted by partition.
func findMissing(p partitionPort, majority map[uint16]int, peers int) partitionFinding {
	var f partitionFinding

	for partition, n := range majority {
		full, held := p.pkeys[partition]
		if full {
			continue
		}

		f = append(f, missingPartition{partition: partition, limited: held, holders: n, peers: peers})
	}

	sort.Slice(f, func(i, j int) bool { return f[i].partition < f[j].partition })

	return f
}

// transition compares this read's findings with what was reported and
// returns the events plus the candidate state.
//
//   - a reported partition stays in the port's finding until the port holds
//     it as a full member, even when it is no longer a majority partition
//     (a holder left it): losing the majority is not evidence that the port
//     was fixed.
//   - finding unchanged from the reported one (or none, and none reported):
//     silent.
//   - no finding, one reported: recovery, since the port is now a full member
//     of every partition it was reported for.
//   - new or changed finding: reported once the same finding has been read
//     partitionConfirmReads times in a row.
//   - port not compared this read (no longer ACTIVE, its peer group fell
//     below partitionMinPeers, device gone): its reported finding is held,
//     since absence is not evidence that membership was fixed; its candidate
//     is dropped.
func (c *InfiniBandPartitionCheck) transition(
	findings map[portID]partitionFinding, evaluated map[portID]pkeyTable,
) ([]*pb.HealthEvent, map[portID]partitionFinding, map[portID]partitionCandidate) {
	var events []*pb.HealthEvent

	reported := make(map[portID]partitionFinding, len(c.reported))
	candidates := make(map[portID]partitionCandidate)

	for key, f := range c.reported {
		if _, compared := evaluated[key]; !compared {
			reported[key] = f
		}
	}

	for key, pkeys := range evaluated {
		finding := carryReported(c.reported[key], findings[key], pkeys)
		if evt := c.transitionPort(key, finding, reported, candidates); evt != nil {
			events = append(events, evt)
		}
	}

	return events, reported, candidates
}

// transitionPort applies the transition rules to one compared port.
func (c *InfiniBandPartitionCheck) transitionPort(
	key portID, finding partitionFinding,
	reported map[portID]partitionFinding, candidates map[portID]partitionCandidate,
) *pb.HealthEvent {
	prev, wasReported := c.reported[key]

	switch {
	case len(finding) == 0 && !wasReported:
		return nil
	case len(finding) == 0:
		return c.recoveryEvent(key, prev)
	case wasReported && prev.identity() == finding.identity():
		reported[key] = prev

		return nil
	}

	if wasReported {
		reported[key] = prev
	}

	reads := 1
	if cand, ok := c.candidates[key]; ok && cand.identity == finding.identity() {
		reads = cand.reads + 1
	}

	if reads < partitionConfirmReads {
		candidates[key] = partitionCandidate{identity: finding.identity(), reads: reads}

		return nil
	}

	reported[key] = finding

	return c.missingEvent(key, finding)
}

// carryReported adds to the current finding every partition of the reported
// finding that the port still does not hold as a full member. A carried entry
// keeps the peer counts it was reported with and takes the port's current
// membership (absent or limited).
func carryReported(reported, current partitionFinding, pkeys pkeyTable) partitionFinding {
	out := append(partitionFinding(nil), current...)

	for _, m := range reported {
		full, held := pkeys[m.partition]
		if full || current.has(m.partition) {
			continue
		}

		m.limited = held
		out = append(out, m)
	}

	sort.Slice(out, func(i, j int) bool { return out[i].partition < out[j].partition })

	return out
}

// has reports whether the finding lists the partition.
func (f partitionFinding) has(partition uint16) bool {
	for _, m := range f {
		if m.partition == partition {
			return true
		}
	}

	return false
}

// missingEvent builds the non-fatal event for a port missing partitions.
func (c *InfiniBandPartitionCheck) missingEvent(key portID, f partitionFinding) *pb.HealthEvent {
	device, port := key.device, key.port

	metrics.StateCheckErrors.WithLabelValues(
		c.nodeName, c.Name(), device, discovery.PortEntityValue(port),
	).Inc()

	evt := checks.NewHealthEvent(
		c.nodeName, c.Name(), partitionMessage(device, port, f), checks.PortEntities(device, port),
		false, false, pb.RecommendedAction_NONE, c.processingStrategy,
	)
	evt.ErrorCode = []string{partitionErrorCode}

	return evt
}

// recoveryEvent builds the healthy event for a port whose membership again
// matches its peers.
func (c *InfiniBandPartitionCheck) recoveryEvent(key portID, prev partitionFinding) *pb.HealthEvent {
	device, port := key.device, key.port
	msg := fmt.Sprintf("Device %s port %d: full member again of InfiniBand partition %s, like its peer ports",
		device, port, partitionList(prev))

	evt := checks.NewHealthEvent(
		c.nodeName, c.Name(), msg, checks.PortEntities(device, port),
		false, true, pb.RecommendedAction_NONE, c.processingStrategy,
	)
	evt.ErrorCode = []string{partitionErrorCode}

	return evt
}

// partitionMessage renders the operator-facing description of a finding,
// for example "Device mlx5_5 port 1: not a full member of InfiniBand
// partition 0x1100 (absent from its P_Key table; full member on 7 of the 8
// ports in its peer group). Partition membership is set by the subnet
// manager."
func partitionMessage(device string, port int, f partitionFinding) string {
	parts := make([]string, 0, len(f))

	for _, m := range f {
		how := "absent from its P_Key table"
		if m.limited {
			how = "limited member only"
		}

		parts = append(parts, fmt.Sprintf("0x%04x (%s; full member on %d of the %d ports in its peer group)",
			m.partition, how, m.holders, m.peers))
	}

	return fmt.Sprintf("Device %s port %d: not a full member of InfiniBand partition %s. "+
		"Partition membership is set by the subnet manager.", device, port, strings.Join(parts, ", "))
}

// partitionList renders the partitions of a finding, e.g. "0x1100, 0x1200".
func partitionList(f partitionFinding) string {
	parts := make([]string, 0, len(f))
	for _, m := range f {
		parts = append(parts, fmt.Sprintf("0x%04x", m.partition))
	}

	return strings.Join(parts, ", ")
}
