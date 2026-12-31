// Copyright (c) 2025, NVIDIA CORPORATION.  All rights reserved.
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

// Package topology implements the NIC classification that lives entirely
// in the NIC Health Monitor. It consumes two inputs:
//
//   - The raw GPU↔NIC topology matrix published by the metadata collector
//     in `/var/lib/nvsentinel/gpu_metadata.json` (`nic_topology` field and
//     the `gpus[].pci_address` list).
//   - Per-GPU NUMA nodes from the metadata file (`gpus[].numa_node`).
//   - Live sysfs reads for per-NIC NUMA nodes.
//
// It then applies a three-step decision:
//
//  0. Default route: NIC carries the host's default IP route → Management.
//  1. NUMA gate: NIC NUMA ∉ gpu_numa_set → Management.
//  2. Topo matrix: any PIX/PXB → Compute; any NODE/PHB → Storage; all SYS
//     → fall through to the NUMA default (Storage if on a GPU NUMA,
//     Management otherwise).
//
// The package is a hard consumer of the metadata file: if the file is
// missing, unreadable, or does not contain the required fields, Load
// returns an error and the caller (main.go) fails to start. This matches
// the design's "no silent fallback" rule.
package topology

import (
	"bufio"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/sysfs"
)

// Classifier is the NIC monitor's view of node topology. It is built once
// at startup from the metadata file + sysfs; polling checks call the
// read-only lookup methods (IsManagementNIC, RoleOf, PCICardOf).
type Classifier struct {
	reader sysfs.Reader

	// gpuNUMASet is the set of NUMA nodes that host at least one compute
	// GPU on this node. Derived from `gpus[].numa_node` in the metadata
	// file (populated by the metadata collector from nvidia-smi topo -m).
	gpuNUMASet map[int]struct{}

	// topology is the raw matrix from the metadata file, keyed by IB
	// device name. Each slice has one entry per GPU in `gpus[]` order.
	topology map[string][]string

	// recordedPCI holds the PCI address each name had when the matrix was
	// collected, and pciOwner the name recorded for each address, or "" when
	// several names share it. Both are empty when the file has no
	// nic_topology_pci_addresses.
	recordedPCI map[string]string
	pciOwner    map[string]string

	// defaultRouteDevice is the IB device name (e.g., "mlx5_8") whose
	// associated net interface carries the host's default IP route. If
	// non-empty, classify() treats it as Management. Resolved once at
	// startup from /proc/net/route + sysfs.
	defaultRouteDevice string

	// mu guards the lazily-populated caches below. The classifier is
	// shared between the state and counter polling loops (the counter
	// checks consult it for management scoping), which run in separate
	// goroutines — unsynchronized lazy population crashes the process
	// with "concurrent map read and map write" while the cache is cold.
	mu sync.RWMutex

	// cachedRoles stores the classifier output for each known IB device
	// so repeated lookups do not re-read sysfs. Populated lazily on first
	// access.
	cachedRoles map[string]Role
	// cachedCards stores the PCI "bus:device" card grouping for each IB
	// device (e.g., "0000:47:00" for both "mlx5_3" and "mlx5_4" on a
	// dual-port card).
	cachedCards map[string]string
}

// LoadFromMetadata reads the metadata file and returns a Classifier. It
// fails loudly when:
//
//   - the file cannot be read (ENOENT, permissions, etc.);
//   - the JSON is malformed;
//   - the file contains no GPUs or no NIC topology entries.
//
// These are hard errors by design: running without them would silently
// over-monitor (treating management NICs as compute) and issue incorrect
// REPLACE_VM remediations.
func LoadFromMetadata(metadataPath string, reader sysfs.Reader, procNetRoutePath ...string) (*Classifier, error) {
	data, err := os.ReadFile(metadataPath)
	if err != nil {
		return nil, fmt.Errorf("read gpu metadata at %s: %w", metadataPath, err)
	}

	var meta model.GPUMetadata
	if err := json.Unmarshal(data, &meta); err != nil {
		return nil, fmt.Errorf("parse gpu metadata at %s: %w", metadataPath, err)
	}

	if len(meta.GPUs) == 0 {
		return nil, fmt.Errorf("gpu metadata at %s has empty gpus[] — NIC monitor cannot classify NICs", metadataPath)
	}

	if len(meta.NICTopology) == 0 {
		return nil, fmt.Errorf("gpu metadata at %s has empty nic_topology — metadata collector must publish "+
			"the nvidia-smi topo -m matrix before the NIC monitor can start", metadataPath)
	}

	c := &Classifier{
		reader:      reader,
		gpuNUMASet:  make(map[int]struct{}),
		topology:    meta.NICTopology,
		cachedRoles: make(map[string]Role),
		cachedCards: make(map[string]string),
	}

	c.populateGPUNUMASet(meta.GPUs)
	c.mergeUnidentifiedGPUs(meta.UnidentifiedGPUs)
	c.indexTopologyByPCI(meta.NICTopologyPCIAddresses)

	if len(c.gpuNUMASet) == 0 {
		return nil, fmt.Errorf("gpu metadata at %s has no GPUs with valid NUMA nodes — "+
			"the NUMA gate cannot distinguish management NICs from compute NICs; "+
			"monitoring everything would risk false REPLACE_VM on management NIC failures", metadataPath)
	}

	routePath := DefaultProcNetRoutePath
	if len(procNetRoutePath) > 0 && procNetRoutePath[0] != "" {
		routePath = procNetRoutePath[0]
	}

	c.resolveDefaultRouteDevice(routePath)

	slog.Info("Loaded NIC topology classifier",
		"metadata_path", metadataPath,
		"gpu_count", len(meta.GPUs),
		"gpu_numa_nodes", formatIntSet(c.gpuNUMASet),
		"nic_topology_entries", len(c.topology),
		"nic_topology_pci_entries", len(c.recordedPCI),
		"default_route_device", c.defaultRouteDevice,
	)

	return c, nil
}

// NewOverrideClassifier returns a Classifier with no GPU or topology
// data, for use ONLY while the explicit NIC inclusion override is
// active and gpu_metadata.json is unavailable (e.g., the metadata
// collector cannot run because the GPU stack is down — precisely the
// situation the override exists for). Lookups degrade gracefully: with
// an empty GPU-NUMA set every device classifies as Management, which is
// irrelevant under the override because pinned devices bypass
// classification filters and the homogeneity check entirely. Normal
// discovery must never use this — LoadFromMetadata's hard failure is
// the contract there ("no silent fallback").
func NewOverrideClassifier(reader sysfs.Reader, procNetRoutePath ...string) *Classifier {
	c := &Classifier{
		reader:      reader,
		gpuNUMASet:  make(map[int]struct{}),
		topology:    map[string][]string{},
		cachedRoles: make(map[string]Role),
		cachedCards: make(map[string]string),
	}

	routePath := DefaultProcNetRoutePath
	if len(procNetRoutePath) > 0 && procNetRoutePath[0] != "" {
		routePath = procNetRoutePath[0]
	}

	c.resolveDefaultRouteDevice(routePath)

	slog.Warn("NIC topology classifier running WITHOUT GPU metadata " +
		"(inclusion override active) — only explicitly pinned devices are monitored")

	return c
}

// mergeUnidentifiedGPUs adds the GPUs that the metadata collector could not identify to the
// classification inputs. They still host compute traffic, so their NUMA nodes join the GPU NUMA set
// and their NIC levels join each NIC's levels. Without them, a NIC that is PIX to only such a GPU
// would be classified as management and stop being monitored.
func (c *Classifier) mergeUnidentifiedGPUs(gpus []model.UnidentifiedGPU) {
	if len(gpus) == 0 {
		return
	}

	merged := make(map[string][]string, len(c.topology))
	for name, levels := range c.topology {
		merged[name] = append([]string(nil), levels...)
	}

	for _, g := range gpus {
		if g.NUMANode >= 0 {
			c.gpuNUMASet[g.NUMANode] = struct{}{}
		}

		for name, level := range g.NICTopology {
			// Only the levels that classification reads. Any other value, such as an empty cell from
			// a truncated matrix, would clear allSYS and bypass the BlueField DPU exclusion.
			switch level {
			case LevelPIX, LevelPXB, LevelPHB, LevelNODE, LevelSYS:
				merged[name] = append(merged[name], level)
			}
		}
	}

	c.topology = merged
}

// indexTopologyByPCI records the PCI address of each name in the topology.
func (c *Classifier) indexTopologyByPCI(addresses map[string]string) {
	c.recordedPCI = make(map[string]string, len(addresses))
	c.pciOwner = make(map[string]string, len(addresses))

	for name, addr := range addresses {
		if _, ok := c.topology[name]; !ok || addr == "" {
			continue
		}

		c.recordedPCI[name] = addr

		if _, seen := c.pciOwner[addr]; seen {
			c.pciOwner[addr] = ""
		} else {
			c.pciOwner[addr] = name
		}
	}
}

// topologyLevels returns the row of a device. RDMA devices can be renamed
// after the matrix was collected, so a device gets the row recorded for its
// PCI address under another name with the same prefix when that name is now
// on another address. An SMI alias, which shares its function with the
// recorded name and has its own prefix, does not. renamed is true when the
// row was not recorded under the device's name for its current address.
func (c *Classifier) topologyLevels(device string) (levels []string, renamed bool) {
	if len(c.recordedPCI) == 0 {
		return c.topology[device], false
	}

	addr, err := c.reader.ReadPCIAddress(device)
	if err != nil || addr == "" {
		return c.topology[device], false
	}

	recorded, ok := c.recordedPCI[device]
	if ok && recorded == addr {
		return c.topology[device], false
	}

	if owner, moved := c.movedOwner(addr); moved && namePrefix(owner) == namePrefix(device) {
		return c.topology[owner], true
	}

	if ok {
		return nil, true
	}

	return c.topology[device], false
}

// movedOwner returns the name recorded for addr, and whether that name is
// now on another address.
func (c *Classifier) movedOwner(addr string) (string, bool) {
	owner := c.pciOwner[addr]
	if owner == "" {
		return "", false
	}

	ownerAddr, err := c.reader.ReadPCIAddress(owner)

	return owner, err == nil && ownerAddr != "" && ownerAddr != addr
}

// namePrefix returns name without its index, like "mlx5_" for "mlx5_7".
func namePrefix(name string) string {
	return strings.TrimRight(name, "0123456789")
}

// populateGPUNUMASet reads each GPU's NUMA node from the metadata file
// (populated by the metadata collector from `nvidia-smi topo -m`).
// GPUs with numa_node < 0 (unknown) are skipped. The caller checks
// that the resulting set is non-empty and fails to start if not.
func (c *Classifier) populateGPUNUMASet(gpus []model.GPUInfo) {
	for _, g := range gpus {
		if g.NUMANode < 0 {
			continue
		}

		c.gpuNUMASet[g.NUMANode] = struct{}{}
	}
}

// IsManagementNIC returns true when the device should be excluded from
// monitoring entirely (management role).
func (c *Classifier) IsManagementNIC(device string) bool {
	return c.RoleOf(device) == RoleManagement
}

// RoleOf returns the classification for a device, caching the result.
// Safe for concurrent use by the state and counter polling loops.
func (c *Classifier) RoleOf(device string) Role {
	c.mu.RLock()
	role, ok := c.cachedRoles[device]
	c.mu.RUnlock()

	if ok {
		return role
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	// Another goroutine may have classified the device while we waited
	// for the write lock.
	if role, ok := c.cachedRoles[device]; ok {
		return role
	}

	role = c.classify(device)
	c.cachedRoles[device] = role

	return role
}

// LogClassificationSummary logs a single INFO line summarising how all
// queried devices were classified. Call once after the first discovery
// cycle so every monitored device has been through RoleOf.
func (c *Classifier) LogClassificationSummary() {
	var compute, storage, management []string

	c.mu.RLock()

	for device, role := range c.cachedRoles {
		switch role {
		case RoleCompute:
			compute = append(compute, device)
		case RoleStorage:
			storage = append(storage, device)
		case RoleManagement:
			management = append(management, device)
		}
	}

	c.mu.RUnlock()

	sort.Strings(compute)
	sort.Strings(storage)
	sort.Strings(management)

	slog.Info("NIC classification summary",
		"compute", compute,
		"storage", storage,
		"management", management,
	)
}

// classify encapsulates the compute/storage/management decision. It is
// separated from RoleOf so tests can drive it directly without priming
// the cache.
func (c *Classifier) classify(device string) Role {
	if c.defaultRouteDevice != "" && device == c.defaultRouteDevice {
		return RoleManagement
	}

	numaOnGPUSocket := c.nicOnGPUNUMA(device)

	levels, renamed := c.topologyLevels(device)

	// A BlueField DPU would skip the all-SYS exclusion with another name's row or none.
	if renamed && c.isBlueFieldDPU(device) {
		return RoleManagement
	}

	hasCompute, hasStorage, allSYS := summarizeLevels(levels)

	switch {
	case hasCompute:
		return RoleCompute
	case hasStorage:
		return c.classifyNonCompute(device, numaOnGPUSocket, false)
	case allSYS:
		return c.classifyNonCompute(device, numaOnGPUSocket, true)
	default:
		if !numaOnGPUSocket {
			return RoleManagement
		}

		return RoleStorage
	}
}

// classifyNonCompute handles the shared logic for NICs that have NODE
// (storage) or all-SYS relationships. checkDPU is true only for the
// allSYS path where BlueField DPU exclusion applies.
func (c *Classifier) classifyNonCompute(device string, numaOnGPUSocket, checkDPU bool) Role {
	if !numaOnGPUSocket {
		return RoleManagement
	}

	if checkDPU && c.isBlueFieldDPU(device) {
		return RoleManagement
	}

	if c.isInfiniBandDevice(device) {
		return RoleCompute
	}

	return RoleStorage
}

// nicOnGPUNUMA returns true when the NIC's NUMA node hosts at least one
// compute GPU. Unknown NUMA (< 0 or read error) returns false (exclude).
func (c *Classifier) nicOnGPUNUMA(device string) bool {
	node, err := c.reader.ReadIBDeviceNUMANode(device)
	if err != nil {
		slog.Debug("Could not resolve NIC NUMA node, excluding from monitoring",
			"device", device, "error", err)

		return false
	}

	if node < 0 {
		slog.Debug("NIC has unknown NUMA node (-1), excluding from monitoring",
			"device", device)

		return false
	}

	_, ok := c.gpuNUMASet[node]

	return ok
}

// isBlueFieldDPU returns true if the NIC's HCA type matches a known
// BlueField DPU. Only consulted in the all-SYS branch and for devices
// whose row was not recorded under their name for their address.
func (c *Classifier) isBlueFieldDPU(device string) bool {
	hcaType, err := c.reader.ReadIBDeviceField(device, "hca_type")
	if err != nil {
		return false
	}

	for _, prefix := range blueFieldHCATypes {
		if strings.HasPrefix(strings.TrimSpace(hcaType), prefix) {
			slog.Info("Excluding BlueField DPU from monitoring",
				"device", device, "hca_type", hcaType)

			return true
		}
	}

	return false
}

// isInfiniBandDevice checks whether the NIC's port 1 link layer is
// "InfiniBand". On mixed IB+Ethernet platforms without PIX/PXB, this
// distinguishes compute fabric NICs from storage/management NICs.
func (c *Classifier) isInfiniBandDevice(device string) bool {
	ll, err := c.reader.ReadIBPortLinkLayer(device, 1)
	if err != nil {
		return false
	}

	return strings.TrimSpace(ll) == LinkLayerInfiniBand
}

// resolveDefaultRouteDevice finds the IB device backing the host's
// default route. If unavailable, defaultRouteDevice stays empty (no-op).
func (c *Classifier) resolveDefaultRouteDevice(procNetRoutePath string) {
	iface, err := defaultRouteInterface(procNetRoutePath)
	if err != nil {
		slog.Debug("Could not determine default route interface, "+
			"default-route exclusion disabled", "error", err)

		return
	}

	ibDevice := c.netIfaceToIBDevice(iface)
	if ibDevice == "" {
		slog.Debug("Default route interface has no IB device, "+
			"default-route exclusion disabled",
			"interface", iface)

		return
	}

	c.defaultRouteDevice = ibDevice

	slog.Info("Default route NIC will be excluded as management",
		"interface", iface, "ib_device", ibDevice)
}

// defaultRouteInterface parses /proc/net/route for the default route
// (destination 00000000) and returns the interface name.
func defaultRouteInterface(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("open %s: %w", path, err)
	}

	defer f.Close()

	scanner := bufio.NewScanner(f)
	scanner.Scan() // skip header line

	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) < 2 {
			continue
		}

		if fields[1] == "00000000" {
			return fields[0], nil
		}
	}

	return "", fmt.Errorf("no default route found in %s", path)
}

// netIfaceToIBDevice maps a net interface to its IB device name via sysfs.
func (c *Classifier) netIfaceToIBDevice(iface string) string {
	ibDir := filepath.Join(c.reader.NetBasePath(), iface, "device", "infiniband")

	entries, err := c.reader.ListDirs(ibDir)
	if err != nil || len(entries) == 0 {
		return ""
	}

	return entries[0]
}

// unresolvedCardPrefix starts the card key of a device whose PCI address
// could not be read. Device names are sysfs directory names, which cannot
// contain "/", so this key never equals a device name. A card fault names
// its card key as its NIC entity, and a port event names the device, so a
// port event can never name the entity of a card fault.
const unresolvedCardPrefix = "pci-unknown/"

// UnresolvedCardDevice returns the device of a card key that PCICardOf gave
// a device whose PCI address could not be read.
func UnresolvedCardDevice(card string) (string, bool) {
	return strings.CutPrefix(card, unresolvedCardPrefix)
}

// PCICardOf returns the "bus:device" portion of a NIC's PCI slot (i.e.,
// the PCI address with the function digit stripped) so ports on the same
// physical card are grouped together. Falls back to "pci-unknown/<device>"
// on sysfs errors so the caller still has a usable key. The fallback is
// cached like a resolved card: card-keyed state such as the card-anomaly
// latch and the card entity of its events must keep the key the device was
// first given, or a latch under the old key is never cleared. Use
// LocatePCICard to find the card of a device whose first read failed. Safe
// for concurrent use by the state and counter polling loops.
func (c *Classifier) PCICardOf(device string) string {
	c.mu.RLock()
	card, ok := c.cachedCards[device]
	c.mu.RUnlock()

	if ok {
		return card
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if card, ok := c.cachedCards[device]; ok {
		return card
	}

	addr, err := c.reader.ReadPCIAddress(device)
	if err != nil {
		card = unresolvedCardPrefix + device
		c.cachedCards[device] = card

		return card
	}

	card = cardOfPCIAddress(addr)
	c.cachedCards[device] = card

	return card
}

// LocatePCICard returns the physical card of a device and whether it is
// known. Unlike PCICardOf, it reads the PCI address again when an earlier
// read failed, and it does not change the cached key. Use it only to find
// where a device sits, never as a key for state.
func (c *Classifier) LocatePCICard(device string) (string, bool) {
	card := c.PCICardOf(device)
	if _, unresolved := UnresolvedCardDevice(card); !unresolved {
		return card, true
	}

	addr, err := c.reader.ReadPCIAddress(device)
	if err != nil {
		return card, false
	}

	return cardOfPCIAddress(addr), true
}

// cardOfPCIAddress strips the function digit from a PCI address.
func cardOfPCIAddress(addr string) string {
	if idx := strings.LastIndex(addr, "."); idx > 0 {
		return addr[:idx]
	}

	return addr
}

// summarizeLevels categorises a NIC's GPU relationship levels.
func summarizeLevels(levels []string) (hasCompute, hasStorage, allSYS bool) {
	if len(levels) == 0 {
		return false, false, false
	}

	sysCount := 0

	for _, lv := range levels {
		switch lv {
		case LevelPIX, LevelPXB:
			hasCompute = true
		case LevelNODE, LevelPHB:
			hasStorage = true
		case LevelSYS:
			sysCount++
		case LevelSelf:
			// Ignored: "X" appears on diagonal GPU rows only and isn't
			// meaningful for NICs, but guard defensively.
		}
	}

	allSYS = !hasCompute && !hasStorage && sysCount == len(levels)

	return hasCompute, hasStorage, allSYS
}

// formatIntSet returns a sorted "[0 1 3]" representation for logs.
func formatIntSet(s map[int]struct{}) string {
	out := make([]int, 0, len(s))
	for k := range s {
		out = append(out, k)
	}

	sort.Ints(out)

	return fmt.Sprintf("%v", out)
}

// CheckCardHomogeneity scans per-role groups of cards and flags any card
// whose active-port count is below its role's decisive mode. The returned
// anomaly map is keyed by card (PCI bus:device) for use as sticky state
// across poll cycles. An entry in the map is positive peer evidence that
// the card has failed ports: the per-port state checks use it to decide
// whether a first-poll DOWN port is fatal (card anomalous) or merely
// informational (no peer evidence — uncabled or unprovisioned port).
//
// Groups with fewer than two cards are skipped (nothing to compare
// against — e.g., a lone storage NIC left over after its twin was
// excluded as the default-route management NIC); groups whose mode is
// zero (every card has no active ports) or tied (no majority pattern,
// e.g., an asymmetric Prime/Aux frontend pair) are also skipped because
// the mode is not meaningful and we would otherwise flag healthy-by-design
// cards.
func (c *Classifier) CheckCardHomogeneity(
	cardActive map[string]int,
	cardTotal map[string]int,
	cardRole map[string]Role,
) (anomalies map[string]CardAnomaly) {
	anomalies, _ = c.EvaluateCardHomogeneity(cardActive, cardTotal, cardRole)

	return anomalies
}

// EvaluateCardHomogeneity is CheckCardHomogeneity plus the positive
// evidence set: it also returns the decisive mode for every card that
// was actually judged (member of a >=2-card role group with a nonzero,
// untied mode). Callers use the evaluated map to drive the card-anomaly
// latch lifecycle: a latched card recovers only when it is present,
// its group is decisive, and it is no longer below the mode. Absent
// cards and indecisive groups hold the latch — no evidence, no verdict,
// matching the first-poll suppression philosophy.
func (c *Classifier) EvaluateCardHomogeneity(
	cardActive map[string]int,
	cardTotal map[string]int,
	cardRole map[string]Role,
) (anomalies map[string]CardAnomaly, evaluated map[string]int) {
	anomalies = make(map[string]CardAnomaly)
	evaluated = make(map[string]int)

	if len(cardTotal) < 2 {
		return anomalies, evaluated
	}

	byRole := make(map[Role][]string)
	for card := range cardTotal {
		byRole[cardRole[card]] = append(byRole[cardRole[card]], card)
	}

	for role, cards := range byRole {
		if len(cards) < 2 {
			continue
		}

		mode := modeActiveCount(cardActive, cards)
		if mode == 0 {
			continue
		}

		for _, card := range cards {
			evaluated[card] = mode

			active := cardActive[card]
			if active < mode {
				anomalies[card] = CardAnomaly{
					Role:              role,
					ActiveSeen:        active,
					ExpectedModeCount: mode,
				}
			}
		}
	}

	return anomalies, evaluated
}

// CardAnomaly describes a card whose active-port count is below the mode
// for its role group.
type CardAnomaly struct {
	Role              Role
	ActiveSeen        int
	ExpectedModeCount int
}

// modeActiveCount returns the most common active-port count among a
// group of cards, or 0 when there is no decisive mode. A tie between two
// distinct counts means the group has no majority pattern to learn from —
// numerically, an intentionally-idle card (e.g., the unused Aux port of a
// Prime/Aux frontend pair) is indistinguishable from a failed one — so the
// callers must skip the group rather than guess. Returning 0 reuses the
// existing "mode is meaningless" skip path.
func modeActiveCount(cardActive map[string]int, cards []string) int {
	freq := make(map[int]int)
	for _, card := range cards {
		freq[cardActive[card]]++
	}

	mode := 0
	modeFreq := 0
	tied := false

	for count, f := range freq {
		switch {
		case f > modeFreq:
			mode = count
			modeFreq = f
			tied = false
		case f == modeFreq && count != mode:
			tied = true
		}
	}

	if tied {
		return 0
	}

	return mode
}
