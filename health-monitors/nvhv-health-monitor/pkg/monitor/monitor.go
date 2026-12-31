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

package monitor

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"time"

	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/gpumetadata"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/gpureset"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/metrics"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/nvhvclient"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/statefile"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/verdict"
)

// UnreachableCheckName is the check name of the event sent when NVHV stays
// unreachable.
const UnreachableCheckName = "NVHVUnreachable"

// GPUResetUnreadableCheckName is the check name of the event sent when the GPU reset
// lines stay unreadable for longer than CollectionFailureAfter.
const GPUResetUnreadableCheckName = "NVHVGPUResetUnreadable"

// PublishFunc delivers one batch of events and reports whether it was accepted.
// A batch refused for good is not accepted and gives no error (sending it again
// would get the same answer); an error means it is offered again on the next poll.
type PublishFunc func(ctx context.Context, events []*pb.HealthEvent) (accepted bool, err error)

// EvaluateFunc asks NVHV for a verdict.
type EvaluateFunc func(ctx context.Context, r verdict.Request) (*verdict.Verdict, error)

// GPUMetadata names the node's GPUs and chassis, from the GPU metadata file.
type GPUMetadata interface {
	ByPCI(pci string) (gpumetadata.GPU, bool)
	ByUUID(uuid string) (gpumetadata.GPU, bool)
	ChassisSerial() string
}

// ResetReader returns the GPU resets logged in the current boot in (from, to].
type ResetReader interface {
	Resets(ctx context.Context, from, to time.Time) ([]gpureset.Reset, error)
}

// XidConfig configures Xid detection.
type XidConfig struct {
	// Enabled publishes NVHVXIDError events. When off, the window still moves,
	// so turning it on later publishes no old Xids.
	Enabled bool
	// ProcessingStrategy of NVHVXIDError events; the monitor's when unset.
	ProcessingStrategy pb.ProcessingStrategy
	// Metadata gives GPU UUIDs NVHV lacks, reset GPUs' PCI addresses, and the
	// chassis serial.
	Metadata GPUMetadata
	// Resets reads the GPU reset lines, at which the window is split.
	Resets ResetReader
	// BootLookback is how far back the first window after a reboot starts.
	// DefaultBootLookback when unset. A longer lookback is read 30 minutes per
	// poll, oldest first.
	BootLookback time.Duration
}

// Config configures a Monitor.
type Config struct {
	Agent    string
	NodeName string
	Evaluate EvaluateFunc
	// RequestTimeout bounds one Evaluate call.
	RequestTimeout time.Duration
	// UnreachableAfter is how long NVHV may stay unreachable before the
	// NVHVUnreachable event is sent.
	UnreachableAfter time.Duration
	// CollectionFailureAfter is how long a kind of check may keep failing to
	// collect its data, while NVHV answers, before its
	// NVHV<kind>CollectionFailure event is sent.
	CollectionFailureAfter time.Duration
	Publish                PublishFunc
	// SavedState is the state saved by an earlier instance: the outage events
	// it had raised and not yet cleared, its Xid window position and its boot.
	SavedState statefile.State
	// Save is called whenever the saved state changes. A failure is logged and
	// does not stop the monitor.
	Save func(statefile.State) error
	// ProcessingStrategy is set on every event but NVHVXIDError and DCGM checks;
	// STORE_ONLY when unset.
	ProcessingStrategy pb.ProcessingStrategy
	Xid                XidConfig
	// DCGM configures opt-in DCGM passive health-watch handling, independent
	// of Xid handling and top-level NVHVUnreachable handling.
	DCGM DCGMConfig
	// BootID is the current boot. A saved state of another boot means the node
	// rebooted while the monitor was down.
	BootID string
	// Now is time.Now unless a test sets it.
	Now func() time.Time
}

// DefaultBootLookback is how far back the first window after a reboot starts
// when XidConfig.BootLookback is unset, so Xids logged before the monitor
// started are not missed. NVHV and the GPU reset reader read only the current
// boot, so the window can start before it.
const DefaultBootLookback = 2 * time.Hour

// maxXidWindow caps one poll's window. One NVHV call returns every Xid of its
// window, so a backlog after a long outage could outlast the request timeout or
// the reply limit; the call would then fail on every poll and the window would
// never move. The backlog is read oldest first, one step per poll.
const maxXidWindow = 30 * time.Minute

// xidBatchSize is the most Xid events published in one batch.
const xidBatchSize = 100

// collectionSourceBusy is NVHV's reply while a source call is stuck: no check
// ran, so the Xid window was not read.
const collectionSourceBusy = "collection_source_busy"

// Monitor keeps what has been reported and publishes only what changed.
type Monitor struct {
	cfg Config

	// reported maps a fault's key to its fingerprint, for non-Xid checks. It is
	// updated only after a batch was delivered, so a failed publish is
	// recomputed on the next poll.
	reported map[string]fault

	failingSince    time.Time // zero while NVHV answers
	unreachableSent bool

	// lastTo is the end of the last Xid window that was read and delivered.
	lastTo time.Time

	// lastFailedReset is the latest failed GPU reset delivered, in Unix
	// microseconds, so each is sent once; zero for none in this boot.
	lastFailedReset int64

	// resetsFailingSince is when reading GPU reset lines started failing; zero
	// while it works. resetsErr is the last failure.
	resetsFailingSince time.Time
	resetsErr          error
	resetsRaised       bool

	// bootID stays the old boot until the reboot's HEALTHY event is delivered,
	// so a restart before then sends it again.
	bootID        string
	rebootPending bool

	// collection holds the running collection-failure episode of each kind of
	// check; a kind is absent while none of its checks fails to collect.
	collection map[string]*collectionEpisode

	// skipped holds the checks that NVHV's latest verdict skipped.
	skipped map[skippedCheck]bool

	// dcgm handles dcgm_health_* watches and DCGM outages when cfg.DCGM.Enabled
	// is true; nil when DCGM support is disabled.
	dcgm *dcgmTracker
}

type collectionEpisode struct {
	since time.Time
	sent  bool
}

// New returns a Monitor.
func New(cfg Config) *Monitor {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}

	// Round(0) strips the monotonic clock, so the wall clock stepping back is
	// seen.
	now := cfg.Now
	cfg.Now = func() time.Time { return now().Round(0) }

	if cfg.ProcessingStrategy == pb.ProcessingStrategy_UNSPECIFIED {
		cfg.ProcessingStrategy = pb.ProcessingStrategy_STORE_ONLY
	}

	if cfg.Xid.BootLookback <= 0 {
		cfg.Xid.BootLookback = DefaultBootLookback
	}

	if cfg.Xid.ProcessingStrategy == pb.ProcessingStrategy_UNSPECIFIED {
		cfg.Xid.ProcessingStrategy = cfg.ProcessingStrategy
	}

	m := &Monitor{cfg: cfg, reported: map[string]fault{}, collection: map[string]*collectionEpisode{}}
	m.applySavedState(cfg.SavedState)

	if cfg.DCGM.Enabled {
		m.dcgm = newDCGMTracker(cfg)
	}

	return m
}

// segment is one Evaluate call: the Xid window (from, to] and the successful
// GPU resets logged at to, published after the window's Xids.
type segment struct {
	from, to time.Time
	resets   []gpureset.Reset
	// stale: the clock is not past the saved window end. The node is still
	// checked, but the window is not advanced.
	stale bool
}

// Poll evaluates the Xid window up to now, split at each GPU reset,
// and publishes what changed. A failed segment stops the poll; the next poll
// resumes after the last delivered segment.
func (m *Monitor) Poll(ctx context.Context) {
	if !m.handleReboot(ctx) {
		return
	}

	segments, failed := m.segments(ctx)
	m.handleResetLines(ctx)

	if !m.publishFailedResets(ctx, failed) {
		return
	}

	for _, seg := range segments {
		if !m.evaluate(ctx, seg) {
			return
		}
	}
}

// handleResetLines raises NVHVGPUResetUnreadable once the GPU reset lines
// have been unreadable for CollectionFailureAfter, and clears it after they are
// read again. Without them, resets neither clear Xid faults nor reboot the node.
func (m *Monitor) handleResetLines(ctx context.Context) {
	failing := !m.resetsFailingSince.IsZero() &&
		(m.resetsRaised || m.cfg.Now().Sub(m.resetsFailingSince) >= m.cfg.CollectionFailureAfter)
	if failing == m.resetsRaised {
		return
	}

	msg := "GPU reset lines are read again"
	if failing {
		msg = "Cannot read the GPU reset lines in the host journal, so GPU resets do not clear Xid faults " +
			"and failed resets do not reboot the node: " + m.resetsErr.Error()
	}

	if m.publishOne(ctx, m.outageEvent(GPUResetUnreadableCheckName, msg, !failing)) {
		m.resetsRaised = failing
		m.saveState()
	}
}

// segments splits (lastTo, now] at each successful GPU reset, capped at
// maxXidWindow, so each reset event goes out in journal order among the Xids.
// It also returns the failed resets not sent yet.
func (m *Monitor) segments(ctx context.Context) ([]segment, []gpureset.Reset) {
	now := m.cfg.Now()

	// Clock stepped back: never mark time read before it is over.
	if !now.After(m.lastTo) {
		slog.Warn("The clock is behind the end of the last Xid window; Xid reading resumes when it passes it, "+
			"and Xid lines logged before that end are skipped",
			"windowEnd", m.lastTo, "now", now)

		return []segment{{from: m.lastTo, to: m.lastTo.Add(time.Microsecond), stale: true}}, nil
	}

	// Xid detection off: every Xid result is dropped, so skip a backlog older
	// than maxXidWindow instead of reading it.
	if !m.cfg.Xid.Enabled {
		from := m.lastTo
		if limit := now.Add(-maxXidWindow); from.Before(limit) {
			from = limit
		}

		return []segment{{from: from, to: now}}, nil
	}

	end := now
	if limit := m.lastTo.Add(maxXidWindow); end.After(limit) {
		end = limit
	}

	// Read up to now, past the capped end, so a failed reset is sent even while
	// the window is behind and NVHV fails.
	resets, err := m.cfg.Xid.Resets.Resets(ctx, m.lastTo, now)
	if err != nil {
		return []segment{m.unreadableResets(end, err)}, nil
	}

	m.resetsFailingSince = time.Time{}

	succeeded, failed := splitResets(resets, m.lastFailedReset)

	return splitWindow(m.lastTo, end, succeeded), failed
}

// splitWindow splits (from, end] at each successful reset in it.
func splitWindow(from, end time.Time, succeeded []gpureset.Reset) (out []segment) {
	for _, r := range succeeded {
		if r.Time.After(end) {
			break // read again once the window reaches it
		}

		if n := len(out); n > 0 && out[n-1].to.Equal(r.Time) {
			out[n-1].resets = append(out[n-1].resets, r)

			continue
		}

		out = append(out, segment{from: from, to: r.Time, resets: []gpureset.Reset{r}})
		from = r.Time
	}

	if end.After(from) {
		out = append(out, segment{from: from, to: end})
	}

	return out
}

// splitResets returns the successful resets and the failed resets after
// sentUpTo (Unix microseconds). A successful reset at or before a failed one of
// the same GPU is dropped: the failure is published first, and the success
// would clear it.
func splitResets(resets []gpureset.Reset, sentUpTo int64) (succeeded, failed []gpureset.Reset) {
	lastFailure := map[string]time.Time{} // resets are in journal order

	for _, r := range resets {
		if !r.Success {
			lastFailure[r.UUID] = r.Time
		}
	}

	for _, r := range resets {
		switch {
		case !r.Success && r.Time.UnixMicro() > sentUpTo:
			failed = append(failed, r)
		case r.Success && r.Time.After(lastFailure[r.UUID]):
			succeeded = append(succeeded, r)
		}
	}

	return succeeded, failed
}

// publishFailedResets sends failed GPU resets before NVHV is called: a failed
// reset can break NVML or the driver, and then every NVHV call fails, so a
// reboot request that waits for one is never sent.
func (m *Monitor) publishFailedResets(ctx context.Context, failed []gpureset.Reset) bool {
	if len(failed) == 0 {
		return true
	}

	if _, ok := m.publishXid(ctx, m.resetEvents(failed)); !ok {
		return false
	}

	m.lastFailedReset = failed[len(failed)-1].Time.UnixMicro()
	m.saveState()

	return true
}

// unreadableResets holds the window for up to CollectionFailureAfter so its
// resets are read later; after that its Xids are published without them, so a
// lasting failure does not stop Xid detection.
func (m *Monitor) unreadableResets(to time.Time, err error) segment {
	metrics.XidProcessingErrors.WithLabelValues(m.cfg.NodeName, metrics.ReasonResetLinesUnreadable).Inc()

	now := m.cfg.Now()
	if m.resetsFailingSince.IsZero() {
		m.resetsFailingSince = now
	}

	m.resetsErr = err

	// Once the outage is raised, a restart does not hold the window again.
	if !m.resetsRaised && now.Sub(m.resetsFailingSince) < m.cfg.CollectionFailureAfter {
		slog.Error("Read GPU reset lines; the Xid window is read again next poll", "error", err)

		return segment{from: m.lastTo, to: to, stale: true}
	}

	slog.Error("Read GPU reset lines; publishing the Xid window without its GPU resets",
		"failingSince", m.resetsFailingSince, "error", err)

	return segment{from: m.lastTo, to: to}
}

// evaluate calls NVHV for one segment and publishes its events. It reports
// whether the poll may go on.
func (m *Monitor) evaluate(ctx context.Context, seg segment) bool {
	callCtx, cancel := context.WithTimeout(ctx, m.cfg.RequestTimeout)

	// The window is sent when Xid is off too, so NVHV reads only the new
	// journal lines, not the whole boot.
	req := verdict.Request{XidFrom: &seg.from, XidTo: &seg.to}

	callStart := time.Now()
	v, err := m.cfg.Evaluate(callCtx, req)

	cancel()

	if ctx.Err() != nil {
		return false // shutting down; not an NVHV failure
	}

	metrics.EvaluateDuration.WithLabelValues(m.cfg.NodeName).Observe(time.Since(callStart).Seconds())

	if err != nil {
		slog.Warn("NVHV Evaluate failed", "error", err)
		metrics.Unreachable.WithLabelValues(m.cfg.NodeName).Set(1)
		metrics.EvaluateFailures.WithLabelValues(m.cfg.NodeName, failureCode(err)).Inc()
		m.handleUnreachable(ctx, err)

		return false
	}

	metrics.Unreachable.WithLabelValues(m.cfg.NodeName).Set(0)
	m.updateSkippedChecks(v)

	m.failingSince = time.Time{}

	m.handleReachable(ctx)

	if !m.handleVerdict(ctx, v) {
		return false
	}

	if seg.stale {
		return false
	}

	if m.cfg.Xid.Enabled {
		if check := xidUnread(v.Results); check != "" {
			slog.Warn("NVHV did not read the Xid window; it is read again next poll",
				"check", check, "windowStart", seg.from)

			return false
		}

		events := m.xidEvents(v.Results)

		rejected, ok := m.publishXid(ctx, append(events, m.resetEvents(seg.resets)...))
		if !ok {
			return false
		}

		m.countXIDs(events, rejected)
	}

	m.lastTo = seg.to
	m.saveState()

	return true
}

// The platform connector sorts by timestamp. Equal timestamps preserve wire order.
func (m *Monitor) stampBatch(events []*pb.HealthEvent) {
	now := m.cfg.Now()
	for _, e := range events {
		e.GeneratedTimestamp = timestamppb.New(now)
	}
}

// publishXid publishes Xid events in order, in batches. It returns the events
// that the platform connector refused for good, and whether the poll may go on.
func (m *Monitor) publishXid(ctx context.Context, events []*pb.HealthEvent) ([]*pb.HealthEvent, bool) {
	m.stampBatch(events)

	var rejected []*pb.HealthEvent

	for batch := range slices.Chunk(events, xidBatchSize) {
		accepted, err := m.cfg.Publish(ctx, batch)
		if err != nil {
			slog.Warn("Publish failed; the Xid window is read again next poll", "events", len(events), "error", err)

			return nil, false
		}

		if !accepted {
			rejected = append(rejected, batch...)
		}
	}

	return rejected, true
}

// handleReachable sends the healthy NVHVUnreachable event, once, after NVHV
// answers again following a raised NVHVUnreachable. It is retried on the next
// poll if it was not delivered.
func (m *Monitor) handleReachable(ctx context.Context) {
	if !m.unreachableSent {
		return
	}

	if m.publishOne(ctx, m.outageEvent(UnreachableCheckName, "NVHV is reachable again", true)) {
		m.unreachableSent = false
		m.saveState()
	}
}

// publishOne sends a single outage event and reports whether it was delivered;
// a failure is logged and the caller retries on the next poll.
func (m *Monitor) publishOne(ctx context.Context, e *pb.HealthEvent) bool {
	if _, err := m.cfg.Publish(ctx, []*pb.HealthEvent{e}); err != nil {
		slog.Warn("Publish failed; retrying next poll", "check", e.GetCheckName(), "error", err)

		return false
	}

	return true
}

// outageEvent is a node-level event of an outage check (NVHVUnreachable,
// NVHV<kind>CollectionFailure): fatal and CONTACT_SUPPORT while it lasts, and
// the same check name, healthy and with no entities, to clear it.
func (m *Monitor) outageEvent(checkName, message string, healthy bool) *pb.HealthEvent {
	action := pb.RecommendedAction_CONTACT_SUPPORT
	if healthy {
		action = pb.RecommendedAction_NONE
	}

	return &pb.HealthEvent{
		Version:            1,
		Agent:              m.cfg.Agent,
		NodeName:           m.cfg.NodeName,
		ComponentClass:     "Node",
		CheckName:          checkName,
		IsFatal:            !healthy,
		IsHealthy:          healthy,
		Message:            message,
		RecommendedAction:  action,
		GeneratedTimestamp: timestamppb.New(m.cfg.Now()),
		ProcessingStrategy: m.cfg.ProcessingStrategy,
	}
}

// handleUnreachable sends one NVHVUnreachable event once NVHV has been
// unreachable for longer than the threshold. Nothing else changes: a failed
// call neither raises nor clears a fault. The message follows the last failure:
// an incompatible schema needs the monitor or NVHV changed, not NVHV restarted.
func (m *Monitor) handleUnreachable(ctx context.Context, err error) {
	now := m.cfg.Now()
	if m.failingSince.IsZero() {
		m.failingSince = now
	}

	if m.unreachableSent || now.Sub(m.failingSince) < m.cfg.UnreachableAfter {
		return
	}

	msg := "NVHV is unreachable; check its logs and the GPU driver state"
	if errors.Is(err, nvhvclient.ErrIncompatibleSchema) {
		msg = "NVHV's verdict schema does not match this monitor; run an NVHV release it supports"
	}

	if m.publishOne(ctx, m.outageEvent(UnreachableCheckName, msg, false)) {
		m.unreachableSent = true
		m.saveState()
	}
}

// handleVerdict publishes the non-Xid faults that are new or changed since the
// last delivered batch. A PASS result forgets its faults, so they are reported
// again if they come back; nothing is sent for it. Faults missing from the
// verdict are kept: only a PASS ends one. When DCGM support is enabled,
// dcgm_health_* checks are handled by dcgmTracker with stateful baselines,
// recoveries, and outage tracking; otherwise dcgm_health_* results are ignored.
func (m *Monitor) handleVerdict(ctx context.Context, v *verdict.Verdict) bool {
	failed, collecting, disabledOnly := m.collectionByCategory(v)
	m.raiseCollectionFailures(ctx, failed)

	next := maps.Clone(m.reported)
	events := m.changedFaults(v.Results, next)

	var dp dcgmPlan
	if m.dcgm != nil {
		dp = m.dcgm.plan(v)
		events = append(events, dp.events...)
	}

	if len(events) > 0 {
		sortUnhealthyFirst(events)
		m.stampBatch(events)

		if _, err := m.cfg.Publish(ctx, events); err != nil {
			if m.dcgm != nil {
				m.dcgm.outages.keepTimers(dp.outages)
			}

			slog.Warn("Publish failed; events are recomputed next poll",
				"events", len(events), "error", err)

			return false
		}
	}

	m.reported = next
	m.commitDCGMPlan(dp)
	m.endCollectionEpisodes(ctx, failed, collecting, disabledOnly)

	return true
}

// changedFaults returns the events of the non-Xid, non-DCGM faults that are new
// or changed, and records them in next. A PASS result removes its faults from next.
func (m *Monitor) changedFaults(results []verdict.Result, next map[string]fault) []*pb.HealthEvent {
	var events []*pb.HealthEvent

	for _, r := range results {
		if m.handledByDCGM(r) {
			continue
		}

		switch {
		case r.Category == verdict.CategoryXid:
			// Published per window, not compared with the last poll.
		case isCollectionFailure(r):
			// Reported by raiseCollectionFailures, not as a fault of the node.
		case r.Severity == verdict.Pass && !r.Skipped:
			forget(next, r)
		case evaluated(r):
			f := newFault(r)
			if prev, ok := next[f.key()]; !ok || prev.fingerprint != f.fingerprint {
				next[f.key()] = f

				events = append(events, m.faultEvent(r))
			}
		}
	}

	return events
}

func (m *Monitor) handledByDCGM(r verdict.Result) bool {
	return isDCGMHealthCheck(r.CheckID) || (m.dcgm != nil && isDCGMBusyResult(r))
}

func (m *Monitor) commitDCGMPlan(dp dcgmPlan) {
	if m.dcgm == nil {
		return
	}

	m.dcgm.commit(dp)

	if dp.stateChanged {
		m.saveState()
	}
}

// sortUnhealthyFirst orders unhealthy events before healthy events so
// replacement faults are recorded before recoveries clear conditions or
// quarantine state.
func sortUnhealthyFirst(events []*pb.HealthEvent) {
	slices.SortStableFunc(events, func(a, b *pb.HealthEvent) int {
		switch {
		case !a.GetIsHealthy() && b.GetIsHealthy():
			return -1
		case a.GetIsHealthy() && !b.GetIsHealthy():
			return 1
		default:
			return 0
		}
	})
}

// forget drops the reported faults a PASS result covers: those of its check
// that share an entity with it. NVHV gives a PASS no affected entities and names
// its GPU only in the observed gpu_id, so that counts as its entity. A PASS that
// names no entity at all covers every fault of the check.
func forget(reported map[string]fault, r verdict.Result) {
	entities := r.AffectedEntities
	if len(entities) == 0 && r.ObservedStrings[observedGPU] != "" {
		entities = []string{r.ObservedStrings[observedGPU]}
	}

	for k, f := range reported {
		if f.checkID != r.CheckID {
			continue
		}

		shared := slices.ContainsFunc(f.entities, func(e string) bool { return slices.Contains(entities, e) })
		if len(entities) == 0 || shared {
			delete(reported, k)
		}
	}
}

// applySavedState continues from the state an earlier instance saved. An outage
// it had raised counts as raised, so its healthy event is sent when the outage
// ends and its unhealthy event is not sent again. With no saved window,
// reading starts now, so older Xids are not published again.
func (m *Monitor) applySavedState(s statefile.State) {
	m.unreachableSent = s.UnreachableRaised
	m.resetsRaised = s.GPUResetUnreadableRaised
	m.lastTo = fromUnixMicro(s.XidLastToMicros)
	m.lastFailedReset = s.LastFailedResetMicros
	m.bootID = s.BootID

	for _, category := range s.CollectionRaised {
		m.collection[category] = &collectionEpisode{since: m.cfg.Now(), sent: true}
	}

	switch {
	case m.lastTo.IsZero():
		m.lastTo = m.cfg.Now()
		m.bootID = m.cfg.BootID
	case m.bootID == "":
		// Saved before boot IDs were kept: taken as this boot.
		m.bootID = m.cfg.BootID
	case m.bootID != m.cfg.BootID:
		m.rebootPending = true
	}
}

// handleReboot clears the previous boot's Xid faults, then reads from
// Xid.BootLookback back. Until that HEALTHY event is delivered,
// polls stop and the old boot stays saved. It reports whether the poll may go on.
func (m *Monitor) handleReboot(ctx context.Context) bool {
	if !m.rebootPending {
		return true
	}

	if m.cfg.Xid.Enabled {
		e := m.xidHealthyEvent(nil, "Node rebooted; clearing the Xid faults of the previous boot")
		if !m.publishOne(ctx, e) {
			return false
		}
	}

	m.rebootPending = false
	m.bootID = m.cfg.BootID

	m.lastTo = m.cfg.Now().Add(-m.cfg.Xid.BootLookback)
	m.lastFailedReset = 0

	m.saveState()

	return true
}

// saveState writes the raised outage events, the Xid window end, the boot and
// the GPU inventory.
func (m *Monitor) saveState() {
	if m.cfg.Save == nil {
		return
	}

	s := statefile.State{
		UnreachableRaised:        m.unreachableSent,
		GPUResetUnreadableRaised: m.resetsRaised,
		CollectionRaised:         []string{},
		XidLastToMicros:          m.lastTo.UnixMicro(),
		LastFailedResetMicros:    m.lastFailedReset,
		BootID:                   m.bootID,
	}

	for category, ep := range m.collection {
		if ep.sent {
			s.CollectionRaised = append(s.CollectionRaised, category)
		}
	}

	slices.Sort(s.CollectionRaised)

	if m.dcgm != nil {
		m.dcgm.exportState(&s)
	} else {
		// Xid progress must not erase pending recoveries while DCGM is disabled.
		s.DCGMConnectivity = m.cfg.SavedState.DCGMConnectivity
		s.DCGMGPUCollection = m.cfg.SavedState.DCGMGPUCollection
		s.DCGMInventory = m.cfg.SavedState.DCGMInventory
		s.DCGMWatchFaults = m.cfg.SavedState.DCGMWatchFaults
		s.DCGMReplacedGPUs = m.cfg.SavedState.DCGMReplacedGPUs
	}

	if err := m.cfg.Save(s); err != nil {
		slog.Warn("Save state failed", "error", err)
	}
}

// fromUnixMicro is the time of Unix microseconds us; zero gives a zero time.
func fromUnixMicro(us int64) time.Time {
	if us <= 0 {
		return time.Time{}
	}

	return time.UnixMicro(us)
}

// failureCode labels a failed call: the gRPC status code, or IncompatibleSchema
// when NVHV's schema lacks something the monitor needs.
func failureCode(err error) string {
	if errors.Is(err, nvhvclient.ErrIncompatibleSchema) {
		return "IncompatibleSchema"
	}

	return status.Code(err).String()
}

// xidUnread returns the check that kept NVHV from reading the Xid window, or ""
// if it was read: NVHV was busy, or an Xid result is UNKNOWN or a collection
// failure. No Xid result counts as read: no Xid check applies, so there was
// nothing to find.
func xidUnread(results []verdict.Result) string {
	for _, r := range results {
		if r.CheckID == collectionSourceBusy {
			return r.CheckID
		}

		if r.Category == verdict.CategoryXid && !r.Skipped &&
			(r.Severity == verdict.Unknown || isCollectionFailure(r)) {
			return r.CheckID
		}
	}

	return ""
}
