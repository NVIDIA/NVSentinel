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

package datastore

import (
	"context"
	"errors"
	"time"

	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
)

// NodeStore keeps the state of each node for the consumers of health events: fault-quarantine, node-drainer
// and fault-remediation (ADR-067). In each pass for a node, a consumer reads a view of the node and records
// its decisions in its own section. Every provider implements it, so each consumer has one reconcile loop
// for all providers.
type NodeStore interface {
	// Watch checks that the stored state can keep each field that the consumer writes. Then it starts the watch
	// and returns when View can answer.
	//
	// After Watch returns, it sends the name of each node whose state can have changed for the consumer. It first
	// sends every node that has state. Then it sends a node at each change of an input of the consumer. At each
	// resync, it sends every node again. A write of the consumer to its own section does not send the node. A
	// name can come again while a pass for the node runs.
	//
	// The channel closes after ctx ends. It closes earlier only when the provider can no longer watch, and the
	// provider then logs the cause. A consumer that sees the channel close while ctx is live must stop, because
	// no change reaches it after that. Call Watch once for each NodeStore. The consumer watches its other inputs,
	// such as Nodes, itself.
	Watch(ctx context.Context) (<-chan string, error)

	// View returns the current state of one node, whatever started the pass: the open faults, the quarantine
	// session and the records of each consumer. Each fault and record has an order key. View returns
	// ErrNotSynced until Watch returns. It returns nil and no error only for a synced node that has no state. It
	// never returns a state that is older than a write of this NodeStore for the node.
	//
	// In Kubernetes mode, the view has every open fault. In database mode, View does not return every open
	// fault. It returns only the faults that hold the node and the faults that the consumer has not decided yet.
	View(ctx context.Context, node string) (*NodeView, error)

	// Recheck reads the stored state of v.Node again from its source, not from the cache of View. It returns
	// ErrViewChanged when the state is gone, or when another object or a later change of the faults holds it: in
	// Kubernetes mode, another UID or another metadata.generation. A change of spec, by the platform connector or
	// by hand, changes the generation, and a write of a consumer to its section does not. A consumer calls it right
	// before a one-shot action that a stale view must not start. fault-quarantine calls it right before it uncordons a
	// node, so a fault that opened again while the cache lagged keeps the node cordoned. node-drainer calls it right
	// before it creates a custom drain, so a fault that cleared while the cache lagged gets no custom drain.
	Recheck(ctx context.Context, v *NodeView) error

	// RecordQuarantine records the start of a quarantine session in the section of fault-quarantine: the next
	// session number, and Quarantined, or WouldQuarantine for q.DryRun.
	//
	// Each write method fails when v is nil. In Kubernetes mode, it fails with ErrViewChanged when the stored
	// state changed after the view or is gone. Then the consumer reads a new view and decides again. It never
	// writes the same values again with the old view. After a successful write, the method sets v.Version and
	// the section of v that it wrote. So the consumer can write again in the same pass.
	//
	// Each write method fails with no write when the section is not the section of the consumer of the store.
	RecordQuarantine(ctx context.Context, v *NodeView, q Quarantine) error

	// RecordRelease records the end of the session: Released, or Cancelled for r.Cancelled. A cancel also sets
	// the report-again request of fault-quarantine to v.Latest in the same write. A cancel when no session holds
	// the node is for a session that started with no record, so it takes the next session number. The write
	// also raises EndedUpTo to v.Latest.
	RecordRelease(ctx context.Context, v *NodeView, r Release) error

	// RecordDrain writes the section of node-drainer. Each write of node-drainer can change its records,
	// decisions and report-again request together, so node-drainer passes the whole section.
	//
	// RecordDrain fails with no write when d.ReportAgainUpTo is above v.Latest. In Kubernetes mode, the write
	// removes each order key that is not an open fault of v. It removes such a key from the faults of each record,
	// from skipped and from stopped. It keeps each record. The consumer reads its section from v after the write,
	// because the stored section can differ.
	RecordDrain(ctx context.Context, v *NodeView, d DrainStatus) error

	// RecordRemediation writes the section of fault-remediation, as RecordDrain does for node-drainer. In
	// Kubernetes mode, the write removes from stopped each order key that is not an open fault of v. It keeps
	// each record whole, also its Fault.
	RecordRemediation(ctx context.Context, v *NodeView, r RemediationStatus) error

	// RequestReportAgain raises the report-again request of fault-quarantine to upTo, which must not be above
	// v.Latest. It writes nothing when the request is already at upTo or above, so the request never goes down.
	// fault-quarantine needs it after a CREATE reset of its circuit breaker. upTo is the Latest of the view at
	// the reset. fault-quarantine uses the same upTo when it writes again after ErrViewChanged. So a fault that
	// opened after the reset still counts.
	//
	// The other consumers make their requests in RecordDrain and RecordRemediation, and a cancel makes one in
	// RecordRelease.
	RequestReportAgain(ctx context.Context, v *NodeView, upTo OrderKey) error
}

// Consumer is a module that reads and writes a NodeStore.
type Consumer string

// The consumers of a NodeStore. Each name is the name of the change-stream client of the module with a database.
const (
	// ConsumerFaultQuarantine is the fault-quarantine module.
	ConsumerFaultQuarantine Consumer = "fault-quarantine"
	// ConsumerNodeDrainer is the node-drainer module.
	ConsumerNodeDrainer Consumer = "node-drainer"
	// ConsumerFaultRemediation is the fault-remediation module.
	ConsumerFaultRemediation Consumer = "fault-remediation"
)

// ErrNodeStoreUnsupported is the error of each NodeStore method of a provider that does not implement
// NodeStore yet.
var ErrNodeStoreUnsupported = errors.New("the datastore provider does not implement NodeStore yet")

var (
	// ErrNotSynced is the error of View before Watch returns, because the store has not read the state of the
	// nodes yet.
	ErrNotSynced = errors.New("the node store has not read the state of the nodes yet")

	// ErrViewChanged is the error of a write when the stored state changed after the view, or is gone. The
	// consumer then reads a new view and decides again.
	ErrViewChanged = errors.New("the state of the node changed after the view")
)

// OrderKey puts faults and records in order: a larger key is newer. One key identifies one fault of a node,
// because the records refer to a fault only by its key. In Kubernetes mode, it is a write number of the
// NodeHealth object of the node. In database mode, the creation time of an event alone cannot be the key,
// because the events of one batch can share it.
type OrderKey int64

// NodeView is the state of one node as View read it. The write methods take it back, so that each write
// is conditional on the state that the consumer read.
type NodeView struct {
	// Node is the name of the node.
	Node string

	// NodeUID is the UID of the Node that the state belongs to. A consumer treats the state of an earlier
	// Node with the same name as not there.
	NodeUID string

	// ID identifies the stored state: the UID of the NodeHealth object in Kubernetes mode. Each event ID
	// starts with it.
	ID string

	// Version is the version of the stored state that View read: its resourceVersion in Kubernetes mode.
	Version string

	// Generation is the version of the faults of the stored state: metadata.generation in Kubernetes mode. A
	// change of spec changes it, and a write of a consumer to its section does not.
	Generation int64

	// Latest is the newest order key of the state: spec.seq in Kubernetes mode. A report-again request and
	// a remediation record store it.
	Latest OrderKey

	// Faults are the open faults, in the order of the stored state.
	Faults []NodeFault

	// Quarantine is the section of fault-quarantine, nil until its first write.
	Quarantine *QuarantineStatus

	// Drain is the section of node-drainer, nil until its first write.
	Drain *DrainStatus

	// Remediation is the section of fault-remediation, nil until its first write.
	Remediation *RemediationStatus
}

// NodeFault is one open fault of a node.
type NodeFault struct {
	// Order is the order key of the fault. It changes each time the platform connector writes the fault
	// again.
	Order OrderKey

	// Event is the fault as one health event, which the decision code of the consumers reads.
	Event *protos.HealthEvent
}

// QuarantineState is the state of a quarantine session.
type QuarantineState string

// The states of a quarantine session.
const (
	// QuarantineStateQuarantined means that the session holds the node.
	QuarantineStateQuarantined QuarantineState = "Quarantined"
	// QuarantineStateWouldQuarantine means that the session holds the node in dry run, with no cordon.
	QuarantineStateWouldQuarantine QuarantineState = "WouldQuarantine"
	// QuarantineStateReleased means that fault-quarantine released the node at the end of the session.
	QuarantineStateReleased QuarantineState = "Released"
	// QuarantineStateCancelled means that the session ended with no release by fault-quarantine. Someone else
	// uncordoned or untainted the node, or fault-quarantine left dry run.
	QuarantineStateCancelled QuarantineState = "Cancelled"
)

// QuarantineStatus is the section of fault-quarantine.
type QuarantineStatus struct {
	// Session is the number of the latest quarantine session.
	Session int64

	// State is the state of the latest session.
	State QuarantineState

	// ReportAgainUpTo is the report-again request of fault-quarantine for each open fault whose order key is
	// at or below it. After the platform connector sees the request, it writes the next repeat of each of
	// these faults. In Kubernetes mode, it sees the request when it reads or writes the NodeHealth object. At
	// a repeat, it reads the object again if it last read or wrote the object at least one minute before.
	ReportAgainUpTo OrderKey

	// EndedUpTo is the Latest of the view on which fault-quarantine recorded the end of a session. Each entry of
	// the quarantine annotation of an ended session has an order key at or below it.
	EndedUpTo OrderKey
}

// Holds reports whether the latest session holds the node: its state is Quarantined or WouldQuarantine. It is
// false for a nil section.
func (s *QuarantineStatus) Holds() bool {
	return s != nil && (s.State == QuarantineStateQuarantined || s.State == QuarantineStateWouldQuarantine)
}

// ActiveFor reports whether the latest session holds the node for a consumer: Quarantined, or WouldQuarantine for
// a consumer in dry run (ADR-067, "Quarantine sessions"). A consumer that is not in dry run treats WouldQuarantine
// as no quarantine. It is false for a nil section.
func (s *QuarantineStatus) ActiveFor(dryRun bool) bool {
	return s != nil && (s.State == QuarantineStateQuarantined || (dryRun && s.State == QuarantineStateWouldQuarantine))
}

// RecordState is the state of a drain record or a remediation record.
type RecordState string

// The states of drain records and remediation records.
const (
	// RecordStatePending means that the maintenance CR does not exist yet.
	RecordStatePending RecordState = "Pending"
	// RecordStateRunning means that the drain or the maintenance CR has not finished.
	RecordStateRunning RecordState = "Running"
	// RecordStateSucceeded means that the drain or the maintenance CR succeeded.
	RecordStateSucceeded RecordState = "Succeeded"
	// RecordStateFailed means that the drain or the maintenance CR failed, or that the maintenance CR is gone.
	RecordStateFailed RecordState = "Failed"
)

// DrainStatus is the section of node-drainer. Its records count only while Session is the active
// quarantine session.
type DrainStatus struct {
	// Session is the quarantine session of the records.
	Session int64

	// Method is the drain method of the session, BuiltIn or Custom. It is empty until node-drainer chooses it.
	Method string

	// RuleSet is the drain rule set of the session. Empty is the default rule set.
	RuleSet string

	// ReportAgainUpTo is the report-again request of node-drainer.
	ReportAgainUpTo OrderKey

	// Drains are the drain records of the session.
	Drains []DrainRecord

	// Skipped are the open faults that node-drainer skipped. They count as drained.
	Skipped []OrderKey

	// Stopped are the open faults that a drain stop rule set stopped.
	Stopped []OrderKey
}

// DrainRecord is one drain of a quarantine session.
type DrainRecord struct {
	// Scope is the entity that a partial drain covers, nil for the whole node.
	Scope *Entity

	// State is Running, Succeeded or Failed.
	State RecordState

	// Faults are the open faults that the drain covers.
	Faults []OrderKey

	// StartedAt is the start of the drain timeout. In Kubernetes mode, it is the start of the record on the
	// clock of node-drainer. In database mode, it is the creation time of the earliest event of the record.
	StartedAt time.Time

	// FinishedAt is the end of the drain, zero while it runs.
	FinishedAt time.Time

	// Request is the name of the custom drain of the record, empty for a built-in drain.
	Request string

	// Force is true when a fault that started or joined the record set drainOverrides.force in a built-in drain.
	// The record keeps it after that fault clears. A custom drain reads no force, so its records never set it.
	Force bool

	// DryRun is true for a record that node-drainer wrote in dry run.
	DryRun bool
}

// RemediationStatus is the section of fault-remediation. Its records count only while Session is the
// active quarantine session.
type RemediationStatus struct {
	// Session is the quarantine session of the records.
	Session int64

	// ReportAgainUpTo is the report-again request of fault-remediation.
	ReportAgainUpTo OrderKey

	// Remediations are the remediation records of the session.
	Remediations []RemediationRecord

	// Stopped are the open faults that a remediation stop rule set stopped.
	Stopped []OrderKey

	// Escalations are the escalation ladders of the faults of the session, one for each fault key.
	Escalations []Escalation
}

// Escalation is the escalation ladder of one fault: the tiers that fault-remediation runs for the fault, in order,
// and the tier that it runs now.
type Escalation struct {
	// FaultKey is the key of the fault: its component class, check, entities and error code.
	FaultKey string

	// Ladder holds the actions of the tiers, from the first tier.
	Ladder []string

	// Tier is the current tier, from 1.
	Tier int

	// Request is the name of the maintenance CR of the current tier. It is empty when the tier has no maintenance CR:
	// CONTACT_SUPPORT, or a tier that the attempt cap stopped.
	Request string

	// Ended is true when the ladder ended and the node stays with the operator.
	Ended bool

	// DryRun is true when fault-remediation recorded the ladder in dry-run mode.
	DryRun bool
}

// RemediationRecord is one remediation attempt of a quarantine session.
type RemediationRecord struct {
	// Target is the entity that the remediation acts on, nil for the whole node.
	Target *Entity

	// Action is the remediation action, such as RESTART_BM.
	Action string

	// RuleSet is the remediation rule set that selected the action. Empty is the default rule set.
	RuleSet string

	// Fault is the fault that the remediation is for.
	Fault OrderKey

	// Started is the Latest of the view in which fault-remediation decided on the remediation. When
	// fault-remediation records Running, it raises Started to the Latest of its second read. A record covers
	// no fault whose key is above Started.
	Started OrderKey

	// State is Pending, Running, Succeeded or Failed.
	State RecordState

	// Request is the name of the maintenance CR.
	Request string

	// DryRun is true for a record that fault-remediation wrote in dry run.
	DryRun bool

	// Escalated is true for a record that starts a tier after the first tier of an escalation ladder. The attempt cap
	// does not count it.
	Escalated bool

	// Finished is the Latest of the view in which fault-remediation recorded the end of the record, zero while the
	// record has not ended. A write of a fault with a larger key came after the end.
	Finished OrderKey

	// RequestNotCreated is true for a Failed record that ended before its maintenance CR existed.
	RequestNotCreated bool
}

// Quarantine is the start of a quarantine session.
type Quarantine struct {
	// DryRun records WouldQuarantine in place of Quarantined.
	DryRun bool
}

// Release is the end of a quarantine session.
type Release struct {
	// Cancelled records Cancelled in place of Released. The same write makes a report-again request.
	Cancelled bool
}

// UnsupportedNodeStore is the NodeStore of a provider that does not implement NodeStore yet. Each of its
// methods returns ErrNodeStoreUnsupported.
type UnsupportedNodeStore struct{}

func (UnsupportedNodeStore) Watch(context.Context) (<-chan string, error) {
	return nil, ErrNodeStoreUnsupported
}

func (UnsupportedNodeStore) View(context.Context, string) (*NodeView, error) {
	return nil, ErrNodeStoreUnsupported
}

func (UnsupportedNodeStore) Recheck(context.Context, *NodeView) error {
	return ErrNodeStoreUnsupported
}

func (UnsupportedNodeStore) RecordQuarantine(context.Context, *NodeView, Quarantine) error {
	return ErrNodeStoreUnsupported
}

func (UnsupportedNodeStore) RecordRelease(context.Context, *NodeView, Release) error {
	return ErrNodeStoreUnsupported
}

func (UnsupportedNodeStore) RecordDrain(context.Context, *NodeView, DrainStatus) error {
	return ErrNodeStoreUnsupported
}

func (UnsupportedNodeStore) RecordRemediation(context.Context, *NodeView, RemediationStatus) error {
	return ErrNodeStoreUnsupported
}

func (UnsupportedNodeStore) RequestReportAgain(context.Context, *NodeView, OrderKey) error {
	return ErrNodeStoreUnsupported
}
