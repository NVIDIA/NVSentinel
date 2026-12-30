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

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Limits of a NodeHealth object. The platform connector enforces the caps on the whole object, and the schema
// bounds each spec list. The schema bounds each list of status to MaxFaults items too. A seq list of status holds
// only open faults. A record list holds the records of one session, and a write over the bound fails.
const (
	// MaxEntities is the number of identity entities that a device entry keeps.
	MaxEntities = 8
	// MaxDevices is the number of device entries in one object.
	MaxDevices = 128
	// MaxFaults is the number of faults in one object.
	MaxFaults = 256
)

// NodeHealth holds the open faults of one node and the records of the consumers that act on them:
// fault-quarantine, node-drainer and fault-remediation. The platform connector writes the open faults in
// spec. Each consumer writes only its own section of status. The object has the name of its Node, and the
// Node is its owner.
//
// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster,shortName=nh,categories=nvsentinel
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Seq",type="integer",JSONPath=".spec.seq",description="The last write number"
// +kubebuilder:printcolumn:name="Session",type="integer",JSONPath=".status.faultQuarantine.session",description="The quarantine session"
// +kubebuilder:printcolumn:name="Quarantine",type="string",JSONPath=".status.faultQuarantine.state",description="The state of the quarantine session"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.status) || has(self.status)",message="status must not be removed"
// +kubebuilder:validation:XValidation:rule="!has(self.status) || ((!has(self.status.faultQuarantine) || self.status.faultQuarantine.reportAgainUpTo <= self.spec.seq) && (!has(self.status.nodeDrainer) || self.status.nodeDrainer.reportAgainUpTo <= self.spec.seq) && (!has(self.status.faultRemediation) || self.status.faultRemediation.reportAgainUpTo <= self.spec.seq))",message="reportAgainUpTo must not be above spec.seq"
//
//nolint:lll // kubebuilder markers must stay on one line
type NodeHealth struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// Spec holds the open faults of the node. Only the platform connector writes it.
	Spec NodeHealthSpec `json:"spec"`

	// Status holds one section for each consumer that acts on the faults. Each consumer writes only its own
	// section.
	// +optional
	Status NodeHealthStatus `json:"status,omitempty"`
}

// NodeHealthSpec holds the open faults of a node.
//
// +kubebuilder:validation:XValidation:rule="self.seq >= oldSelf.seq",message="spec.seq must not decrease"
type NodeHealthSpec struct {
	// Seq is the last write number. For each fault that it writes, the platform connector adds one to seq
	// and gives the new value to the fault. A write with no fault, such as a clear, also adds one.
	// +kubebuilder:validation:Minimum=0
	Seq int64 `json:"seq"`

	// Checks holds the open faults, in one entry for each check that reports them.
	// +optional
	// +kubebuilder:validation:MaxItems=128
	Checks []CheckEntry `json:"checks,omitempty"`
}

// CheckEntry holds the open faults of one check. Its agent, check, componentClass and version are part of
// the identity of each of its faults.
type CheckEntry struct {
	// Agent is the agent of the health events.
	Agent string `json:"agent"`

	// Check is the checkName of the health events.
	Check string `json:"check"`

	// ComponentClass is the componentClass of the health events.
	ComponentClass string `json:"componentClass"`

	// Version is the version of the health events.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=4294967295
	Version int64 `json:"version"`

	// Devices holds the faults of the check, in one entry for each set of identity entities.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=128
	Devices []DeviceEntry `json:"devices"`
}

// DeviceEntry holds the faults of one check that have the same identity entities. The identity entities
// of a health event are its entities, except the entity types that its detailEntities metadata key lists.
type DeviceEntry struct {
	// Entities are the identity entities of the faults, at most 8. A device entry with no entities is for
	// the whole node.
	// +optional
	// +kubebuilder:validation:MaxItems=8
	Entities []Entity `json:"entities,omitempty"`

	// Faults holds one fault for each error code.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=256
	Faults []Fault `json:"faults"`
}

// Entity is one entity of a health event, such as a GPU or a NIC port.
type Entity struct {
	// Type is the entity type, such as GPU_UUID.
	Type string `json:"type"`

	// Value is the entity value.
	Value string `json:"value"`
}

// Fault is one error code that one check reports for one device. Its fields come from the last health
// event that the platform connector wrote for it, except isFatal and seq. A fault stays fatal while it is
// open, and seq is its write number.
type Fault struct {
	// ErrorCode is the error code of the fault. It is empty when the health event has no error code.
	// +optional
	ErrorCode string `json:"errorCode,omitempty"`

	// IsFatal is true when a health event of the fault is fatal. A fatal fault stays fatal while it is open.
	// +optional
	IsFatal bool `json:"isFatal,omitempty"`

	// RecommendedAction is the name of the recommended action, such as RESTART_BM.
	// +optional
	RecommendedAction string `json:"recommendedAction,omitempty"`

	// CustomRecommendedAction is the custom recommended action of the health event.
	// +optional
	CustomRecommendedAction string `json:"customRecommendedAction,omitempty"`

	// EscalationActions is the escalation ladder of the health event: the actions to try, in order, from the
	// first tier. It is set only when RecommendedAction is USE_ESCALATION_LADDER.
	// +optional
	EscalationActions []string `json:"escalationActions,omitempty"`

	// QuarantineOverrides are the quarantine overrides of the health event.
	// +optional
	QuarantineOverrides *BehaviourOverrides `json:"quarantineOverrides,omitempty"`

	// DrainOverrides are the drain overrides of the health event.
	// +optional
	DrainOverrides *BehaviourOverrides `json:"drainOverrides,omitempty"`

	// Attributes holds each metadata key that the keepMetadata metadata key of the health event lists, with
	// its value.
	// +optional
	Attributes map[string]string `json:"attributes,omitempty"`

	// Seq is the write number of the last write of the fault. The event ID of the fault is the UID of the
	// object, a dash and this number.
	// +kubebuilder:validation:Minimum=1
	Seq int64 `json:"seq"`

	// GeneratedTimestamp is the generatedTimestamp of the last health event that the platform connector
	// wrote for the fault. When that event has no valid time, the platform connector uses its own clock.
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:Pattern=`^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{6}(Z|[+-]([01]\d|2[0-4]):([0-5]\d|60))$`
	GeneratedTimestamp metav1.MicroTime `json:"generatedTimestamp"`
}

// BehaviourOverrides are the overrides of a health event for one consumer.
type BehaviourOverrides struct {
	// Force makes the consumer act on the fault.
	// +optional
	Force bool `json:"force,omitempty"`

	// Skip makes the consumer skip the fault.
	// +optional
	Skip bool `json:"skip,omitempty"`
}

// NodeHealthStatus holds the records of the consumers that act on the open faults. Each consumer writes only
// its own section.
//
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.faultQuarantine) || has(self.faultQuarantine)",message="status.faultQuarantine must not be removed"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.nodeDrainer) || has(self.nodeDrainer)",message="status.nodeDrainer must not be removed"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.faultRemediation) || has(self.faultRemediation)",message="status.faultRemediation must not be removed"
//
//nolint:lll // kubebuilder markers must stay on one line
type NodeHealthStatus struct {
	// FaultQuarantine is the section of fault-quarantine.
	// +optional
	FaultQuarantine *FaultQuarantineStatus `json:"faultQuarantine,omitempty"`

	// NodeDrainer is the section of node-drainer.
	// +optional
	NodeDrainer *NodeDrainerStatus `json:"nodeDrainer,omitempty"`

	// FaultRemediation is the section of fault-remediation.
	// +optional
	FaultRemediation *FaultRemediationStatus `json:"faultRemediation,omitempty"`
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

// FaultQuarantineStatus is the section of fault-quarantine.
//
// +kubebuilder:validation:XValidation:rule="self.session >= oldSelf.session",message="session must not decrease"
// +kubebuilder:validation:XValidation:rule="self.reportAgainUpTo >= oldSelf.reportAgainUpTo",message="reportAgainUpTo must not decrease"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.endedUpTo) || (has(self.endedUpTo) && self.endedUpTo >= oldSelf.endedUpTo)",message="endedUpTo must not decrease"
//
//nolint:lll // kubebuilder markers must stay on one line
type FaultQuarantineStatus struct {
	// Session is the number of the latest quarantine session. It increases by one in the write that records
	// the start of a quarantine.
	// +kubebuilder:validation:Minimum=0
	Session int64 `json:"session"`

	// State is the state of the latest session: Quarantined, WouldQuarantine, Released or Cancelled.
	// +optional
	State QuarantineState `json:"state,omitempty"`

	// ReportAgainUpTo is a report-again request for each open fault whose seq is at or below it. After the
	// platform connector sees the request, it writes the next repeat of each of these faults. The platform
	// connector sees the request when it reads or writes the object. At a repeat, it reads the object again if
	// it last read or wrote the object at least one minute before.
	// +kubebuilder:validation:Minimum=0
	ReportAgainUpTo int64 `json:"reportAgainUpTo"`

	// EndedUpTo is the spec.seq that fault-quarantine read when it recorded the end of a session, Released or
	// Cancelled. Each entry of the quarantine annotation of an ended session has a seq at or below it. So
	// fault-quarantine can tell a late report of an uncordon on an ended session from one on a later session.
	// +optional
	// +kubebuilder:validation:Minimum=0
	EndedUpTo int64 `json:"endedUpTo,omitempty"`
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

// NodeDrainerStatus is the section of node-drainer. Its records count only while its session is the
// active quarantine session.
//
// +kubebuilder:validation:XValidation:rule="self.session >= oldSelf.session",message="session must not decrease"
// +kubebuilder:validation:XValidation:rule="self.reportAgainUpTo >= oldSelf.reportAgainUpTo",message="reportAgainUpTo must not decrease"
//
//nolint:lll // kubebuilder markers must stay on one line
type NodeDrainerStatus struct {
	// Session is the quarantine session of the records in this section.
	// +kubebuilder:validation:Minimum=0
	Session int64 `json:"session"`

	// Method is the drain method of the session, BuiltIn or Custom. It is empty until node-drainer chooses it.
	// +optional
	Method string `json:"method,omitempty"`

	// RuleSet is the drain rule set of the session. Empty is the default rule set.
	// +optional
	RuleSet string `json:"ruleSet,omitempty"`

	// ReportAgainUpTo is a report-again request, which node-drainer makes when a drain fails.
	// +kubebuilder:validation:Minimum=0
	ReportAgainUpTo int64 `json:"reportAgainUpTo"`

	// Drains are the drain records of the session.
	// +optional
	// +kubebuilder:validation:MaxItems=256
	Drains []DrainRecord `json:"drains,omitempty"`

	// Skipped are the seq numbers of the open faults that node-drainer skipped. They count as drained.
	// +optional
	// +kubebuilder:validation:MaxItems=256
	Skipped []int64 `json:"skipped,omitempty"`

	// Stopped are the seq numbers of the open faults that a drain stop rule set stopped.
	// +optional
	// +kubebuilder:validation:MaxItems=256
	Stopped []int64 `json:"stopped,omitempty"`
}

// DrainRecord is one drain of a quarantine session.
type DrainRecord struct {
	// Scope is the entity that a partial drain covers. A record with no scope drains the whole node.
	// +optional
	Scope *Entity `json:"scope,omitempty"`

	// State is Running, Succeeded or Failed.
	State RecordState `json:"state"`

	// Faults are the seq numbers of the open faults that the drain covers.
	// +optional
	// +kubebuilder:validation:MaxItems=256
	Faults []int64 `json:"faults,omitempty"`

	// StartedAt is the start of the drain, on the clock of node-drainer. The drain timeout counts from it.
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:Pattern=`^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{6}(Z|[+-]([01]\d|2[0-4]):([0-5]\d|60))$`
	StartedAt metav1.MicroTime `json:"startedAt"`

	// FinishedAt is the end of the drain.
	// +optional
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:Pattern=`^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{6}(Z|[+-]([01]\d|2[0-4]):([0-5]\d|60))$`
	FinishedAt *metav1.MicroTime `json:"finishedAt,omitempty"`

	// Request is the name of the custom drain of the record. It is empty for a built-in drain.
	// +optional
	Request string `json:"request,omitempty"`

	// Force is true when a fault that started or joined the record set drainOverrides.force in a built-in drain.
	// The record keeps it after that fault clears. A custom drain reads no force, so its records never set it.
	// +optional
	Force bool `json:"force,omitempty"`

	// DryRun is true for a record that node-drainer wrote in dry run.
	// +optional
	DryRun bool `json:"dryRun,omitempty"`
}

// FaultRemediationStatus is the section of fault-remediation. Its records count only while its session is
// the active quarantine session.
//
// +kubebuilder:validation:XValidation:rule="self.session >= oldSelf.session",message="session must not decrease"
// +kubebuilder:validation:XValidation:rule="self.reportAgainUpTo >= oldSelf.reportAgainUpTo",message="reportAgainUpTo must not decrease"
//
//nolint:lll // kubebuilder markers must stay on one line
type FaultRemediationStatus struct {
	// Session is the quarantine session of the records in this section.
	// +kubebuilder:validation:Minimum=0
	Session int64 `json:"session"`

	// ReportAgainUpTo is a report-again request, which fault-remediation makes when a remediation attempt
	// finishes.
	// +kubebuilder:validation:Minimum=0
	ReportAgainUpTo int64 `json:"reportAgainUpTo"`

	// Remediations are the remediation records of the session.
	// +optional
	// +kubebuilder:validation:MaxItems=256
	Remediations []RemediationRecord `json:"remediations,omitempty"`

	// Stopped are the seq numbers of the open faults that a remediation stop rule set stopped.
	// +optional
	// +kubebuilder:validation:MaxItems=256
	Stopped []int64 `json:"stopped,omitempty"`

	// Escalations are the escalation ladders of the faults of the session, one for each fault key.
	// +optional
	// +kubebuilder:validation:MaxItems=256
	Escalations []Escalation `json:"escalations,omitempty"`

	// EscalationsSession is the quarantine session of the escalations. The escalations count only while it is the
	// session of this section. A writer that does not know the escalations can start a new session and leave them.
	// +optional
	// +kubebuilder:validation:Minimum=0
	EscalationsSession int64 `json:"escalationsSession,omitempty"`
}

// Escalation is the escalation ladder of one fault: the tiers that fault-remediation runs for the fault, in order,
// and the tier that it runs now.
type Escalation struct {
	// FaultKey is the key of the fault: its component class, check, entities and error code.
	// +kubebuilder:validation:MinLength=1
	FaultKey string `json:"faultKey"`

	// Ladder holds the actions of the tiers, from the first tier. It has only the tiers that fault-remediation can
	// run. It has no upper bound, because the escalationActions of a fault have none.
	// +kubebuilder:validation:MinItems=1
	Ladder []string `json:"ladder"`

	// Tier is the current tier, from 1.
	// +kubebuilder:validation:Minimum=1
	Tier int64 `json:"tier"`

	// Request is the name of the maintenance CR of the current tier. It is empty when the tier has no maintenance CR:
	// CONTACT_SUPPORT, or a tier that the attempt cap stopped.
	// +optional
	Request string `json:"request,omitempty"`

	// Ended is true when the ladder ended and the node stays with the operator.
	// +optional
	Ended bool `json:"ended,omitempty"`

	// DryRun is true when fault-remediation recorded the ladder in dry-run mode.
	// +optional
	DryRun bool `json:"dryRun,omitempty"`
}

// RemediationRecord is one remediation attempt of a quarantine session.
type RemediationRecord struct {
	// Target is the entity that the remediation acts on. A record with no target acts on the whole node.
	// +optional
	Target *Entity `json:"target,omitempty"`

	// Action is the remediation action, such as RESTART_BM.
	Action string `json:"action"`

	// RuleSet is the remediation rule set that selected the action. Empty is the default rule set.
	// +optional
	RuleSet string `json:"ruleSet,omitempty"`

	// Fault is the seq number of the fault that the remediation is for.
	Fault int64 `json:"fault"`

	// StartedSeq is the spec.seq that fault-remediation read when it decided on the remediation. When
	// fault-remediation records Running, it raises startedSeq to the spec.seq of its second read.
	StartedSeq int64 `json:"startedSeq"`

	// State is Pending, Running, Succeeded or Failed.
	State RecordState `json:"state"`

	// Request is the name of the maintenance CR.
	// +optional
	Request string `json:"request,omitempty"`

	// DryRun is true for a record that fault-remediation wrote in dry run.
	// +optional
	DryRun bool `json:"dryRun,omitempty"`

	// Escalated is true for a record that starts a tier after the first tier of an escalation ladder. The attempt cap
	// does not count it.
	// +optional
	Escalated bool `json:"escalated,omitempty"`

	// FinishedSeq is the spec.seq that fault-remediation read when the record ended. A write of the fault with a
	// higher seq came after the end.
	// +optional
	// +kubebuilder:validation:Minimum=0
	FinishedSeq int64 `json:"finishedSeq,omitempty"`

	// RequestNotCreated is true for a Failed record that ended before its maintenance CR existed, for example because a
	// record of a superseding group covered its fault, or because the attempt cap stopped it.
	// +optional
	RequestNotCreated bool `json:"requestNotCreated,omitempty"`
}

// NodeHealthList is a list of NodeHealth objects.
//
// +kubebuilder:object:root=true
type NodeHealthList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []NodeHealth `json:"items"`
}
