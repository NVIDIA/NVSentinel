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

package kubernetes

import (
	"encoding/json"
	"reflect"
	"slices"
	"strconv"
	"time"

	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/store-client/api/v1alpha1"
)

// WriteReason is why the connector wrote the object of a node.
type WriteReason string

// The reasons of a write. One write can have more than one.
const (
	// ReasonOpen is a new fault.
	ReasonOpen WriteReason = "open"
	// ReasonChange is a fault that became fatal, or whose action or override flags changed.
	ReasonChange WriteReason = "change"
	// ReasonClear is a healthy event that removed a fault.
	ReasonClear WriteReason = "clear"
	// ReasonReportAgain is a repeat that a report-again request of a consumer asked for.
	ReasonReportAgain WriteReason = "report_again"
	// ReasonForcePublish is a repeat that the forcePublish key of the event asked for.
	ReasonForcePublish WriteReason = "force_publish"
)

// batch applies the events of one batch for one node to the copy of the object of the node. It keeps what
// changes, so that one write makes all the changes. It keeps the entries of the copy at their indexes and
// appends new entries. So the write can change the copy one field at a time.
type batch struct {
	node string
	// seq is spec.seq of the copy, and reportAgainUpTo the largest report-again request in its status.
	seq, reportAgainUpTo int64
	checks               []*workCheck
	// copyChecks is the number of check entries in the copy.
	copyChecks int
	// forced holds the faults that the connection already wrote because of forcePublish.
	forced map[string]bool
	now    time.Time

	// cleared is true when a healthy event removed a fault of the copy.
	cleared bool
	// written holds the faults to write, in the order of their first write in the batch.
	written []*workFault
	// forcedNow holds the faults that this batch writes for events with forcePublish.
	forcedNow []string
	// rejected holds the new faults that found no room, unless a later event of the batch opened them.
	rejected map[string]bool
	// quietRepeat is true when a repeat of an open fault caused no write.
	quietRepeat bool
	// forcedRepeat is true when such a repeat set forcePublish, which the connection already used for the fault.
	forcedRepeat bool
	// unmatchedClear is true when a healthy event found no open fault of the copy to clear.
	unmatchedClear bool
	// newSeq is spec.seq after the write.
	newSeq int64
}

type workCheck struct {
	id checkID
	// index is the index of the entry in the copy, or -1 for a new entry. The same holds for devices and
	// faults.
	index   int
	devices []*workDevice
}

type workDevice struct {
	entities []v1alpha1.Entity
	index    int
	faults   []*workFault
}

type workFault struct {
	index int
	// orig is the fault as the copy has it, and cur the fault after the batch.
	orig, cur v1alpha1.Fault
	written   bool
	removed   bool
	reason    WriteReason
}

func newBatch(node string, object *v1alpha1.NodeHealth, forced map[string]bool, now time.Time) *batch {
	b := &batch{node: node, forced: forced, now: now, rejected: map[string]bool{}}
	if object == nil {
		return b
	}

	b.seq = object.Spec.Seq
	b.reportAgainUpTo = largestReportAgainUpTo(&object.Status)
	b.copyChecks = len(object.Spec.Checks)

	for i, entry := range object.Spec.Checks {
		check := &workCheck{
			id: checkID{agent: entry.Agent, check: entry.Check, componentClass: entry.ComponentClass,
				version: entry.Version},
			index: i,
		}

		for j, device := range entry.Devices {
			work := &workDevice{entities: device.Entities, index: j}
			for k, fault := range device.Faults {
				work.faults = append(work.faults, &workFault{index: k, orig: fault, cur: fault})
			}

			check.devices = append(check.devices, work)
		}

		b.checks = append(b.checks, check)
	}

	return b
}

func largestReportAgainUpTo(status *v1alpha1.NodeHealthStatus) int64 {
	var largest int64

	if s := status.FaultQuarantine; s != nil {
		largest = max(largest, s.ReportAgainUpTo)
	}

	if s := status.NodeDrainer; s != nil {
		largest = max(largest, s.ReportAgainUpTo)
	}

	if s := status.FaultRemediation; s != nil {
		largest = max(largest, s.ReportAgainUpTo)
	}

	return largest
}

// apply applies one event, in the order of the batch.
func (b *batch) apply(e *protos.HealthEvent) {
	if e.GetIsHealthy() {
		b.clear(e)

		return
	}

	if !stored(e) {
		return
	}

	id := checkOf(e)
	entities := identityEntities(e)

	for _, code := range errorCodes(e) {
		b.report(e, id, entities, code)
	}
}

// clear removes each open fault that healthy event h clears. A healthy event that finds no open fault of the
// copy sets unmatchedClear, also when it removes a fault that the batch opened. Then the writer checks the
// object as it is now before it accepts the batch. Another writer can have opened the fault after this writer
// read the copy.
func (b *batch) clear(h *protos.HealthEvent) {
	id := checkOf(h)
	matched := false

	for _, check := range b.checks {
		if check.id != id {
			continue
		}

		for _, device := range check.devices {
			for _, fault := range device.faults {
				if fault.removed || !clears(h, fault.cur.ErrorCode, device.entities) {
					continue
				}

				fault.removed = true
				matched = matched || fault.index >= 0
			}
		}
	}

	b.cleared = b.cleared || matched
	b.unmatchedClear = b.unmatchedClear || !matched
}

// report applies one fault that unhealthy event e reports: the one with the given error code.
func (b *batch) report(e *protos.HealthEvent, id checkID, entities []v1alpha1.Entity, code string) {
	device := b.device(id, entities)
	fault := device.open(code)
	next := faultOf(e, code, b.now)

	switch {
	case fault == nil:
		// Known limit: room checks each open alone, before the later events of the batch. So in a full object, a
		// batch that opens and then clears the same new fault fails with ErrNoRoom. The DaemonSet connector then
		// tries the batch again and drops it. The deployment platform connector replies RESOURCE_EXHAUSTED to
		// each attempt. If monitors send such batches, check room against the net change of the whole batch.
		if !b.room(device) {
			b.rejected[key(b.node, id, entities, code)] = true

			return
		}

		delete(b.rejected, key(b.node, id, entities, code))

		// Known limit: a batch that clears and reopens a stored fault is not idempotent: each retry gives the fault a
		// new seq. Absorb the reopen when the removed fault has the same fields and generatedTimestamp as the event.
		fault = &workFault{index: -1, cur: next}
		device.faults = append(device.faults, fault)
		b.write(fault, ReasonOpen)
	case changes(fault.cur, next):
		fault.cur = merge(fault.cur, next)
		b.write(fault, ReasonChange)
	case fault.written:
		// A repeat of a fault that this write writes anyway: the write stores the latest event.
		fault.cur = merge(fault.cur, next)
	case fault.orig.Seq <= b.reportAgainUpTo:
		fault.cur = merge(fault.cur, next)
		b.write(fault, ReasonReportAgain)
	case forcePublish(e) && !b.forced[key(b.node, id, device.entities, code)]:
		fault.cur = merge(fault.cur, next)
		b.write(fault, ReasonForcePublish)
	default:
		b.repeat(e)

		return
	}

	if forcePublish(e) {
		b.forcedNow = append(b.forcedNow, key(b.node, id, device.entities, code))
	}
}

// repeat notes a repeat of an open fault that causes no write.
func (b *batch) repeat(e *protos.HealthEvent) {
	b.quietRepeat = true

	if forcePublish(e) {
		b.forcedRepeat = true
	}
}

// noRoom returns the number of new faults that found no room and stayed out of the object.
func (b *batch) noRoom() int {
	return len(b.rejected)
}

// merge returns next as the new value of open fault: a fatal fault stays fatal while it is open.
func merge(open, next v1alpha1.Fault) v1alpha1.Fault {
	next.IsFatal = next.IsFatal || open.IsFatal
	next.Seq = open.Seq

	return next
}

// write marks fault to be written. A change wins over a repeat, but not over an open.
func (b *batch) write(fault *workFault, reason WriteReason) {
	if !fault.written {
		fault.written, fault.reason = true, reason
		b.written = append(b.written, fault)

		return
	}

	if reason == ReasonChange && fault.reason != ReasonOpen {
		fault.reason = ReasonChange
	}
}

// device returns the device entry of the check entry id with the identity entities entities, and adds the
// entries that do not exist yet.
func (b *batch) device(id checkID, entities []v1alpha1.Entity) *workDevice {
	var check *workCheck

	for _, c := range b.checks {
		if c.id == id {
			check = c

			break
		}
	}

	if check == nil {
		check = &workCheck{id: id, index: -1}
		b.checks = append(b.checks, check)
	}

	for _, device := range check.devices {
		if sameEntities(device.entities, entities) {
			return device
		}
	}

	device := &workDevice{entities: entities, index: -1}
	check.devices = append(check.devices, device)

	return device
}

// open returns the open fault with error code code, or nil.
func (d *workDevice) open(code string) *workFault {
	for _, fault := range d.faults {
		if !fault.removed && fault.cur.ErrorCode == code {
			return fault
		}
	}

	return nil
}

func (d *workDevice) alive() bool {
	return slices.ContainsFunc(d.faults, func(f *workFault) bool { return !f.removed })
}

func (c *workCheck) alive() bool {
	return slices.ContainsFunc(c.devices, (*workDevice).alive)
}

// room reports whether a new fault of device fits the caps. The new fault adds one fault, and also one device
// entry when the device has no open fault.
func (b *batch) room(device *workDevice) bool {
	// Known limit: room, open and clear scan the work lists. A clear marks its fault removed and leaves it in the
	// list, and a reopen adds an entry. So the lists hold the faults of the copy plus one entry for each open in
	// the batch. A batch that opens and clears one fault n times costs O(n^2). No shipped monitor sends such a
	// batch. If a monitor does, drop each entry that the batch adds and then removes. Also keep counts of the
	// open faults and device entries, so that room does not scan.
	devices, faults := 0, 0

	for _, check := range b.checks {
		for _, d := range check.devices {
			for _, fault := range d.faults {
				if !fault.removed {
					faults++
				}
			}

			if d.alive() {
				devices++
			}
		}
	}

	return faults < v1alpha1.MaxFaults && (device.alive() || devices < v1alpha1.MaxDevices)
}

// number gives each written fault the next write number. A write with no fault, such as a clear, also takes
// one number.
func (b *batch) number() {
	b.newSeq = b.seq

	for _, fault := range b.written {
		if !fault.removed {
			b.newSeq++
			fault.cur.Seq = b.newSeq
		}
	}

	if b.newSeq == b.seq && b.cleared {
		b.newSeq++
	}
}

// changed reports whether the batch changes the object. number must run first.
func (b *batch) changed() bool {
	return b.newSeq != b.seq
}

// nodeWrite returns the write of the batch, or nil when it writes nothing.
func (b *batch) nodeWrite() *NodeWrite {
	if !b.changed() {
		return nil
	}

	return &NodeWrite{Node: b.node, Reasons: b.reasonList()}
}

// reasonList returns the reasons of the write, in a fixed order.
func (b *batch) reasonList() []WriteReason {
	has := map[WriteReason]bool{ReasonClear: b.cleared}

	for _, fault := range b.written {
		if !fault.removed {
			has[fault.reason] = true
		}
	}

	var reasons []WriteReason

	for _, reason := range []WriteReason{ReasonOpen, ReasonChange, ReasonClear, ReasonReportAgain,
		ReasonForcePublish} {
		if has[reason] {
			reasons = append(reasons, reason)
		}
	}

	return reasons
}

// spec returns the spec after the batch. A create stores this spec. A patch of the copy stores the same values
// in the fields that this build knows. But the patch keeps each override object of the copy.
func (b *batch) spec() v1alpha1.NodeHealthSpec {
	return v1alpha1.NodeHealthSpec{Seq: b.newSeq, Checks: b.aliveChecks()}
}

func (b *batch) aliveChecks() []v1alpha1.CheckEntry {
	var checks []v1alpha1.CheckEntry

	for _, check := range b.checks {
		if check.alive() {
			checks = append(checks, check.value())
		}
	}

	return checks
}

func (c *workCheck) value() v1alpha1.CheckEntry {
	entry := c.id.entry()

	for _, device := range c.devices {
		if device.alive() {
			entry.Devices = append(entry.Devices, device.value())
		}
	}

	return entry
}

func (d *workDevice) value() v1alpha1.DeviceEntry {
	entry := v1alpha1.DeviceEntry{Entities: d.entities}

	for _, fault := range d.faults {
		if !fault.removed {
			entry.Faults = append(entry.Faults, fault.cur)
		}
	}

	return entry
}

// The JSON Patch operations that the writer uses.
const (
	opAdd     = "add"
	opRemove  = "remove"
	opReplace = "replace"
	opTest    = "test"
)

// patchOp is one JSON Patch operation.
type patchOp struct {
	Op    string `json:"op"`
	Path  string `json:"path"`
	Value any    `json:"value,omitempty"`
}

// ops returns the JSON Patch operations that make the spec of the copy into the spec after the batch. It
// removes the entries that the batch removed, from the last index to the first. It changes each written fault
// one field at a time, and it appends the new entries. So the fields that this build does not know stay as
// they are, except in removed entries.
func (b *batch) ops() []patchOp {
	var ops []patchOp

	if b.copyChecks == 0 {
		if checks := b.aliveChecks(); len(checks) > 0 {
			ops = append(ops, patchOp{Op: opAdd, Path: "/spec/checks", Value: checks})
		}
	}

	for i := len(b.checks) - 1; i >= 0; i-- {
		if check := b.checks[i]; check.index >= 0 {
			ops = append(ops, check.ops("/spec/checks/"+strconv.Itoa(check.index))...)
		}
	}

	if b.copyChecks > 0 {
		for _, check := range b.checks {
			if check.index < 0 && check.alive() {
				ops = append(ops, patchOp{Op: opAdd, Path: "/spec/checks/-", Value: check.value()})
			}
		}
	}

	return append(ops, patchOp{Op: opReplace, Path: "/spec/seq", Value: b.newSeq})
}

func (c *workCheck) ops(path string) []patchOp {
	if !c.alive() {
		return []patchOp{{Op: opRemove, Path: path}}
	}

	var ops []patchOp

	for i := len(c.devices) - 1; i >= 0; i-- {
		if device := c.devices[i]; device.index >= 0 {
			ops = append(ops, device.ops(path+"/devices/"+strconv.Itoa(device.index))...)
		}
	}

	for _, device := range c.devices {
		if device.index < 0 && device.alive() {
			ops = append(ops, patchOp{Op: opAdd, Path: path + "/devices/-", Value: device.value()})
		}
	}

	return ops
}

func (d *workDevice) ops(path string) []patchOp {
	if !d.alive() {
		return []patchOp{{Op: opRemove, Path: path}}
	}

	var ops []patchOp

	for i := len(d.faults) - 1; i >= 0; i-- {
		fault := d.faults[i]
		faultPath := path + "/faults/" + strconv.Itoa(fault.index)

		switch {
		case fault.index < 0:
		case fault.removed:
			ops = append(ops, patchOp{Op: opRemove, Path: faultPath})
		case fault.written:
			ops = append(ops, fieldOps(faultPath, reflect.ValueOf(fault.orig), reflect.ValueOf(fault.cur))...)
		}
	}

	for _, fault := range d.faults {
		if fault.index < 0 && !fault.removed {
			ops = append(ops, patchOp{Op: opAdd, Path: path + "/faults/-", Value: fault.cur})
		}
	}

	return ops
}

var jsonMarshaler = reflect.TypeFor[json.Marshaler]()

// fieldOps returns the operations that change the fields of struct old into those of cur, one field at a
// time. A nested struct that exists in old changes one field at a time too. A nil struct in cur counts as a
// struct with no field set. So a nested struct keeps the fields of a newer release. Any other field that the
// JSON omits when it is empty is removed when it becomes empty.
func fieldOps(path string, old, cur reflect.Value) []patchOp {
	if !cur.IsValid() {
		cur = reflect.Zero(old.Type())
	}

	var ops []patchOp

	for i := range cur.NumField() {
		name := jsonName(cur.Type().Field(i))
		if name == "" {
			continue
		}

		oldField, curField, fieldPath := old.Field(i), cur.Field(i), path+"/"+name

		switch {
		case reflect.DeepEqual(oldField.Interface(), curField.Interface()):
		case isNestedStruct(curField.Type()) && !oldField.IsZero():
			ops = append(ops, fieldOps(fieldPath, reflect.Indirect(oldField), reflect.Indirect(curField))...)
		case curField.IsZero():
			ops = append(ops, patchOp{Op: opRemove, Path: fieldPath})
		default:
			ops = append(ops, patchOp{Op: opAdd, Path: fieldPath, Value: curField.Interface()})
		}
	}

	return ops
}

// isNestedStruct reports whether t is a struct, or a pointer to one, that the JSON writes as an object.
func isNestedStruct(t reflect.Type) bool {
	t = derefType(t)

	return t.Kind() == reflect.Struct && !isScalar(t)
}
