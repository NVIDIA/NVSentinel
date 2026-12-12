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

package nvhvclient

import (
	"fmt"
	"math"
	"slices"
	"strconv"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/dynamicpb"
	_ "google.golang.org/protobuf/types/known/structpb"    // register google/protobuf/struct.proto in GlobalFiles
	_ "google.golang.org/protobuf/types/known/timestamppb" // register google/protobuf/timestamp.proto in GlobalFiles

	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/verdict"
)

const timestampMessageName = "google.protobuf.Timestamp"

// schema is NVHV's verdict schema as the monitor reads it: the Evaluate method
// and the fields it needs, found once and checked against what NVHV sent.
type schema struct {
	method            string
	request, response protoreflect.MessageDescriptor

	xidFrom, xidTo            protoreflect.FieldDescriptor // the request's Xid window
	xidAsTimestamp            bool                         // true when xid_from/xid_to are google.protobuf.Timestamp
	tsSeconds                 protoreflect.FieldDescriptor // seconds field of google.protobuf.Timestamp
	version, results, skipped protoreflect.FieldDescriptor
	check                     checkFields
	action                    actionFields
	valueString               protoreflect.FieldDescriptor // string_value of google.protobuf.Value
	valueNumber               protoreflect.FieldDescriptor // number_value of google.protobuf.Value
	valueStruct               protoreflect.FieldDescriptor // struct_value of google.protobuf.Value
	structFields              protoreflect.FieldDescriptor // fields map of google.protobuf.Struct
}

type checkFields struct {
	id, severity, category, skipped, skipReason, messages, action, entities, observed protoreflect.FieldDescriptor
}

type actionFields struct {
	state, steps protoreflect.FieldDescriptor
}

// newSchema finds the Evaluate method and every field the monitor reads, and
// fails with ErrIncompatibleSchema if one is missing or has another type.
func newSchema(files *protoregistry.Files) (*schema, error) {
	d, err := files.FindDescriptorByName(serviceName)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrIncompatibleSchema, err)
	}

	svc, ok := d.(protoreflect.ServiceDescriptor)
	if !ok {
		return nil, fmt.Errorf("%w: %s is not a service", ErrIncompatibleSchema, serviceName)
	}

	m := svc.Methods().ByName("Evaluate")
	if m == nil {
		return nil, fmt.Errorf("%w: %s has no Evaluate method", ErrIncompatibleSchema, serviceName)
	}

	s := &schema{
		method:   "/" + string(svc.FullName()) + "/" + string(m.Name()),
		request:  m.Input(),
		response: m.Output(),
	}

	if err := s.bind(); err != nil {
		return nil, fmt.Errorf("failed to bind the verdict fields the monitor reads: %w", err)
	}

	return s, nil
}

// fieldFinder looks fields up and keeps the first problem; after one, it finds
// nothing more.
type fieldFinder struct {
	err error
}

// require returns the named field if it has the given kind and is repeated
// exactly when list is true.
func (f *fieldFinder) require(
	md protoreflect.MessageDescriptor, name string, kind protoreflect.Kind, list bool,
) protoreflect.FieldDescriptor {
	if f.err != nil {
		return nil
	}

	fd := md.Fields().ByName(protoreflect.Name(name))
	if fd == nil || fd.Kind() != kind || fd.IsList() != list || fd.IsMap() {
		f.err = fmt.Errorf("%w: %s.%s must be a %s field, repeated: %t",
			ErrIncompatibleSchema, md.FullName(), name, kind, list)

		return nil
	}

	return fd
}

// bind looks the fields up, stopping at the first problem.
func (s *schema) bind() error {
	for _, step := range []func() error{s.bindVerdict, s.bindCheck, s.bindAction, s.checkSeverities, s.bindValue} {
		if err := step(); err != nil {
			return err
		}
	}

	return nil
}

// bindVerdict finds the request's Xid window and the reply's top-level fields.
func (s *schema) bindVerdict() error {
	if err := s.bindXidWindow(); err != nil {
		return err
	}

	f := &fieldFinder{}
	s.version = f.require(s.response, "schema_version", protoreflect.StringKind, false)
	s.results = f.require(s.response, "check_results", protoreflect.MessageKind, true)

	if f.err != nil {
		return f.err
	}

	if skipped := s.response.Fields().ByName("skipped_checks"); skipped != nil {
		if skipped.Kind() != protoreflect.MessageKind || !skipped.IsList() || skipped.IsMap() ||
			skipped.Message().FullName() != s.results.Message().FullName() {
			return fmt.Errorf("%w: %s.skipped_checks must be a repeated %s field",
				ErrIncompatibleSchema, s.response.FullName(), s.results.Message().FullName())
		}

		s.skipped = skipped
	}

	return nil
}

// bindXidWindow binds xid_from and xid_to on EvaluateRequest. Older NVHV
// releases use int64 Unix seconds; newer releases (including those with
// dcgm_health_* checks) use google.protobuf.Timestamp.
func (s *schema) bindXidWindow() error {
	from, err := requireXidBoundField(s.request, "xid_from")
	if err != nil {
		return err
	}

	to, err := requireXidBoundField(s.request, "xid_to")
	if err != nil {
		return err
	}

	if err := s.bindXidBoundType(from, to); err != nil {
		return err
	}

	s.xidFrom, s.xidTo = from, to

	return nil
}

func requireXidBoundField(md protoreflect.MessageDescriptor, name string) (protoreflect.FieldDescriptor, error) {
	fd := md.Fields().ByName(protoreflect.Name(name))
	if fd == nil || fd.IsList() || fd.IsMap() {
		return nil, fmt.Errorf("%w: %s.%s must be an int64 or %s field",
			ErrIncompatibleSchema, md.FullName(), name, timestampMessageName)
	}

	// The two bounds are set independently. In a real oneof, setting one would
	// clear the other, and the window would silently lose its lower bound. The
	// synthetic oneof of a proto3 optional field is fine.
	if o := fd.ContainingOneof(); o != nil && !o.IsSynthetic() {
		return nil, fmt.Errorf("%w: %s must not be in a oneof", ErrIncompatibleSchema, fd.FullName())
	}

	return fd, nil
}

func (s *schema) bindXidBoundType(from, to protoreflect.FieldDescriptor) error {
	if from.Kind() == protoreflect.Int64Kind && to.Kind() == protoreflect.Int64Kind {
		s.xidAsTimestamp = false

		return nil
	}

	if isTimestampField(from) && isTimestampField(to) {
		sec := from.Message().Fields().ByName("seconds")
		if sec == nil || sec.Kind() != protoreflect.Int64Kind || sec.IsList() || sec.IsMap() {
			return fmt.Errorf("%w: %s.seconds must be an int64 field",
				ErrIncompatibleSchema, from.Message().FullName())
		}

		s.xidAsTimestamp = true
		s.tsSeconds = sec

		return nil
	}

	return fmt.Errorf("%w: %s.xid_from and xid_to must both be int64 or %s",
		ErrIncompatibleSchema, s.request.FullName(), timestampMessageName)
}

func isTimestampField(fd protoreflect.FieldDescriptor) bool {
	return fd.Kind() == protoreflect.MessageKind && fd.Message().FullName() == timestampMessageName
}

func (s *schema) setXidBound(req *dynamicpb.Message, fd protoreflect.FieldDescriptor, unixSeconds int64) {
	if !s.xidAsTimestamp {
		req.Set(fd, protoreflect.ValueOfInt64(unixSeconds))

		return
	}

	ts := dynamicpb.NewMessage(fd.Message())
	ts.Set(s.tsSeconds, protoreflect.ValueOfInt64(unixSeconds))
	req.Set(fd, protoreflect.ValueOfMessage(ts))
}

// bindCheck finds the fields of one check result.
func (s *schema) bindCheck() error {
	f := &fieldFinder{}
	cm := s.results.Message()
	s.check = checkFields{
		id:       f.require(cm, "check_id", protoreflect.StringKind, false),
		severity: f.require(cm, "severity", protoreflect.EnumKind, false),
		category: f.require(cm, "category", protoreflect.EnumKind, false),
		skipped:  f.require(cm, "skipped", protoreflect.BoolKind, false),
		messages: f.require(cm, "messages", protoreflect.StringKind, true),
		action:   f.require(cm, "recommended_action", protoreflect.MessageKind, false),
		entities: f.require(cm, "affected_entities", protoreflect.StringKind, true),
	}

	if f.err != nil {
		return f.err
	}

	if skipReason := cm.Fields().ByName("skip_reason"); skipReason != nil {
		if skipReason.Kind() != protoreflect.EnumKind || skipReason.IsList() || skipReason.IsMap() {
			return fmt.Errorf("%w: %s.skip_reason must be an enum field", ErrIncompatibleSchema, cm.FullName())
		}

		s.check.skipReason = skipReason
	}

	if err := requireEnumValue(s.check.category, verdict.CategoryXid); err != nil {
		return err
	}

	observed := cm.Fields().ByName("observed_values")
	if observed == nil || !observed.IsMap() || observed.MapValue().Kind() != protoreflect.MessageKind {
		return fmt.Errorf("%w: %s.observed_values must be a map of messages", ErrIncompatibleSchema, cm.FullName())
	}

	s.check.observed = observed

	return nil
}

// bindAction finds the fields of a check's recommended action.
func (s *schema) bindAction() error {
	f := &fieldFinder{}
	am := s.check.action.Message()
	s.action = actionFields{
		state: f.require(am, "operational_state", protoreflect.EnumKind, false),
		steps: f.require(am, "remediation_actions", protoreflect.StringKind, true),
	}

	if f.err != nil {
		return f.err
	}

	return requireEnumValue(s.action.state, verdict.StateMonitor)
}

// requireEnumValue checks that an enum the monitor's rules depend on still has
// the named value, so a renamed one is reported at the first poll instead of
// changing what the monitor does.
func requireEnumValue(fd protoreflect.FieldDescriptor, name string) error {
	if fd.Enum().Values().ByName(protoreflect.Name(name)) == nil {
		return fmt.Errorf("%w: %s enum has no %s", ErrIncompatibleSchema, fd.Enum().FullName(), name)
	}

	return nil
}

// checkSeverities checks that the severity enum has exactly the severities the
// monitor knows, besides its zero value. A severity NVHV adds is reported at
// the first poll, not misread as a result that says nothing.
func (s *schema) checkSeverities() error {
	values := s.check.severity.Enum().Values()

	for _, name := range verdict.Severities {
		if values.ByName(protoreflect.Name(name)) == nil {
			return fmt.Errorf("%w: severity enum has no %s", ErrIncompatibleSchema, name)
		}
	}

	for i := range values.Len() {
		v := values.Get(i)
		if v.Number() != 0 && !slices.Contains(verdict.Severities, verdict.Severity(v.Name())) {
			return fmt.Errorf("%w: severity enum has %s, which the monitor does not know",
				ErrIncompatibleSchema, v.Name())
		}
	}

	return nil
}

// bindValue finds string_value, number_value, and struct_value in the message
// of an observed value.
func (s *schema) bindValue() error {
	vm := s.check.observed.MapValue().Message()

	var err error

	// A value without string_value just has no observed strings. If it has one,
	// it must be a plain string: reading another type as a string would turn
	// a number into text without any error.
	if s.valueString, err = optionalScalarField(vm, "string_value", protoreflect.StringKind); err != nil {
		return err
	}

	if s.valueNumber, err = optionalScalarField(vm, "number_value", protoreflect.DoubleKind); err != nil {
		return err
	}

	return s.bindValueStruct(vm)
}

func optionalScalarField(
	md protoreflect.MessageDescriptor, name string, kind protoreflect.Kind,
) (protoreflect.FieldDescriptor, error) {
	v := md.Fields().ByName(protoreflect.Name(name))
	if v != nil && (v.Kind() != kind || v.IsList() || v.IsMap()) {
		return nil, fmt.Errorf("%w: %s must be a %s", ErrIncompatibleSchema, v.FullName(), kind)
	}

	return v, nil
}

func (s *schema) bindValueStruct(vm protoreflect.MessageDescriptor) error {
	v, err := optionalScalarField(vm, "struct_value", protoreflect.MessageKind)
	if err != nil || v == nil {
		return err
	}

	fields := v.Message().Fields().ByName("fields")
	if fields == nil || !fields.IsMap() || fields.MapValue().Kind() != protoreflect.MessageKind {
		return fmt.Errorf("%w: %s.fields must be a map of messages", ErrIncompatibleSchema, v.Message().FullName())
	}

	s.valueStruct = v
	s.structFields = fields

	return nil
}

// decode reads a reply into plain verdict values.
func (s *schema) decode(m protoreflect.Message) (*verdict.Verdict, error) {
	v := &verdict.Verdict{SchemaVersion: m.Get(s.version).String()}

	list := m.Get(s.results).List()
	for i := range list.Len() {
		r, err := s.decodeResult(list.Get(i).Message(), false)
		if err != nil {
			return nil, err
		}

		v.Results = append(v.Results, r)
	}

	if s.skipped != nil {
		skipped := m.Get(s.skipped).List()
		for i := range skipped.Len() {
			r, err := s.decodeResult(skipped.Get(i).Message(), true)
			if err != nil {
				return nil, err
			}

			v.Skipped = append(v.Skipped, r)
		}
	}

	return v, nil
}

// decodeResult reads one check result. A severity the monitor does not know,
// such as an unset one or a number missing from the enum, fails the whole
// reply for non-skipped check results: dropping the result could lose an Xid
// or DCGM fault for good.
func (s *schema) decodeResult(m protoreflect.Message, allowUnspecifiedSeverity bool) (verdict.Result, error) {
	c := s.check

	sev := verdict.Severity(enumName(m, c.severity))
	if !allowUnspecifiedSeverity && !slices.Contains(verdict.Severities, sev) {
		return verdict.Result{}, fmt.Errorf("%w: check %s has severity %s, which the monitor does not know",
			ErrIncompatibleSchema, m.Get(c.id).String(), sev)
	}

	observedMap := m.Get(c.observed).Map()

	r := verdict.Result{
		CheckID:          m.Get(c.id).String(),
		Severity:         sev,
		Category:         enumName(m, c.category),
		Skipped:          m.Get(c.skipped).Bool(),
		Messages:         stringList(m.Get(c.messages).List()),
		AffectedEntities: stringList(m.Get(c.entities).List()),
		ObservedStrings:  s.observedStrings(observedMap),
		ObservedIntMaps:  s.observedIntMaps(observedMap),
	}

	if c.skipReason != nil && m.Has(c.skipReason) {
		r.SkipReason = enumName(m, c.skipReason)
	}

	if m.Has(c.action) {
		am := m.Get(c.action).Message()
		r.OperationalState = enumName(am, s.action.state)
		r.RemediationActions = stringList(am.Get(s.action.steps).List())
	}

	return r, nil
}

// observedStrings keeps the observed values that are strings.
func (s *schema) observedStrings(m protoreflect.Map) map[string]string {
	if s.valueString == nil {
		return nil
	}

	var out map[string]string

	m.Range(func(k protoreflect.MapKey, v protoreflect.Value) bool {
		vm := v.Message()
		if vm.Has(s.valueString) {
			if out == nil {
				out = map[string]string{}
			}

			out[k.String()] = vm.Get(s.valueString).String()
		}

		return true
	})

	return out
}

// observedIntMaps keeps observed struct values whose keys parse as int64 and
// whose values are integral numbers (such as dcgm_unknown_codes).
func (s *schema) observedIntMaps(m protoreflect.Map) map[string]map[int64]int64 {
	if s.valueStruct == nil || s.structFields == nil || s.valueNumber == nil {
		return nil
	}

	var out map[string]map[int64]int64

	m.Range(func(k protoreflect.MapKey, v protoreflect.Value) bool {
		vm := v.Message()
		if !vm.Has(s.valueStruct) {
			return true
		}

		parsed := s.decodeIntMap(vm.Get(s.valueStruct).Message().Get(s.structFields).Map())
		if len(parsed) == 0 {
			return true
		}

		if out == nil {
			out = map[string]map[int64]int64{}
		}

		out[k.String()] = parsed

		return true
	})

	return out
}

func (s *schema) decodeIntMap(fields protoreflect.Map) map[int64]int64 {
	var parsed map[int64]int64

	ok := true

	fields.Range(func(k protoreflect.MapKey, v protoreflect.Value) bool {
		keyInt, err := strconv.ParseInt(k.String(), 10, 64)
		if err != nil {
			ok = false

			return false
		}

		vm := v.Message()
		if !vm.Has(s.valueNumber) {
			ok = false

			return false
		}

		num := vm.Get(s.valueNumber).Float()
		if math.IsNaN(num) || math.IsInf(num, 0) || math.Trunc(num) != num {
			ok = false

			return false
		}

		if parsed == nil {
			parsed = map[int64]int64{}
		}

		parsed[keyInt] = int64(num)

		return true
	})

	if !ok {
		return nil
	}

	return parsed
}

// enumName is the name of an enum field's value, or its number if NVHV sent a
// value this schema does not name.
func enumName(m protoreflect.Message, fd protoreflect.FieldDescriptor) string {
	n := m.Get(fd).Enum()
	if v := fd.Enum().Values().ByNumber(n); v != nil {
		return string(v.Name())
	}

	return strconv.Itoa(int(n))
}

func stringList(l protoreflect.List) []string {
	var out []string

	for i := range l.Len() {
		out = append(out, l.Get(i).String())
	}

	return out
}
