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
	"slices"
	"strconv"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/verdict"
)

// schema is NVHV's verdict schema as the monitor reads it: the Evaluate method
// and the fields it needs, found once and checked against what NVHV sent.
type schema struct {
	method            string
	request, response protoreflect.MessageDescriptor

	xidFrom, xidTo   protoreflect.FieldDescriptor // the request's Xid window
	version, results protoreflect.FieldDescriptor
	check            checkFields
	action           actionFields
	valueString      protoreflect.FieldDescriptor // string_value of google.protobuf.Value
}

type checkFields struct {
	id, severity, category, skipped, messages, action, entities, observed protoreflect.FieldDescriptor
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
	f := &fieldFinder{}
	s.xidFrom = f.require(s.request, "xid_from", protoreflect.Int64Kind, false)
	s.xidTo = f.require(s.request, "xid_to", protoreflect.Int64Kind, false)
	s.version = f.require(s.response, "schema_version", protoreflect.StringKind, false)
	s.results = f.require(s.response, "check_results", protoreflect.MessageKind, true)

	if f.err != nil {
		return f.err
	}

	// The two bounds are set independently. In a real oneof, setting one would
	// clear the other, and the window would silently lose its lower bound. The
	// synthetic oneof of a proto3 optional field is fine.
	for _, fd := range []protoreflect.FieldDescriptor{s.xidFrom, s.xidTo} {
		if o := fd.ContainingOneof(); o != nil && !o.IsSynthetic() {
			return fmt.Errorf("%w: %s must not be in a oneof", ErrIncompatibleSchema, fd.FullName())
		}
	}

	return nil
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

// bindValue finds string_value in the message of an observed value.
func (s *schema) bindValue() error {
	// A value without string_value just has no observed strings. If it has one,
	// it must be a plain string: reading another type as a string would turn
	// a number into text without any error.
	s.valueString = s.check.observed.MapValue().Message().Fields().ByName("string_value")
	if v := s.valueString; v != nil && (v.Kind() != protoreflect.StringKind || v.IsList() || v.IsMap()) {
		return fmt.Errorf("%w: %s must be a string", ErrIncompatibleSchema, v.FullName())
	}

	return nil
}

// decode reads a reply into plain verdict values.
func (s *schema) decode(m protoreflect.Message) (*verdict.Verdict, error) {
	v := &verdict.Verdict{SchemaVersion: m.Get(s.version).String()}

	list := m.Get(s.results).List()
	for i := range list.Len() {
		r, err := s.decodeResult(list.Get(i).Message())
		if err != nil {
			return nil, err
		}

		v.Results = append(v.Results, r)
	}

	return v, nil
}

// decodeResult reads one check result. A severity the monitor does not know,
// such as an unset one or a number missing from the enum, fails the whole
// reply: dropping the result could lose an Xid for good.
func (s *schema) decodeResult(m protoreflect.Message) (verdict.Result, error) {
	c := s.check

	sev := verdict.Severity(enumName(m, c.severity))
	if !slices.Contains(verdict.Severities, sev) {
		return verdict.Result{}, fmt.Errorf("%w: check %s has severity %s, which the monitor does not know",
			ErrIncompatibleSchema, m.Get(c.id).String(), sev)
	}

	r := verdict.Result{
		CheckID:          m.Get(c.id).String(),
		Severity:         sev,
		Category:         enumName(m, c.category),
		Skipped:          m.Get(c.skipped).Bool(),
		Messages:         stringList(m.Get(c.messages).List()),
		AffectedEntities: stringList(m.Get(c.entities).List()),
		ObservedStrings:  s.observedStrings(m.Get(c.observed).Map()),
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
