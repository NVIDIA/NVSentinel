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
	"context"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/internal/mocknvhv"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/verdict"
)

func dial(t *testing.T, addr string) *grpc.ClientConn {
	t.Helper()

	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	return conn
}

func ctx(t *testing.T) context.Context {
	t.Helper()

	c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)

	return c
}

func sampleVerdict() *verdict.Verdict {
	return &verdict.Verdict{
		SchemaVersion: "0.6",
		Results: []verdict.Result{{
			CheckID:            "row_remap",
			Severity:           verdict.Critical,
			Category:           "gpu",
			Messages:           []string{"remap failed", "second line"},
			AffectedEntities:   []string{"GPU-1"},
			OperationalState:   "drain",
			RemediationActions: []string{"reset_gpu", "service_required"},
			ObservedStrings:    map[string]string{"pci": "0000:1b:00.0"},
		}, {
			CheckID:  "xid",
			Severity: verdict.Unknown,
			Category: "xid",
		}, {
			CheckID:         "gpu_xid_154",
			Severity:        verdict.Critical,
			Category:        "xid",
			ObservedStrings: map[string]string{"gpu_id": "GPU-1", "pci_address": "0000:1b:00.0"},
			XidEvents: []verdict.XidEvent{{
				XidCode: 154, Message: "NVRM: Xid (PCI:0000:1b:00): 154, ...", PCIAddress: "0000:1b:00.0",
				Sequence: 3, LastSequence: 7,
				RecoveryAction: &verdict.RecoveryAction{ToCode: "0x4"},
			}, {
				XidCode: 149, Message: "NVRM: Xid (PCI:0000:1b:00): 149, ...", Sequence: 5,
				NVLink5: &verdict.NVLink5Detail{SubComponent: "NETIR", Fatal: true}, GPC: new(int64(0)), SM: new(int64(2)),
			}},
		}},
	}
}

// Without google.protobuf.Value the Xid result reports an error, not empty events.
func TestXidEventsNeedGoogleProtobufValue(t *testing.T) {
	str := descriptorpb.FieldDescriptorProto_TYPE_STRING
	fdp := mocknvhv.FileDescriptorProto()
	withValueMessage(fdp, "string_value", &str)

	srv, addr := mocknvhv.Start(t, mocknvhv.Options{Schema: fdp})
	srv.Set(&verdict.Verdict{Results: []verdict.Result{{
		CheckID: "gpu_xid_48", Severity: verdict.Critical, Category: "xid",
		XidEvents: []verdict.XidEvent{{XidCode: 48, Message: "m", Sequence: 1}},
	}}}, nil)

	got, err := New(dial(t, addr)).Evaluate(ctx(t), verdict.Request{})
	require.NoError(t, err, "the other results are still read")
	require.Len(t, got.Results, 1)
	assert.Nil(t, got.Results[0].XidEvents)
	assert.ErrorIs(t, got.Results[0].XidEventsErr, ErrIncompatibleSchema)
}

func TestEvaluateReadsTheVerdictThroughReflection(t *testing.T) {
	srv, addr := mocknvhv.Start(t, mocknvhv.Options{})
	srv.Set(sampleVerdict(), nil)

	got, err := New(dial(t, addr)).Evaluate(ctx(t), verdict.Request{})
	require.NoError(t, err)

	assert.Equal(t, sampleVerdict(), got)
}

func TestSchemaIsReadOnceAndAgainAfterAFailedCall(t *testing.T) {
	srv, addr := mocknvhv.Start(t, mocknvhv.Options{})
	srv.Set(sampleVerdict(), nil)
	c := New(dial(t, addr))

	for range 3 {
		_, err := c.Evaluate(ctx(t), verdict.Request{})
		require.NoError(t, err)
	}

	assert.Equal(t, 1, srv.ReflectionCalls(), "the schema is cached")

	srv.Set(nil, status.Error(codes.Internal, "boom"))

	_, err := c.Evaluate(ctx(t), verdict.Request{})
	require.Error(t, err)
	assert.Equal(t, codes.Internal, status.Code(err), "the gRPC status survives the wrapping")

	srv.Set(sampleVerdict(), nil)

	_, err = c.Evaluate(ctx(t), verdict.Request{})
	require.NoError(t, err)
	assert.Equal(t, 2, srv.ReflectionCalls(), "a failed call makes the next one read the schema again")
}

func TestEvaluateFailsOnASeverityTheMonitorDoesNotKnow(t *testing.T) {
	srv, addr := mocknvhv.Start(t, mocknvhv.Options{})
	c := New(dial(t, addr))

	// The mock sends a name its enum lacks as the zero value, as an unset
	// severity would come.
	srv.Set(&verdict.Verdict{Results: []verdict.Result{{CheckID: "gpu_xid_48", Category: "xid", Severity: "FUTURE"}}}, nil)

	_, err := c.Evaluate(ctx(t), verdict.Request{})
	require.ErrorIs(t, err, ErrIncompatibleSchema)
	assert.ErrorContains(t, err, "gpu_xid_48")

	srv.Set(sampleVerdict(), nil)

	_, err = c.Evaluate(ctx(t), verdict.Request{})
	require.NoError(t, err)
	assert.Equal(t, 2, srv.ReflectionCalls(), "the next poll reads the schema again")
}

// filesWith returns the mock's schema with edit applied to its file proto.
func filesWith(t *testing.T, edit func(*descriptorpb.FileDescriptorProto)) *protoregistry.Files {
	t.Helper()

	fdp := mocknvhv.FileDescriptorProto()
	edit(fdp)

	files, err := buildFiles(map[string]*descriptorpb.FileDescriptorProto{fdp.GetName(): fdp})
	require.NoError(t, err)

	return files
}

func renameEnumValue(fdp *descriptorpb.FileDescriptorProto, enum, from, to string) {
	for _, e := range fdp.GetEnumType() {
		if e.GetName() != enum {
			continue
		}

		for _, v := range e.GetValue() {
			if v.GetName() == from {
				v.Name = proto.String(to)
			}
		}
	}
}

func message(fdp *descriptorpb.FileDescriptorProto, name string) *descriptorpb.DescriptorProto {
	for _, m := range fdp.GetMessageType() {
		if m.GetName() == name {
			return m
		}
	}

	return nil
}

func TestNewSchemaRejectsAChangeThatBreaksTheMonitor(t *testing.T) {
	for name, tc := range map[string]struct {
		edit func(*descriptorpb.FileDescriptorProto)
		want string
	}{
		"a renamed field": {
			func(f *descriptorpb.FileDescriptorProto) {
				for _, fd := range message(f, "CheckVerdict").Field {
					if fd.GetName() == "check_id" {
						fd.Name, fd.JsonName = proto.String("check_identifier"), proto.String("checkIdentifier")
					}
				}
			},
			"CheckVerdict.check_id",
		},
		"a field of another type": {
			func(f *descriptorpb.FileDescriptorProto) {
				for _, fd := range message(f, "CheckVerdict").Field {
					if fd.GetName() == "skipped" {
						fd.Type = descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum()
					}
				}
			},
			"CheckVerdict.skipped",
		},
		"a field that stopped being repeated": {
			func(f *descriptorpb.FileDescriptorProto) {
				for _, fd := range message(f, "CheckVerdict").Field {
					if fd.GetName() == "messages" {
						fd.Label = descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum()
					}
				}
			},
			"CheckVerdict.messages",
		},
		"a severity that was removed": {
			func(f *descriptorpb.FileDescriptorProto) {
				for _, e := range f.EnumType {
					if e.GetName() == "Severity" {
						for i, v := range e.Value {
							if v.GetName() == "CRITICAL" {
								e.Value = append(e.Value[:i], e.Value[i+1:]...)

								break
							}
						}
					}
				}
			},
			"CRITICAL",
		},
		"a severity the monitor does not know": {
			func(f *descriptorpb.FileDescriptorProto) {
				for _, e := range f.EnumType {
					if e.GetName() == "Severity" {
						e.Value = append(e.Value, &descriptorpb.EnumValueDescriptorProto{
							Name: proto.String("FUTURE"), Number: proto.Int32(99),
						})
					}
				}
			},
			"FUTURE",
		},
		"the xid category was renamed": {
			func(f *descriptorpb.FileDescriptorProto) { renameEnumValue(f, "Category", "xid", "gpu_xid") },
			"xid",
		},
		"the monitor state was renamed": {
			func(f *descriptorpb.FileDescriptorProto) { renameEnumValue(f, "OperationalState", "monitor", "watch") },
			"monitor",
		},
		"no Evaluate method": {
			func(f *descriptorpb.FileDescriptorProto) { f.Service[0].Method = nil },
			"Evaluate",
		},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := newSchema(filesWith(t, tc.edit))
			require.ErrorIs(t, err, ErrIncompatibleSchema)
			assert.ErrorContains(t, err, tc.want)
		})
	}
}

func TestNewFieldsInNVHVAreIgnored(t *testing.T) {
	_, err := newSchema(filesWith(t, func(f *descriptorpb.FileDescriptorProto) {
		m := message(f, "CheckVerdict")
		m.Field = append(m.Field, &descriptorpb.FieldDescriptorProto{
			Name:     proto.String("something_new"),
			Number:   proto.Int32(99),
			Type:     descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(),
			Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
			JsonName: proto.String("somethingNew"),
		})
	}))
	require.NoError(t, err)
}

func TestEvaluateSendsTheXidWindow(t *testing.T) {
	srv, addr := mocknvhv.Start(t, mocknvhv.Options{})
	c := New(dial(t, addr))

	// Sent to the microsecond, NVHV's precision.
	from, to := time.Unix(1000, 123_456_789), time.Unix(1015, 0)

	_, err := c.Evaluate(ctx(t), verdict.Request{XidFrom: &from, XidTo: &to})
	require.NoError(t, err)

	got := srv.LastRequest()
	require.NotNil(t, got.XidFrom)
	require.NotNil(t, got.XidTo)
	assert.Equal(t, time.Unix(1000, 123_456_000), *got.XidFrom)
	assert.Equal(t, to, *got.XidTo)

	// No window asked for: the fields stay unset, so NVHV reads unbounded.
	_, err = c.Evaluate(ctx(t), verdict.Request{})
	require.NoError(t, err)

	got = srv.LastRequest()
	assert.Nil(t, got.XidFrom)
	assert.Nil(t, got.XidTo)
}

// Every request sends the Xid window, so an NVHV that can't take it is
// incompatible.
func TestNewSchemaRejectsAWindowNVHVCannotTake(t *testing.T) {
	for name, tc := range map[string]struct {
		edit func(*descriptorpb.FileDescriptorProto)
		want string
	}{
		"a renamed window field": {
			func(f *descriptorpb.FileDescriptorProto) {
				for _, fd := range message(f, "EvaluateRequest").Field {
					if fd.GetName() == "xid_from" {
						fd.Name = proto.String("xid_start")
					}
				}
			},
			"EvaluateRequest.xid_from",
		},
		"an NVHV that takes the window in Unix seconds": {
			func(f *descriptorpb.FileDescriptorProto) {
				for _, fd := range message(f, "EvaluateRequest").Field {
					fd.Type, fd.TypeName = descriptorpb.FieldDescriptorProto_TYPE_INT64.Enum(), nil
				}
			},
			"EvaluateRequest.xid_from",
		},
		// In a real oneof, setting xid_to would clear xid_from.
		"bounds in a real oneof": {
			func(f *descriptorpb.FileDescriptorProto) {
				m := message(f, "EvaluateRequest")
				m.OneofDecl = []*descriptorpb.OneofDescriptorProto{{Name: proto.String("bounds")}}

				for _, fd := range m.Field {
					fd.Proto3Optional = nil
					fd.OneofIndex = proto.Int32(0)
				}
			},
			"must not be in a oneof",
		},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := newSchema(filesWith(t, tc.edit))
			require.ErrorIs(t, err, ErrIncompatibleSchema)
			assert.ErrorContains(t, err, tc.want)
		})
	}
}

// withValueMessage points observed_values at a custom message with one optional field.
func withValueMessage(f *descriptorpb.FileDescriptorProto, field string, t *descriptorpb.FieldDescriptorProto_Type) {
	value := &descriptorpb.DescriptorProto{Name: proto.String("MyValue")}
	if t != nil {
		value.Field = []*descriptorpb.FieldDescriptorProto{{
			Name: proto.String(field), Number: proto.Int32(1), Type: t,
			Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
		}}
	}

	f.MessageType = append(f.MessageType, value)

	for _, nested := range message(f, "CheckVerdict").NestedType {
		if nested.GetName() == "ObservedValuesEntry" {
			nested.Field[1].TypeName = proto.String(".health.verdict.v1.MyValue")
		}
	}
}

func TestNewSchemaChecksTheTypeOfStringValue(t *testing.T) {
	str := descriptorpb.FieldDescriptorProto_TYPE_STRING
	num := descriptorpb.FieldDescriptorProto_TYPE_INT64

	_, err := newSchema(filesWith(t, func(f *descriptorpb.FileDescriptorProto) { withValueMessage(f, "string_value", &str) }))
	require.NoError(t, err, "a string string_value is fine")

	_, err = newSchema(filesWith(t, func(f *descriptorpb.FileDescriptorProto) { withValueMessage(f, "", nil) }))
	require.NoError(t, err, "no string_value just means no observed strings")

	// An int64 string_value would otherwise be read as text, as "123".
	_, err = newSchema(filesWith(t, func(f *descriptorpb.FileDescriptorProto) { withValueMessage(f, "string_value", &num) }))
	require.ErrorIs(t, err, ErrIncompatibleSchema)
	assert.ErrorContains(t, err, "string_value must be a string")
}

func TestErrorsCarryContextAndKeepTheirCause(t *testing.T) {
	_, addr := mocknvhv.Start(t, mocknvhv.Options{NoReflection: true})

	_, err := New(dial(t, addr)).Evaluate(ctx(t), verdict.Request{})
	require.Error(t, err)
	assert.ErrorContains(t, err, "failed to load the NVHV verdict schema: failed to fetch the verdict schema from NVHV through gRPC reflection:")
	assert.Equal(t, codes.Unimplemented, status.Code(err), "the gRPC status survives the wrapping")

	schema := mocknvhv.FileDescriptorProto()
	message(schema, "CheckVerdict").Field[0].Name = proto.String("check_identifier")

	_, addr = mocknvhv.Start(t, mocknvhv.Options{Schema: schema})

	_, err = New(dial(t, addr)).Evaluate(ctx(t), verdict.Request{})
	require.ErrorIs(t, err, ErrIncompatibleSchema, "the sentinel is still found through the wrapping")
	assert.ErrorContains(t, err, "failed to read the verdict schema that NVHV serves: failed to bind the verdict fields the monitor reads:")
}

func TestEvaluateDecodesSkippedChecksAndObservedIntMaps(t *testing.T) {
	srv, addr := mocknvhv.Start(t, mocknvhv.Options{})
	input := &verdict.Verdict{
		SchemaVersion: "0.7",
		Results: []verdict.Result{{
			CheckID:          "dcgm_health_unknown_gpu",
			Severity:         verdict.Warning,
			Category:         "gpu",
			AffectedEntities: []string{"GPU-1"},
			OperationalState: "monitor",
			ObservedStrings:  map[string]string{"dcgm_gpu_id": "GPU-1", "dcgm_pci_address": "00000000:1A:00.0"},
			ObservedIntMaps:  map[string]map[int64]int64{"dcgm_unknown_codes": {123: 20, 999: 10}},
		}},
		Skipped: []verdict.Result{
			{
				CheckID:    "dcgm_health_pci_replay_rate",
				Severity:   verdict.Pass,
				Category:   "pcie",
				Skipped:    true,
				SkipReason: verdict.SkipReasonArchUnsupported,
			},
			{
				CheckID:    "gpu_average_power_draw",
				Severity:   "",
				Category:   "gpu",
				Skipped:    true,
				SkipReason: verdict.SkipReasonCheckDisabled,
			},
		},
	}
	srv.Set(input, nil)

	want := *input
	want.Skipped = slices.Clone(input.Skipped)
	want.Skipped[1].Severity = "SEVERITY_UNSPECIFIED"

	got, err := New(dial(t, addr)).Evaluate(ctx(t), verdict.Request{})
	require.NoError(t, err)
	assert.Equal(t, &want, got)

	// Unspecified severity in check_results (non-skipped) is still rejected.
	srv.Set(&verdict.Verdict{
		SchemaVersion: "0.7",
		Results: []verdict.Result{{
			CheckID:  "dcgm_health_row_remap_failure",
			Severity: "",
			Category: "gpu",
		}},
	}, nil)

	_, err = New(dial(t, addr)).Evaluate(ctx(t), verdict.Request{})
	require.Error(t, err)
	assert.ErrorContains(t, err, "severity")
}

func TestEvaluateWorksAgainstOlderSchemaWithoutSkippedChecksOrSkipReason(t *testing.T) {
	fdp := mocknvhv.FileDescriptorProto()

	// Remove optional skipped_checks from NodeVerdict and skip_reason from CheckVerdict.
	resp := message(fdp, "NodeVerdict")
	resp.Field = slices.DeleteFunc(resp.Field, func(fd *descriptorpb.FieldDescriptorProto) bool {
		return fd.GetName() == "skipped_checks"
	})

	cv := message(fdp, "CheckVerdict")
	cv.Field = slices.DeleteFunc(cv.Field, func(fd *descriptorpb.FieldDescriptorProto) bool {
		return fd.GetName() == "skip_reason"
	})
	cv.OneofDecl = nil

	srv, addr := mocknvhv.Start(t, mocknvhv.Options{Schema: fdp})
	want := &verdict.Verdict{
		SchemaVersion: "0.6",
		Results: []verdict.Result{{
			CheckID:  "gpu_xid_48",
			Severity: verdict.Critical,
			Category: "xid",
		}},
	}
	srv.Set(want, nil)

	got, err := New(dial(t, addr)).Evaluate(ctx(t), verdict.Request{})
	require.NoError(t, err)
	assert.Equal(t, want, got)
}

func TestNewSchemaRejectsWrongTypedOptionalFields(t *testing.T) {
	for name, tc := range map[string]struct {
		edit func(*descriptorpb.FileDescriptorProto)
		want string
	}{
		"skipped_checks wrong type": {
			func(f *descriptorpb.FileDescriptorProto) {
				for _, fd := range message(f, "NodeVerdict").Field {
					if fd.GetName() == "skipped_checks" {
						fd.Type = descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum()
						fd.TypeName = nil
					}
				}
			},
			"skipped_checks",
		},
		"skip_reason wrong type": {
			func(f *descriptorpb.FileDescriptorProto) {
				for _, fd := range message(f, "CheckVerdict").Field {
					if fd.GetName() == "skip_reason" {
						fd.Type = descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum()
						fd.TypeName = nil
					}
				}
			},
			"skip_reason",
		},
		"number_value wrong type": {
			func(f *descriptorpb.FileDescriptorProto) {
				withValueMessage(f, "number_value", descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum())
			},
			"number_value must be a double",
		},
		"struct_value wrong type": {
			func(f *descriptorpb.FileDescriptorProto) {
				withValueMessage(f, "struct_value", descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum())
			},
			"struct_value must be a message",
		},
		"struct_value fields map value mismatches value descriptor": {
			func(f *descriptorpb.FileDescriptorProto) {
				// MyValue.struct_value points at google.protobuf.Struct whose fields
				// map values are google.protobuf.Value, not MyValue.
				withValueMessage(f, "struct_value", descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum())
				message(f, "MyValue").Field[0].TypeName = proto.String(".google.protobuf.Struct")
			},
			"fields must be a map of",
		},
		"skip_reason missing CHECK_DISABLED": {
			func(f *descriptorpb.FileDescriptorProto) {
				renameEnumValue(f, "SkipReason", "CHECK_DISABLED", "DISABLED")
			},
			"CHECK_DISABLED",
		},
		"skip_reason missing SIGNAL_UNAVAILABLE_ARCHITECTURE": {
			func(f *descriptorpb.FileDescriptorProto) {
				renameEnumValue(f, "SkipReason", "SIGNAL_UNAVAILABLE_ARCHITECTURE", "UNSUPPORTED")
			},
			"SIGNAL_UNAVAILABLE_ARCHITECTURE",
		},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := newSchema(filesWith(t, tc.edit))
			require.ErrorIs(t, err, ErrIncompatibleSchema)
			assert.ErrorContains(t, err, tc.want)
		})
	}
}

func TestDecodeIntMapIgnoresNonIntegerEntries(t *testing.T) {
	files, err := buildFiles(map[string]*descriptorpb.FileDescriptorProto{
		mocknvhv.FileDescriptorProto().GetName(): mocknvhv.FileDescriptorProto(),
	})
	require.NoError(t, err)

	s, err := newSchema(files)
	require.NoError(t, err)

	makeStruct := func(entries map[string]any) protoreflect.Map {
		sm := dynamicpb.NewMessage(s.valueStruct.Message())
		m := sm.Mutable(s.structFields).Map()
		valDesc := s.structFields.MapValue().Message()

		for k, v := range entries {
			vm := dynamicpb.NewMessage(valDesc)
			switch typed := v.(type) {
			case float64:
				vm.Set(s.valueNumber, protoreflect.ValueOfFloat64(typed))
			case string:
				vm.Set(s.valueString, protoreflect.ValueOfString(typed))
			}

			m.Set(protoreflect.ValueOfString(k).MapKey(), protoreflect.ValueOfMessage(vm))
		}

		return m
	}

	assert.Equal(t, map[int64]int64{123: 20}, s.decodeIntMap(makeStruct(map[string]any{"123": float64(20)})))
	assert.Nil(t, s.decodeIntMap(makeStruct(map[string]any{"not_an_int": float64(20)})))
	assert.Nil(t, s.decodeIntMap(makeStruct(map[string]any{"123": float64(1.5)})))
	assert.Nil(t, s.decodeIntMap(makeStruct(map[string]any{"123": float64(1e20)})))
	assert.Nil(t, s.decodeIntMap(makeStruct(map[string]any{"123": "twenty"})))
	assert.Nil(t, s.decodeIntMap(makeStruct(map[string]any{"123": float64(20), "456": "bad"})), "no partial map")
}
