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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"google.golang.org/protobuf/types/known/timestamppb"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/store-client/api/v1alpha1"
)

func ent(t, v string) *protos.Entity { return &protos.Entity{EntityType: t, EntityValue: v} }

func crdEnt(t, v string) v1alpha1.Entity { return v1alpha1.Entity{Type: t, Value: v} }

func withMetadata(kv ...string) map[string]string {
	m := map[string]string{}
	for i := 0; i+1 < len(kv); i += 2 {
		m[kv[i]] = kv[i+1]
	}

	return m
}

func TestIdentityEntities_EventEntities_KeepsFirstEightWithoutDetailTypesOrRepeats(t *testing.T) {
	var nine []*protos.Entity
	for _, v := range []string{"0", "1", "2", "3", "4", "5", "6", "7", "8"} {
		nine = append(nine, ent("NVLINK", v))
	}

	tests := []struct {
		name  string
		event *protos.HealthEvent
		want  []v1alpha1.Entity
	}{
		{
			name:  "no entities",
			event: &protos.HealthEvent{},
		},
		{
			name: "detail types removed, order kept",
			event: &protos.HealthEvent{
				EntitiesImpacted: []*protos.Entity{ent("GPU", "3"), ent("REG0", "0x1"), ent("PCI", "0002:00:03")},
				Metadata:         withMetadata("detailEntities", " REG0 , REG1 "),
			},
			want: []v1alpha1.Entity{crdEnt("GPU", "3"), crdEnt("PCI", "0002:00:03")},
		},
		{
			name:  "repeats removed",
			event: &protos.HealthEvent{EntitiesImpacted: []*protos.Entity{ent("GPU", "3"), ent("GPU", "3")}},
			want:  []v1alpha1.Entity{crdEnt("GPU", "3")},
		},
		{
			name:  "first eight kept",
			event: &protos.HealthEvent{EntitiesImpacted: nine},
			want: []v1alpha1.Entity{crdEnt("NVLINK", "0"), crdEnt("NVLINK", "1"), crdEnt("NVLINK", "2"),
				crdEnt("NVLINK", "3"), crdEnt("NVLINK", "4"), crdEnt("NVLINK", "5"), crdEnt("NVLINK", "6"),
				crdEnt("NVLINK", "7")},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, identityEntities(tt.event))
		})
	}
}

func TestSameEntities_TwoEntityLists_EqualOnlyForTheSameSet(t *testing.T) {
	gpuPCI := []v1alpha1.Entity{crdEnt("GPU", "3"), crdEnt("PCI", "x")}

	tests := []struct {
		name string
		a, b []v1alpha1.Entity
		want bool
	}{
		{name: "another order", a: gpuPCI, b: []v1alpha1.Entity{crdEnt("PCI", "x"), crdEnt("GPU", "3")}, want: true},
		{name: "fewer entities", a: gpuPCI, b: []v1alpha1.Entity{crdEnt("GPU", "3")}},
		{name: "another value", a: gpuPCI, b: []v1alpha1.Entity{crdEnt("GPU", "4"), crdEnt("PCI", "x")}},
		{name: "nil and empty", b: []v1alpha1.Entity{}, want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, sameEntities(tt.a, tt.b))
		})
	}
}

func TestErrorCodes_EventErrorCodes_ReturnsOneCodeForEachFault(t *testing.T) {
	tests := []struct {
		name  string
		codes []string
		want  []string
	}{
		{name: "no code gives one fault with an empty code", want: []string{""}},
		{name: "repeats removed, order kept", codes: []string{"48", "64", "48"}, want: []string{"48", "64"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, errorCodes(&protos.HealthEvent{ErrorCode: tt.codes}))
		})
	}
}

// The clear rule of the HealthEvent proto, with the cases of the ADR.
func TestClears_HealthyEvent_ClearsOnlyWhenTheClearRuleHolds(t *testing.T) {
	gpu3 := []v1alpha1.Entity{crdEnt("GPU", "3"), crdEnt("PCI", "0002:00:03"), crdEnt("GPU_UUID", "GPU-old")}
	// A fault from an event that did not list REG0 in detailEntities holds REG0 as an identity entity. Such an event
	// comes, for example, from a custom monitor or from an earlier monitor build during an upgrade.
	xid74 := []v1alpha1.Entity{crdEnt("PCI", "0002:00:03"), crdEnt("NVLINK", "2"), crdEnt("REG0", "0x1")}

	tests := []struct {
		name     string
		healthy  *protos.HealthEvent
		code     string
		entities []v1alpha1.Entity
		want     bool
	}{
		{name: "no entities and no code clears every fault of the check", healthy: &protos.HealthEvent{},
			code: "48", entities: gpu3, want: true},
		{name: "the code of the fault", healthy: &protos.HealthEvent{ErrorCode: []string{"48"}},
			code: "48", entities: gpu3, want: true},
		{name: "another code", healthy: &protos.HealthEvent{ErrorCode: []string{"64"}},
			code: "48", entities: gpu3, want: false},
		{name: "a code does not clear a fault with no code",
			healthy: &protos.HealthEvent{ErrorCode: []string{"48"}}, code: "", entities: gpu3, want: false},
		{name: "every identity entity", healthy: &protos.HealthEvent{EntitiesImpacted: []*protos.Entity{
			ent("GPU_UUID", "GPU-old"), ent("GPU", "3"), ent("PCI", "0002:00:03")}},
			code: "48", entities: gpu3, want: true},
		{name: "more entities than the fault", healthy: &protos.HealthEvent{EntitiesImpacted: []*protos.Entity{
			ent("GPU", "3"), ent("NVLINK", "2")}},
			code: "48", entities: []v1alpha1.Entity{crdEnt("GPU", "3")}, want: true},
		{name: "only some entities leave the fault open", healthy: &protos.HealthEvent{
			EntitiesImpacted: []*protos.Entity{ent("GPU", "3")}}, code: "48", entities: gpu3, want: false},
		{name: "another GPU", healthy: &protos.HealthEvent{EntitiesImpacted: []*protos.Entity{
			ent("GPU", "4"), ent("PCI", "0002:00:04"), ent("GPU_UUID", "GPU-other")}},
			code: "48", entities: gpu3, want: false},
		{name: "another value of a detail type with detailEntities", healthy: &protos.HealthEvent{
			EntitiesImpacted: []*protos.Entity{ent("PCI", "0002:00:03"), ent("NVLINK", "2"), ent("REG0", "0x9")},
			Metadata:         withMetadata("detailEntities", "REG0")},
			code: "74", entities: xid74, want: true},
		{name: "another value of a detail type without detailEntities", healthy: &protos.HealthEvent{
			EntitiesImpacted: []*protos.Entity{ent("PCI", "0002:00:03"), ent("NVLINK", "2"), ent("REG0", "0x9")}},
			code: "74", entities: xid74, want: false},
		{name: "only detail entities match nothing", healthy: &protos.HealthEvent{
			EntitiesImpacted: []*protos.Entity{ent("REG0", "0x9")},
			Metadata:         withMetadata("detailEntities", "REG0")},
			code: "74", entities: []v1alpha1.Entity{crdEnt("REG0", "0x1")}, want: false},
		{name: "a fault with no entities needs a clear with no entities", healthy: &protos.HealthEvent{
			EntitiesImpacted: []*protos.Entity{ent("GPU", "3")}}, code: "", want: false},
		{name: "a clear with no entities clears a fault with no entities", healthy: &protos.HealthEvent{},
			code: "", want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, clears(tt.healthy, tt.code, tt.entities))
		})
	}
}

func TestStored_UnhealthyEvent_TrueOnlyWhenFatalOrQuarantineForced(t *testing.T) {
	tests := []struct {
		name  string
		event *protos.HealthEvent
		want  bool
	}{
		{name: "fatal", event: &protos.HealthEvent{IsFatal: true}, want: true},
		{name: "quarantine forced",
			event: &protos.HealthEvent{QuarantineOverrides: &protos.BehaviourOverrides{Force: true}}, want: true},
		{name: "not fatal", event: &protos.HealthEvent{}},
		{name: "quarantine skipped",
			event: &protos.HealthEvent{QuarantineOverrides: &protos.BehaviourOverrides{Skip: true}}},
		{name: "only drain forced", event: &protos.HealthEvent{DrainOverrides: &protos.BehaviourOverrides{Force: true}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, stored(tt.event))
		})
	}
}

func TestFaultOf_UnhealthyEvent_ReturnsFieldsOfFault(t *testing.T) {
	generated := time.Date(2026, 9, 16, 12, 46, 12, 104382000, time.UTC)
	now := generated.Add(time.Hour)

	e := &protos.HealthEvent{
		IsFatal:                 true,
		RecommendedAction:       protos.RecommendedAction_CUSTOM,
		CustomRecommendedAction: "drain-and-wait",
		DrainOverrides:          &protos.BehaviourOverrides{Skip: true},
		QuarantineOverrides:     &protos.BehaviourOverrides{},
		Metadata: withMetadata("keepMetadata", "maintenanceRequestName,missing",
			"maintenanceRequestName", "mr-7f3c2a", "other", "not kept"),
		GeneratedTimestamp: timestamppb.New(generated),
	}

	assert.Equal(t, v1alpha1.Fault{
		ErrorCode: "79", IsFatal: true, RecommendedAction: "CUSTOM", CustomRecommendedAction: "drain-and-wait",
		DrainOverrides:     &v1alpha1.BehaviourOverrides{Skip: true},
		Attributes:         map[string]string{"maintenanceRequestName": "mr-7f3c2a"},
		GeneratedTimestamp: metav1.NewMicroTime(generated),
	}, faultOf(e, "79", now))
}

func TestFaultOf_EscalationLadder_KeepsTheLadder(t *testing.T) {
	generated := time.Date(2026, 9, 16, 12, 46, 12, 0, time.UTC)

	e := &protos.HealthEvent{
		IsFatal:            true,
		RecommendedAction:  protos.RecommendedAction_USE_ESCALATION_LADDER,
		EscalationActions:  []string{"COMPONENT_RESET", "RESTART_BM"},
		GeneratedTimestamp: timestamppb.New(generated),
	}

	f := faultOf(e, "79", generated)
	assert.Equal(t, "USE_ESCALATION_LADDER", f.RecommendedAction)
	assert.Equal(t, []string{"COMPONENT_RESET", "RESTART_BM"}, f.EscalationActions)

	e.EscalationActions[0] = "RESTART_VM"
	assert.Equal(t, "COMPONENT_RESET", f.EscalationActions[0], "the fault holds its own copy of the ladder")
}

// The API server rejects the zero time of Go and a time after the year 9999. Each fails the write of the whole node.
func TestFaultOf_GeneratedTimestamp_NowWhenMissingOrRejected(t *testing.T) {
	generated := time.Date(2026, 9, 16, 12, 46, 12, 104382000, time.UTC)
	now := generated.Add(time.Hour)

	tests := []struct {
		name string
		ts   *timestamppb.Timestamp
		want time.Time
	}{
		{name: "missing", want: now},
		{name: "zero time of Go", ts: timestamppb.New(time.Time{}), want: now},
		{name: "year 10000", ts: timestamppb.New(time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)), want: now},
		{name: "valid time kept", ts: timestamppb.New(generated), want: generated},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := &protos.HealthEvent{IsFatal: true, GeneratedTimestamp: tt.ts}
			assert.Equal(t, metav1.NewMicroTime(tt.want), faultOf(e, "48", now).GeneratedTimestamp)
		})
	}
}

// A stored override object can have no flag that this build knows, for example when it holds only fields of a
// newer release. It sets the same flags as no object.
func TestChanges_OpenAndNextFault_ChangeOnlyForFatalActionOrOverrideFlags(t *testing.T) {
	base := v1alpha1.Fault{ErrorCode: "48", IsFatal: true, RecommendedAction: "COMPONENT_RESET", Seq: 3,
		Attributes: map[string]string{"a": "1"}, GeneratedTimestamp: metav1.NewMicroTime(time.Unix(1, 0))}

	tests := []struct {
		name string
		// open edits the open fault, and next edits the fault of the new event. Both start as base.
		open, next func(*v1alpha1.Fault)
		want       bool
	}{
		{name: "same"},
		{name: "not fatal any more, a fatal fault stays fatal", next: func(f *v1alpha1.Fault) { f.IsFatal = false }},
		{name: "becomes fatal", want: true, open: func(f *v1alpha1.Fault) { f.IsFatal = false }},
		{name: "attributes and time", next: func(f *v1alpha1.Fault) {
			f.Attributes = map[string]string{"a": "2"}
			f.GeneratedTimestamp = metav1.NewMicroTime(time.Unix(2, 0))
		}},
		{name: "action", want: true, next: func(f *v1alpha1.Fault) { f.RecommendedAction = "RESTART_BM" }},
		{name: "custom action", want: true, next: func(f *v1alpha1.Fault) { f.CustomRecommendedAction = "x" }},
		{name: "escalation ladder", want: true, next: func(f *v1alpha1.Fault) {
			f.RecommendedAction, f.EscalationActions = "USE_ESCALATION_LADDER", []string{"COMPONENT_RESET", "RESTART_BM"}
		}},
		{name: "another escalation ladder", want: true,
			open: func(f *v1alpha1.Fault) {
				f.RecommendedAction, f.EscalationActions = "USE_ESCALATION_LADDER", []string{"COMPONENT_RESET", "RESTART_BM"}
			},
			next: func(f *v1alpha1.Fault) {
				f.RecommendedAction, f.EscalationActions = "USE_ESCALATION_LADDER", []string{"COMPONENT_RESET", "RESTART_VM"}
			}},
		{name: "quarantine override", want: true, next: func(f *v1alpha1.Fault) {
			f.QuarantineOverrides = &v1alpha1.BehaviourOverrides{Force: true}
		}},
		{name: "drain override", want: true, next: func(f *v1alpha1.Fault) {
			f.DrainOverrides = &v1alpha1.BehaviourOverrides{Skip: true}
		}},
		{name: "stored quarantine overrides with no known flag", open: func(f *v1alpha1.Fault) {
			f.QuarantineOverrides = &v1alpha1.BehaviourOverrides{}
		}},
		{name: "stored drain overrides with no known flag", open: func(f *v1alpha1.Fault) {
			f.DrainOverrides = &v1alpha1.BehaviourOverrides{}
		}},
		{name: "stored quarantine force cleared", want: true, open: func(f *v1alpha1.Fault) {
			f.QuarantineOverrides = &v1alpha1.BehaviourOverrides{Force: true}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			open, next := *base.DeepCopy(), *base.DeepCopy()
			if tt.open != nil {
				tt.open(&open)
			}

			if tt.next != nil {
				tt.next(&next)
			}

			assert.Equal(t, tt.want, changes(open, next))
		})
	}
}

func TestMerge_EventNotFatal_FaultStaysFatalAndKeepsItsSeq(t *testing.T) {
	open := v1alpha1.Fault{ErrorCode: "48", IsFatal: true, RecommendedAction: "COMPONENT_RESET", Seq: 3}
	next := v1alpha1.Fault{ErrorCode: "48", RecommendedAction: "RESTART_BM"}

	assert.Equal(t, v1alpha1.Fault{ErrorCode: "48", IsFatal: true, RecommendedAction: "RESTART_BM", Seq: 3},
		merge(open, next))
}

func TestKey_TwoFaults_SameKeyOnlyForTheSameFault(t *testing.T) {
	check := checkID{agent: "a", check: "c", componentClass: "GPU", version: 1}
	ab := []v1alpha1.Entity{crdEnt("GPU", "3"), crdEnt("PCI", "x")}
	ba := []v1alpha1.Entity{crdEnt("PCI", "x"), crdEnt("GPU", "3")}

	tests := []struct {
		name string
		a, b string
		same bool
	}{
		{name: "entities in another order", a: key("n", check, ab, "48"), b: key("n", check, ba, "48"), same: true},
		{name: "values of one type in another order", same: true,
			a: key("n", check, []v1alpha1.Entity{crdEnt("GPU", "3"), crdEnt("GPU", "4")}, ""),
			b: key("n", check, []v1alpha1.Entity{crdEnt("GPU", "4"), crdEnt("GPU", "3")}, "")},
		{name: "another code", a: key("n", check, ab, "48"), b: key("n", check, ab, "64")},
		{name: "another node", a: key("n", check, ab, "48"), b: key("m", check, ab, "48")},
		{name: "quoted parts keep their boundaries", a: key("n", checkID{agent: `a"`, check: "b"}, nil, ""),
			b: key("n", checkID{agent: "a", check: `"b`}, nil, "")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.same, tt.a == tt.b)
		})
	}
}
