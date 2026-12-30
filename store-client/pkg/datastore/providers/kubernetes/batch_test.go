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
	"maps"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/store-client/api/v1alpha1"
)

// The tests in this file read the object as the API server stores it. A wrong patch path fails the write. A
// typed read does not show a field at the wrong place, or a field that the Go types do not know.

// A new device entry of an open check and a new check entry go to the end of their lists. So the write keeps
// the other entries at their indexes.
func TestApplyHealthEvents_NewEntry_AppendedToExistingList(t *testing.T) {
	tests := []struct {
		name   string
		second eventOpt
		wantOp string
		// want holds fields of the new entry, by lookup path.
		want map[string]any
	}{
		{
			name:   "device entry of an open check",
			second: entities(ent("GPU", "4"), ent("PCI", "0002:00:04")),
			wantOp: "add /spec/checks/0/devices/-",
			want: map[string]any{
				"spec.checks.0.devices.1.entities.0.value": "4",
				"spec.checks.0.devices.1.faults.0.seq":     int64(2),
			},
		},
		{
			name:   "check entry",
			second: func(e *protos.HealthEvent) { e.CheckName = "SysLogsSXIDError" },
			wantOp: "add /spec/checks/-",
			want: map[string]any{
				"spec.checks.1.check":                  "SysLogsSXIDError",
				"spec.checks.1.devices.0.faults.0.seq": int64(2),
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node, _ := newNode(t)
			w, recorder := newRecordingWriter()

			apply(t, w, 1, unhealthy(node))

			result := apply(t, w, 1, unhealthy(node, tt.second))
			assert.Equal(t, []NodeWrite{{Node: node, Reasons: []WriteReason{ReasonOpen}}}, result.Writes)
			assert.Equal(t, []string{tt.wantOp, "replace /spec/seq"}, recorder.lastOps(t))

			raw := rawObject(t, node)
			assert.Equal(t, int64(1), lookup(raw, "spec.checks.0.devices.0.faults.0.seq"), "the open fault stays")

			for path, want := range tt.want {
				assert.Equal(t, want, lookup(raw, path), path)
			}
		})
	}
}

// A change patches each changed field of the fault, and the fields of the overrides one at a time. The write
// removes a field that becomes empty. It keeps an override object with no flag set, because the object can hold
// fields of a newer release. A change of only the attributes is no change, so each case also changes the custom
// action or the override flags.
func TestApplyHealthEvents_ChangedFault_PatchesEachChangedField(t *testing.T) {
	const fault = "/spec/checks/0/devices/0/faults/0"

	generated := time.Date(2026, 9, 16, 12, 46, 12, 0, time.UTC)
	generatedAt := func(at time.Time) eventOpt {
		return func(e *protos.HealthEvent) { e.GeneratedTimestamp = timestamppb.New(at) }
	}
	overrides := func(force, skip bool) eventOpt {
		return func(e *protos.HealthEvent) {
			e.QuarantineOverrides = &protos.BehaviourOverrides{Force: force, Skip: skip}
		}
	}
	// stored returns the fault that the object stores after the change, with the given extra fields.
	stored := func(extra map[string]any) map[string]any {
		raw := map[string]any{"errorCode": "48", "isFatal": true, "recommendedAction": "COMPONENT_RESET",
			"seq": int64(2), "generatedTimestamp": "2026-09-16T12:46:13.000000Z"}
		maps.Copy(raw, extra)

		return raw
	}

	tests := []struct {
		name          string
		before, after []eventOpt
		wantOps       []string
		want          map[string]any
	}{
		{
			name: "custom action, overrides and attributes become empty",
			before: []eventOpt{forced, metadata("keepMetadata", "a", "a", "1"),
				func(e *protos.HealthEvent) { e.CustomRecommendedAction = "drain-and-wait" }},
			wantOps: []string{"remove " + fault + "/customRecommendedAction",
				"remove " + fault + "/quarantineOverrides/force", "remove " + fault + "/attributes"},
			want: stored(map[string]any{"quarantineOverrides": map[string]any{}}),
		},
		{
			name:    "an override flag is set",
			before:  []eventOpt{overrides(true, false)},
			after:   []eventOpt{overrides(true, true)},
			wantOps: []string{"add " + fault + "/quarantineOverrides/skip"},
			want:    stored(map[string]any{"quarantineOverrides": map[string]any{"force": true, "skip": true}}),
		},
		{
			name:    "an override flag is cleared",
			before:  []eventOpt{overrides(true, true)},
			after:   []eventOpt{overrides(true, false)},
			wantOps: []string{"remove " + fault + "/quarantineOverrides/skip"},
			want:    stored(map[string]any{"quarantineOverrides": map[string]any{"force": true}}),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node, _ := newNode(t)
			w, recorder := newRecordingWriter()

			apply(t, w, 1, unhealthy(node, append([]eventOpt{generatedAt(generated)}, tt.before...)...))

			result := apply(t, w, 1,
				unhealthy(node, append([]eventOpt{generatedAt(generated.Add(time.Second))}, tt.after...)...))
			assert.Equal(t, []NodeWrite{{Node: node, Reasons: []WriteReason{ReasonChange}}}, result.Writes)
			assert.ElementsMatch(t, append(tt.wantOps, "add "+fault+"/seq", "add "+fault+"/generatedTimestamp",
				"replace /spec/seq"), recorder.lastOps(t))
			assert.Equal(t, tt.want, lookup(rawObject(t, node), "spec.checks.0.devices.0.faults.0"))
		})
	}
}

// The fields of a newer release stay in an entry when a write changes another field of the entry. They also
// stay when the write removes the entries before and after it. The fields of a removed entry go with it.
func TestApplyHealthEvents_NeighboursRemoved_EntryKeepsItsUnknownFields(t *testing.T) {
	check := func(name string) eventOpt { return func(e *protos.HealthEvent) { e.CheckName = name } }
	gpu := func(index string) eventOpt { return entities(ent("GPU", index)) }

	tests := []struct {
		name string
		// entries open three entries of the list at path list.
		entries [3]eventOpt
		list    string
		// change changes another field of the second entry: field, under the entry, becomes want.
		change      eventOpt
		field, want string
	}{
		{
			name: "fault", entries: [3]eventOpt{codes("a"), codes("b"), codes("c")},
			list:   "spec.checks.0.devices.0.faults",
			change: action(protos.RecommendedAction_RESTART_BM), field: "recommendedAction", want: "RESTART_BM",
		},
		{
			name: "device", entries: [3]eventOpt{gpu("1"), gpu("2"), gpu("3")},
			list:   "spec.checks.0.devices",
			change: codes("64"), field: "faults.1.errorCode", want: "64",
		},
		{
			name: "check", entries: [3]eventOpt{check("a"), check("b"), check("c")},
			list:   "spec.checks",
			change: codes("64"), field: "devices.0.faults.1.errorCode", want: "64",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node, _ := newNode(t)
			w, _ := newTestWriter()

			first, second, last := tt.entries[0], tt.entries[1], tt.entries[2]
			apply(t, w, 1, unhealthy(node, first), unhealthy(node, second), unhealthy(node, last))

			var ops []patchOp
			for i, value := range []string{"first", "second", "last"} {
				ops = append(ops, patchOp{Op: opAdd, Value: value,
					Path: "/" + strings.ReplaceAll(tt.list, ".", "/") + "/" + strconv.Itoa(i) + "/future"})
			}

			data, err := json.Marshal(ops)
			require.NoError(t, err)
			require.NoError(t, testClient.Patch(t.Context(), get(t, node), client.RawPatch(types.JSONPatchType, data)))

			apply(t, w, 1, healthy(node, first), unhealthy(node, second, tt.change), healthy(node, last))

			raw := rawObject(t, node)
			require.Len(t, lookup(raw, tt.list), 1, "the write removed the first and the last entries")
			assert.Equal(t, "second", lookup(raw, tt.list+".0.future"))
			assert.Equal(t, tt.want, lookup(raw, tt.list+".0."+tt.field))
		})
	}
}

// A stored override object can have no flag that this build knows, for example when it holds only fields of a
// newer release. Such an object sets the same flags as no object, so a repeat writes nothing. A write that clears
// a flag removes only the flag, so the fields of the newer release stay.
func TestApplyHealthEvents_StoredOverridesObject_WritesOnlyFlagChangesAndKeepsOtherFields(t *testing.T) {
	const overrides = "spec.checks.0.devices.0.faults.0.quarantineOverrides"

	tests := []struct {
		name string
		// open opens the fault. Then a newer release writes stored as the quarantineOverrides of the fault.
		open   []eventOpt
		stored map[string]any
		// A fatal event with no overrides then arrives on a new connection. It writes for wantReasons, and it
		// leaves spec.seq wantSeq and the overrides want.
		wantReasons []WriteReason
		wantSeq     int64
		want        map[string]any
	}{
		{name: "only a field of a newer release", stored: map[string]any{"future": "newer"}, wantSeq: 1,
			want: map[string]any{"future": "newer"}},
		{name: "empty", stored: map[string]any{}, wantSeq: 1, want: map[string]any{}},
		{name: "force false", stored: map[string]any{"force": false}, wantSeq: 1,
			want: map[string]any{"force": false}},
		{name: "force cleared", open: []eventOpt{forced}, stored: map[string]any{"force": true, "future": "newer"},
			wantReasons: []WriteReason{ReasonChange}, wantSeq: 2, want: map[string]any{"future": "newer"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node, _ := newNode(t)
			w, _ := newTestWriter()

			apply(t, w, 1, unhealthy(node, tt.open...))

			data, err := json.Marshal([]patchOp{
				{Op: opAdd, Path: "/" + strings.ReplaceAll(overrides, ".", "/"), Value: tt.stored},
			})
			require.NoError(t, err)
			require.NoError(t, testClient.Patch(t.Context(), get(t, node), client.RawPatch(types.JSONPatchType, data)))

			// The first event on a new connection reads the object again.
			result := apply(t, w, 2, unhealthy(node))

			var want []NodeWrite
			if tt.wantReasons != nil {
				want = []NodeWrite{{Node: node, Reasons: tt.wantReasons}}
			}

			assert.Equal(t, want, result.Writes)

			raw := rawObject(t, node)
			assert.Equal(t, tt.wantSeq, lookup(raw, "spec.seq"))
			assert.Equal(t, tt.want, lookup(raw, overrides))
		})
	}
}

// When two events of one batch write the same fault, the batch writes the fault once. A change wins over a
// repeat, but not over an open.
func TestApplyHealthEvents_ChangeAfterWriteInBatch_ChangeWinsOverRepeatOnly(t *testing.T) {
	tests := []struct {
		name string
		// open opens the fault before the batch, and first is the first event of the batch.
		open    bool
		first   []eventOpt
		want    WriteReason
		wantSeq int64
	}{
		{name: "open, then change", want: ReasonOpen, wantSeq: 1},
		{name: "forced repeat, then change", open: true, first: []eventOpt{metadata("forcePublish", "true")},
			want: ReasonChange, wantSeq: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node, _ := newNode(t)
			w, _ := newTestWriter()

			if tt.open {
				apply(t, w, 1, unhealthy(node))
			}

			result := apply(t, w, 1, unhealthy(node, tt.first...),
				unhealthy(node, action(protos.RecommendedAction_RESTART_BM)))
			assert.Equal(t, []NodeWrite{{Node: node, Reasons: []WriteReason{tt.want}}}, result.Writes)

			fault := faults(t, get(t, node))["48"]
			assert.Equal(t, tt.wantSeq, fault.Seq, "one number for the fault")
			assert.Equal(t, "RESTART_BM", fault.RecommendedAction)
		})
	}
}

// Each write stores the fields of the last event of the fault in the batch, with its generatedTimestamp and its
// kept metadata. This holds for a write that a repeat causes, and for a write that a plain repeat follows.
func TestApplyHealthEvents_WriteThatIncludesRepeat_StoresLatestEvent(t *testing.T) {
	start := time.Date(2026, 9, 16, 12, 46, 12, 0, time.UTC)
	// at sets the generatedTimestamp of the event to seconds after start, and the kept metadata key a to value.
	at := func(seconds int, value string, kv ...string) eventOpt {
		return func(e *protos.HealthEvent) {
			e.GeneratedTimestamp = timestamppb.New(start.Add(time.Duration(seconds) * time.Second))
			e.Metadata = withMetadata(append([]string{"keepMetadata", "a", "a", value}, kv...)...)
		}
	}
	restart := action(protos.RecommendedAction_RESTART_BM)

	tests := []struct {
		name string
		// reportAgain makes fault-quarantine ask for the next repeat of the open fault.
		reportAgain bool
		// batch holds the options of each event of the batch after the open.
		batch      [][]eventOpt
		wantReason WriteReason
		wantAction string
	}{
		{name: "report-again request", reportAgain: true, batch: [][]eventOpt{{at(2, "2")}},
			wantReason: ReasonReportAgain, wantAction: "COMPONENT_RESET"},
		{name: "forcePublish", batch: [][]eventOpt{{at(2, "2", "forcePublish", "true")}},
			wantReason: ReasonForcePublish, wantAction: "COMPONENT_RESET"},
		{name: "plain repeat after a change of a stored fault",
			batch:      [][]eventOpt{{restart, at(1, "1")}, {restart, at(2, "2")}},
			wantReason: ReasonChange, wantAction: "RESTART_BM"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node, _ := newNode(t)
			w, _ := newTestWriter()

			apply(t, w, 1, unhealthy(node, at(0, "0")))

			if tt.reportAgain {
				object := get(t, node)
				object.Status.FaultQuarantine = &v1alpha1.FaultQuarantineStatus{ReportAgainUpTo: 1}
				require.NoError(t, testClient.Status().Update(t.Context(), object))
			}

			var events []*protos.HealthEvent
			for _, opts := range tt.batch {
				events = append(events, unhealthy(node, opts...))
			}

			// The first event on a new connection reads the object again, so the writer sees the request.
			result := apply(t, w, 2, events...)
			assert.Equal(t, []NodeWrite{{Node: node, Reasons: []WriteReason{tt.wantReason}}}, result.Writes)
			assert.Equal(t, map[string]any{
				"errorCode": "48", "isFatal": true, "recommendedAction": tt.wantAction, "seq": int64(2),
				"generatedTimestamp": "2026-09-16T12:46:14.000000Z", "attributes": map[string]any{"a": "2"},
			}, lookup(rawObject(t, node), "spec.checks.0.devices.0.faults.0"))
		})
	}
}
