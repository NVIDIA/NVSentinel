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

package v1alpha1_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/nvidia/nvsentinel/store-client/api/v1alpha1"
)

// These tests probe the API server behaviour that the kubernetes provider relies on, with the CRD of the
// Helm chart.

var k8sClient client.Client

func TestMain(m *testing.M) {
	os.Exit(runWithEnvtest(m))
}

func runWithEnvtest(m *testing.M) int {
	testEnv := &envtest.Environment{
		CRDDirectoryPaths: []string{filepath.Join("..", "..", "..", "distros", "kubernetes", "nvsentinel", "charts",
			"k8s-datastore", "crds", "healthevents.dgxc.nvidia.com_nodehealths.yaml")},
		ErrorIfCRDPathMissing: true,
	}

	cfg, err := testEnv.Start()
	if err != nil {
		fmt.Fprintf(os.Stderr, "start envtest: %v\n", err)

		return 1
	}

	defer func() {
		if err := testEnv.Stop(); err != nil {
			fmt.Fprintf(os.Stderr, "stop envtest: %v\n", err)
		}
	}()

	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		fmt.Fprintf(os.Stderr, "add scheme: %v\n", err)

		return 1
	}

	if k8sClient, err = client.New(cfg, client.Options{Scheme: scheme}); err != nil {
		fmt.Fprintf(os.Stderr, "new client: %v\n", err)

		return 1
	}

	return m.Run()
}

func newNodeHealth(t *testing.T, name string) *v1alpha1.NodeHealth {
	t.Helper()

	nh := &v1alpha1.NodeHealth{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: v1alpha1.NodeHealthSpec{
			Seq: 1,
			Checks: []v1alpha1.CheckEntry{{
				Agent: "syslog-health-monitor", Check: "SysLogsXIDError", ComponentClass: "GPU", Version: 1,
				Devices: []v1alpha1.DeviceEntry{{
					Entities: []v1alpha1.Entity{{Type: "GPU", Value: "3"}},
					Faults: []v1alpha1.Fault{{
						ErrorCode: "48", IsFatal: true, RecommendedAction: "COMPONENT_RESET", Seq: 1,
						GeneratedTimestamp: metav1.NewMicroTime(time.Now()),
					}},
				}},
			}},
		},
	}
	require.NoError(t, k8sClient.Create(t.Context(), nh))

	t.Cleanup(func() {
		if err := k8sClient.Delete(context.Background(), nh); err != nil && !apierrors.IsNotFound(err) {
			t.Errorf("delete NodeHealth %s: %v", nh.Name, err)
		}
	})

	return nh
}

type patchOp struct {
	Op    string `json:"op"`
	Path  string `json:"path"`
	Value any    `json:"value,omitempty"`
}

func jsonPatch(t *testing.T, ops ...patchOp) client.Patch {
	t.Helper()

	data, err := json.Marshal(ops)
	require.NoError(t, err)

	return client.RawPatch(types.JSONPatchType, data)
}

// The platform connector makes each write conditional on the UID and generation that it read, with JSON
// Patch test operations.
func TestNodeHealth_ConnectorPatch_ConditionalOnUIDAndGeneration(t *testing.T) {
	ctx := t.Context()
	nh := newNodeHealth(t, "probe-connector-patch")
	uid, generation := nh.UID, nh.Generation

	ok := nh.DeepCopy()
	require.NoError(t, k8sClient.Patch(ctx, ok, jsonPatch(t,
		patchOp{Op: "test", Path: "/metadata/uid", Value: uid},
		patchOp{Op: "test", Path: "/metadata/generation", Value: generation},
		patchOp{Op: "replace", Path: "/spec/seq", Value: 2},
	)))
	assert.Equal(t, generation+1, ok.Generation, "a spec write changes the generation")

	tests := []struct {
		name string
		uid  types.UID
		gen  int64
	}{
		{name: "stale generation", uid: uid, gen: generation},
		{name: "other UID", uid: "0d4b6c3e-2a91-4f7e-b8d5-6c1f0e9a2b47", gen: ok.Generation},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := k8sClient.Patch(ctx, nh.DeepCopy(), jsonPatch(t,
				patchOp{Op: "test", Path: "/metadata/uid", Value: tt.uid},
				patchOp{Op: "test", Path: "/metadata/generation", Value: tt.gen},
				patchOp{Op: "replace", Path: "/spec/seq", Value: 3},
			))
			require.Error(t, err)
			assert.True(t, apierrors.IsInvalid(err), "a failed test operation is Invalid, got %v", err)
		})
	}

	got := &v1alpha1.NodeHealth{}
	require.NoError(t, k8sClient.Get(ctx, client.ObjectKeyFromObject(nh), got))
	assert.Equal(t, int64(2), got.Spec.Seq, "a rejected patch writes nothing")
}

// The consumers and the TTL controller make each write and delete conditional on the resourceVersion that
// they read.
func TestNodeHealth_StaleResourceVersion_Conflicts(t *testing.T) {
	ctx := t.Context()
	nh := newNodeHealth(t, "probe-resource-version")
	stale := nh.DeepCopy()

	fresh := nh.DeepCopy()
	fresh.Status.FaultQuarantine = &v1alpha1.FaultQuarantineStatus{Session: 1}
	require.NoError(t, k8sClient.Status().Update(ctx, fresh))

	stale.Status.NodeDrainer = &v1alpha1.NodeDrainerStatus{Session: 1}
	err := k8sClient.Status().Update(ctx, stale)
	assert.True(t, apierrors.IsConflict(err), "status update with a stale resourceVersion, got %v", err)

	err = k8sClient.Status().Patch(ctx, nh.DeepCopy(), jsonPatch(t,
		patchOp{Op: "replace", Path: "/metadata/resourceVersion", Value: nh.ResourceVersion},
		patchOp{Op: "add", Path: "/status/nodeDrainer", Value: v1alpha1.NodeDrainerStatus{Session: 1}},
	))
	assert.True(t, apierrors.IsConflict(err), "status JSON patch with a stale resourceVersion, got %v", err)

	err = k8sClient.Delete(ctx, nh.DeepCopy(), client.Preconditions{ResourceVersion: &nh.ResourceVersion})
	assert.True(t, apierrors.IsConflict(err), "delete with a stale resourceVersion, got %v", err)
}

// The CRD rejects a write that lowers or removes spec.seq, a session, a reportAgainUpTo or endedUpTo. So a restore
// through the API server cannot write older numbers over newer ones.
func TestNodeHealth_CELRules_RejectLowerOrRemovedNumbers(t *testing.T) {
	// withSections creates an object with each section of status. Its spec.seq is at or above each
	// reportAgainUpTo of the test.
	withSections := func(t *testing.T, name string) *v1alpha1.NodeHealth {
		t.Helper()

		nh := newNodeHealth(t, name)
		nh.Spec.Seq = 6
		require.NoError(t, k8sClient.Update(t.Context(), nh))

		nh.Status = v1alpha1.NodeHealthStatus{
			FaultQuarantine:  &v1alpha1.FaultQuarantineStatus{Session: 5, ReportAgainUpTo: 5, EndedUpTo: 5},
			NodeDrainer:      &v1alpha1.NodeDrainerStatus{Session: 5, ReportAgainUpTo: 5},
			FaultRemediation: &v1alpha1.FaultRemediationStatus{Session: 5, ReportAgainUpTo: 5},
		}
		require.NoError(t, k8sClient.Status().Update(t.Context(), nh))

		return nh
	}

	tests := []struct {
		name   string
		change func(*v1alpha1.NodeHealthStatus)
		valid  bool
	}{
		{name: "raise every number", valid: true, change: func(s *v1alpha1.NodeHealthStatus) {
			s.FaultQuarantine.Session, s.NodeDrainer.ReportAgainUpTo, s.FaultRemediation.Session = 6, 6, 6
			s.FaultQuarantine.EndedUpTo = 6
		}},
		{name: "lower faultQuarantine.session", change: func(s *v1alpha1.NodeHealthStatus) {
			s.FaultQuarantine.Session = 4
		}},
		{name: "lower faultQuarantine.reportAgainUpTo", change: func(s *v1alpha1.NodeHealthStatus) {
			s.FaultQuarantine.ReportAgainUpTo = 4
		}},
		{name: "lower faultQuarantine.endedUpTo", change: func(s *v1alpha1.NodeHealthStatus) {
			s.FaultQuarantine.EndedUpTo = 4
		}},
		{name: "remove faultQuarantine.endedUpTo", change: func(s *v1alpha1.NodeHealthStatus) {
			s.FaultQuarantine.EndedUpTo = 0 // omitempty drops the key
		}},
		{name: "lower nodeDrainer.session", change: func(s *v1alpha1.NodeHealthStatus) {
			s.NodeDrainer.Session = 4
		}},
		{name: "lower nodeDrainer.reportAgainUpTo", change: func(s *v1alpha1.NodeHealthStatus) {
			s.NodeDrainer.ReportAgainUpTo = 4
		}},
		{name: "lower faultRemediation.session", change: func(s *v1alpha1.NodeHealthStatus) {
			s.FaultRemediation.Session = 4
		}},
		{name: "lower faultRemediation.reportAgainUpTo", change: func(s *v1alpha1.NodeHealthStatus) {
			s.FaultRemediation.ReportAgainUpTo = 4
		}},
		{name: "remove faultQuarantine", change: func(s *v1alpha1.NodeHealthStatus) { s.FaultQuarantine = nil }},
		{name: "remove nodeDrainer", change: func(s *v1alpha1.NodeHealthStatus) { s.NodeDrainer = nil }},
		{name: "remove faultRemediation", change: func(s *v1alpha1.NodeHealthStatus) { s.FaultRemediation = nil }},
	}
	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			nh := withSections(t, fmt.Sprintf("probe-cel-status-%d", i))

			tt.change(&nh.Status)
			err := k8sClient.Status().Update(ctx, nh)
			if tt.valid {
				require.NoError(t, err)

				return
			}

			assert.True(t, apierrors.IsInvalid(err), "want Invalid, got %v", err)
		})
	}

	t.Run("remove status", func(t *testing.T) {
		ctx := t.Context()
		nh := withSections(t, "probe-cel-remove-status")

		err := k8sClient.Status().Patch(ctx, nh.DeepCopy(), jsonPatch(t, patchOp{Op: "remove", Path: "/status"}))
		assert.True(t, apierrors.IsInvalid(err), "want Invalid, got %v", err)
	})

	t.Run("lower spec.seq", func(t *testing.T) {
		ctx := t.Context()
		nh := newNodeHealth(t, "probe-cel-spec-seq")

		nh.Spec.Seq = 0
		err := k8sClient.Update(ctx, nh)
		assert.True(t, apierrors.IsInvalid(err), "want Invalid, got %v", err)
	})
}

// The CRD rejects a reportAgainUpTo above spec.seq. So a repeat that a request covers gets a seq above the
// request. Then each request causes at most one write for each fault.
func TestNodeHealth_CELRules_RejectReportAgainUpToAboveSpecSeq(t *testing.T) {
	tests := []struct {
		name   string
		status v1alpha1.NodeHealthStatus
		valid  bool
	}{
		{name: "faultQuarantine above spec.seq", status: v1alpha1.NodeHealthStatus{
			FaultQuarantine: &v1alpha1.FaultQuarantineStatus{ReportAgainUpTo: 2},
		}},
		{name: "nodeDrainer above spec.seq", status: v1alpha1.NodeHealthStatus{
			NodeDrainer: &v1alpha1.NodeDrainerStatus{ReportAgainUpTo: 2},
		}},
		{name: "faultRemediation above spec.seq", status: v1alpha1.NodeHealthStatus{
			FaultRemediation: &v1alpha1.FaultRemediationStatus{ReportAgainUpTo: 2},
		}},
		{name: "each section at spec.seq", valid: true, status: v1alpha1.NodeHealthStatus{
			FaultQuarantine:  &v1alpha1.FaultQuarantineStatus{ReportAgainUpTo: 1},
			NodeDrainer:      &v1alpha1.NodeDrainerStatus{ReportAgainUpTo: 1},
			FaultRemediation: &v1alpha1.FaultRemediationStatus{ReportAgainUpTo: 1},
		}},
	}
	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			nh := newNodeHealth(t, fmt.Sprintf("probe-cel-report-again-%d", i))
			require.Equal(t, int64(1), nh.Spec.Seq)

			err := k8sClient.Status().Patch(ctx, nh.DeepCopy(), jsonPatch(t,
				patchOp{Op: "add", Path: "/status", Value: tt.status}))
			if !tt.valid {
				assert.True(t, apierrors.IsInvalid(err), "want Invalid, got %v", err)

				return
			}

			require.NoError(t, err)
			require.NoError(t, k8sClient.Patch(ctx, nh.DeepCopy(), jsonPatch(t,
				patchOp{Op: "replace", Path: "/spec/seq", Value: 2})), "a later spec write raises spec.seq")
		})
	}
}

// The schema bounds the lists of spec, so a writer cannot store more than 8 identity entities in a device
// entry.
func TestNodeHealth_Schema_RejectsMoreThanEightEntities(t *testing.T) {
	ctx := t.Context()
	nh := newNodeHealth(t, "probe-schema-entities")

	for i := len(nh.Spec.Checks[0].Devices[0].Entities); i <= v1alpha1.MaxEntities; i++ {
		nh.Spec.Checks[0].Devices[0].Entities = append(nh.Spec.Checks[0].Devices[0].Entities,
			v1alpha1.Entity{Type: "NVLINK", Value: fmt.Sprint(i)})
	}

	err := k8sClient.Update(ctx, nh)
	assert.True(t, apierrors.IsInvalid(err), "want Invalid, got %v", err)
}

// The schema bounds each list of status to MaxFaults items. So a section stays far below the size limit of an
// object, and a write over a bound fails with no change. The rows also prove that the chart CRD has the bounds of
// the Go types.
func TestNodeHealth_Schema_BoundsEachStatusList(t *testing.T) {
	started := metav1.NewMicroTime(time.Now())
	drain := v1alpha1.DrainRecord{State: v1alpha1.RecordStateRunning, StartedAt: started}
	remediation := v1alpha1.RemediationRecord{
		Action: "RESTART_BM", Fault: 1, StartedSeq: 1, State: v1alpha1.RecordStatePending,
	}
	escalation := v1alpha1.Escalation{Key: "fault", Ladder: []string{"RESTART_BM"}, Tier: 1}

	tests := []struct {
		name string
		// status returns a status with n items in the list of the row.
		status func(n int) v1alpha1.NodeHealthStatus
	}{
		{name: "nodeDrainer.drains", status: func(n int) v1alpha1.NodeHealthStatus {
			return v1alpha1.NodeHealthStatus{NodeDrainer: &v1alpha1.NodeDrainerStatus{
				Drains: slices.Repeat([]v1alpha1.DrainRecord{drain}, n),
			}}
		}},
		{name: "nodeDrainer.drains.faults", status: func(n int) v1alpha1.NodeHealthStatus {
			record := drain
			record.Faults = slices.Repeat([]int64{1}, n)

			return v1alpha1.NodeHealthStatus{NodeDrainer: &v1alpha1.NodeDrainerStatus{
				Drains: []v1alpha1.DrainRecord{record},
			}}
		}},
		{name: "nodeDrainer.skipped", status: func(n int) v1alpha1.NodeHealthStatus {
			return v1alpha1.NodeHealthStatus{NodeDrainer: &v1alpha1.NodeDrainerStatus{
				Skipped: slices.Repeat([]int64{1}, n),
			}}
		}},
		{name: "nodeDrainer.stopped", status: func(n int) v1alpha1.NodeHealthStatus {
			return v1alpha1.NodeHealthStatus{NodeDrainer: &v1alpha1.NodeDrainerStatus{
				Stopped: slices.Repeat([]int64{1}, n),
			}}
		}},
		{name: "faultRemediation.remediations", status: func(n int) v1alpha1.NodeHealthStatus {
			return v1alpha1.NodeHealthStatus{FaultRemediation: &v1alpha1.FaultRemediationStatus{
				Remediations: slices.Repeat([]v1alpha1.RemediationRecord{remediation}, n),
			}}
		}},
		{name: "faultRemediation.escalations", status: func(n int) v1alpha1.NodeHealthStatus {
			return v1alpha1.NodeHealthStatus{FaultRemediation: &v1alpha1.FaultRemediationStatus{
				Escalations: slices.Repeat([]v1alpha1.Escalation{escalation}, n),
			}}
		}},
		{name: "faultRemediation.escalations.ladder", status: func(n int) v1alpha1.NodeHealthStatus {
			ladder := escalation
			ladder.Ladder = slices.Repeat([]string{"RESTART_BM"}, n)

			return v1alpha1.NodeHealthStatus{FaultRemediation: &v1alpha1.FaultRemediationStatus{
				Escalations: []v1alpha1.Escalation{ladder},
			}}
		}},
		{name: "faultRemediation.stopped", status: func(n int) v1alpha1.NodeHealthStatus {
			return v1alpha1.NodeHealthStatus{FaultRemediation: &v1alpha1.FaultRemediationStatus{
				Stopped: slices.Repeat([]int64{1}, n),
			}}
		}},
	}
	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			nh := newNodeHealth(t, fmt.Sprintf("probe-schema-status-list-%d", i))

			err := k8sClient.Status().Patch(ctx, nh.DeepCopy(), jsonPatch(t,
				patchOp{Op: "add", Path: "/status", Value: tt.status(v1alpha1.MaxFaults + 1)}))
			assert.True(t, apierrors.IsInvalid(err), "%d items: want Invalid, got %v", v1alpha1.MaxFaults+1, err)

			require.NoError(t, k8sClient.Status().Patch(ctx, nh.DeepCopy(), jsonPatch(t,
				patchOp{Op: "add", Path: "/status", Value: tt.status(v1alpha1.MaxFaults)})),
				"%d items are valid", v1alpha1.MaxFaults)
		})
	}
}

// The schema accepts a time only in the form that metav1.MicroTime parses: an uppercase T, six fraction
// digits, and Z or an offset. So a time that someone writes by hand cannot make the typed reads fail.
func TestNodeHealth_Schema_AcceptsOnlyMicroTimeFormat(t *testing.T) {
	const valid = "2026-09-16T12:46:12.000000Z"

	// drain sets a drain record with the given times through the status subresource.
	drain := func(startedAt, finishedAt string) patchOp {
		record := map[string]string{"state": "Running", "startedAt": startedAt, "finishedAt": finishedAt}

		return patchOp{Op: "add", Path: "/status", Value: map[string]any{
			"nodeDrainer": map[string]any{"session": 0, "reportAgainUpTo": 0, "drains": []any{record}},
		}}
	}

	tests := []struct {
		name  string
		value string
		valid bool
	}{
		{name: "no fraction", value: "2026-09-16T12:46:12Z"},
		{name: "three fraction digits", value: "2026-09-16T12:46:12.123Z"},
		{name: "lowercase t and z", value: "2026-09-16t12:46:12.000000z"},
		{name: "offset above 24 hours", value: "2026-09-16T12:46:12.000000+25:00"},
		{name: "six fraction digits and Z", value: valid, valid: true},
		{name: "six fraction digits and an offset", value: "2026-09-16T12:46:12.000000+05:30", valid: true},
	}
	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			nh := newNodeHealth(t, fmt.Sprintf("probe-schema-time-%d", i))

			errs := map[string]error{
				"generatedTimestamp": k8sClient.Patch(ctx, nh.DeepCopy(), jsonPatch(t, patchOp{
					Op: "replace", Path: "/spec/checks/0/devices/0/faults/0/generatedTimestamp", Value: tt.value,
				})),
				"startedAt":  k8sClient.Status().Patch(ctx, nh.DeepCopy(), jsonPatch(t, drain(tt.value, valid))),
				"finishedAt": k8sClient.Status().Patch(ctx, nh.DeepCopy(), jsonPatch(t, drain(valid, tt.value))),
			}
			for field, err := range errs {
				if tt.valid {
					assert.NoError(t, err, field)
				} else {
					assert.True(t, apierrors.IsInvalid(err), "%s: want Invalid, got %v", field, err)
				}
			}

			got := &v1alpha1.NodeHealth{}
			require.NoError(t, k8sClient.Get(ctx, client.ObjectKeyFromObject(nh), got), "a typed Get decodes each time")
		})
	}
}
