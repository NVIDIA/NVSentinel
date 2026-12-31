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

package ttl

import (
	"context"
	"errors"
	"maps"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	ctrlconfig "sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	crmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	fqcommon "github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	frannotation "github.com/nvidia/nvsentinel/fault-remediation/pkg/annotation"
	nhv1alpha1 "github.com/nvidia/nvsentinel/store-client/api/v1alpha1"
)

// testIdleTime is the idle time of the tests that call Reconcile with a fake clock.
const testIdleTime = time.Hour

// Node annotations of the tests. remediationGroup has one equivalence group. remediationAttempts keeps only the
// attempt counts for post-remediation validation, as KeepAttemptsForValidation writes them.
const (
	quarantineAnnotation = `[{"checkName":"GpuXidError"}]`
	remediationGroup     = `{"equivalenceGroups":{"restart":{"maintenanceCR":"maintenance-1",` +
		`"createdAt":"2026-04-17T12:00:00Z","actionName":"RESTART_BM"}}}`
	remediationAttempts = `{"equivalenceGroups":{},"validationAttempts":{"restart":2}}`
)

// faultAt returns an open fault with the error code, generated at the time.
func faultAt(code string, generated time.Time) nhv1alpha1.Fault {
	return nhv1alpha1.Fault{ErrorCode: code, IsFatal: true, Seq: 10, GeneratedTimestamp: metav1.NewMicroTime(generated)}
}

// checkOf returns a check entry with one device that has the faults.
func checkOf(agent, check string, faults ...nhv1alpha1.Fault) nhv1alpha1.CheckEntry {
	return nhv1alpha1.CheckEntry{Agent: agent, Check: check, ComponentClass: "GPU", Version: 1,
		Devices: []nhv1alpha1.DeviceEntry{{Entities: []nhv1alpha1.Entity{{Type: "GPU", Value: "0"}}, Faults: faults}}}
}

// endedStatus is the status after a session that ended: fault-quarantine released the node, and node-drainer and
// fault-remediation reset their sections. It holds nothing. fault-remediation keeps the session of the escalations that
// it removed.
func endedStatus() nhv1alpha1.NodeHealthStatus {
	return nhv1alpha1.NodeHealthStatus{
		FaultQuarantine: &nhv1alpha1.FaultQuarantineStatus{
			Session: 2, State: nhv1alpha1.QuarantineStateReleased, ReportAgainUpTo: 3, EndedUpTo: 10,
		},
		NodeDrainer:      &nhv1alpha1.NodeDrainerStatus{Session: 2, ReportAgainUpTo: 3},
		FaultRemediation: &nhv1alpha1.FaultRemediationStatus{Session: 2, ReportAgainUpTo: 3, EscalationsSession: 2},
	}
}

// idleAnnotations are Node annotations that hold nothing: an empty quarantine annotation and a remediation annotation
// with no equivalence group.
func idleAnnotations() map[string]string {
	return map[string]string{
		fqcommon.QuarantineHealthEventAnnotationKey: "[]",
		frannotation.AnnotationKey:                  remediationAttempts,
	}
}

// createNodeHealth creates a Node with the annotations and a NodeHealth object with its name and the spec. Then it
// writes a status that is not empty through the status subresource, as the consumers do. An object with an empty
// status has no status, as after its first write by the connector. It deletes both at the end of the test.
func createNodeHealth(
	t *testing.T, name string, spec nhv1alpha1.NodeHealthSpec, status nhv1alpha1.NodeHealthStatus,
	nodeAnnotations map[string]string,
) {
	t.Helper()

	ctx := context.Background()
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Annotations: nodeAnnotations}}
	nh := &nhv1alpha1.NodeHealth{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: spec}

	for _, obj := range []client.Object{node, nh} {
		require.NoError(t, k8sClient.Create(ctx, obj))
		t.Cleanup(func() {
			if err := k8sClient.Delete(ctx, obj); err != nil && !apierrors.IsNotFound(err) {
				t.Logf("cleanup: failed to delete %s: %v", obj.GetName(), err)
			}
		})
	}

	if !equality.Semantic.DeepEqual(status, nhv1alpha1.NodeHealthStatus{}) {
		nh.Status = status
		require.NoError(t, k8sClient.Status().Update(ctx, nh))
	}
}

// stateLabel is the node state label with value.
func stateLabel(value statemanager.NVSentinelStateLabelValue) map[string]string {
	return map[string]string{statemanager.NVSentinelStateLabelKey: string(value)}
}

// labelNode sets the labels of the Node name. It does nothing for no labels.
func labelNode(t *testing.T, name string, labels map[string]string) {
	t.Helper()

	if len(labels) == 0 {
		return
	}

	node := &corev1.Node{}
	require.NoError(t, k8sClient.Get(context.Background(), types.NamespacedName{Name: name}, node))
	node.Labels = labels
	require.NoError(t, k8sClient.Update(context.Background(), node))
}

// newIdleReconciler builds the reconciler as setupNodeHealth does, with the clients, a fake clock and testIdleTime.
// It counts the deletes that it reports.
func newIdleReconciler(
	t *testing.T, c client.Client, live client.Reader, clk Clock, deleted *atomic.Int32,
) *nodeHealthReconciler {
	t.Helper()

	return &nodeHealthReconciler{Client: c, live: live, idle: testIdleTime, clock: clk, seen: map[string]seenVersion{},
		onDeleted: func(kind string) {
			assert.Equal(t, nodeHealthKind, kind)
			deleted.Add(1)
		}}
}

func reconcileOnce(t *testing.T, r *nodeHealthReconciler, name string) ctrl.Result {
	t.Helper()

	res, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: name}})
	require.NoError(t, err)

	return res
}

// reconcileKeeps calls Reconcile once and fails when the object is gone after the call. The fake clock does not move
// during the call, so a second call at the same time gives the same result.
func reconcileKeeps(t *testing.T, r *nodeHealthReconciler, name string, wantErr bool) {
	t.Helper()

	key := types.NamespacedName{Name: name}

	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key})
	assert.Equal(t, wantErr, err != nil, "Reconcile returned %v", err)
	require.NoError(t, k8sClient.Get(context.Background(), key, &nhv1alpha1.NodeHealth{}),
		"the TTL controller must not delete %s", name)
}

// Each row adds one hold to an object that the idle test deletes. The TTL controller must never delete it, also long
// after the idle time.
func TestNodeHealthIdle_EachHold_NeverDeletes(t *testing.T) {
	tests := []struct {
		name         string
		openFault    bool
		status       func(*nhv1alpha1.NodeHealthStatus)
		annotations  map[string]string         // replace the idle annotations of the Node
		nodeLabels   map[string]string         // labels of the Node
		liveRead     func(client.Object) error // changes each live read of the object or the Node
		wantErr      bool                      // Reconcile returns an error at the deadline
		midIdleWrite bool                      // a status write half way through the idle time
	}{
		{name: "open fault", openFault: true},
		{name: "quarantined", status: func(s *nhv1alpha1.NodeHealthStatus) {
			s.FaultQuarantine.State = nhv1alpha1.QuarantineStateQuarantined
		}},
		{name: "would quarantine", status: func(s *nhv1alpha1.NodeHealthStatus) {
			s.FaultQuarantine.State = nhv1alpha1.QuarantineStateWouldQuarantine
		}},
		{name: "drain record succeeded", status: func(s *nhv1alpha1.NodeHealthStatus) {
			s.NodeDrainer.Drains = []nhv1alpha1.DrainRecord{
				{State: nhv1alpha1.RecordStateSucceeded, Faults: []int64{5}, StartedAt: metav1.NewMicroTime(fixedNow)},
			}
		}},
		{name: "drain method with no record", status: func(s *nhv1alpha1.NodeHealthStatus) {
			s.NodeDrainer.Method = "BuiltIn"
		}},
		{name: "remediation record failed", status: func(s *nhv1alpha1.NodeHealthStatus) {
			s.FaultRemediation.Remediations = []nhv1alpha1.RemediationRecord{
				{Action: "RESTART_BM", Fault: 5, StartedSeq: 5, State: nhv1alpha1.RecordStateFailed},
			}
		}},
		{name: "remediation stopped with no record", status: func(s *nhv1alpha1.NodeHealthStatus) {
			s.FaultRemediation.Stopped = []int64{5}
		}},
		{name: "escalation with no record", status: func(s *nhv1alpha1.NodeHealthStatus) {
			s.FaultRemediation.Escalations = []nhv1alpha1.Escalation{
				{FaultKey: "GPU|79", Ladder: []string{"RESTART_VM", "CONTACT_SUPPORT"}, Tier: 2, Ended: true},
			}
		}},
		{name: "quarantine annotation", annotations: map[string]string{
			fqcommon.QuarantineHealthEventAnnotationKey: quarantineAnnotation,
		}},
		{name: "remediation annotation with a group", annotations: map[string]string{
			frannotation.AnnotationKey: remediationGroup,
		}},
		{name: "remediation annotation that does not parse", annotations: map[string]string{
			frannotation.AnnotationKey: `{"equivalenceGroups":`,
		}},
		{name: "remediating label", nodeLabels: stateLabel(statemanager.RemediatingLabelValue)},
		{name: "remediation-succeeded label", nodeLabels: stateLabel(statemanager.RemediationSucceededLabelValue)},
		{name: "remediation-failed label", nodeLabels: stateLabel(statemanager.RemediationFailedLabelValue)},
		{name: "remediation-stopped label", nodeLabels: stateLabel(statemanager.RemediationStoppedLabelValue)},
		{name: "node read forbidden", wantErr: true, liveRead: func(obj client.Object) error {
			if _, ok := obj.(*metav1.PartialObjectMetadata); ok {
				return apierrors.NewForbidden(schema.GroupResource{Resource: "nodes"}, obj.GetName(), errors.New("no access"))
			}

			return nil
		}},
		{name: "unknown status field", liveRead: func(obj client.Object) error {
			// A newer release wrote a field that this build does not know. The API server of the test prunes it.
			if u, ok := obj.(*unstructured.Unstructured); ok {
				return unstructured.SetNestedField(u.Object, int64(1), "status", "nodeDrainer", "future")
			}

			return nil
		}},
		{name: "live read holds with the cached version", liveRead: func(obj client.Object) error {
			// After an etcd restore with no --bump-revision, the API server can serve other content with the cached
			// UID and resourceVersion.
			if u, ok := obj.(*unstructured.Unstructured); ok {
				return unstructured.SetNestedField(u.Object, string(nhv1alpha1.QuarantineStateQuarantined),
					"status", "faultQuarantine", "state")
			}

			return nil
		}},
		{name: "write half way through the idle time", midIdleWrite: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := context.Background()
			name := testCRName(t)
			spec := nhv1alpha1.NodeHealthSpec{Seq: 10}

			if tt.openFault {
				spec.Checks = []nhv1alpha1.CheckEntry{checkOf("syslog-health-monitor", "SysLogsXIDError",
					faultAt("79", fixedNow))}
			}

			status := endedStatus()
			if tt.status != nil {
				tt.status(&status)
			}

			annotations := idleAnnotations()
			maps.Copy(annotations, tt.annotations)
			createNodeHealth(t, name, spec, status, annotations)
			labelNode(t, name, tt.nodeLabels)

			var live client.Reader = k8sClient
			if tt.liveRead != nil {
				live = interceptor.NewClient(k8sClient, interceptor.Funcs{Get: func(ctx context.Context,
					c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if err := c.Get(ctx, key, obj, opts...); err != nil {
						return err
					}

					return tt.liveRead(obj)
				}})
			}

			clk := newClock()

			var deleted atomic.Int32

			r := newIdleReconciler(t, k8sClient, live, clk, &deleted)
			reconcileOnce(t, r, name)

			if tt.midIdleWrite {
				// The idle time passes from the first pass, but not from the write.
				clk.advance(testIdleTime / 2)

				nh := &nhv1alpha1.NodeHealth{}
				require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: name}, nh))
				nh.Status.FaultQuarantine.ReportAgainUpTo++
				require.NoError(t, k8sClient.Status().Update(ctx, nh))

				reconcileOnce(t, r, name)
				clk.advance(testIdleTime * 3 / 4)
			} else {
				clk.advance(2 * testIdleTime)
			}

			reconcileKeeps(t, r, name, tt.wantErr)
			assert.Zero(t, deleted.Load())
		})
	}
}

// The object and its Node hold nothing: each row has a state of fault-quarantine in which no session holds the node.
// The other sections are in their reset form or absent. The quarantine annotation is empty, and the remediation
// annotation keeps only attempt counts. The object goes only after the idle time from the first pass.
func TestNodeHealthIdle_IdleObject_DeletedAfterTheIdleTime(t *testing.T) {
	cancelled := endedStatus()
	cancelled.FaultQuarantine.State = nhv1alpha1.QuarantineStateCancelled

	noRemediationSection := endedStatus()
	noRemediationSection.FaultRemediation = nil

	tests := []struct {
		name       string
		status     nhv1alpha1.NodeHealthStatus
		nodeLabels map[string]string
	}{
		{name: "released", status: endedStatus()},
		{name: "cancelled", status: cancelled},
		// node-drainer removes its label before it ends its section, so its label holds nothing.
		{name: "drain-succeeded label", status: endedStatus(),
			nodeLabels: stateLabel(statemanager.DrainSucceededLabelValue)},
		// With no section of fault-remediation, no pass of fault-remediation removes the label.
		{name: "remediation-failed label with no section of fault-remediation", status: noRemediationSection,
			nodeLabels: stateLabel(statemanager.RemediationFailedLabelValue)},
		// A node with no quarantine session gets this section when the CREATE reset of the circuit breaker asks it to
		// report again.
		{name: "no session", status: nhv1alpha1.NodeHealthStatus{
			FaultQuarantine: &nhv1alpha1.FaultQuarantineStatus{ReportAgainUpTo: 3},
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			name := testCRName(t)
			createNodeHealth(t, name, nhv1alpha1.NodeHealthSpec{Seq: 10}, tt.status, idleAnnotations())
			labelNode(t, name, tt.nodeLabels)

			clk := newClock()

			var deleted atomic.Int32

			r := newIdleReconciler(t, k8sClient, k8sClient, clk, &deleted)

			reconcileKeeps(t, r, name, false)
			clk.advance(testIdleTime - time.Second)
			reconcileKeeps(t, r, name, false)
			clk.advance(time.Second)

			assert.Equal(t, ctrl.Result{}, reconcileOnce(t, r, name))

			err := k8sClient.Get(context.Background(), types.NamespacedName{Name: name}, &nhv1alpha1.NodeHealth{})
			assert.True(t, apierrors.IsNotFound(err), "expected the idle object to be deleted, got err=%v", err)
			assert.Equal(t, int32(1), deleted.Load())
		})
	}
}

// A connector write lands between the checks of the reconciler and its delete. The delete names the checked version,
// so it fails, and the object stays.
func TestNodeHealthIdle_ObjectChangesBeforeTheDelete_DeletesNothing(t *testing.T) {
	ctx := context.Background()
	name := testCRName(t)
	createNodeHealth(t, name, nhv1alpha1.NodeHealthSpec{Seq: 10}, endedStatus(), nil)

	wrote := false
	c := interceptor.NewClient(k8sClient, interceptor.Funcs{Delete: func(ctx context.Context, c client.WithWatch,
		obj client.Object, opts ...client.DeleteOption) error {
		nh := &nhv1alpha1.NodeHealth{}
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(obj), nh))
		nh.Spec.Seq++
		require.NoError(t, c.Update(ctx, nh))

		wrote = true

		return c.Delete(ctx, obj, opts...)
	}})

	clk := newClock()

	var deleted atomic.Int32

	r := newIdleReconciler(t, c, k8sClient, clk, &deleted)
	reconcileOnce(t, r, name)
	clk.advance(2 * testIdleTime)
	reconcileOnce(t, r, name)

	require.True(t, wrote, "the reconciler did not reach the delete")
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: name}, &nhv1alpha1.NodeHealth{}))
	assert.Zero(t, deleted.Load())
}

// gaugeValue returns the value of the gauge with the name and the labels in the registry of controller-runtime. It
// returns -1 when the registry has no such series.
func gaugeValue(name string, labels map[string]string) float64 {
	families, err := crmetrics.Registry.Gather()
	if err != nil {
		return -1
	}

	for _, family := range families {
		if family.GetName() != name {
			continue
		}

		for _, m := range family.GetMetric() {
			got := map[string]string{}
			for _, l := range m.GetLabel() {
				got[l.GetName()] = l.GetValue()
			}

			if maps.Equal(got, labels) {
				return m.GetGauge().GetValue()
			}
		}
	}

	return -1
}

// The controller runs in a manager as a user with only the rules of the nvsentinel-ttl-controller ClusterRole of
// the chart. The ClusterRole of the chart must keep exactly these rules. The reconciler reads the Node from the API
// server: a read through the cache of the manager needs list and watch on Nodes.
func TestSetupNodeHealth_OnlyTheChartRules_DeletesIdleObjects(t *testing.T) {
	ctx := context.Background()
	user := "nodehealth-ttl"
	role := &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{Name: user},
		Rules: []rbacv1.PolicyRule{
			{APIGroups: []string{nhv1alpha1.GroupVersion.Group}, Resources: []string{"nodehealths"},
				Verbs: []string{"get", "list", "watch", "delete"}},
			{APIGroups: []string{""}, Resources: []string{"nodes"}, Verbs: []string{"get"}},
		},
	}
	binding := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: user},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: user},
		Subjects:   []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: rbacv1.UserKind, Name: user}},
	}

	for _, obj := range []client.Object{role, binding} {
		require.NoError(t, k8sClient.Create(ctx, obj))
		t.Cleanup(func() {
			if err := k8sClient.Delete(ctx, obj); err != nil && !apierrors.IsNotFound(err) {
				t.Logf("cleanup: failed to delete %s: %v", obj.GetName(), err)
			}
		})
	}

	// The authorizer reads the roles from a cache. Wait until it allows the delete.
	require.Eventually(t, func() bool {
		review := &authorizationv1.SubjectAccessReview{Spec: authorizationv1.SubjectAccessReviewSpec{
			User: user, ResourceAttributes: &authorizationv1.ResourceAttributes{
				Verb: "delete", Group: nhv1alpha1.GroupVersion.Group, Resource: "nodehealths",
			},
		}}

		return k8sClient.Create(ctx, review) == nil && review.Status.Allowed
	}, 30*time.Second, 100*time.Millisecond, "the authorizer allows the rules of %s", user)

	authenticated, err := testEnv.AddUser(envtest.User{Name: user}, nil)
	require.NoError(t, err)

	idle, held, open := testCRName(t)+"-idle", testCRName(t)+"-held", testCRName(t)+"-open"
	createNodeHealth(t, idle, nhv1alpha1.NodeHealthSpec{Seq: 10}, nhv1alpha1.NodeHealthStatus{}, nil)
	createNodeHealth(t, held, nhv1alpha1.NodeHealthSpec{Seq: 10}, nhv1alpha1.NodeHealthStatus{},
		map[string]string{fqcommon.QuarantineHealthEventAnnotationKey: quarantineAnnotation})
	createNodeHealth(t, open, nhv1alpha1.NodeHealthSpec{Seq: 10, Checks: []nhv1alpha1.CheckEntry{
		checkOf("gpu-health-monitor", "GpuXidError", faultAt("79", time.Now())),
	}}, nhv1alpha1.NodeHealthStatus{}, nil)

	mgr, err := ctrl.NewManager(authenticated.Config(), ctrl.Options{
		Scheme:     testScheme,
		Metrics:    metricsserver.Options{BindAddress: "0"},
		Controller: ctrlconfig.Controller{SkipNameValidation: ptr.To(true)},
	})
	require.NoError(t, err)

	var deleted atomic.Int32

	require.NoError(t, setupNodeHealth(mgr, time.Second, func(kind string) {
		assert.Equal(t, nodeHealthKind, kind)
		deleted.Add(1)
	}))
	t.Cleanup(func() { crmetrics.Registry.Unregister(openFaultCollector{}) })

	mgrCtx, cancel := context.WithCancel(ctx)
	stopped := make(chan error, 1)

	go func() { stopped <- mgr.Start(mgrCtx) }()

	t.Cleanup(func() {
		cancel()
		assert.NoError(t, <-stopped)
	})

	gone := func(name string) bool {
		return apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: name}, &nhv1alpha1.NodeHealth{}))
	}

	require.Eventually(t, func() bool { return gone(idle) }, 30*time.Second, 100*time.Millisecond)
	require.Never(t, func() bool { return gone(held) }, 3*time.Second, 100*time.Millisecond,
		"an object whose Node has the quarantine annotation must stay")
	assert.False(t, gone(open))
	assert.Equal(t, int32(1), deleted.Load())

	labels := map[string]string{"agent": "gpu-health-monitor", "check_name": "GpuXidError"}
	require.Eventually(t, func() bool {
		return gaugeValue("nvsentinel_nodehealth_open_faults", labels) == 1 &&
			gaugeValue("nvsentinel_nodehealth_open_fault_oldest_age_seconds", labels) >= 0
	}, 30*time.Second, 100*time.Millisecond, "the open-fault metrics of the open object")

	// The hold of the Node ends with no write to the object. The controller reads the Node again after the idle time.
	node := &corev1.Node{}
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: held}, node))
	delete(node.Annotations, fqcommon.QuarantineHealthEventAnnotationKey)
	require.NoError(t, k8sClient.Update(ctx, node))
	require.Eventually(t, func() bool { return gone(held) }, 30*time.Second, 100*time.Millisecond,
		"the object must go after the hold of its Node ends")
}

// Three faults of one check are in two objects, and one of these objects has a device with two error codes. Another
// check has a fault whose monitor clock runs ahead. An idle object adds nothing.
func TestOpenFaultStats_Faults_CountAndOldestAgeForEachCheck(t *testing.T) {
	syslog := checkKey{"syslog-health-monitor", "SysLogsXIDError"}
	pcie := checkKey{"gpu-health-monitor", "GpuPcieWatch"}
	items := []nhv1alpha1.NodeHealth{
		{Spec: nhv1alpha1.NodeHealthSpec{Seq: 10, Checks: []nhv1alpha1.CheckEntry{
			checkOf(syslog.agent, syslog.check, faultAt("79", fixedNow.Add(-time.Hour)),
				faultAt("48", fixedNow.Add(-2*time.Hour))),
			checkOf(pcie.agent, pcie.check, faultAt("", fixedNow.Add(time.Minute))),
		}}},
		{Spec: nhv1alpha1.NodeHealthSpec{Seq: 10, Checks: []nhv1alpha1.CheckEntry{
			checkOf(syslog.agent, syslog.check, faultAt("79", fixedNow.Add(-30*time.Minute))),
		}}},
		{Spec: nhv1alpha1.NodeHealthSpec{Seq: 10}},
	}

	type summary struct {
		count     int
		oldestAge float64
	}

	got := map[checkKey]summary{}
	for k, s := range openFaultStats(items, fixedNow) {
		got[k] = summary{count: s.count, oldestAge: s.oldestAge}
	}

	assert.Equal(t, map[checkKey]summary{
		syslog: {count: 3, oldestAge: (2 * time.Hour).Seconds()},
		pcie:   {count: 1, oldestAge: 0},
	}, got)
}

func TestSetupNodeHealth_IdleTimeBelowOneMinute_Fails(t *testing.T) {
	for _, idle := range []time.Duration{0, -time.Minute, 59 * time.Second} {
		t.Run(idle.String(), func(t *testing.T) {
			// The check comes before any use of the manager, so a nil manager is enough.
			require.ErrorContains(t, SetupNodeHealth(nil, idle, nil), "must be at least 1m0s")
		})
	}
}

// The API server prunes a field that its CRD does not know, so envtest cannot store one. The test decodes an object
// with such a field, as a newer release with a newer CRD can write it.
func TestDecodeLive_UnknownStatusField_ReturnsError(t *testing.T) {
	nh := &nhv1alpha1.NodeHealth{
		Spec: nhv1alpha1.NodeHealthSpec{Seq: 10, Checks: []nhv1alpha1.CheckEntry{
			checkOf("syslog-health-monitor", "SysLogsXIDError", faultAt("79", fixedNow)),
		}},
		Status: endedStatus(),
	}
	nh.Status.NodeDrainer.Method = "BuiltIn"

	obj, err := runtime.DefaultUnstructuredConverter.ToUnstructured(nh)
	require.NoError(t, err)

	got, err := decodeLive(&unstructured.Unstructured{Object: obj})
	require.NoError(t, err)
	assert.True(t, equality.Semantic.DeepEqual(nh.Spec, got.Spec), "spec: %+v", got.Spec)
	assert.True(t, equality.Semantic.DeepEqual(nh.Status, got.Status), "status: %+v", got.Status)

	require.NoError(t, unstructured.SetNestedSlice(obj, []any{int64(1)}, "status", "nodeDrainer", "future"))

	_, err = decodeLive(&unstructured.Unstructured{Object: obj})
	require.ErrorContains(t, err, `unknown field "status.nodeDrainer.future"`)
}
