// Copyright (c) 2025, NVIDIA CORPORATION.  All rights reserved.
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

package controller

import (
	"bytes"
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	a "github.com/nvidia/nvsentinel/commons/pkg/annotation"
	"github.com/nvidia/nvsentinel/lifecycle-manager/api/v1alpha1"
)

type upgradeCase struct {
	defaults                []string
	setup                   func(*releaseFixture, *corev1.Node, *v1alpha1.ValidationRequest)
	after                   func(*releaseFixture, a.Handoff)
	failed, mismatch, retry bool
	consumed, labelsOnly    bool
}

var _ = DescribeTable("Validation handoff after upgrade", func(checkGate func(string), tc upgradeCase) {
	const name = "handoff-upgrade"
	f := newReleaseFixture("upgrade-request", releaseFixtureOptions{}, name)
	n := getNode(ctx, name)
	var vr v1alpha1.ValidationRequest
	Expect(k8sClient.Get(ctx, f.request.NamespacedName, &vr)).To(Succeed())
	vr.Annotations = map[string]string{a.RecoveryKey: "h"}
	vr.OwnerReferences = []metav1.OwnerReference{{APIVersion: "v1", Kind: "Node", Name: name, UID: n.UID}}
	vr.Spec.Tests = []string{"basic"}
	if tc.defaults != nil {
		vr.Spec.Tests = nil
		f.config.Validation.Spec.DefaultTests = tc.defaults
	}
	Expect(k8sClient.Update(ctx, &vr)).To(Succeed())
	vr.Status.Phase = v1alpha1.PhaseSucceeded
	if tc.failed {
		vr.Status.Phase = v1alpha1.PhaseFailed
	}
	Expect(k8sClient.Status().Update(ctx, &vr)).To(Succeed())

	entry := a.Handoff{NodeUID: n.UID, RequestUID: vr.UID, RecoveryID: "h", Session: "s",
		RequestName: vr.Name, State: a.Confirmed, Tests: []string{"basic"},
		Labels: a.RuleLabels{"fault": {Value: "blocked", Revision: 1}}}
	n.Labels["fault"] = "blocked"
	n.Annotations = map[string]string{}
	if tc.setup != nil {
		tc.setup(f, &n, &vr)
	}
	if tc.consumed {
		snapshot := a.LabelSnapshot{Labels: entry.Labels}
		snapshot.Track(entry)
		Expect(snapshot.Store(n.Annotations)).To(Succeed())
		Expect(confirmedRequests(&n)).To(ContainElement(vr.Name))
	} else {
		pending := a.Handoffs{Entries: []a.Handoff{entry}}
		Expect(pending.Store(n.Annotations)).To(Succeed())
	}
	Expect(k8sClient.Update(ctx, &n)).To(Succeed())
	for range 2 {
		_, err := f.reconciler.acceptHandoff(ctx, &vr)
		if tc.mismatch {
			Expect(err).To(HaveOccurred())
		} else {
			Expect(err).NotTo(HaveOccurred())
		}
		checkGate(name)
		n = getNode(ctx, name)
		Expect(n.Annotations[a.HandoffKey] != "").To(Equal(!tc.consumed && (tc.mismatch || tc.retry)))
		Expect(len(confirmedRequests(&n)) != 0).To(Equal(tc.mismatch || tc.retry))
		if tc.failed {
			Expect(n.Annotations[a.ValidationSessionKey]).To(ContainSubstring(`"failed":true`))
		}
		if n.Spec.Unschedulable && !tc.labelsOnly {
			Expect(n.Labels).To(HaveKeyWithValue("fault", "blocked"))
		} else {
			Expect(n.Labels).NotTo(HaveKey("fault"))
			Expect(n.Annotations).NotTo(HaveKey(a.ValidationLabelsKey))
		}
	}
	if tc.after != nil {
		tc.after(f, entry)
	}
	if tc.retry {
		n.Labels["ready"] = "true"
		delete(n.Annotations, quarantineRecord)
		Expect(k8sClient.Update(ctx, &n)).To(Succeed())
		Expect(f.reconciler.nodeToValidationRequest(ctx, &n)).To(ContainElement(f.request))
		Expect(f.reconcile().Status.Phase).To(Equal(v1alpha1.PhaseSucceeded))
		expectGateReleased(name)
		Expect(getNode(ctx, name).Annotations).NotTo(HaveKey(a.HandoffKey))
		Expect(getNode(ctx, name).Labels).NotTo(HaveKey("fault"))
	}
},
	Entry("releases a matching success only once", expectGateReleased, upgradeCase{}),
	Entry("restores only labels after v1.38 already released the node", expectGateRetained, upgradeCase{
		consumed: true, labelsOnly: true}),
	Entry("retains a registered failure after v1.38 removed the marker", expectGateRetained, upgradeCase{
		consumed: true, failed: true, setup: func(_ *releaseFixture, n *corev1.Node, vr *v1alpha1.ValidationRequest) {
			_, err := registerSession(n, vr.Name, vr.Spec.Tests)
			Expect(err).NotTo(HaveOccurred())
			_, err = markNodeSessionEntryFailed(n, vr.Name)
			Expect(err).NotTo(HaveOccurred())
		}}),
	Entry("rejects the wrong request UID after v1.38 removed the marker", expectGateRetained, upgradeCase{
		consumed: true, mismatch: true, setup: func(_ *releaseFixture, _ *corev1.Node, vr *v1alpha1.ValidationRequest) {
			vr.UID = "replacement"
		}}),
	Entry("accepts matching default tests", expectGateReleased, upgradeCase{defaults: []string{"basic"}}),
	Entry("rejects different default tests", expectGateRetained, upgradeCase{mismatch: true, defaults: []string{"other"}}),
	Entry("rejects a conflicting registration from an older controller", expectGateRetained, upgradeCase{mismatch: true,
		setup: func(_ *releaseFixture, n *corev1.Node, vr *v1alpha1.ValidationRequest) {
			_, err := registerSession(n, vr.Name, []string{"other"})
			Expect(err).NotTo(HaveOccurred())
		}}),
	Entry("preserves a failed result", expectGateRetained, upgradeCase{failed: true}),
	Entry("rejects a same-name replacement", expectGateRetained, upgradeCase{mismatch: true,
		setup: func(_ *releaseFixture, _ *corev1.Node, vr *v1alpha1.ValidationRequest) {
			Expect(k8sClient.Delete(ctx, vr)).To(Succeed())
			replacement := vr.DeepCopy()
			replacement.UID, replacement.ResourceVersion = "", ""
			Expect(k8sClient.Create(ctx, replacement)).To(Succeed())
			Expect(replacement.UID).NotTo(Equal(vr.UID))
		}}),
	Entry("reports a missing request and keeps its hold", expectGateRetained, upgradeCase{
		mismatch: true, after: expectMissingRequestReported,
		setup: func(_ *releaseFixture, _ *corev1.Node, vr *v1alpha1.ValidationRequest) {
			Expect(k8sClient.Delete(ctx, vr)).To(Succeed())
		}}),
	Entry("does not release a new fault even without criteria", expectGateRetained, upgradeCase{retry: true,
		setup: func(f *releaseFixture, n *corev1.Node, _ *v1alpha1.ValidationRequest) {
			f.config.Validation.Spec.ReadinessCriteria = nil
			n.Annotations[quarantineRecord] = "C"
		}}),
	Entry("rechecks readiness without rerunning validation", expectGateRetained, upgradeCase{retry: true,
		setup: func(_ *releaseFixture, n *corev1.Node, _ *v1alpha1.ValidationRequest) {
			delete(n.Labels, "ready")
		}}),
	Entry("does not release another request", expectGateRetained, upgradeCase{
		setup: func(_ *releaseFixture, n *corev1.Node, vr *v1alpha1.ValidationRequest) {
			_, err := registerSession(n, "other", vr.Spec.Tests)
			Expect(err).NotTo(HaveOccurred())
		}}),
)

var _ = Describe("Recovering consumed v1.38 handoffs", func() {
	const name = "consumed-node"
	var f *releaseFixture
	var n corev1.Node
	var vr v1alpha1.ValidationRequest

	start := func(phase v1alpha1.Phase) {
		GinkgoHelper()
		opts := releaseFixtureOptions{skipTests: phase == v1alpha1.PhasePending}
		f = newReleaseFixture("consumed-request", opts, name)
		if phase == v1alpha1.PhasePending {
			vr = f.reconcile()
			Expect(vr.Status.Phase).To(Equal(phase))
		} else {
			vr = f.running()
		}
		n = getNode(ctx, name)
		n.Labels["fault"] = "held"
		if n.Annotations == nil {
			n.Annotations = map[string]string{}
		}
	}

	// v1.38 consumed the marker, but did not know about the label snapshot.
	save := func(req *v1alpha1.ValidationRequest, phase v1alpha1.Phase) {
		GinkgoHelper()
		req.OwnerReferences = []metav1.OwnerReference{{APIVersion: "v1", Kind: "Node", Name: name, UID: n.UID}}
		if req.Annotations == nil {
			req.Annotations = map[string]string{}
		}
		req.Annotations[a.RecoveryKey] = req.Name
		req.Spec.Tests = []string{"basic"}
		Expect(k8sClient.Update(ctx, req)).To(Succeed())
		req.Status.Phase = phase
		Expect(k8sClient.Status().Update(ctx, req)).To(Succeed())
		snapshot, err := a.ReadLabelSnapshot(n.Annotations)
		Expect(err).NotTo(HaveOccurred())
		snapshot.Labels["fault"] = a.RuleLabel{Value: "held", Revision: 1}
		snapshot.Track(a.Handoff{NodeUID: n.UID, RequestUID: req.UID, RecoveryID: req.Name,
			Session: "session-" + req.Name, RequestName: req.Name, State: a.Confirmed, Tests: req.Spec.Tests})
		Expect(snapshot.Store(n.Annotations)).To(Succeed())
		if req.Name == vr.Name {
			delete(n.Annotations, a.ValidationSessionKey)
			delete(n.Annotations, annotationActiveValidationRequest)
		}
		Expect(k8sClient.Update(ctx, &n)).To(Succeed())
	}

	otherSuccess := func() *v1alpha1.ValidationRequest {
		other := &v1alpha1.ValidationRequest{ObjectMeta: metav1.ObjectMeta{Name: "other-success"}, Spec: vr.Spec}
		Expect(k8sClient.Create(ctx, other)).To(Succeed())
		DeferCleanup(func() { cleanupValidationRequestTest(ctx, other.Name, nil) })
		save(other, v1alpha1.PhaseSucceeded)
		return other
	}

	DescribeTable("preserves a later operator cordon and taint on replay", func(phase v1alpha1.Phase) {
		start(phase)
		save(&vr, phase)
		if phase == v1alpha1.PhaseRunning {
			Expect(updateObjectStatusForAllTestGroups(ctx, &vr, testSuccessCondType)).To(Succeed())
		}
		recreated := f.beforeSessionPatch(name, func(context.Context) error { return nil })
		done := f.reconcile()
		Expect(done.Status.Phase).To(Equal(v1alpha1.PhaseSucceeded))
		if phase == v1alpha1.PhasePending {
			Expect(done.Status.Skipped.Tests).To(ConsistOf("basic"))
		}
		Expect(*recreated).To(BeFalse())
		expectGateRetained(name)
		f.reconcile()
		expectGateRetained(name)
		n = getNode(ctx, name)
		Expect(n.Labels).NotTo(HaveKey("fault"))
		Expect(n.Annotations).NotTo(HaveKey(a.ValidationSessionKey))
		Expect(n.Annotations).NotTo(HaveKey(a.ValidationLabelsKey))
	}, Entry("all tests skipped from Pending", v1alpha1.PhasePending),
		Entry("tests finished from Running", v1alpha1.PhaseRunning))

	It("does not start tests on a released node when the batch minimum changes", func() {
		start(v1alpha1.PhasePending)
		save(&vr, v1alpha1.PhasePending)
		test := f.config.Validation.Spec.Tests["basic"]
		test.MinimumNodesPerBatch = 1
		f.config.Validation.Spec.Tests["basic"] = test
		_, err := f.reconciler.Reconcile(ctx, f.request)
		Expect(err).To(MatchError(ContainSubstring("without a validation session")))
		n = getNode(ctx, name)
		Expect(n.Annotations).NotTo(HaveKey(annotationActiveValidationRequest))
		Expect(confirmedRequests(&n)).To(ConsistOf(vr.Name))
		expectGateRetained(name)
	})

	It("retries a newer success after the older saved identity clears", func() {
		start(v1alpha1.PhaseRunning)
		older := otherSuccess()
		Expect(updateObjectStatusForAllTestGroups(ctx, &vr, testSuccessCondType)).To(Succeed())
		Expect(f.reconcile().Status.Phase).To(Equal(v1alpha1.PhaseSucceeded))
		expectGateRetained(name)
		_, err := f.reconciler.acceptHandoff(ctx, older)
		Expect(err).NotTo(HaveOccurred())
		n = getNode(ctx, name)
		Expect(n.Labels).To(HaveKeyWithValue("fault", "held"))
		Expect(f.reconciler.nodeToValidationRequest(ctx, &n)).To(ContainElement(f.request))
		f.reconcile()
		expectGateReleased(name)
		Expect(getNode(ctx, name).Labels).NotTo(HaveKey("fault"))
	})

	DescribeTable("does not recreate a failed session superseded by the same tests", func(successFirst bool) {
		start(v1alpha1.PhaseRunning)
		save(&vr, v1alpha1.PhaseFailed)
		first, second := &vr, otherSuccess()
		if successFirst {
			first, second = second, first
		}
		for _, req := range []*v1alpha1.ValidationRequest{first, second} {
			_, err := f.reconciler.acceptHandoff(ctx, req)
			Expect(err).NotTo(HaveOccurred())
		}
		n = getNode(ctx, name)
		Expect(n.Annotations).NotTo(HaveKey(a.ValidationSessionKey))
		for _, req := range f.reconciler.nodeToValidationRequest(ctx, &n) {
			_, err := f.reconciler.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())
		}
		Expect(getNode(ctx, name).Labels).NotTo(HaveKey("fault"))
		expectGateRetained(name)
	}, Entry("failure first", false), Entry("success first", true))

	DescribeTable("deleting a request before handoff acceptance", func(phase v1alpha1.Phase, quarantined bool) {
		start(phase)
		save(&vr, phase)
		_, err := registerSession(&n, vr.Name, []string{"basic"})
		Expect(err).NotTo(HaveOccurred())
		if phase == v1alpha1.PhaseFailed {
			_, err = markNodeSessionEntryFailed(&n, vr.Name)
			Expect(err).NotTo(HaveOccurred())
		}
		if phase == v1alpha1.PhaseRunning {
			n.Annotations[annotationActiveValidationRequest] = vr.Name
		}
		if quarantined {
			n.Annotations[quarantineRecord] = releaseQuarantineEvent
		}
		Expect(k8sClient.Update(ctx, &n)).To(Succeed())

		Expect(k8sClient.Delete(ctx, &vr)).To(Succeed())
		if phase == v1alpha1.PhaseRunning {
			f.client.afterDelete = func(context.Context, client.Object) error { return context.DeadlineExceeded }
			_, err = f.reconciler.Reconcile(ctx, f.request)
			Expect(err).To(MatchError(context.DeadlineExceeded))
			f.client.afterDelete = nil
			n = getNode(ctx, name)
			Expect(confirmedRequests(&n)).To(ConsistOf(vr.Name))
			Expect(registeredRequest(&n, vr.Name)).NotTo(BeNil())
			expectGateRetained(name)
		}
		_, err = f.reconciler.Reconcile(ctx, f.request)
		Expect(err).NotTo(HaveOccurred())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, f.request.NamespacedName, &vr))).To(BeTrue())
		n = getNode(ctx, name)
		Expect(n.Annotations).NotTo(HaveKey(a.ValidationSessionKey))
		Expect(n.Annotations).NotTo(HaveKey(annotationActiveValidationRequest))
		snapshot, err := a.ReadLabelSnapshot(n.Annotations)
		Expect(err).NotTo(HaveOccurred())
		Expect(snapshot.Pending).To(BeEmpty())
		Expect(snapshot.CleanupPending).To(BeFalse())
		if quarantined {
			expectGateRetained(name)
			Expect(n.Labels).To(HaveKeyWithValue("fault", "held"))
			Expect(n.Annotations).To(HaveKeyWithValue(quarantineRecord, releaseQuarantineEvent))
		} else {
			expectGateReleased(name)
			Expect(n.Labels).NotTo(HaveKey("fault"))
			Expect(n.Annotations).NotTo(HaveKey(a.ValidationLabelsKey))
		}
	}, Entry("releases a pending request", v1alpha1.PhasePending, false),
		Entry("releases a running request", v1alpha1.PhaseRunning, false),
		Entry("releases the last failed hold on a ready node", v1alpha1.PhaseFailed, false),
		Entry("does not delegate label cleanup during a new quarantine", v1alpha1.PhaseFailed, true))

	It("does not retire an unrelated saved identity on deletion", func() {
		start(v1alpha1.PhaseRunning)
		save(&vr, v1alpha1.PhaseSucceeded)
		vr.Annotations[a.RecoveryKey] = "unrelated"
		Expect(k8sClient.Update(ctx, &vr)).To(Succeed())
		Expect(k8sClient.Delete(ctx, &vr)).To(Succeed())
		_, err := f.reconciler.Reconcile(ctx, f.request)
		Expect(err).To(MatchError(ContainSubstring("handoff identity changed")))
		n = getNode(ctx, name)
		Expect(confirmedRequests(&n)).To(ConsistOf(vr.Name))
		expectGateRetained(name)
	})

	It("retires only the deleted success during a new quarantine", func() {
		start(v1alpha1.PhaseRunning)
		n.Annotations[quarantineRecord] = releaseQuarantineEvent
		save(&vr, v1alpha1.PhaseSucceeded)
		other := otherSuccess()
		Expect(k8sClient.Delete(ctx, &vr)).To(Succeed())
		_, err := f.reconciler.Reconcile(ctx, f.request)
		Expect(err).NotTo(HaveOccurred())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, f.request.NamespacedName, &vr))).To(BeTrue())
		n = getNode(ctx, name)
		Expect(confirmedRequests(&n)).To(ConsistOf(other.Name))
		Expect(n.Annotations).To(HaveKey(quarantineRecord))
		Expect(n.Labels).To(HaveKeyWithValue("fault", "held"))
		expectGateRetained(name)
		clearQuarantine(name)
		_, err = f.reconciler.acceptHandoff(ctx, other)
		Expect(err).NotTo(HaveOccurred())
		n = getNode(ctx, name)
		Expect(n.Annotations).NotTo(HaveKey(a.ValidationLabelsKey))
		Expect(n.Labels).NotTo(HaveKey("fault"))
		expectGateRetained(name)
	})
})

var _ = It("restores only the handed-off labels when no scheduling gate is configured", func() {
	const name = "label-only"
	f := newReleaseFixture("label-only-release", releaseFixtureOptions{}, name)
	f.config.Validation.Spec.SchedulingGate = nil
	vr := f.running()
	n := getNode(ctx, name)
	n.Labels["fault"] = "held"
	labels := a.RuleLabels{"fault": {Value: "held", Revision: 1}}
	Expect((a.LabelSnapshot{Labels: labels}).Store(n.Annotations)).To(Succeed())
	Expect(k8sClient.Update(ctx, &n)).To(Succeed())
	Expect(updateObjectStatusForAllTestGroups(ctx, &vr, testSuccessCondType)).To(Succeed())
	Expect(f.reconcile().Status.Phase).To(Equal(v1alpha1.PhaseSucceeded))
	n = getNode(ctx, name)
	Expect(n.Labels).NotTo(HaveKey("fault"))
	Expect(n.Annotations).NotTo(HaveKey(a.ValidationLabelsKey))
	expectGateRetained(name)
})

var _ = It("rechecks rule labels on a conflict at final release", func() {
	const name = "label-conflict"
	f := newReleaseFixture("label-release", releaseFixtureOptions{}, name)
	vr := f.running()
	n := getNode(ctx, name)
	empty, original, same := "", "normal", "blocked"
	labels := a.RuleLabels{
		"introduced": {Value: "blocked", Revision: 1},
		"original":   {Value: "blocked", Revision: 1, Original: &original},
		"same":       {Value: "blocked", Revision: 1, Original: &same},
		"empty":      {Value: "blocked", Revision: 1, Original: &empty},
		"edited":     {Value: "blocked", Revision: 1},
		"deleted":    {Value: "blocked", Revision: 1, Original: &original},
	}
	for key := range labels {
		n.Labels[key] = "blocked"
	}
	Expect((a.LabelSnapshot{Labels: labels}).Store(n.Annotations)).To(Succeed())
	Expect(k8sClient.Update(ctx, &n)).To(Succeed())
	fired := f.beforeReleasePatch(name, func(ctx context.Context) error {
		live := getNode(ctx, name)
		live.Labels["edited"] = "maintenance"
		delete(live.Labels, "deleted")
		return k8sClient.Update(ctx, &live)
	})
	Expect(updateObjectStatusForAllTestGroups(ctx, &vr, testSuccessCondType)).To(Succeed())
	Expect(f.reconcile().Status.Phase).To(Equal(v1alpha1.PhaseSucceeded))
	Expect(*fired).To(BeTrue())
	Expect(f.client.conflicts).To(BeNumerically(">", 0))
	n = getNode(ctx, name)
	Expect(n.Labels).NotTo(HaveKey("introduced"))
	Expect(n.Labels).To(HaveKeyWithValue("original", original))
	Expect(n.Labels).To(HaveKeyWithValue("same", same))
	Expect(n.Labels).To(HaveKeyWithValue("empty", ""))
	Expect(n.Labels).To(HaveKeyWithValue("edited", "maintenance"))
	Expect(n.Labels).NotTo(HaveKey("deleted"))
	Expect(n.Annotations).NotTo(HaveKey(a.ValidationLabelsKey))
	expectGateReleased(name)
})

var _ = It("uses the registered handoff tests after a restart changes defaults", func() {
	const name = "handoff-defaults"
	f := newReleaseFixture("default-request", releaseFixtureOptions{}, name)
	vr := f.reconcile()
	Expect(vr.Status.Phase).To(Equal(v1alpha1.PhasePending))
	n := getNode(ctx, name)
	vr.Annotations = map[string]string{a.RecoveryKey: "h"}
	vr.OwnerReferences = []metav1.OwnerReference{{APIVersion: "v1", Kind: "Node", Name: name, UID: n.UID}}
	Expect(k8sClient.Update(ctx, &vr)).To(Succeed())
	h := a.Handoffs{Entries: []a.Handoff{{NodeUID: n.UID, RequestUID: vr.UID, RecoveryID: "h",
		Session: "s", RequestName: vr.Name, State: a.Confirmed, Tests: []string{"basic"}}}}
	n.Annotations = map[string]string{}
	Expect(h.Store(n.Annotations)).To(Succeed())
	Expect(k8sClient.Update(ctx, &n)).To(Succeed())

	// Stop after the Node patch, before the request has any persisted test groups.
	wait, err := f.reconciler.acceptHandoff(ctx, &vr)
	Expect(err).NotTo(HaveOccurred())
	Expect(wait).To(BeFalse())
	Expect(getNode(ctx, name).Annotations).NotTo(HaveKey(a.HandoffKey))
	f.config.Validation.Spec.Tests["quick"] = f.config.Validation.Spec.Tests["basic"]
	f.config.Validation.Spec.DefaultTests = []string{"quick"}
	delete(f.config.Validation.Spec.Tests, "basic")
	_, err = f.reconciler.Reconcile(ctx, f.request)
	Expect(err).To(MatchError(ContainSubstring("no longer configured")))
	expectGateRetained(name)
	f.config.Validation.Spec.Tests["basic"] = f.config.Validation.Spec.Tests["quick"]

	// Retry after the provider binding was saved but before Running was persisted.
	wait, err = f.reconciler.acceptHandoff(ctx, &vr)
	Expect(err).NotTo(HaveOccurred())
	Expect(wait).To(BeFalse())
	Expect(f.reconciler.saveProviders(ctx, &vr)).To(Succeed())
	running := f.running()
	Expect(running.Spec.Tests).To(BeEmpty())
	Expect(running.Status.TestGroups).To(HaveLen(1))
	Expect(running.Status.TestGroups[0].Tests).To(Equal([]string{"basic"}))
	// Completing basic cannot supersede a failure of the new default test.
	n = getNode(ctx, name)
	_, err = registerSession(&n, "failed-quick", []string{"quick"})
	Expect(err).NotTo(HaveOccurred())
	_, err = markNodeSessionEntryFailed(&n, "failed-quick")
	Expect(err).NotTo(HaveOccurred())
	Expect(k8sClient.Update(ctx, &n)).To(Succeed())
	Expect(updateObjectStatusForAllTestGroups(ctx, &running, testSuccessCondType)).To(Succeed())
	Expect(f.reconcile().Status.Phase).To(Equal(v1alpha1.PhaseSucceeded))
	remaining, err := a.ParseValidationSession(getNode(ctx, name).Annotations[a.ValidationSessionKey])
	Expect(err).NotTo(HaveOccurred())
	Expect(remaining).To(Equal([]a.ValidationSessionEntry{{Name: "failed-quick", Tests: []string{"quick"}, Failed: true}}))
	expectGateRetained(name)
})

func expectMissingRequestReported(f *releaseFixture, e a.Handoff) {
	GinkgoHelper()
	c, err := cache.New(cfg, cache.Options{Scheme: k8sClient.Scheme()})
	Expect(err).NotTo(HaveOccurred())
	watchCtx, stop := context.WithCancel(ctx)
	Expect(c.IndexField(watchCtx, &corev1.Node{}, confirmedRequestField, confirmedRequests)).To(Succeed())
	done := make(chan error, 1)
	go func() { done <- c.Start(watchCtx) }()
	DeferCleanup(func() {
		stop()
		Eventually(done).Should(Receive(BeNil()))
	})
	Expect(c.WaitForCacheSync(watchCtx)).To(BeTrue())
	f.reconciler.handoffCache = c
	var logs bytes.Buffer
	logCtx := logf.IntoContext(ctx, zap.New(zap.WriteTo(&logs)))
	_, err = f.reconciler.Reconcile(logCtx, f.request)
	Expect(err).NotTo(HaveOccurred())
	Expect(logs.String()).To(ContainSubstring(string(e.RequestUID)))
	Expect(logs.String()).To(ContainSubstring(f.nodeNames[0]))
	expectGateRetained(f.nodeNames[0])
}
