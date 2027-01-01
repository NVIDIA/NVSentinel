// Copyright (c) 2026, NVIDIA CORPORATION. All rights reserved.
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
	"context"
	"errors"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	annotationutil "github.com/nvidia/nvsentinel/commons/pkg/annotation"
	"github.com/nvidia/nvsentinel/lifecycle-manager/api/v1alpha1"
	"github.com/nvidia/nvsentinel/lifecycle-manager/pkg/config"
)

// The release guard and the default readiness check both use this record.
const releaseQuarantineAnnotation = "quarantineHealthEvent"

const releaseQuarantineEvent = `{"new-fatal-event":{}}`

const releaseEvalLabel = "release-eval"

var releaseGateTaint = corev1.Taint{Key: "test.example/quarantine", Effect: corev1.TaintEffectNoSchedule}

// releaseEvalCriteria fails to evaluate, instead of evaluating to false, once the label is removed from the node.
var releaseEvalCriteria = []v1alpha1.CriteriaSpec{
	{
		Name:       "release-eval",
		Expression: `node.metadata.labels["` + releaseEvalLabel + `"] == "true"`,
	},
}

var errReleaseNodeRead = errors.New("injected Node read failure")

// Every operation delegates to envtest's real API server. The hooks schedule another controller's Node update at a
// precise point of the reconcile without changing the reconciler.
type releaseRaceClient struct {
	client.Client
	afterDelete            func(context.Context, client.Object) error
	beforeNodeRead         func(context.Context) error
	providerRead           bool
	nodeReadsAfterProvider int
	beforePatch            func(context.Context, client.Object) error
	failNodeReads          bool
	quarantinedReads       int
	conflicts              int
}

func (c *releaseRaceClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object,
	opts ...client.GetOption) error {
	if _, ok := obj.(*corev1.Node); ok && c.failNodeReads {
		return errReleaseNodeRead
	}
	if obj.GetObjectKind().GroupVersionKind() == testJobGVK {
		c.providerRead = true
	}
	if _, ok := obj.(*corev1.Node); ok && c.providerRead {
		c.nodeReadsAfterProvider++
	}
	if _, ok := obj.(*corev1.Node); ok && c.providerRead && c.beforeNodeRead != nil {
		fn := c.beforeNodeRead
		c.beforeNodeRead = nil
		if err := fn(ctx); err != nil {
			return err
		}
	}
	err := c.Client.Get(ctx, key, obj, opts...)
	if node, ok := obj.(*corev1.Node); err == nil && ok {
		if _, exists := node.Annotations[releaseQuarantineAnnotation]; exists {
			c.quarantinedReads++
		}
	}
	return err
}

func (c *releaseRaceClient) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	if err := c.Client.Delete(ctx, obj, opts...); err != nil {
		return err
	}
	if c.afterDelete != nil {
		return c.afterDelete(ctx, obj)
	}
	return nil
}

func (c *releaseRaceClient) Patch(ctx context.Context, obj client.Object, patch client.Patch,
	opts ...client.PatchOption) error {
	if c.beforePatch != nil {
		if err := c.beforePatch(ctx, obj); err != nil {
			return err
		}
	}
	err := c.Client.Patch(ctx, obj, patch, opts...)
	if apierrors.IsConflict(err) {
		c.conflicts++
	}
	return err
}

// Hold a snapshot read from envtest to model a delayed Node informer update. All writes and other reads still use the
// real API server, including APIReader.
type releaseLaggingNodeClient struct {
	client.Client
	snapshot   *corev1.Node
	staleReads int
}

func (c *releaseLaggingNodeClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object,
	opts ...client.GetOption) error {
	if node, ok := obj.(*corev1.Node); ok && c.snapshot != nil && key.Name == c.snapshot.Name {
		c.snapshot.DeepCopyInto(node)
		c.staleReads++
		return nil
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

type releaseFixtureOptions struct {
	// Readiness criteria evaluated in addition to the default test criterion and not-under-quarantine.
	extraCriteria []v1alpha1.CriteriaSpec
	// Labels applied to every node before the request starts.
	nodeLabels map[string]string
	// Raise the batch minimum above the node count so that the only test is skipped and the request completes
	// from Pending without running a test.
	skipTests bool
}

type releaseFixture struct {
	reconciler *ValidationRequestReconciler
	request    reconcile.Request
	client     *releaseRaceClient
	config     *config.Config
	nodeNames  []string
}

// newReleaseFixture creates cordoned and tainted nodes, a request targeting all of them, and a reconciler whose
// scheduling gate removes both. The provider has no retries, so an attempt failure is terminal.
func newReleaseFixture(name string, opts releaseFixtureOptions, nodeNames ...string) *releaseFixture {
	testConfig := defaultTestConfig()
	testConfig.Validation.Spec.ReadinessCriteria = append(
		testConfig.Validation.Spec.ReadinessCriteria, notUnderQuarantineCriteria...)
	testConfig.Validation.Spec.ReadinessCriteria = append(
		testConfig.Validation.Spec.ReadinessCriteria, opts.extraCriteria...)
	testConfig.Validation.Spec.SchedulingGate = &v1alpha1.SchedulingGateConfig{
		Cordon: v1alpha1.CordonConfig{Remove: true},
		Taints: []v1alpha1.TaintConfig{{Key: releaseGateTaint.Key, Effect: releaseGateTaint.Effect, Remove: true}},
	}
	if opts.skipTests {
		testCfg := testConfig.Validation.Spec.Tests["basic"]
		testCfg.MinimumNodesPerBatch = len(nodeNames) + 1
		testCfg.BatchFailurePolicy = v1alpha1.BatchFailurePolicyIgnore
		testConfig.Validation.Spec.Tests["basic"] = testCfg
	}
	var nodeSpecs []v1alpha1.NodeSpec
	for _, name := range nodeNames {
		nodeSpecs = append(nodeSpecs, v1alpha1.NodeSpec{Name: name})
	}
	raceClient := &releaseRaceClient{Client: k8sClient}
	r, req := newValidationRequestTestSetup(ctx, name, validationRequestTestCase{
		config:    testConfig,
		client:    raceClient,
		nodeNames: nodeNames,
		spec:      v1alpha1.ValidationRequestSpec{Nodes: nodeSpecs},
		beforeInit: func(ctx context.Context, _ *v1alpha1.ValidationRequest) error {
			for _, nodeName := range nodeNames {
				if err := cordonNode(ctx, nodeName); err != nil {
					return err
				}
				if err := addNodeTaint(ctx, nodeName, releaseGateTaint); err != nil {
					return err
				}
				for key, value := range opts.nodeLabels {
					if err := patchNodeLabel(ctx, nodeName, key, value); err != nil {
						return err
					}
				}
			}
			return nil
		},
	})
	DeferCleanup(func() {
		raceClient.afterDelete = nil
		raceClient.beforeNodeRead = nil
		raceClient.beforePatch = nil
	})
	return &releaseFixture{reconciler: r, request: req, client: raceClient, config: testConfig, nodeNames: nodeNames}
}

func (f *releaseFixture) running() v1alpha1.ValidationRequest {
	return reconcileUntilPhase(ctx, f.reconciler, f.request, v1alpha1.PhaseRunning, maxReconcileIterations)
}

func (f *releaseFixture) reconcile() v1alpha1.ValidationRequest {
	return reconcileForIterations(ctx, f.reconciler, f.request, 1)
}

// afterTestRead runs fn once, after the running group's readiness check and before the release. The running group
// reads its Nodes before the provider resource, so the Node reads that follow the read of the provider resource begin
// with the release preflight: skip is the number of them that precede the injection (0 injects before the first
// preflight read, so the change is first seen by the preflight; 1 would skip that read and leave only the
// patch-time check to observe it).
func (f *releaseFixture) afterTestRead(skip int, fn func(ctx context.Context) error) *bool {
	fired := false
	f.client.providerRead = false
	f.client.nodeReadsAfterProvider = 0
	f.client.beforeNodeRead = nil
	var arm func(ctx context.Context) error
	arm = func(ctx context.Context) error {
		if skip > 0 {
			skip--
			f.client.beforeNodeRead = arm
			return nil
		}
		fired = true
		return fn(ctx)
	}
	f.client.beforeNodeRead = arm
	return &fired
}

// expectRejectedByPreflight asserts that the release was refused by the preflight, before any node was re-read for a
// release patch. After the provider read, the Node reads are one preflight read per node plus one read per node by the
// patch that retains the gate of the failed request; a rejection at patch time adds at least one more read.
func (f *releaseFixture) expectRejectedByPreflight(nodeCount int) {
	Expect(f.client.nodeReadsAfterProvider).To(Equal(2*nodeCount),
		"the preflight must reject the release before any patch-time read")
}

// beforeReleasePatch runs fn once, immediately before the patch that would uncordon the named node is sent.
func (f *releaseFixture) beforeReleasePatch(nodeName string, fn func(ctx context.Context) error) *bool {
	fired := false
	f.client.beforePatch = func(ctx context.Context, obj client.Object) error {
		node, ok := obj.(*corev1.Node)
		if fired || !ok || node.Name != nodeName || node.Spec.Unschedulable {
			return nil
		}
		fired = true
		return fn(ctx)
	}
	return &fired
}

// beforeSessionPatch runs fn once, immediately before the patch that adds the request to the session of the named
// node is sent. The pending readiness check used the Node read before this patch, so a change made here is first
// observed by the release check.
func (f *releaseFixture) beforeSessionPatch(nodeName string, fn func(ctx context.Context) error) *bool {
	fired := false
	f.client.beforePatch = func(ctx context.Context, obj client.Object) error {
		node, ok := obj.(*corev1.Node)
		if fired || !ok || node.Name != nodeName || len(node.Annotations[annotationutil.ValidationSessionKey]) == 0 {
			return nil
		}
		fired = true
		return fn(ctx)
	}
	return &fired
}

func setQuarantine(ctx context.Context, nodeName, value string) error {
	var node corev1.Node
	if err := k8sClient.Get(ctx, client.ObjectKey{Name: nodeName}, &node); err != nil {
		return err
	}
	if node.Annotations == nil {
		node.Annotations = map[string]string{}
	}
	node.Annotations[releaseQuarantineAnnotation] = value
	node.Spec.Unschedulable = true
	return k8sClient.Update(ctx, &node)
}

func clearQuarantine(nodeName string) {
	node := getNode(ctx, nodeName)
	delete(node.Annotations, releaseQuarantineAnnotation)
	Expect(k8sClient.Update(ctx, &node)).To(Succeed())
}

func expectGateRetained(nodeName string) {
	GinkgoHelper()
	node := getNode(ctx, nodeName)
	Expect(node.Spec.Unschedulable).To(BeTrue(), "node %q must stay cordoned", nodeName)
	Expect(node.Spec.Taints).To(ContainElement(releaseGateTaint))
}

func expectGateReleased(nodeName string) {
	GinkgoHelper()
	node := getNode(ctx, nodeName)
	Expect(node.Spec.Unschedulable).To(BeFalse(), "node %q must be uncordoned", nodeName)
	Expect(node.Spec.Taints).NotTo(ContainElement(releaseGateTaint))
	Expect(node.Annotations).NotTo(HaveKey(annotationutil.ValidationSessionKey))
}

func releaseBlockedCondition(vr v1alpha1.ValidationRequest) *metav1.Condition {
	return meta.FindStatusCondition(vr.Status.Conditions, conditionTypeReleaseBlocked)
}

// expectReleaseBlocked checks that the request failed at release: every test group succeeded and the ReleaseBlocked
// condition names exactly the given violations, in request node order.
func expectReleaseBlocked(vr v1alpha1.ValidationRequest, violations ...readinessViolation) {
	GinkgoHelper()
	Expect(vr.Status.Phase).To(Equal(v1alpha1.PhaseFailed))
	Expect(vr.Status.CompletionTime).NotTo(BeNil())
	for _, group := range vr.Status.TestGroups {
		Expect(group.Phase).To(Equal(v1alpha1.PhaseSucceeded), "test group %q keeps its result", group.Name)
	}
	cond := releaseBlockedCondition(vr)
	Expect(cond).NotTo(BeNil(), "the ReleaseBlocked condition explains the failed request")
	Expect(cond.Status).To(Equal(metav1.ConditionTrue))
	Expect(cond.Reason).To(Equal(string(v1alpha1.FailureReasonNodeReadinessViolation)))
	Expect(cond.Message).To(Equal(readinessViolations(violations).message()))
}

func expectAttemptFailedReadiness(vr v1alpha1.ValidationRequest, nodeNames ...string) {
	GinkgoHelper()
	Expect(vr.Status.Phase).To(Equal(v1alpha1.PhaseFailed))
	Expect(vr.Status.TestGroups).To(HaveLen(1))
	group := vr.Status.TestGroups[0]
	Expect(group.Phase).To(Equal(v1alpha1.PhaseFailed))
	Expect(group.Attempts).To(HaveLen(1))
	Expect(group.Attempts[0].Phase).To(Equal(v1alpha1.PhaseFailed))
	Expect(group.Attempts[0].FailureReason).To(Equal(v1alpha1.FailureReasonNodeReadinessViolation))
	Expect(group.Attempts[0].FailedNodes).To(ConsistOf(nodeNames))
	Expect(releaseBlockedCondition(vr)).To(BeNil())
}

var _ = Describe("Validation release readiness check", func() {
	It("does not start an unregistered request after manual cancellation", func() {
		const name = "cancel-before-confirmation"
		f := newReleaseFixture("cancelled-handoff", releaseFixtureOptions{}, name)
		var vr v1alpha1.ValidationRequest
		Expect(k8sClient.Get(ctx, f.request.NamespacedName, &vr)).To(Succeed())
		vr.Annotations = map[string]string{annotationutil.RecoveryKey: "cancelled"}
		Expect(k8sClient.Update(ctx, &vr)).To(Succeed())
		current := reconcileForIterations(ctx, f.reconciler, f.request, 3)
		Expect(current.Status.Phase).To(Equal(v1alpha1.PhasePending))
		Expect(current.Status.TestGroups).To(BeEmpty())
		Expect(getNode(ctx, name).Annotations).NotTo(HaveKey(annotationutil.ValidationSessionKey))
	})

	DescribeTable("deferred release", func(withFailures, deleteSucceeded bool) {
		const name = "release-after-quarantine"
		f := newReleaseFixture("deferred-release", releaseFixtureOptions{}, name)
		// Operators may omit not-under-quarantine. The quarantine is still a hold.
		f.config.Validation.Spec.ReadinessCriteria = nil
		vr := f.running()
		n := getNode(ctx, name)
		updateNode := func(request string) {
			if withFailures {
				_, err := registerSession(&n, request, []string{"basic"})
				Expect(err).NotTo(HaveOccurred())
				_, err = markNodeSessionEntryFailed(&n, request)
				Expect(err).NotTo(HaveOccurred())
			}
			Expect(k8sClient.Update(ctx, &n)).To(Succeed())
		}
		n.Annotations[quarantineRecord] = releaseQuarantineEvent
		n.Labels["fault"] = "held"
		snapshot := annotationutil.RuleLabels{"fault": {Value: "held", Revision: 1}}
		Expect((annotationutil.LabelSnapshot{Labels: snapshot}).Store(n.Annotations)).To(Succeed())
		updateNode("older")
		Expect(updateObjectStatusForAllTestGroups(ctx, &vr, testSuccessCondType)).To(Succeed())
		Expect(f.reconcile().Status.Phase).To(Equal(v1alpha1.PhaseSucceeded))
		expectGateRetained(name)
		n = getNode(ctx, name)
		Expect(n.Annotations[annotationutil.ValidationSessionKey]).NotTo(ContainSubstring("older"))
		Expect(n.Annotations).To(HaveKey(annotationutil.ValidationLabelsKey))
		Expect(n.Labels).To(HaveKeyWithValue("fault", "held"))
		if deleteSucceeded {
			Expect(k8sClient.Delete(ctx, &vr)).To(Succeed())
			_, err := f.reconciler.Reconcile(ctx, f.request)
			Expect(err).NotTo(HaveOccurred())
			Expect(apierrors.IsNotFound(k8sClient.Get(ctx, f.request.NamespacedName, &vr))).To(BeTrue())
			n = getNode(ctx, name)
			Expect(n.Annotations).NotTo(HaveKey(annotationutil.ValidationSessionKey))
			Expect(n.Labels).To(HaveKeyWithValue("fault", "held"))
			clearQuarantine(name)
			n = getNode(ctx, name)
			requests := f.reconciler.nodeToValidationRequest(ctx, &n)
			Expect(requests).To(HaveLen(1))
			_, err = f.reconciler.Reconcile(ctx, requests[0])
			Expect(err).NotTo(HaveOccurred())
			n = getNode(ctx, name)
			Expect(n.Annotations).NotTo(HaveKey(annotationutil.ValidationLabelsKey))
			Expect(n.Labels).NotTo(HaveKey("fault"))
			expectGateRetained(name)
			return
		}
		delete(n.Annotations, quarantineRecord)
		updateNode("newer")
		Expect(f.reconciler.nodeToValidationRequest(ctx, &n)).To(ContainElement(f.request))
		Expect(f.reconcile().Status.Phase).To(Equal(v1alpha1.PhaseSucceeded))
		if !withFailures {
			expectGateReleased(name)
			n = getNode(ctx, name)
			Expect(n.Annotations).NotTo(HaveKey(annotationutil.ValidationLabelsKey))
			Expect(n.Labels).NotTo(HaveKey("fault"))
			return
		}
		n = getNode(ctx, name)
		Expect(n.Annotations).To(HaveKey(annotationutil.ValidationLabelsKey))
		Expect(n.Labels).To(HaveKeyWithValue("fault", "held"))
		Expect(n.Annotations[annotationutil.ValidationSessionKey]).To(ContainSubstring("newer"))
		Expect(n.Annotations[annotationutil.ValidationSessionKey]).NotTo(ContainSubstring(vr.Name))
		expectGateRetained(name)
	},
		Entry("rechecks a successful request when quarantine ends without another validation", false, false),
		Entry("does not supersede a later failure when retrying a deferred release", true, false),
		Entry("restores labels after the successful request is deleted", false, true),
	)

	It("continues a running attempt when a new fault suspends its handoff", func() {
		const name = "running-handoff"
		f := newReleaseFixture("running-before-upgrade", releaseFixtureOptions{}, name)
		vr := f.running()
		vr.Annotations = map[string]string{annotationutil.RecoveryKey: "first"}
		Expect(k8sClient.Update(ctx, &vr)).To(Succeed())
		n := getNode(ctx, name)
		n.Annotations[releaseQuarantineAnnotation] = releaseQuarantineEvent
		pending := annotationutil.Handoffs{Entries: []annotationutil.Handoff{{
			NodeUID: n.UID, Session: "s", RecoveryID: "first", RequestName: vr.Name,
			State: annotationutil.Suspended, Tests: []string{"basic"},
		}}}
		Expect(pending.Store(n.Annotations)).To(Succeed())
		Expect(k8sClient.Update(ctx, &n)).To(Succeed())
		vr = f.reconcile()
		Expect(vr.Status.Phase).To(Equal(v1alpha1.PhaseFailed))
		Expect(vr.Status.TestGroups[0].Attempts[0].FailureReason).To(Equal(v1alpha1.FailureReasonNodeReadinessViolation))
		expectGateRetained(name)
	})

	DescribeTable("A finishes before B registers", func(action string) {
		const name = "handoff-between-requests"
		f := newReleaseFixture("handoff-a", releaseFixtureOptions{}, name)
		vr := f.running()
		Expect(updateObjectStatusForAllTestGroups(ctx, &vr, testSuccessCondType)).To(Succeed())
		n := getNode(ctx, name)
		n.Annotations[releaseQuarantineAnnotation] = releaseQuarantineEvent
		entry := annotationutil.Handoff{NodeUID: n.UID, RecoveryID: "h", Session: "s", RequestName: "handoff-b", State: annotationutil.Creating, Tests: []string{"basic"}, Snapshot: annotationutil.Snapshot(releaseQuarantineEvent)}
		pending := annotationutil.Handoffs{Entries: []annotationutil.Handoff{entry}}
		Expect(pending.Store(n.Annotations)).To(Succeed())
		Expect(k8sClient.Update(ctx, &n)).To(Succeed())
		Expect(f.reconcile().Status.Phase).To(Equal(v1alpha1.PhaseSucceeded))
		expectGateRetained(name)
		n = getNode(ctx, name)
		Expect(n.Annotations).To(HaveKey(annotationutil.HandoffKey))
		Expect(n.Annotations).NotTo(HaveKey(annotationutil.ValidationSessionKey))

		if action == "uncordon" || action == "untaint" {
			// The operator changed one gate and fault-quarantine cancelled B.
			// Reconciling the already successful A must not remove the other gate.
			delete(n.Annotations, releaseQuarantineAnnotation)
			delete(n.Annotations, annotationutil.HandoffKey)
			if action == "uncordon" {
				n.Spec.Unschedulable = false
			} else {
				n.Spec.Taints = nil
			}
			Expect(k8sClient.Update(ctx, &n)).To(Succeed())
			Expect(f.reconciler.nodeToValidationRequest(ctx, &n)).To(BeEmpty())
			Expect(f.reconcile().Status.Phase).To(Equal(v1alpha1.PhaseSucceeded))
			after := getNode(ctx, name)
			Expect(after.Spec.Unschedulable).To(Equal(n.Spec.Unschedulable))
			Expect(after.Spec.Taints).To(ConsistOf(n.Spec.Taints))
			return
		}

		b := &v1alpha1.ValidationRequest{ObjectMeta: metav1.ObjectMeta{Name: entry.RequestName,
			Annotations:     map[string]string{annotationutil.RecoveryKey: "h"},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "v1", Kind: "Node", Name: name, UID: n.UID}}},
			Spec: v1alpha1.ValidationRequestSpec{Nodes: []v1alpha1.NodeSpec{{Name: name}}, Tests: entry.Tests}}
		Expect(k8sClient.Create(ctx, b)).To(Succeed())
		DeferCleanup(func() { cleanupValidationRequestTest(ctx, b.Name, nil) })
		req := reconcile.Request{NamespacedName: client.ObjectKeyFromObject(b)}
		f.config.Validation.Spec.ReadinessCriteria = nil
		for _, state := range []string{annotationutil.Creating, annotationutil.Suspended} {
			n = getNode(ctx, name)
			pending.Entries[0].State = state
			Expect(pending.Store(n.Annotations)).To(Succeed())
			Expect(k8sClient.Update(ctx, &n)).To(Succeed())
			current := reconcileForIterations(ctx, f.reconciler, req, 2)
			Expect(current.Status.Phase).To(Equal(v1alpha1.PhasePending))
			Expect(current.Status.TestGroups).To(BeEmpty())
			expectGateRetained(name)
		}
		n = getNode(ctx, name)
		pending.Entries[0].State = annotationutil.Confirmed
		pending.Entries[0].RequestUID = b.UID
		original := "normal"
		n.Labels["fault"] = "blocked"
		pending.Entries[0].Labels = annotationutil.RuleLabels{
			"fault": {Value: "blocked", Original: &original, Revision: 2},
		}
		delete(n.Annotations, releaseQuarantineAnnotation)
		Expect(pending.Store(n.Annotations)).To(Succeed())
		if action == "upgrade" {
			// v1.38 registers B and consumes its marker without reading Labels.
			snapshot := annotationutil.LabelSnapshot{Labels: pending.Entries[0].Labels}
			snapshot.Track(pending.Entries[0])
			Expect(snapshot.Store(n.Annotations)).To(Succeed())
			delete(n.Annotations, annotationutil.HandoffKey)
			_, err := registerSession(&n, b.Name, entry.Tests)
			Expect(err).NotTo(HaveOccurred())
		}
		Expect(k8sClient.Update(ctx, &n)).To(Succeed())
		Expect(f.reconciler.nodeToValidationRequest(ctx, &n)).To(ContainElement(req))
		running := reconcileUntilPhase(ctx, f.reconciler, req, v1alpha1.PhaseRunning, maxReconcileIterations)
		n = getNode(ctx, name)
		Expect(n.Annotations).NotTo(HaveKey(annotationutil.HandoffKey))
		Expect(n.Annotations[annotationutil.ValidationSessionKey]).To(ContainSubstring(b.Name))
		saved, err := annotationutil.ReadLabelSnapshot(n.Annotations)
		Expect(err).NotTo(HaveOccurred())
		Expect(saved.Labels).To(Equal(pending.Entries[0].Labels))
		Expect(saved.Pending).To(BeEmpty())
		Expect(n.Labels).To(HaveKeyWithValue("fault", "blocked"))
		expectGateRetained(name)
		Expect(updateObjectStatusForAllTestGroups(ctx, &running, testSuccessCondType)).To(Succeed())
		reconcileUntilPhase(ctx, f.reconciler, req, v1alpha1.PhaseSucceeded, maxReconcileIterations)
		n = getNode(ctx, name)
		Expect(n.Labels).To(HaveKeyWithValue("fault", original))
		Expect(n.Annotations).NotTo(HaveKey(annotationutil.ValidationLabelsKey))
		expectGateReleased(name)
	},
		Entry("keeps the scheduling gate until B passes", "confirm"),
		Entry("restores the original label when v1.38 registered B", "upgrade"),
		Entry("preserves the taint after manual uncordon", "uncordon"),
		Entry("preserves the cordon after manual untaint", "untaint"),
	)

	DescribeTable("retains the gate and fails the request when a quarantine starts before release",
		func(timing, annotation string) {
			nodeName := "release-" + timing
			fixture := newReleaseFixture("validation-"+timing, releaseFixtureOptions{}, nodeName)
			vr := fixture.running()
			Expect(updateObjectStatusForAllTestGroups(ctx, &vr, testSuccessCondType)).To(Succeed())
			var fired *bool
			switch timing {
			case "during-test":
				Expect(setQuarantine(ctx, nodeName, annotation)).To(Succeed())
			case "after-readiness", "empty-annotation":
				fired = fixture.afterTestRead(0, func(ctx context.Context) error {
					return setQuarantine(ctx, nodeName, annotation)
				})
			case "patch-conflict":
				fired = fixture.beforeReleasePatch(nodeName, func(ctx context.Context) error {
					return setQuarantine(ctx, nodeName, annotation)
				})
			}
			vr = fixture.reconcile()
			if fired != nil {
				Expect(*fired).To(BeTrue())
			}
			node := getNode(ctx, nodeName)
			switch timing {
			case "healthy":
				Expect(vr.Status.Phase).To(Equal(v1alpha1.PhaseSucceeded))
				Expect(releaseBlockedCondition(vr)).To(BeNil())
				expectGateReleased(nodeName)
				checkNodeValidationState(ctx, vr.Name, []string{nodeName}, v1alpha1.PhaseSucceeded)
				return
			case "during-test":
				// The running group fails its readiness check, which is the existing retry path.
				expectAttemptFailedReadiness(vr, nodeName)
			case "patch-conflict":
				Expect(fixture.client.conflicts).To(BeNumerically(">", 0), "the version-protected patch must conflict")
				expectReleaseBlocked(vr, readinessViolation{node: nodeName, criterion: "not-under-quarantine"})
			default:
				expectReleaseBlocked(vr, readinessViolation{node: nodeName, criterion: "not-under-quarantine"})
				fixture.expectRejectedByPreflight(1)
			}
			Expect(node.Annotations).To(HaveKeyWithValue(releaseQuarantineAnnotation, annotation))
			Expect(fixture.client.quarantinedReads).To(BeNumerically(">", 0))
			expectGateRetained(nodeName)
			checkNodeValidationState(ctx, vr.Name, []string{nodeName}, v1alpha1.PhaseFailed)
		},
		Entry("healthy control releases normally", "healthy", releaseQuarantineEvent),
		Entry("quarantine during the test fails the attempt", "during-test", releaseQuarantineEvent),
		Entry("quarantine after the last readiness check blocks the release", "after-readiness", releaseQuarantineEvent),
		Entry("quarantine between the read and the patch blocks the release", "patch-conflict", releaseQuarantineEvent),
		Entry("an empty annotation value still blocks the release", "empty-annotation", ""),
	)

	It("evaluates every configured criterion at release, not only the quarantine annotation", func() {
		nodeName := "release-label-node"
		fixture := newReleaseFixture("release-label", releaseFixtureOptions{}, nodeName)
		vr := fixture.running()
		Expect(updateObjectStatusForAllTestGroups(ctx, &vr, testSuccessCondType)).To(Succeed())
		fired := fixture.afterTestRead(0, func(ctx context.Context) error {
			return removeNodeLabel(ctx, nodeName, "ready")
		})

		vr = fixture.reconcile()
		Expect(*fired).To(BeTrue())
		Expect(getNode(ctx, nodeName).Annotations).NotTo(HaveKey(releaseQuarantineAnnotation))
		expectReleaseBlocked(vr, readinessViolation{node: nodeName, criterion: "test-criterion"})
		fixture.expectRejectedByPreflight(1)
		expectGateRetained(nodeName)
		checkNodeValidationState(ctx, vr.Name, []string{nodeName}, v1alpha1.PhaseFailed)
	})

	DescribeTable("when the Node cache has not seen the recovery marker", func(ready bool) {
		const name = "handoff-cache-node"
		f := newReleaseFixture("handoff-cache-a", releaseFixtureOptions{}, name)
		vr := f.running()
		Expect(setQuarantine(ctx, name, releaseQuarantineEvent)).To(Succeed())
		node := getNode(ctx, name)
		lagging := &releaseLaggingNodeClient{Client: f.client, snapshot: node.DeepCopy()}
		f.reconciler.Client = lagging

		pending := annotationutil.Handoffs{Entries: []annotationutil.Handoff{{
			NodeUID: node.UID, Session: "s", RecoveryID: "h", RequestName: "handoff-cache-b",
			State: annotationutil.Creating, Tests: []string{"basic"}, Snapshot: annotationutil.Snapshot(releaseQuarantineEvent),
		}}}
		Expect(pending.Store(node.Annotations)).To(Succeed())
		if !ready {
			delete(node.Labels, "ready")
		}
		Expect(k8sClient.Update(ctx, &node)).To(Succeed())
		Expect(updateObjectStatusForAllTestGroups(ctx, &vr, testSuccessCondType)).To(Succeed())

		vr = f.reconcile()
		Expect(lagging.staleReads).To(BeNumerically(">", 0))
		if ready {
			Expect(vr.Status.Phase).To(Equal(v1alpha1.PhaseSucceeded))
		} else {
			expectAttemptFailedReadiness(vr, name)
		}
		Expect(getNode(ctx, name).Annotations).To(HaveKey(annotationutil.HandoffKey))
		expectGateRetained(name)
	},
		Entry("accepts the running test result without releasing the node", true),
		Entry("still fails the attempt when another live criterion fails", false),
	)

	It("fails the request from the live Node when the cached Node lags behind a quarantine", func() {
		nodeName := "release-cache-node"
		fixture := newReleaseFixture("release-cache", releaseFixtureOptions{}, nodeName)
		vr := fixture.running()
		snapshot := getNode(ctx, nodeName)
		Expect(snapshot.Annotations).NotTo(HaveKey(releaseQuarantineAnnotation))
		lagging := &releaseLaggingNodeClient{Client: fixture.client, snapshot: snapshot.DeepCopy()}
		fixture.reconciler.Client = lagging
		Expect(updateObjectStatusForAllTestGroups(ctx, &vr, testSuccessCondType)).To(Succeed())
		fired := fixture.afterTestRead(0, func(ctx context.Context) error {
			return setQuarantine(ctx, nodeName, releaseQuarantineEvent)
		})

		vr = fixture.reconcile()
		Expect(*fired).To(BeTrue())
		Expect(lagging.staleReads).To(BeNumerically(">", 0), "the running check read the stale Node")
		Expect(fixture.client.quarantinedReads).To(BeNumerically(">", 0), "the release check read the live Node")
		expectReleaseBlocked(vr, readinessViolation{node: nodeName, criterion: "not-under-quarantine"})
		expectGateRetained(nodeName)
	})

	DescribeTable("releases nothing and retries when readiness cannot be evaluated at release",
		func(name string, opts releaseFixtureOptions, inject func(fixture *releaseFixture, nodeName string) *bool,
			restore func(fixture *releaseFixture, nodeName string), matchErr func(error) bool) {
			nodeName := "release-" + name + "-node"
			opts.skipTests = true
			fixture := newReleaseFixture("release-"+name, opts, nodeName)
			vr := reconcileUntilPhase(ctx, fixture.reconciler, fixture.request, v1alpha1.PhasePending,
				maxReconcileIterations)
			Expect(vr.Status.TestGroups).To(BeEmpty())
			fired := inject(fixture, nodeName)

			for range 2 {
				_, err := fixture.reconciler.Reconcile(ctx, fixture.request)
				Expect(err).To(HaveOccurred())
				Expect(matchErr(err)).To(BeTrue(), "unexpected error: %v", err)
				Expect(k8sClient.Get(ctx, fixture.request.NamespacedName, &vr)).To(Succeed())
				Expect(vr.Status.Phase).To(Equal(v1alpha1.PhasePending))
				Expect(releaseBlockedCondition(vr)).To(BeNil())
				expectGateRetained(nodeName)
			}
			Expect(*fired).To(BeTrue())

			restore(fixture, nodeName)
			vr = reconcileUntilPhase(ctx, fixture.reconciler, fixture.request, v1alpha1.PhaseSucceeded,
				maxReconcileIterations)
			Expect(vr.Status.Skipped).NotTo(BeNil())
			Expect(vr.Status.Skipped.Tests).To(ConsistOf("basic"))
			expectGateReleased(nodeName)
		},
		Entry("the live Node read fails", "read-error", releaseFixtureOptions{},
			func(fixture *releaseFixture, nodeName string) *bool {
				return fixture.beforeSessionPatch(nodeName, func(context.Context) error {
					fixture.client.failNodeReads = true
					return nil
				})
			},
			func(fixture *releaseFixture, _ string) { fixture.client.failNodeReads = false },
			func(err error) bool { return errors.Is(err, errReleaseNodeRead) },
		),
		Entry("a criterion fails to evaluate", "eval-error",
			releaseFixtureOptions{extraCriteria: releaseEvalCriteria, nodeLabels: map[string]string{releaseEvalLabel: "true"}},
			func(fixture *releaseFixture, nodeName string) *bool {
				return fixture.beforeSessionPatch(nodeName, func(ctx context.Context) error {
					return removeNodeLabel(ctx, nodeName, releaseEvalLabel)
				})
			},
			func(_ *releaseFixture, nodeName string) {
				Expect(patchNodeLabel(ctx, nodeName, releaseEvalLabel, "true")).To(Succeed())
			},
			func(err error) bool { return strings.Contains(err.Error(), `criterion "release-eval"`) },
		),
	)

	It("fails a request that completes from Pending when the node is not ready at release", func() {
		nodeName := "release-pending-node"
		fixture := newReleaseFixture("release-pending", releaseFixtureOptions{skipTests: true}, nodeName)
		vr := reconcileUntilPhase(ctx, fixture.reconciler, fixture.request, v1alpha1.PhasePending, maxReconcileIterations)
		Expect(vr.Status.TestGroups).To(BeEmpty())
		// The pending readiness check passes on the Node read before the session patch; the quarantine is
		// first observed by the release check.
		fired := fixture.beforeSessionPatch(nodeName, func(ctx context.Context) error {
			return setQuarantine(ctx, nodeName, releaseQuarantineEvent)
		})

		vr = fixture.reconcile()
		Expect(*fired).To(BeTrue())
		Expect(vr.Status.TestGroups).To(BeEmpty(), "the only test is skipped, so no group runs")
		Expect(vr.Status.Skipped).NotTo(BeNil())
		Expect(vr.Status.Skipped.Tests).To(ConsistOf("basic"))
		expectReleaseBlocked(vr, readinessViolation{node: nodeName, criterion: "not-under-quarantine"})
		expectGateRetained(nodeName)
		checkNodeValidationState(ctx, vr.Name, []string{nodeName}, v1alpha1.PhaseFailed)

		// Deleting the failed request once the node is ready again releases the gate.
		clearQuarantine(nodeName)
		Expect(k8sClient.Delete(ctx, &vr)).To(Succeed())
		_, err := fixture.reconciler.Reconcile(ctx, fixture.request)
		Expect(err).NotTo(HaveOccurred())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, fixture.request.NamespacedName,
			&v1alpha1.ValidationRequest{}))).To(BeTrue())
		expectGateReleased(nodeName)
	})

	DescribeTable("batch release with a quarantined member", func(partial bool) {
		nodeA, nodeB := "release-batch-a", "release-batch-b"
		fixture := newReleaseFixture("release-batch", releaseFixtureOptions{}, nodeA, nodeB)
		vr := fixture.running()
		Expect(vr.Status.TestGroups).To(HaveLen(1))
		Expect(vr.Status.TestGroups[0].Nodes).To(ConsistOf(nodeA, nodeB))
		Expect(updateObjectStatusForAllTestGroups(ctx, &vr, testSuccessCondType)).To(Succeed())
		fired := fixture.afterTestRead(0, func(ctx context.Context) error {
			if !partial {
				return setQuarantine(ctx, nodeB, releaseQuarantineEvent)
			}
			n := getNode(ctx, nodeB)
			n.Annotations[quarantineRecord] = releaseQuarantineEvent
			pending := annotationutil.Handoffs{Entries: []annotationutil.Handoff{{
				NodeUID: n.UID, Session: "s", RecoveryID: "first", RequestName: "pending-b",
				State: annotationutil.Suspended, Tests: []string{"basic"}, Snapshot: annotationutil.Snapshot(releaseQuarantineEvent),
			}}}
			Expect(pending.Store(n.Annotations)).To(Succeed())
			return k8sClient.Update(ctx, &n)
		})

		vr = fixture.reconcile()
		Expect(*fired).To(BeTrue())
		expectReleaseBlocked(vr, readinessViolation{node: nodeB, criterion: "not-under-quarantine"})
		fixture.expectRejectedByPreflight(2)
		expectGateRetained(nodeA)
		expectGateRetained(nodeB)
		checkNodeValidationState(ctx, vr.Name, []string{nodeA, nodeB}, v1alpha1.PhaseFailed)
	},
		Entry("releases no node of a batch when one member is quarantined before release", false),
		Entry("retains both gates after a partial recovery", true),
	)

	It("keeps an already released node released when a later node fails its check", func() {
		nodeA, nodeB := "release-partial-a", "release-partial-b"
		fixture := newReleaseFixture("release-partial", releaseFixtureOptions{}, nodeA, nodeB)
		vr := fixture.running()
		Expect(updateObjectStatusForAllTestGroups(ctx, &vr, testSuccessCondType)).To(Succeed())
		fired := fixture.beforeReleasePatch(nodeB, func(ctx context.Context) error {
			Expect(getNode(ctx, nodeA).Spec.Unschedulable).To(BeFalse(), "the first member must already be released")
			return setQuarantine(ctx, nodeB, releaseQuarantineEvent)
		})

		vr = fixture.reconcile()
		Expect(*fired).To(BeTrue())
		Expect(fixture.client.conflicts).To(BeNumerically(">", 0))
		expectReleaseBlocked(vr, readinessViolation{node: nodeB, criterion: "not-under-quarantine"})
		expectGateReleased(nodeA)
		expectGateRetained(nodeB)
		checkNodeValidationState(ctx, vr.Name, []string{nodeA}, v1alpha1.PhaseSucceeded)
		checkNodeValidationState(ctx, vr.Name, []string{nodeB}, v1alpha1.PhaseFailed)
	})

	It("lets a later request with the same tests clear the failed entry and release the node", func() {
		nodeName := "release-takeover-node"
		fixture := newReleaseFixture("release-old", releaseFixtureOptions{}, nodeName)
		vr := fixture.running()
		Expect(updateObjectStatusForAllTestGroups(ctx, &vr, testSuccessCondType)).To(Succeed())
		fired := fixture.afterTestRead(0, func(ctx context.Context) error {
			return setQuarantine(ctx, nodeName, releaseQuarantineEvent)
		})
		vr = fixture.reconcile()
		Expect(*fired).To(BeTrue())
		expectReleaseBlocked(vr, readinessViolation{node: nodeName, criterion: "not-under-quarantine"})
		fixture.expectRejectedByPreflight(1)

		r, req := newValidationRequestTestSetup(ctx, "release-new", validationRequestTestCase{
			config: fixture.config,
			spec:   v1alpha1.ValidationRequestSpec{Nodes: []v1alpha1.NodeSpec{{Name: nodeName}}},
		})
		pending := reconcileForIterations(ctx, r, req, 2)
		Expect(pending.Status.Phase).To(Equal(v1alpha1.PhasePending))
		expectGateRetained(nodeName)
		clearQuarantine(nodeName)
		fresh := reconcileUntilPhase(ctx, r, req, v1alpha1.PhaseRunning, maxReconcileIterations)
		expectGateRetained(nodeName)
		Expect(updateObjectStatusForAllTestGroups(ctx, &fresh, testSuccessCondType)).To(Succeed())
		fresh = reconcileUntilPhase(ctx, r, req, v1alpha1.PhaseSucceeded, maxReconcileIterations)
		expectGateReleased(nodeName)
		checkNodeValidationState(ctx, fresh.Name, []string{nodeName}, v1alpha1.PhaseSucceeded)
	})

	It("retains the gate when the last request is deleted while the node fails readiness", func() {
		nodeName := "release-delete-node"
		fixture := newReleaseFixture("release-delete", releaseFixtureOptions{}, nodeName)
		vr := fixture.running()
		Expect(setQuarantine(ctx, nodeName, releaseQuarantineEvent)).To(Succeed())
		Expect(k8sClient.Delete(ctx, &vr)).To(Succeed())
		_, err := fixture.reconciler.Reconcile(ctx, fixture.request)
		Expect(err).NotTo(HaveOccurred())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, fixture.request.NamespacedName,
			&v1alpha1.ValidationRequest{}))).To(BeTrue())
		node := getNode(ctx, nodeName)
		Expect(node.Annotations).To(HaveKeyWithValue(releaseQuarantineAnnotation, releaseQuarantineEvent))
		Expect(node.Annotations).NotTo(HaveKey(annotationutil.ValidationSessionKey))
		Expect(node.Annotations).NotTo(HaveKey(annotationActiveValidationRequest))
		Expect(node.Labels).NotTo(HaveKey(validationStateLabelKey))
		expectGateRetained(nodeName)

		// The session is gone, so clearing the quarantine does not release the gate. A later request does.
		clearQuarantine(nodeName)
		_, err = fixture.reconciler.Reconcile(ctx, fixture.request)
		Expect(err).NotTo(HaveOccurred())
		expectGateRetained(nodeName)

		r, req := newValidationRequestTestSetup(ctx, "release-delete-replacement", validationRequestTestCase{
			config: fixture.config,
			spec:   v1alpha1.ValidationRequestSpec{Nodes: []v1alpha1.NodeSpec{{Name: nodeName}}},
		})
		fresh := reconcileUntilPhase(ctx, r, req, v1alpha1.PhaseRunning, maxReconcileIterations)
		Expect(updateObjectStatusForAllTestGroups(ctx, &fresh, testSuccessCondType)).To(Succeed())
		reconcileUntilPhase(ctx, r, req, v1alpha1.PhaseSucceeded, maxReconcileIterations)
		expectGateReleased(nodeName)
	})

	It("releases the gate when the last request is deleted and the node is ready", func() {
		nodeName := "release-delete-ready-node"
		fixture := newReleaseFixture("release-delete-ready", releaseFixtureOptions{}, nodeName)
		vr := fixture.running()
		Expect(k8sClient.Delete(ctx, &vr)).To(Succeed())
		_, err := fixture.reconciler.Reconcile(ctx, fixture.request)
		Expect(err).NotTo(HaveOccurred())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, fixture.request.NamespacedName,
			&v1alpha1.ValidationRequest{}))).To(BeTrue())
		expectGateReleased(nodeName)
	})

	It("keeps the gate when a deleted request was not the last session entry", func() {
		nodeName := "release-delete-shared-node"
		fixture := newReleaseFixture("release-delete-shared", releaseFixtureOptions{}, nodeName)
		vr := fixture.running()
		other, otherReq := newValidationRequestTestSetup(ctx, "release-delete-other", validationRequestTestCase{
			config: fixture.config,
			spec:   v1alpha1.ValidationRequestSpec{Nodes: []v1alpha1.NodeSpec{{Name: nodeName}}},
		})
		pending := reconcileForIterations(ctx, other, otherReq, 2)
		Expect(pending.Status.Phase).To(Equal(v1alpha1.PhasePending))

		Expect(k8sClient.Delete(ctx, &vr)).To(Succeed())
		_, err := fixture.reconciler.Reconcile(ctx, fixture.request)
		Expect(err).NotTo(HaveOccurred())
		expectGateRetained(nodeName)
		node := getNode(ctx, nodeName)
		Expect(node.Annotations).NotTo(HaveKey(annotationActiveValidationRequest))
		entries, err := annotationutil.ParseValidationSession(node.Annotations[annotationutil.ValidationSessionKey])
		Expect(err).NotTo(HaveOccurred())
		Expect(entries).To(ConsistOf(annotationutil.ValidationSessionEntry{Name: pending.Name, Tests: []string{"basic"}}))
	})

	It("completes the deletion and retains the gate when a readiness criterion cannot be evaluated", func() {
		nodeName := "release-delete-eval-node"
		fixture := newReleaseFixture("release-delete-eval",
			releaseFixtureOptions{extraCriteria: releaseEvalCriteria, nodeLabels: map[string]string{releaseEvalLabel: "true"}},
			nodeName)
		vr := fixture.running()
		Expect(removeNodeLabel(ctx, nodeName, releaseEvalLabel)).To(Succeed())
		Expect(k8sClient.Delete(ctx, &vr)).To(Succeed())
		_, err := fixture.reconciler.Reconcile(ctx, fixture.request)
		Expect(err).NotTo(HaveOccurred())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, fixture.request.NamespacedName,
			&v1alpha1.ValidationRequest{}))).To(BeTrue())
		node := getNode(ctx, nodeName)
		Expect(node.Annotations).NotTo(HaveKey(annotationutil.ValidationSessionKey))
		Expect(node.Annotations).NotTo(HaveKey(annotationActiveValidationRequest))
		expectGateRetained(nodeName)
	})
})
