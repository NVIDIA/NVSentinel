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

package reconciler

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	crclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/nvidia/nvsentinel/commons/pkg/server"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/breaker"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/config"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/healthEventsAnnotation"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/informer"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/nodecache"
	"github.com/nvidia/nvsentinel/store-client/api/v1alpha1"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	k8sstore "github.com/nvidia/nvsentinel/store-client/pkg/datastore/providers/kubernetes"
)

// This file holds the scenario harness of fault-quarantine in Kubernetes mode (ADR-067) and the helpers that the
// scenario tests share. The tests drive fault-quarantine only as production does. They use ReconcilerConfig,
// NewReconciler, Reconciler.Start and the Node objects. They write the NodeHealth objects with the writer of the
// platform connector. They also use the circuit-breaker ConfigMap and HTTP fault injection.

// nodeStoreScenario runs fault-quarantine in Kubernetes mode on the package envtest, as main.go does, and writes
// faults with the writer of the platform connector.
type nodeStoreScenario struct {
	r      *Reconciler
	writer *k8sstore.Writer // k8sstore.NewWriter(nh, 0)
	nh     crclient.Client  // k8sstore.NewClient(e2eTestEnv.Config): reads objects and seeds sections
	conn   atomic.Uint64    // a new connection for each apply, so the writer reads the object again
	stop   func()           // ends Start and waits for it
	// readErr is the last failed read of section. A condition function calls section, so it cannot report the error.
	// The cleanup of the test fails the test with it, so a check cannot pass on a read that failed.
	readErr atomic.Pointer[error]
}

// nodeStoreOptions configures one start of fault-quarantine in a scenario.
type nodeStoreOptions struct {
	TomlConfig config.TomlConfig
	DryRun     bool
	Breaker    *breaker.Config                           // nil: no breaker; built directly, so standing bounds can be set
	Wrap       func(http.RoundTripper) http.RoundTripper // fault injection for Node and NodeHealth requests
	NodeWatch  func(http.RoundTripper) http.RoundTripper // holds back the Node watch, for a lagging cache
}

// startNodeStore starts fault-quarantine in Kubernetes mode and waits until it is ready. It builds what
// InitializeAll builds and calls Reconciler.Start, so the real Start branch, Watch, View and writes run. It adds
// scenarioControlRuleSet to the rules of opts. The cleanup of the test stops fault-quarantine.
func startNodeStore(t *testing.T, opts nodeStoreOptions) *nodeStoreScenario {
	t.Helper()

	nh, err := k8sstore.NewClient(e2eTestEnv.Config)
	require.NoError(t, err)

	s := &nodeStoreScenario{writer: k8sstore.NewWriter(nh, 0), nh: nh, stop: func() {}}

	t.Cleanup(func() {
		if err := s.readErr.Load(); err != nil {
			t.Errorf("a read of a NodeHealth object failed, so a check can have passed with no read: %v", *err)
		}
	})

	// The cleanups run in reverse order, so the breaker state goes after fault-quarantine stops. A run of the test
	// with -count then starts with a closed breaker.
	t.Cleanup(func() {
		err := e2eTestClient.CoreV1().ConfigMaps(scenarioBreakerNamespace).Delete(context.Background(),
			scenarioBreakerName(t), metav1.DeleteOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			t.Errorf("delete the circuit-breaker ConfigMap: %v", err)
		}
	})
	t.Cleanup(func() { s.stop() })

	scenarioStart(t, s, opts)

	return s
}

// restart stops fault-quarantine and starts a new Reconciler with opts. The new Reconciler has none of the memory
// of the old one, as after a crash. The writer keeps its state, as the platform connector does. Call restart from
// the test that called startNodeStore, because the cleanup of that test stops the new Reconciler.
func (s *nodeStoreScenario) restart(t *testing.T, opts nodeStoreOptions) {
	t.Helper()

	s.stop()
	scenarioStart(t, s, opts)
}

// apply writes one batch of health events with the writer of the platform connector, on a new connection.
func (s *nodeStoreScenario) apply(t *testing.T, events ...*protos.HealthEvent) {
	t.Helper()

	_, err := s.writer.ApplyHealthEvents(t.Context(), s.conn.Add(1), events)
	require.NoError(t, err)
}

// section returns the section of fault-quarantine in the NodeHealth object of node. It is nil when the object or
// the section is not there, or when the read fails. The cleanup of the test then fails the test. It uses no testing.T,
// so a condition function of require.Eventually or require.Never can call it, also after a timeout ended its test.
func (s *nodeStoreScenario) section(node string) *v1alpha1.FaultQuarantineStatus {
	object, err := scenarioGetObject(s, node)
	if err != nil {
		s.readErr.Store(&err)

		return nil
	}

	if object == nil {
		return nil
	}

	return object.Status.FaultQuarantine
}

// seedDrain writes the section of node-drainer in the NodeHealth object of node, as node-drainer does. node-drainer
// does not run in the scenarios, so they write its records.
func (s *nodeStoreScenario) seedDrain(t *testing.T, node string, d v1alpha1.NodeDrainerStatus) {
	t.Helper()

	scenarioSeedStatus(t, s, node, v1alpha1.NodeHealthStatus{NodeDrainer: &d})
}

// scenarioStart starts a new Reconciler for s with scenarioLaunch and waits until the Reconciler is ready. Start must
// return no error when s.stop ends it.
func scenarioStart(t *testing.T, s *nodeStoreScenario, opts nodeStoreOptions) {
	t.Helper()

	run := scenarioLaunch(t, s, opts)

	stop := s.stop
	s.stop = sync.OnceFunc(func() {
		stop()

		if run.ended() {
			assert.NoError(t, run.err, "fault-quarantine must stop with no error")
		}
	})

	require.Eventually(t, func() bool {
		return run.ended() || run.ready.Ready(e2eTestContext) == nil
	}, eventuallyTimeout, statusCheckPollInterval, "fault-quarantine must become ready")

	if run.ended() {
		stop()

		s.stop = func() {}
		require.FailNow(t, "fault-quarantine stopped at start", "Start returned: %v", run.err)
	}
}

// scenarioRun is one start of fault-quarantine in a scenario.
type scenarioRun struct {
	ready *server.DatastoreReadinessChecker
	done  chan struct{} // closes when Start returns
	err   error         // the error of Start, set before done closes
}

// ended reports whether Start returned.
func (run *scenarioRun) ended() bool {
	select {
	case <-run.done:
		return true
	default:
		return false
	}
}

// scenarioLaunch starts a new Reconciler for s and returns at once, so a test can watch the start itself. It builds
// what InitializeAll builds, and runs Reconciler.Start in a goroutine. It sets s.r, and it sets s.stop to end Start
// and wait for it.
func scenarioLaunch(t *testing.T, s *nodeStoreScenario, opts nodeStoreOptions) *scenarioRun {
	t.Helper()

	// As InitializeAll does, the provider gets the configuration of the Node client. Only the Node client gets the
	// Node watch wrapper, so that only the Node cache lags.
	cfg := rest.CopyConfig(e2eTestEnv.Config)
	if opts.Wrap != nil {
		cfg.Wrap(opts.Wrap)
	}

	nodeConfig := rest.CopyConfig(cfg)
	if opts.NodeWatch != nil {
		nodeConfig.Wrap(opts.NodeWatch)
	}

	clientset, err := kubernetes.NewForConfig(nodeConfig)
	require.NoError(t, err)

	dynamicClient, err := dynamic.NewForConfig(cfg)
	require.NoError(t, err)

	rules := opts.TomlConfig
	rules.RuleSets = append(slices.Clip(rules.RuleSets), scenarioControlRuleSet)

	nodeInformer, err := informer.NewNodeInformer(clientset, 30*time.Minute, informer.GPUNodeLabel,
		informer.GPUNodeLabelValue, nodecache.Derive(rules, nodecache.Operational{GPUNodeLabelKey: informer.GPUNodeLabel}))
	require.NoError(t, err)

	k8sClient := &informer.FaultQuarantineClient{
		Clientset: clientset, DynamicClient: dynamicClient, DryRunMode: opts.DryRun, NodeInformer: nodeInformer,
	}

	// As setupCircuitBreaker does, dry run gets no breaker, also when the breaker is on.
	var cb breaker.CircuitBreaker

	if opts.Breaker != nil && !opts.DryRun {
		cbConfig := *opts.Breaker
		cbConfig.K8sClient = k8sClient
		cbConfig.ConfigMapName = cmp.Or(cbConfig.ConfigMapName, scenarioBreakerName(t))
		cbConfig.ConfigMapNamespace = cmp.Or(cbConfig.ConfigMapNamespace, scenarioBreakerNamespace)

		cb, err = breaker.NewSlidingWindowBreaker(t.Context(), cbConfig)
		require.NoError(t, err)
	}

	r := NewReconciler(ReconcilerConfig{
		TomlConfig:            rules,
		DryRun:                opts.DryRun,
		CircuitBreakerEnabled: opts.Breaker != nil,
		DataStoreConfig: &datastore.DataStoreConfig{
			Provider:   datastore.ProviderKubernetes,
			RESTConfig: cfg,
			// Each start registers the gauges of its queue, so it needs a registry of its own.
			MetricsRegisterer: prometheus.NewRegistry(),
		},
	}, k8sClient, cb)

	run := &scenarioRun{ready: server.NewDatastoreReadinessChecker(prometheus.NewRegistry()), done: make(chan struct{})}
	r.SetReadinessChecker(run.ready)

	ctx, cancel := context.WithCancel(e2eTestContext)

	// A fault injection step runs in fault-quarantine and can read s.r, so s.r is set before Start runs.
	s.r = r

	go func() {
		defer close(run.done)

		run.err = r.Start(ctx)
	}()

	s.stop = sync.OnceFunc(func() {
		cancel()

		select {
		case <-run.done:
		case <-time.After(cancelAttemptTimeout + statusCheckTimeout):
			t.Error("fault-quarantine did not stop")
		}
	})

	return run
}

// scenarioControlCheck is the check of the faults that scenarioControl writes.
const scenarioControlCheck = "ScenarioControl"

// scenarioControlRuleSet cordons a node on a fault of scenarioControlCheck. startNodeStore adds it to the rules of
// each scenario, so scenarioControl works with any rules.
var scenarioControlRuleSet = config.QuarantineRuleSet{
	RuleSetMeta: config.RuleSetMeta{
		Enabled: true, Name: "scenario-control", Version: "1",
		Match: config.Match{Any: []config.Rule{{
			Kind: "HealthEvent", Expression: "event.checkName == '" + scenarioControlCheck + "'",
		}}},
	},
	Cordon: config.Cordon{ShouldCordon: true},
}

// scenarioXidTaint and scenarioXidLabel are the taint and the rule label of the rule set of scenarioRules that
// matches scenarioUnhealthy.
var scenarioXidTaint = config.Taint{Key: "nvidia.com/xid-fault", Value: "true", Effect: "NoSchedule"}

const scenarioXidLabel = "nvidia.com/xid-fault-rule"

// scenarioRules returns the rules that the scenarios share. They are the rule sets of sessionActionsTestConfig, with a
// cordon for NicFault. One more rule set cordons, taints and labels a node on a fatal XID.
func scenarioRules() config.TomlConfig {
	rules := sessionActionsTestConfig(true)
	rules.RuleSets = append(rules.RuleSets, config.QuarantineRuleSet{
		RuleSetMeta: config.RuleSetMeta{
			Enabled: true, Name: "fatal-xid", Version: "1", Priority: 10,
			Match: config.Match{Any: []config.Rule{{
				Kind: "HealthEvent", Expression: "event.checkName == 'SysLogsXIDError' && event.isFatal == true",
			}}},
		},
		Taint:  scenarioXidTaint,
		Label:  config.Label{Key: scenarioXidLabel, Value: "true"},
		Cordon: config.Cordon{ShouldCordon: true},
	})

	return rules
}

// The event builders copy those of the writer tests of store-client, because test code of another module is not
// importable.

// scenarioEventOpt changes a health event of a scenario.
type scenarioEventOpt func(*protos.HealthEvent)

func scenarioCodes(codes ...string) scenarioEventOpt {
	return func(e *protos.HealthEvent) { e.ErrorCode = codes }
}

func scenarioEntities(list ...*protos.Entity) scenarioEventOpt {
	return func(e *protos.HealthEvent) { e.EntitiesImpacted = list }
}

func scenarioEntity(entityType, value string) *protos.Entity {
	return &protos.Entity{EntityType: entityType, EntityValue: value}
}

// scenarioMetadata sets the metadata of the event from pairs of a key and a value.
func scenarioMetadata(kv ...string) scenarioEventOpt {
	return func(e *protos.HealthEvent) {
		e.Metadata = map[string]string{}
		for i := 0; i+1 < len(kv); i += 2 {
			e.Metadata[kv[i]] = kv[i+1]
		}
	}
}

func scenarioAction(a protos.RecommendedAction) scenarioEventOpt {
	return func(e *protos.HealthEvent) { e.RecommendedAction = a }
}

// scenarioCheck sets the check name, so that the faults of the event get a check entry of their own.
func scenarioCheck(name string) scenarioEventOpt {
	return func(e *protos.HealthEvent) { e.CheckName = name }
}

func scenarioNotFatal(e *protos.HealthEvent) { e.IsFatal = false }

func scenarioForced(e *protos.HealthEvent) {
	e.QuarantineOverrides = &protos.BehaviourOverrides{Force: true}
}

// scenarioUnhealthy returns a fatal XID 48 on GPU 3 of node, as syslog-health-monitor sends it.
func scenarioUnhealthy(node string, opts ...scenarioEventOpt) *protos.HealthEvent {
	e := &protos.HealthEvent{
		Agent: "syslog-health-monitor", CheckName: "SysLogsXIDError", ComponentClass: "GPU", Version: 1,
		NodeName: node, IsFatal: true, ErrorCode: []string{"48"},
		RecommendedAction:  protos.RecommendedAction_COMPONENT_RESET,
		EntitiesImpacted:   []*protos.Entity{scenarioEntity("GPU", "3"), scenarioEntity("PCI", "0002:00:03")},
		GeneratedTimestamp: timestamppb.Now(), ProcessingStrategy: protos.ProcessingStrategy_EXECUTE_REMEDIATION,
	}
	for _, opt := range opts {
		opt(e)
	}

	return e
}

// scenarioHealthy returns the healthy event that clears the faults of scenarioUnhealthy with the same options.
func scenarioHealthy(node string, opts ...scenarioEventOpt) *protos.HealthEvent {
	e := scenarioUnhealthy(node, opts...)
	e.IsHealthy, e.IsFatal = true, false

	return e
}

// scenarioGPU sets the entities of the event to one GPU, so that the faults of each GPU have keys of their own.
func scenarioGPU(index string) scenarioEventOpt {
	return scenarioEntities(scenarioEntity("GPU", index))
}

// The taints of sessionActionsTestConfig.
var (
	scenarioGPUTaint = config.Taint{Key: "nvidia.com/gpu-fault", Value: "true", Effect: "NoSchedule"}
	scenarioNICTaint = config.Taint{Key: "nvidia.com/nic-fault", Value: "true", Effect: "NoSchedule"}
)

// scenarioQuarantined returns the section of fault-quarantine of a session that holds the node.
func scenarioQuarantined(session, upTo int64) v1alpha1.FaultQuarantineStatus {
	return v1alpha1.FaultQuarantineStatus{
		Session: session, State: v1alpha1.QuarantineStateQuarantined, ReportAgainUpTo: upTo,
	}
}

// scenarioReleased returns the section of fault-quarantine of a session that fault-quarantine released, with no
// report-again request. endedUpTo is the spec.seq that the record of the release read.
func scenarioReleased(session, endedUpTo int64) v1alpha1.FaultQuarantineStatus {
	return v1alpha1.FaultQuarantineStatus{
		Session: session, State: v1alpha1.QuarantineStateReleased, EndedUpTo: endedUpTo,
	}
}

// scenarioCancelled returns the section of fault-quarantine of a session that someone else ended. The record of the
// cancel raises the report-again request and endedUpTo to the spec.seq that it read.
func scenarioCancelled(session, upTo int64) v1alpha1.FaultQuarantineStatus {
	return v1alpha1.FaultQuarantineStatus{
		Session: session, State: v1alpha1.QuarantineStateCancelled, ReportAgainUpTo: upTo, EndedUpTo: upTo,
	}
}

// scenarioSectionIs returns a condition that is true when the section of fault-quarantine of node is want.
func scenarioSectionIs(s *nodeStoreScenario, node string, want v1alpha1.FaultQuarantineStatus) func() bool {
	return func() bool {
		got := s.section(node)

		return got != nil && *got == want
	}
}

// scenarioNodeIs returns a condition that is true when the Node node, read from the API server, satisfies is.
func scenarioNodeIs(node string, is func(*corev1.Node) bool) func() bool {
	return func() bool {
		n := scenarioLiveNode(node)

		return n != nil && is(n)
	}
}

// scenarioIsAnnotated reports whether n has the quarantine annotation of fault-quarantine.
func scenarioIsAnnotated(n *corev1.Node) bool {
	return !isEmptyHealthEventAnnotation(n.Annotations[common.QuarantineHealthEventAnnotationKey])
}

// scenarioEntries returns the entries of the quarantine annotation of node. It returns nil when the read fails or
// the node has no quarantine annotation.
func scenarioEntries(node string) map[healthEventsAnnotation.HealthEventKey]*protos.HealthEvent {
	n := scenarioLiveNode(node)
	if n == nil || !scenarioIsAnnotated(n) {
		return nil
	}

	held := healthEventsAnnotation.NewHealthEventsAnnotationMap()
	if err := json.Unmarshal([]byte(n.Annotations[common.QuarantineHealthEventAnnotationKey]), held); err != nil {
		return nil
	}

	return held.Events
}

// scenarioEntryIDs returns the distinct event IDs of the entries of the quarantine annotation of node.
func scenarioEntryIDs(node string) []string {
	var ids []string

	for _, entry := range scenarioEntries(node) {
		if !slices.Contains(ids, entry.GetId()) {
			ids = append(ids, entry.GetId())
		}
	}

	return ids
}

// scenarioFaultIDs returns the event ID of each open fault of the NodeHealth object of node. Such an ID is the UID of
// the object, a dash and the seq of the fault.
func scenarioFaultIDs(t *testing.T, s *nodeStoreScenario, node string) []string {
	t.Helper()

	object := scenarioObject(t, s, node)
	require.NotNil(t, object, "node %s must have a NodeHealth object", node)

	var ids []string

	for _, check := range object.Spec.Checks {
		for _, device := range check.Devices {
			for _, fault := range device.Faults {
				ids = append(ids, string(object.UID)+"-"+strconv.FormatInt(fault.Seq, 10))
			}
		}
	}

	return ids
}

// scenarioValidationRules cordons and taints a node for a GpuXidError, as sessionEndRules does, and asks for a
// validation test after it.
func scenarioValidationRules() config.TomlConfig {
	rules := sessionEndRules()
	rules.Validation = validationConfig([]config.ValidationRuleSet{{
		RuleSetMeta: config.RuleSetMeta{
			Enabled: true, Name: "scenario-dcgm", Version: "1",
			Match: config.Match{Any: []config.Rule{{Kind: "HealthEvent", Expression: "event.checkName == 'GpuXidError'"}}},
		},
		Tests: []string{"dcgm-diag-test"},
	}})

	return rules
}

// scenarioDeleteValidationRequests deletes every ValidationRequest when the test ends.
func scenarioDeleteValidationRequests(t *testing.T) {
	t.Helper()

	t.Cleanup(func() {
		err := e2eTestDynamicClient.Resource(validationRequestGVR).DeleteCollection(context.Background(),
			metav1.DeleteOptions{}, metav1.ListOptions{})
		if err != nil {
			t.Errorf("delete the ValidationRequests: %v", err)
		}
	})
}

// scenarioDrained returns the section of node-drainer with one drain of the whole node that succeeded in session.
func scenarioDrained(session int64) v1alpha1.NodeDrainerStatus {
	finished := metav1.NewMicroTime(time.Now().Add(-time.Second))

	return v1alpha1.NodeDrainerStatus{
		Session: session,
		Drains: []v1alpha1.DrainRecord{{
			State:      v1alpha1.RecordStateSucceeded,
			StartedAt:  metav1.NewMicroTime(time.Now().Add(-2 * time.Second)),
			FinishedAt: &finished,
		}},
	}
}

// scenarioNodeHealths is the resource of the NodeHealth objects.
var scenarioNodeHealths = v1alpha1.GroupVersion.WithResource("nodehealths")

// scenarioNode creates a GPU node with a new name, as createE2ETestNode does, and deletes it and its NodeHealth
// object when the test ends.
func scenarioNode(t *testing.T, prefix string) string {
	t.Helper()

	node := prefix + "-" + generateShortTestID()
	createE2ETestNode(t.Context(), t, node, nil, nil, nil, false)
	scenarioDeleteAtEnd(t, node)

	return node
}

// scenarioDeleteAtEnd deletes the Node node and its NodeHealth object when the test ends. envtest runs no garbage
// collector, and each start of fault-quarantine lists every NodeHealth object.
func scenarioDeleteAtEnd(t *testing.T, node string) {
	t.Helper()

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), statusCheckTimeout)
		defer cancel()

		err := e2eTestClient.CoreV1().Nodes().Delete(ctx, node, metav1.DeleteOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			t.Errorf("delete node %s: %v", node, err)
		}

		err = e2eTestDynamicClient.Resource(scenarioNodeHealths).Delete(ctx, node, metav1.DeleteOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			t.Errorf("delete the NodeHealth object of node %s: %v", node, err)
		}
	})
}

// scenarioLiveNode reads node from the API server. It returns nil when the read fails, so that a condition function
// can call it.
func scenarioLiveNode(node string) *corev1.Node {
	n, err := e2eTestClient.CoreV1().Nodes().Get(e2eTestContext, node, metav1.GetOptions{})
	if err != nil {
		return nil
	}

	return n
}

// scenarioRequested reports whether a ValidationRequest names node. A failed list counts as no request, so a condition
// function can call it. A check on the goroutine of the test lists again with listValidationRequestTests.
func scenarioRequested(node string) bool {
	list, err := e2eTestDynamicClient.Resource(validationRequestGVR).List(e2eTestContext, metav1.ListOptions{})
	if err != nil {
		return false
	}

	for _, item := range list.Items {
		nodes, found, err := unstructured.NestedSlice(item.Object, "spec", "nodes")
		if err != nil || !found {
			continue
		}

		if slices.ContainsFunc(nodes, func(n any) bool {
			named, ok := n.(map[string]any)

			return ok && named["name"] == node
		}) {
			return true
		}
	}

	return false
}

// scenarioGetObject reads the NodeHealth object of node from the API server. It returns nil and no error when the
// object is not there.
func scenarioGetObject(s *nodeStoreScenario, node string) (*v1alpha1.NodeHealth, error) {
	object := &v1alpha1.NodeHealth{}

	err := s.nh.Get(e2eTestContext, crclient.ObjectKey{Name: node}, object)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}

	if err != nil {
		return nil, fmt.Errorf("read the NodeHealth object of node %s: %w", node, err)
	}

	return object, nil
}

// scenarioObject is scenarioGetObject for the goroutine of the test, because it fails the test on a read error. A
// condition function calls section in its place.
func scenarioObject(t *testing.T, s *nodeStoreScenario, node string) *v1alpha1.NodeHealth {
	t.Helper()

	object, err := scenarioGetObject(s, node)
	require.NoError(t, err)

	return object
}

// scenarioSeq returns spec.seq of the NodeHealth object of node, the Latest of its view.
func scenarioSeq(t *testing.T, s *nodeStoreScenario, node string) int64 {
	t.Helper()

	object := scenarioObject(t, s, node)
	require.NotNil(t, object, "node %s must have a NodeHealth object", node)

	return object.Spec.Seq
}

// scenarioOpenFaults returns the number of open faults in the NodeHealth object of node, which must exist.
func scenarioOpenFaults(t *testing.T, s *nodeStoreScenario, node string) int {
	t.Helper()

	object := scenarioObject(t, s, node)
	require.NotNil(t, object, "node %s must have a NodeHealth object", node)

	count := 0

	for _, check := range object.Spec.Checks {
		for _, device := range check.Devices {
			count += len(device.Faults)
		}
	}

	return count
}

// scenarioSeedStatus writes sections of the status of the NodeHealth object of node, as the consumers that own them
// do. It uses a merge patch of the status subresource, so the other sections stay as they are.
func scenarioSeedStatus(t *testing.T, s *nodeStoreScenario, node string, status v1alpha1.NodeHealthStatus) {
	t.Helper()

	patch, err := json.Marshal(map[string]any{"status": status})
	require.NoError(t, err)

	object := &v1alpha1.NodeHealth{ObjectMeta: metav1.ObjectMeta{Name: node}}
	require.NoError(t, s.nh.Status().Patch(t.Context(), object, crclient.RawPatch(types.MergePatchType, patch)))
}

// scenarioAnnotated reports whether the quarantine annotation of n has an entry for a key of event.
func scenarioAnnotated(n *corev1.Node, event *protos.HealthEvent) bool {
	value := n.Annotations[common.QuarantineHealthEventAnnotationKey]
	if isEmptyHealthEventAnnotation(value) {
		return false
	}

	held := healthEventsAnnotation.NewHealthEventsAnnotationMap()
	if err := json.Unmarshal([]byte(value), held); err != nil {
		return false
	}

	_, found := held.GetEvent(event)

	return found
}

// scenarioWaitQuarantined waits until fault-quarantine quarantines node: the Node has the cordon and the
// annotation, and the section records Quarantined.
func scenarioWaitQuarantined(t *testing.T, s *nodeStoreScenario, node string) {
	t.Helper()

	require.Eventually(t, func() bool {
		n, section := scenarioLiveNode(node), s.section(node)

		return n != nil && n.Spec.Unschedulable && scenarioIsAnnotated(n) &&
			section != nil && section.State == v1alpha1.QuarantineStateQuarantined
	}, eventuallyTimeout, eventuallyPollInterval, "fault-quarantine must quarantine node %s", node)
}

// scenarioInSession reports whether session holds node: the Node has the cordon and the annotation, and the section
// records the session as Quarantined. It uses no testing.T, so a condition function can call it.
func scenarioInSession(s *nodeStoreScenario, node string, session int64) bool {
	n, section := scenarioLiveNode(node), s.section(node)

	return n != nil && n.Spec.Unschedulable && scenarioIsAnnotated(n) &&
		section != nil && section.Session == session && section.State == v1alpha1.QuarantineStateQuarantined
}

// scenarioWaitReleased waits until fault-quarantine releases node: the Node has no cordon and no annotation, and
// the section records Released.
func scenarioWaitReleased(t *testing.T, s *nodeStoreScenario, node string) {
	t.Helper()

	require.Eventually(t, func() bool {
		n, section := scenarioLiveNode(node), s.section(node)

		return n != nil && !n.Spec.Unschedulable && !scenarioIsAnnotated(n) &&
			section != nil && section.State == v1alpha1.QuarantineStateReleased
	}, eventuallyTimeout, eventuallyPollInterval, "fault-quarantine must release node %s", node)
}

// scenarioControl writes a fault that scenarioControlRuleSet matches, for a new node, and waits until
// fault-quarantine writes its annotation on that node. In dry run, the annotation is the whole quarantine. One
// worker runs the passes in the order of the queue, so the annotation proves that each pass queued before the
// fault ran. A require.Never scenario calls it after its input, so that it cannot pass when no pass runs.
func scenarioControl(t *testing.T, s *nodeStoreScenario) {
	t.Helper()

	node := scenarioNode(t, "scenario-control")
	s.apply(t, scenarioUnhealthy(node, scenarioCheck(scenarioControlCheck)))

	require.Eventually(t, scenarioNodeIs(node, scenarioIsAnnotated),
		eventuallyTimeout, eventuallyPollInterval, "fault-quarantine must quarantine the control node %s", node)
}

// scenarioFootprint returns what only fault-quarantine writes for node: the resourceVersion of the Node and the
// section of fault-quarantine. envtest runs no kubelet and no controller, so nothing else writes the Node.
func scenarioFootprint(t *testing.T, s *nodeStoreScenario, node string) string {
	t.Helper()

	n := scenarioLiveNode(node)
	if n == nil {
		return "no Node"
	}

	section, err := json.Marshal(s.section(node))
	if err != nil {
		return "the section cannot be encoded: " + err.Error()
	}

	return n.ResourceVersion + " " + string(section)
}

// scenarioFootprints returns the footprint of each node, for scenarioNeverWrites.
func scenarioFootprints(t *testing.T, s *nodeStoreScenario, nodes ...string) map[string]string {
	t.Helper()

	footprints := map[string]string{}
	for _, node := range nodes {
		footprints[node] = scenarioFootprint(t, s, node)
	}

	return footprints
}

// scenarioNeverWrites fails when fault-quarantine writes a node of before within neverTimeout. before holds the
// footprint of each node before the input of the scenario.
func scenarioNeverWrites(t *testing.T, s *nodeStoreScenario, before map[string]string) {
	t.Helper()

	scenarioNever(t, func() bool {
		for node, want := range before {
			if got := scenarioFootprint(t, s, node); got != want {
				t.Logf("fault-quarantine wrote node %s: %s, before: %s", node, got, want)

				return true
			}
		}

		return false
	}, "fault-quarantine must not write the nodes")
}

// scenarioNever is require.Never for a condition that uses t. require.Never can return while a check of the condition
// still runs, and the test can end before that check does. The check then uses the canceled t.Context, or logs after
// the end of the test. So scenarioNever waits for a running check, and no check starts after it returns.
func scenarioNever(t *testing.T, condition func() bool, msg string) {
	t.Helper()

	var (
		mu    sync.Mutex
		ended bool
	)

	defer func() { // also after a failure, which ends the goroutine of the test
		mu.Lock()
		ended = true
		mu.Unlock()
	}()

	require.Never(t, func() bool {
		mu.Lock()
		defer mu.Unlock()

		return !ended && condition()
	}, neverTimeout, neverPollInterval, msg)
}

// scenarioRoundTripper is a function that serves as an http.RoundTripper.
type scenarioRoundTripper func(*http.Request) (*http.Response, error)

func (f scenarioRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

// scenarioNodePath is the API path of the Node node.
func scenarioNodePath(node string) string {
	return "/api/v1/nodes/" + node
}

// scenarioObjectsPath is the API path of the NodeHealth objects.
func scenarioObjectsPath() string {
	return "/apis/" + v1alpha1.GroupVersion.String() + "/" + scenarioNodeHealths.Resource
}

// scenarioObjectPath is the API path of the NodeHealth object of node.
func scenarioObjectPath(node string) string {
	return scenarioObjectsPath() + "/" + node
}

// scenarioStatusPath is the API path of the status of the NodeHealth object of node.
func scenarioStatusPath(node string) string {
	return scenarioObjectPath(node) + "/status"
}

// scenarioFaults injects faults into the requests of fault-quarantine to one API path, and counts them by method.
// Its wrap method goes in nodeStoreOptions.Wrap. Before the first PATCH request to the path, before runs once. Then,
// while fail is above zero, a PATCH request fails with 500, as when etcd is full, and the API server never sees it.
// Then, while drop is above zero, a PATCH request reaches the API server and its reply is lost, as when a connection
// breaks.
type scenarioFaults struct {
	path   string
	before func() // nil, or a step that runs once before the first PATCH request is sent

	fail, drop atomic.Int32

	once     sync.Once
	mu       sync.Mutex
	requests map[string]int
}

func (f *scenarioFaults) wrap(next http.RoundTripper) http.RoundTripper {
	return scenarioRoundTripper(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path != f.path {
			return next.RoundTrip(req)
		}

		f.mu.Lock()
		if f.requests == nil {
			f.requests = map[string]int{}
		}
		f.requests[req.Method]++
		f.mu.Unlock()

		if req.Method != http.MethodPatch {
			return next.RoundTrip(req)
		}

		if f.before != nil {
			f.once.Do(f.before)
		}

		if scenarioTake(&f.fail) {
			if req.Body != nil {
				_ = req.Body.Close()
			}

			return scenarioErrorResponse(req, http.StatusInternalServerError)
		}

		// Only an update that the API server applied can lose its reply, so a refused update keeps its answer.
		resp, err := next.RoundTrip(req)
		if err != nil || resp.StatusCode/100 != 2 || !scenarioTake(&f.drop) {
			return resp, err
		}

		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()

		return nil, io.ErrUnexpectedEOF
	})
}

// count returns the number of requests with method to the path so far.
func (f *scenarioFaults) count(method string) int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.requests[method]
}

// scenarioConflictOnce gives the first PATCH request to path after arm a conflict. Right before that request, it writes
// the section of node-drainer in the NodeHealth object of node, as node-drainer can do after the uncordon of a release.
// So the request carries an old resourceVersion. conflicts counts the replies with 409.
type scenarioConflictOnce struct {
	path, node string

	armed     atomic.Bool
	once      sync.Once
	writeErr  atomic.Pointer[error]
	conflicts atomic.Int32
}

func (c *scenarioConflictOnce) wrap(next http.RoundTripper) http.RoundTripper {
	return scenarioRoundTripper(func(req *http.Request) (*http.Response, error) {
		if req.Method != http.MethodPatch || req.URL.Path != c.path || !c.armed.Load() {
			return next.RoundTrip(req)
		}

		c.once.Do(func() {
			patch := []byte(`{"status":{"nodeDrainer":{"session":1,"reportAgainUpTo":0}}}`)

			_, err := e2eTestDynamicClient.Resource(scenarioNodeHealths).Patch(e2eTestContext, c.node,
				types.MergePatchType, patch, metav1.PatchOptions{}, "status")
			if err != nil {
				c.writeErr.Store(&err)
			}
		})

		resp, err := next.RoundTrip(req)
		if err == nil && resp.StatusCode == http.StatusConflict {
			c.conflicts.Add(1)
		}

		return resp, err
	})
}

// scenarioTake takes one from n when n is above zero, and reports whether it did.
func scenarioTake(n *atomic.Int32) bool {
	for {
		v := n.Load()
		if v <= 0 {
			return false
		}

		if n.CompareAndSwap(v, v-1) {
			return true
		}
	}
}

// scenarioErrorResponse returns the reply of an API server that refuses req with code.
func scenarioErrorResponse(req *http.Request, code int) (*http.Response, error) {
	status := apierrors.NewGenericServerResponse(code, req.Method, schema.GroupResource{}, "",
		"injected by the scenario test", 0, false).ErrStatus
	status.TypeMeta = metav1.TypeMeta{Kind: "Status", APIVersion: "v1"}

	body, err := json.Marshal(status)
	if err != nil {
		return nil, fmt.Errorf("encode the injected status: %w", err)
	}

	return &http.Response{
		Status: fmt.Sprintf("%d %s", code, http.StatusText(code)), StatusCode: code,
		Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
		Header:        http.Header{"Content-Type": []string{"application/json"}},
		Body:          io.NopCloser(bytes.NewReader(body)),
		ContentLength: int64(len(body)),
		Request:       req,
	}, nil
}

// scenarioWatchGate holds back the Node watch of fault-quarantine while it is paused. So the Node cache lags the API
// server for as long as a scenario needs. Its wrap method goes in nodeStoreOptions.NodeWatch. With path, it holds back
// only the watch of that API path, and its wrap method can go in nodeStoreOptions.Wrap. A watch event that arrives
// while the gate is paused reaches the cache after resume. Call resume before fault-quarantine stops.
type scenarioWatchGate struct {
	path   string // the API path of the watch to hold back, or "" for each watch
	mu     sync.Mutex
	paused chan struct{} // nil while the gate is open; resume closes it
}

func (g *scenarioWatchGate) pause() {
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.paused == nil {
		g.paused = make(chan struct{})
	}
}

func (g *scenarioWatchGate) resume() {
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.paused != nil {
		close(g.paused)
		g.paused = nil
	}
}

// wait returns when the gate is open or done is closed.
func (g *scenarioWatchGate) wait(done <-chan struct{}) {
	g.mu.Lock()
	paused := g.paused
	g.mu.Unlock()

	if paused == nil {
		return
	}

	select {
	case <-paused:
	case <-done:
	}
}

func (g *scenarioWatchGate) wrap(next http.RoundTripper) http.RoundTripper {
	return scenarioRoundTripper(func(req *http.Request) (*http.Response, error) {
		resp, err := next.RoundTrip(req)
		if err != nil || req.URL.Query().Get("watch") != "true" || (g.path != "" && req.URL.Path != g.path) {
			return resp, err
		}

		resp.Body = &scenarioGatedBody{ReadCloser: resp.Body, gate: g, done: req.Context().Done()}

		return resp, nil
	})
}

// scenarioGatedBody is the body of a watch. It keeps the data that it reads until its gate is open.
type scenarioGatedBody struct {
	io.ReadCloser
	gate *scenarioWatchGate
	done <-chan struct{}
}

func (b *scenarioGatedBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.gate.wait(b.done)

	return n, err
}

// scenarioBreakerNamespace is the namespace of the circuit-breaker ConfigMaps of the scenarios.
const scenarioBreakerNamespace = "default"

// scenarioBreakerName returns the name of the circuit-breaker ConfigMap that a scenario uses when its
// breaker.Config names none. Each start in one test gets the same name, so a restart keeps the state of the breaker.
func scenarioBreakerName(t *testing.T) string {
	h := fnv.New32a()
	_, _ = h.Write([]byte(t.Name()))

	return fmt.Sprintf("scenario-cb-%08x", h.Sum32())
}

// scenarioSetBreaker writes the state and the cursor of the circuit-breaker ConfigMap name, as an operator does in
// the reset procedure. It creates the ConfigMap when it is not there. The breaker reads the ConfigMap only when it
// starts, so call it while fault-quarantine is stopped.
func scenarioSetBreaker(t *testing.T, name string, state breaker.State, cursor breaker.CursorMode) {
	t.Helper()

	configMaps := e2eTestClient.CoreV1().ConfigMaps(scenarioBreakerNamespace)
	data := map[string]string{"status": string(state), "cursor": string(cursor)}

	cm, err := configMaps.Get(t.Context(), name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, err = configMaps.Create(t.Context(), &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: scenarioBreakerNamespace}, Data: data,
		}, metav1.CreateOptions{})
		require.NoError(t, err)

		return
	}

	require.NoError(t, err)

	cm.Data = data
	_, err = configMaps.Update(t.Context(), cm, metav1.UpdateOptions{})
	require.NoError(t, err)
}

// scenarioBreakerData returns the data of the circuit-breaker ConfigMap name. It returns nil when the read fails, so
// that a condition function can call it.
func scenarioBreakerData(name string) map[string]string {
	cm, err := e2eTestClient.CoreV1().ConfigMaps(scenarioBreakerNamespace).Get(e2eTestContext, name,
		metav1.GetOptions{})
	if err != nil {
		return nil
	}

	return cm.Data
}
