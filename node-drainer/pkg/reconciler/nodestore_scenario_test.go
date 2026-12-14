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

package reconciler_test

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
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
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/resourceversion"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/discovery/cached/memory"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/restmapper"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/nvidia/nvsentinel/commons/pkg/server"
	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/model/modeltest"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/healthEventsAnnotation"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/config"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/customdrain"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/informers"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/reconciler"
	"github.com/nvidia/nvsentinel/store-client/api/v1alpha1"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	k8sstore "github.com/nvidia/nvsentinel/store-client/pkg/datastore/providers/kubernetes"
	"github.com/nvidia/nvsentinel/store-client/pkg/testutils"
)

// This file holds the scenario harness of node-drainer in Kubernetes mode (ADR-067) and the helpers that the scenario
// tests share. The tests drive node-drainer only as production does: the constructors that InitializeAll uses,
// RunNodeStore, Nodes, pods and DrainRequests. The NodeHealth objects get their faults from the writer of the platform
// connector, and their sections from the NodeStores of fault-quarantine and node-drainer. HTTP fault injection goes
// through the Wrap of the client configuration of node-drainer.

const (
	// scenarioWait is the bound of each wait for a state. A running drain polls with a backoff that doubles from
	// scenarioRequeueBase. So the poll after a change of a pod or a custom drain can come seconds later.
	scenarioWait = 30 * time.Second
	// scenarioPoll is the interval between two reads of a state.
	scenarioPoll = 50 * time.Millisecond
	// scenarioTriggerEvery is the time that scenarioTriggerUntil waits for a pass before it writes the next trigger.
	scenarioTriggerEvery = 500 * time.Millisecond
	// scenarioNeverWindow is the time in which scenarioNever checks that a state never occurs. It starts while the
	// backoff of a drain is still short, so several polls run in it.
	scenarioNeverWindow = 2 * time.Second
	// scenarioRequeueBase is the --requeue-backoff-base of node-drainer in the scenarios. A running drain then polls
	// several times in one window of scenarioNever.
	scenarioRequeueBase = 50 * time.Millisecond

	// scenarioApps is the namespace whose pods node-drainer evicts at once.
	scenarioApps = "scenario-apps"
	// scenarioTimeoutApps is the namespace whose pods node-drainer deletes only after the drain timeout.
	scenarioTimeoutApps = "scenario-timeout"
	// scenarioTimeoutMinutes is the drain timeout of the pods of scenarioTimeoutApps.
	scenarioTimeoutMinutes = 60
	// scenarioCustomKey is the Node label that selects the custom drain in scenarioCustomToml.
	scenarioCustomKey = "drain"
	// scenarioDrainNamespace is the namespace of the DrainRequests of testCustomDrainConfig.
	scenarioDrainNamespace = "default"
	// scenarioDrainRequestsPath is the API path of the DrainRequests. It is also the prefix of the path of each
	// DrainRequest.
	scenarioDrainRequestsPath = "/apis/drain.example.com/v1alpha1/namespaces/" + scenarioDrainNamespace + "/drainrequests"
	// scenarioUnheldCheck is the check of a fault that fault-quarantine never holds in the scenarios. A write of such a
	// fault queues a pass and changes nothing else for node-drainer.
	scenarioUnheldCheck = "ScenarioUnheld"
)

// The envtest of the scenario tests and its clients, which inject no fault. TestMain sets them.
var (
	scenarioConfig  *rest.Config
	scenarioKube    kubernetes.Interface
	scenarioDynamic dynamic.Interface
	scenarioNH      client.Client
	// scenarioConn gives each batch of the writer a new connection, so the writer reads the object again.
	scenarioConn atomic.Uint64
	// scenarioTriggers gives each fault of scenarioTrigger its own error code.
	scenarioTriggers atomic.Uint64
)

// TestMain starts one envtest for the scenario tests of the package, with the CRDs in testdata/crds: the DrainRequest
// CRD and the NodeHealth CRD. The other tests of the package start environments of their own.
func TestMain(m *testing.M) {
	os.Exit(scenarioMain(m))
}

// scenarioMain runs the tests of the package while the envtest of the scenario tests runs. It returns the exit code.
func scenarioMain(m *testing.M) int {
	// The scenarios install their CRDs, so they always start a local control plane, also when USE_EXISTING_CLUSTER is
	// set. The other envtests of the package make their own choice.
	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("testdata", "crds")},
		ErrorIfCRDPathMissing: true,
		UseExistingCluster:    ptr.To(false),
	}

	cfg, err := env.Start()
	if err != nil {
		slog.Error("Failed to start the envtest of the scenario tests", "error", err)

		return 1
	}

	defer func() {
		if err := env.Stop(); err != nil {
			slog.Error("Failed to stop the envtest of the scenario tests", "error", err)
		}
	}()

	if err := scenarioClients(cfg); err != nil {
		slog.Error("Failed to create the clients of the scenario tests", "error", err)

		return 1
	}

	return m.Run()
}

// scenarioClients creates the clients of the scenario tests on cfg. Each request of these clients ends within
// scenarioWait, so a check under the lock of scenarioNever ends in finite time. A read that times out gives its error,
// and the check fails on it. node-drainer and the NodeStores get cfg with no timeout, because their watches run long.
func scenarioClients(cfg *rest.Config) error {
	var err error

	scenarioConfig = cfg
	bounded := rest.CopyConfig(cfg)
	bounded.Timeout = scenarioWait

	if scenarioKube, err = kubernetes.NewForConfig(bounded); err != nil {
		return fmt.Errorf("create the clientset: %w", err)
	}

	if scenarioDynamic, err = dynamic.NewForConfig(bounded); err != nil {
		return fmt.Errorf("create the dynamic client: %w", err)
	}

	if scenarioNH, err = k8sstore.NewClient(bounded); err != nil {
		return fmt.Errorf("create the NodeHealth client: %w", err)
	}

	return nil
}

// drainerScenario runs node-drainer in Kubernetes mode on the package envtest, as main.go does.
type drainerScenario struct {
	r    *reconciler.Reconciler // the node-drainer under test
	kube kubernetes.Interface   // a clientset with no faults, for seeds and checks
	nh   client.Client          // a raw NodeHealth client with no faults
	fq   datastore.NodeStore    // the NodeStore of fault-quarantine, for seeds only
	nd   datastore.NodeStore    // a NodeStore of node-drainer, for seeds only
	stop func()                 // ends RunNodeStore and waits for it
	// store is the NodeStore of the running node-drainer. A hook of testutils.Faults reads it while restart can set it.
	store atomic.Pointer[datastore.NodeStore]
	// passes records what the passes of the running node-drainer read. restart sets it.
	passes atomic.Pointer[scenarioPasses]
}

// scenarioPasses is the NodeStore that the running node-drainer uses. For each view that a pass reads, it records the
// version of the view and the resourceVersion of the Node in the cache of node-drainer. A pass reads its view first
// and the Node cache after it, and both caches only move forward. So a pass whose two versions are as new as those of
// the API server read the whole input of its node.
type scenarioPasses struct {
	datastore.NodeStore

	cache *informers.Informers // the informers of the running node-drainer

	mu   sync.Mutex
	seen map[string][]scenarioPass
}

// scenarioPass is what one pass of a node read. view is "" when the node had no NodeHealth object.
type scenarioPass struct {
	node, view string
}

// View records what the pass reads and returns the view of the NodeStore.
func (p *scenarioPasses) View(ctx context.Context, name string) (*datastore.NodeView, error) {
	var node string
	if n, err := p.cache.GetNode(name); err == nil {
		node = n.ResourceVersion
	}

	v, err := p.NodeStore.View(ctx, name)

	var view string
	if v != nil {
		view = v.Version
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	if p.seen == nil {
		p.seen = map[string][]scenarioPass{}
	}

	p.seen[name] = append(p.seen[name], scenarioPass{node: node, view: view})

	return v, err
}

// read reports whether a pass of name read a Node and a view that are as new as node and view. An empty view means
// that the node has no NodeHealth object, so the pass must have read none.
func (p *scenarioPasses) read(name, node, view string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()

	for _, pass := range p.seen[name] {
		if !scenarioNotOlder(pass.node, node) {
			continue
		}

		if (view == "" && pass.view == "") || (view != "" && scenarioNotOlder(pass.view, view)) {
			return true
		}
	}

	return false
}

// scenarioNotOlder reports whether the resourceVersion got is at least want. An empty got is older than any version.
func scenarioNotOlder(got, want string) bool {
	if got == "" {
		return false
	}

	order, err := resourceversion.CompareResourceVersion(got, want)

	return err == nil && order >= 0
}

// drainerOptions configures one start of node-drainer in a scenario.
type drainerOptions struct {
	Toml   config.TomlConfig
	DryRun bool
	// Faults inject faults into the requests of node-drainer and count them. Their wrappers chain in this order.
	Faults []*testutils.Faults
	// RequeueBase is the --requeue-backoff-base of node-drainer. Zero is scenarioRequeueBase.
	RequeueBase time.Duration
}

// startDrainer starts node-drainer in Kubernetes mode and waits until it is ready. It builds what the Kubernetes
// branch of InitializeAll builds, and it runs RunNodeStore. Before that, it starts the watches of the NodeStores of
// the seeds, so their views work. The cleanup of the test stops node-drainer.
func startDrainer(t *testing.T, opts drainerOptions) *drainerScenario {
	t.Helper()

	s := &drainerScenario{kube: scenarioKube, nh: scenarioNH, stop: func() {}}
	s.fq, s.nd = scenarioSeedStores(t)

	t.Cleanup(func() { s.stop() })
	scenarioStart(t, s, opts)

	return s
}

// restart stops node-drainer and starts a new one with opts, as after a crash. The new node-drainer has none of the
// memory of the old one. Call restart from the test that called startDrainer, because the cleanup of that test stops
// the new node-drainer.
func (s *drainerScenario) restart(t *testing.T, opts drainerOptions) {
	t.Helper()

	s.stop()
	scenarioStart(t, s, opts)
}

// apply writes one batch of health events as the platform connector does, on a new connection.
func (s *drainerScenario) apply(t *testing.T, events ...*protos.HealthEvent) {
	t.Helper()

	s.applyIn(t.Context(), t, events...)
}

// applyIn is apply with the context ctx, which ends the write.
func (s *drainerScenario) applyIn(ctx context.Context, t *testing.T, events ...*protos.HealthEvent) {
	t.Helper()

	_, err := k8sstore.NewWriter(s.nh, 0).ApplyHealthEvents(ctx, scenarioConn.Add(1), events)
	require.NoError(t, err)
}

// quarantine starts a quarantine session of node as fault-quarantine records it for a join, with the annotation last.
// It records the next session. Then one Node update cordons the node and sets the state label quarantined. The same
// update writes the quarantine annotation, which holds each open fault of the view of the record. The record and the
// annotation each put the node in the queue of node-drainer (ADR-067, "How the consumers reconcile a node"). The first
// pass that starts after the NodeHealth cache has the record and the Node cache has the annotation decides, whichever
// trigger queued it.
func (s *drainerScenario) quarantine(t *testing.T, node string) {
	t.Helper()

	v := scenarioRecordQuarantine(t, s, node, false)
	scenarioAnnotate(t, s, node, true, scenarioEvents(v)...)
}

// release ends the session of node as fault-quarantine does. A release uncordons the node and removes the quarantine
// annotation in one Node update, and then it records Released. A cancel records Cancelled first, and then it removes
// the annotation. The same Node update removes the cordon, as the uncordon by someone else that causes a cancel does.
// Both keep the state label, as when node-drainer writes its label after fault-quarantine removed it. So a test sees
// what node-drainer does with its own label values at the session check.
func (s *drainerScenario) release(t *testing.T, node string, cancelled bool) {
	t.Helper()

	if !cancelled {
		scenarioPatchNode(t, s, node, scenarioUnquarantine())
	}

	scenarioRecordRelease(t, s, node, cancelled)

	if cancelled {
		scenarioPatchNode(t, s, node, scenarioUnquarantine())
	}
}

// section returns the section of node-drainer in the NodeHealth object of node, read from the API server. It is nil
// when the object or the section is not there, or when the read fails. It uses no testing.T, so a condition function
// of require.Eventually or require.Never can call it.
func (s *drainerScenario) section(node string) *v1alpha1.NodeDrainerStatus {
	return scenarioSectionOf(context.Background(), s.nh, node)
}

// scenarioSectionOf returns the section of node-drainer of node, read through nh, as section does. A hook of
// testutils.Faults runs in a request of node-drainer while restart can write s, so it reads with a client that the
// test keeps.
func scenarioSectionOf(ctx context.Context, nh client.Client, node string) *v1alpha1.NodeDrainerStatus {
	object := &v1alpha1.NodeHealth{}
	if err := nh.Get(ctx, client.ObjectKey{Name: node}, object); err != nil {
		return nil
	}

	return object.Status.NodeDrainer
}

// scenarioSection returns the section of node-drainer of node. It fails the test when the section is not there.
func scenarioSection(t *testing.T, s *drainerScenario, node string) *v1alpha1.NodeDrainerStatus {
	t.Helper()

	section := s.section(node)
	require.NotNil(t, section, "node %s must have a section of node-drainer", node)

	return section
}

// seedDrain writes d as the section of node-drainer of node, with the NodeStore of node-drainer on a current view. It
// seeds the records of an earlier node-drainer.
func (s *drainerScenario) seedDrain(t *testing.T, node string, d datastore.DrainStatus) {
	t.Helper()

	scenarioWrite(t, s.nd, node, "the seed of the section of node-drainer",
		func(ctx context.Context, v *datastore.NodeView) error { return s.nd.RecordDrain(ctx, v, d) })
}

// scenarioSeedStores returns a NodeStore of fault-quarantine and one of node-drainer on clients with no faults, and
// starts their watches. The watches stop when the test ends.
func scenarioSeedStores(t *testing.T) (fq, nd datastore.NodeStore) {
	t.Helper()

	ds, err := k8sstore.NewKubernetesDataStore(t.Context(), datastore.DataStoreConfig{
		Provider: datastore.ProviderKubernetes, RESTConfig: scenarioConfig,
	})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	fq, nd = ds.NodeStore(datastore.ConsumerFaultQuarantine), ds.NodeStore(datastore.ConsumerNodeDrainer)

	for _, store := range []datastore.NodeStore{fq, nd} {
		nodes, err := store.Watch(ctx)
		require.NoError(t, err)

		go func() {
			for range nodes { // the seeds read views only, so the queued nodes go nowhere
			}
		}()
	}

	return fq, nd
}

// scenarioStart starts a new node-drainer for s and waits until it is ready. It sets s.r and s.store. It sets s.stop to
// end RunNodeStore, wait for it and shut down the queue of database mode, which NewReconciler starts.
func scenarioStart(t *testing.T, s *drainerScenario, opts drainerOptions) {
	t.Helper()

	cfg := rest.CopyConfig(scenarioConfig)
	for _, faults := range opts.Faults {
		cfg.Wrap(faults.Wrap)
	}

	r, store, inf := scenarioBuild(t, cfg, opts)
	s.store.Store(&store)

	passes := &scenarioPasses{NodeStore: store, cache: inf}
	s.passes.Store(passes)
	ready := server.NewDatastoreReadinessChecker(prometheus.NewRegistry())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	var runErr error // set before done closes

	go func() {
		defer close(done)

		runErr = r.RunNodeStore(ctx, passes, ready, prometheus.NewRegistry())
	}()

	ended := func() bool {
		select {
		case <-done:
			return true
		default:
			return false
		}
	}

	s.r = r
	s.stop = sync.OnceFunc(func() {
		cancel()

		select {
		case <-done:
			assert.NoError(t, runErr, "node-drainer must stop with no error")
		case <-time.After(scenarioWait):
			t.Error("node-drainer did not stop")
		}

		r.Shutdown()
	})

	require.Eventually(t, func() bool {
		return ended() || ready.Ready(ctx) == nil
	}, scenarioWait, scenarioPoll, "node-drainer must become ready")

	if ended() {
		cancel()
		r.Shutdown()

		s.stop = func() {}
		require.FailNow(t, "node-drainer stopped at start", "RunNodeStore returned: %v", runErr)
	}
}

// scenarioBuild builds what the Kubernetes branch of InitializeAll builds from one client configuration. These are the
// clientset, the dynamic client and its mapper, the informers, the kubernetes datastore, and the reconciler with no
// database client. It returns the reconciler, the NodeStore of node-drainer and its informers.
func scenarioBuild(t *testing.T, cfg *rest.Config, opts drainerOptions) (*reconciler.Reconciler, datastore.NodeStore,
	*informers.Informers) {
	t.Helper()

	clientset, err := kubernetes.NewForConfig(cfg)
	require.NoError(t, err)

	dynamicClient, err := dynamic.NewForConfig(cfg)
	require.NoError(t, err)

	discoveryClient, err := discovery.NewDiscoveryClientForConfig(cfg)
	require.NoError(t, err)

	restMapper := restmapper.NewDeferredDiscoveryRESTMapper(memory.NewMemCacheClient(discoveryClient))
	tomlCfg := opts.Toml

	podPolicies, err := config.CompilePodDrainPolicies(tomlCfg.PodDrainPolicies)
	require.NoError(t, err)

	customDrainNodes, err := config.CompileCustomDrainNodeSelector(tomlCfg.CustomDrain)
	require.NoError(t, err)

	nodeFields := informers.NodeFieldsWithRules(customDrainNodes.LabelKeys(),
		config.NodeRuleExpressions(tomlCfg.RuleSets))

	inf, err := informers.NewInformers(clientset, time.Hour, &tomlCfg.NotReadyTimeoutMinutes,
		tomlCfg.DrainOnlyConfiguredDevicePods, tomlCfg.PartialRemediationEntityTypes, opts.DryRun,
		tomlCfg.SystemNamespaces, nodeFields, podPolicies.LabelKeys()...)
	require.NoError(t, err)

	ds, err := k8sstore.NewKubernetesDataStore(t.Context(), datastore.DataStoreConfig{
		Provider: datastore.ProviderKubernetes, RESTConfig: cfg,
	})
	require.NoError(t, err)

	r, err := reconciler.NewReconciler(config.ReconcilerConfig{
		TomlConfig:         tomlCfg,
		StateManager:       statemanager.NewStateManager(clientset),
		RequeueBackoffBase: cmp.Or(opts.RequeueBase, scenarioRequeueBase),
	}, opts.DryRun, clientset, inf, nil, ds.HealthEventStore(), dynamicClient, restMapper)
	require.NoError(t, err)

	return r, ds.NodeStore(datastore.ConsumerNodeDrainer), inf
}

// scenarioToml returns the configuration of node-drainer that the scenarios share. node-drainer evicts the pods of
// scenarioApps at once. It deletes the pods of scenarioTimeoutApps scenarioTimeoutMinutes after the start of the drain.
// It drains only the pods of one GPU for a GPU reset.
func scenarioToml() config.TomlConfig {
	return config.TomlConfig{
		EvictionTimeoutInSeconds:  config.Duration{Duration: 30 * time.Second},
		SystemNamespaces:          "kube-*",
		DeleteAfterTimeoutMinutes: scenarioTimeoutMinutes,
		NotReadyTimeoutMinutes:    2,
		UserNamespaces: []config.UserNamespace{
			{Name: scenarioApps, Mode: config.ModeImmediateEvict},
			{Name: scenarioTimeoutApps, Mode: config.ModeDeleteAfterTimeout},
		},
		PartialDrainEnabled:           true,
		PartialRemediationEntityTypes: modeltest.GPUEntityTypes(),
	}
}

// scenarioCustomToml returns scenarioToml with the custom drain of the test DrainRequest CRD for each node that has
// the labels of scenarioCustomLabels. The other nodes keep the built-in drain.
func scenarioCustomToml() config.TomlConfig {
	tomlCfg := scenarioToml()
	tomlCfg.CustomDrain = testCustomDrainConfig(scenarioCustomKey + "=custom")

	return tomlCfg
}

// scenarioCustomLabels returns the Node labels that select the custom drain of scenarioCustomToml.
func scenarioCustomLabels() map[string]string {
	return map[string]string{scenarioCustomKey: "custom"}
}

// The event builders follow those of the scenarios of fault-quarantine, because test code of another module is not
// importable.

// scenarioEventOpt changes a health event of a scenario.
type scenarioEventOpt func(*protos.HealthEvent)

// scenarioFault returns a fatal memory fault of GPU-0 of node that asks for a reboot, so node-drainer drains the whole
// node. The opts change it. The error code is not a number. The test template of the custom drain writes the code with
// no quotes, and the DrainRequest CRD needs a string.
func scenarioFault(node string, opts ...scenarioEventOpt) *protos.HealthEvent {
	e := &protos.HealthEvent{
		Agent: "gpu-health-monitor", CheckName: "GpuMemWatch", ComponentClass: "GPU", Version: 1,
		NodeName: node, IsFatal: true, ErrorCode: []string{"DCGM_FR_FAULTY_MEMORY"},
		RecommendedAction:  protos.RecommendedAction_RESTART_BM,
		EntitiesImpacted:   []*protos.Entity{{EntityType: model.GPUUUIDEntityType, EntityValue: "GPU-0"}},
		GeneratedTimestamp: timestamppb.Now(), ProcessingStrategy: protos.ProcessingStrategy_EXECUTE_REMEDIATION,
	}

	for _, opt := range opts {
		opt(e)
	}

	return e
}

// scenarioOnGPU makes the event a fault of the GPU with the UUID uuid, and the fault asks for a GPU reset. So
// node-drainer drains only the pods of that GPU.
func scenarioOnGPU(uuid string) scenarioEventOpt {
	return func(e *protos.HealthEvent) {
		e.EntitiesImpacted = []*protos.Entity{{EntityType: model.GPUUUIDEntityType, EntityValue: uuid}}
		e.RecommendedAction = protos.RecommendedAction_COMPONENT_RESET
	}
}

// scenarioCode sets the error code, so the event is another fault of the same check and device. Use a code that is not
// a number, for the reason that scenarioFault gives.
func scenarioCode(code string) scenarioEventOpt {
	return func(e *protos.HealthEvent) { e.ErrorCode = []string{code} }
}

// scenarioNode creates a node with a new name, the labels and the label scenario=true. A Node of a cluster always has
// labels, and the state manager adds its label to the label map of the Node. When the test ends, it deletes the node,
// its pods, its DrainRequests and its NodeHealth object, because envtest runs no garbage collector.
func scenarioNode(t *testing.T, prefix string, labels map[string]string) string {
	t.Helper()

	nodeLabels := map[string]string{"scenario": "true"}
	maps.Copy(nodeLabels, labels)

	node := fmt.Sprintf("%s-%08x", prefix, rand.Uint32())
	createNodeWithLabelsAndAnnotations(t.Context(), t, scenarioKube, node, nodeLabels, nil)

	t.Cleanup(func() { scenarioDeleteNode(t, node) })

	return node
}

// scenarioDeleteNode deletes node, its pods, its DrainRequests and its NodeHealth object.
func scenarioDeleteNode(t *testing.T, node string) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), scenarioWait)
	defer cancel()

	pods, err := scenarioKube.CoreV1().Pods(metav1.NamespaceAll).List(ctx,
		metav1.ListOptions{FieldSelector: "spec.nodeName=" + node})
	if err != nil {
		t.Errorf("list the pods of node %s: %v", node, err)
	} else {
		for _, pod := range pods.Items {
			scenarioDeletePod(ctx, t, pod.Namespace, pod.Name)
		}
	}

	err = scenarioDynamic.Resource(drainRequestGVR()).Namespace(scenarioDrainNamespace).DeleteCollection(ctx,
		metav1.DeleteOptions{}, metav1.ListOptions{LabelSelector: customdrain.NodeNameLabelKey + "=" + node})
	if err != nil {
		t.Errorf("delete the DrainRequests of node %s: %v", node, err)
	}

	if err := scenarioKube.CoreV1().Nodes().Delete(ctx, node, metav1.DeleteOptions{}); err != nil &&
		!apierrors.IsNotFound(err) {
		t.Errorf("delete node %s: %v", node, err)
	}

	object := &v1alpha1.NodeHealth{ObjectMeta: metav1.ObjectMeta{Name: node}}
	if err := scenarioNH.Delete(ctx, object); err != nil && !apierrors.IsNotFound(err) {
		t.Errorf("delete the NodeHealth object of node %s: %v", node, err)
	}
}

// scenarioDeletePod deletes the pod namespace/name with no grace period, as the kubelet does after the containers of
// an evicted pod stop. envtest runs no kubelet, so an evicted pod stays until this delete.
func scenarioDeletePod(ctx context.Context, t *testing.T, namespace, name string) {
	t.Helper()

	err := scenarioKube.CoreV1().Pods(namespace).Delete(ctx, name, metav1.DeleteOptions{GracePeriodSeconds: new(int64)})
	if err != nil && !apierrors.IsNotFound(err) {
		t.Errorf("delete pod %s/%s: %v", namespace, name, err)
	}
}

// scenarioPodOn creates a running pod name on node in namespace, and the namespace when it is not there. A pod with gpu
// uses the GPU with that UUID, so a drain of the GPU selects it.
func scenarioPodOn(t *testing.T, node, namespace, name, gpu string) {
	t.Helper()

	var (
		annotations map[string]string
		limits      corev1.ResourceList
	)

	if gpu != "" {
		annotations = map[string]string{model.PodDeviceAnnotationName: `{"devices":{"nvidia.com/gpu":["` + gpu + `"]}}`}
		limits = corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}
	}

	createNamespace(t.Context(), t, scenarioKube, namespace)
	createPod(t.Context(), t, scenarioKube, namespace, name, node, corev1.PodRunning, annotations, limits, nil)
}

// scenarioPatchNode applies patch to the Node node as a JSON merge patch.
func scenarioPatchNode(t *testing.T, s *drainerScenario, node string, patch map[string]any) {
	t.Helper()

	data, err := json.Marshal(patch)
	require.NoError(t, err)

	_, err = s.kube.CoreV1().Nodes().Patch(t.Context(), node, types.MergePatchType, data, metav1.PatchOptions{})
	require.NoError(t, err)
}

// scenarioUnquarantine returns the merge patch that removes the cordon and the quarantine annotation of a Node.
func scenarioUnquarantine() map[string]any {
	return map[string]any{
		"metadata": map[string]any{"annotations": map[string]any{common.QuarantineHealthEventAnnotationKey: nil}},
		"spec":     map[string]any{"unschedulable": nil},
	}
}

// scenarioWrite runs write on a view of node from store. When write returns ErrViewChanged, it runs write again on a
// new view. The cache of a store lags the writes of other clients, and a conditional write refuses a view that lags.
// The tries run on the test goroutine with a context that ends after scenarioWait, so no write runs after the wait. It
// returns the view of the write that succeeded.
func scenarioWrite(t *testing.T, store datastore.NodeStore, node, what string,
	write func(context.Context, *datastore.NodeView) error) *datastore.NodeView {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), scenarioWait)
	defer cancel()

	var (
		v   *datastore.NodeView
		err error
	)

	waitErr := wait.PollUntilContextCancel(ctx, scenarioPoll, true, func(ctx context.Context) (bool, error) {
		if v, err = store.View(ctx, node); err == nil && v == nil {
			err = fmt.Errorf("the store has no NodeHealth object of node %s yet", node)

			return false, nil
		}

		if err == nil {
			err = write(ctx, v)
		}

		return !errors.Is(err, datastore.ErrViewChanged), nil
	})
	require.NoError(t, waitErr, "%s of node %s: the last try: %v", what, node, err)
	require.NoError(t, err, "%s of node %s", what, node)

	return v
}

// scenarioRecordQuarantine records the start of the next quarantine session of node as fault-quarantine does, with
// WouldQuarantine for dryRun. It returns the view of the write, which holds the open faults of the session.
func scenarioRecordQuarantine(t *testing.T, s *drainerScenario, node string, dryRun bool) *datastore.NodeView {
	t.Helper()

	return scenarioWrite(t, s.fq, node, "the start of a quarantine session",
		func(ctx context.Context, v *datastore.NodeView) error {
			return s.fq.RecordQuarantine(ctx, v, datastore.Quarantine{DryRun: dryRun})
		})
}

// scenarioRecordRelease records the end of the session of node as fault-quarantine does: Released, or Cancelled with
// a report-again request. It returns the view of the write.
func scenarioRecordRelease(t *testing.T, s *drainerScenario, node string, cancelled bool) *datastore.NodeView {
	t.Helper()

	return scenarioWrite(t, s.fq, node, "the end of a quarantine session",
		func(ctx context.Context, v *datastore.NodeView) error {
			return s.fq.RecordRelease(ctx, v, datastore.Release{Cancelled: cancelled})
		})
}

// scenarioView returns a view of node from the NodeStore of fault-quarantine that has the version of the object on the
// API server.
func scenarioView(t *testing.T, s *drainerScenario, node string) *datastore.NodeView {
	t.Helper()

	var current atomic.Pointer[datastore.NodeView]

	require.Eventually(t, func() bool {
		object, err := scenarioGetObject(s, node)
		if err != nil || object == nil {
			return false
		}

		v, err := s.fq.View(context.Background(), node)
		if err != nil || v == nil || v.Version != object.ResourceVersion {
			return false
		}

		current.Store(v)

		return true
	}, scenarioWait, scenarioPoll, "the NodeStore of fault-quarantine must read the object of node %s", node)

	return current.Load()
}

// scenarioEvents returns the health event of each open fault of v, in the order of the object.
func scenarioEvents(v *datastore.NodeView) []*protos.HealthEvent {
	events := make([]*protos.HealthEvent, 0, len(v.Faults))
	for _, fault := range v.Faults {
		events = append(events, fault.Event)
	}

	return events
}

// scenarioSeqOn returns the seq of the open fault of v that names the GPU with the UUID gpu.
func scenarioSeqOn(t *testing.T, v *datastore.NodeView, gpu string) int64 {
	t.Helper()

	for _, fault := range v.Faults {
		for _, entity := range fault.Event.GetEntitiesImpacted() {
			if entity.GetEntityType() == model.GPUUUIDEntityType && entity.GetEntityValue() == gpu {
				return int64(fault.Order)
			}
		}
	}

	require.FailNow(t, "no open fault names the GPU", "node %s, GPU %s", v.Node, gpu)

	return 0
}

// scenarioAnnotate writes the quarantine annotation of fault-quarantine that holds events on node, built and encoded as
// fault-quarantine builds it. With cordon, the same Node update cordons the node and sets the state label quarantined,
// as fault-quarantine does when it is not in dry run.
func scenarioAnnotate(t *testing.T, s *drainerScenario, node string, cordon bool, events ...*protos.HealthEvent) {
	t.Helper()

	held := healthEventsAnnotation.NewHealthEventsAnnotationMap()
	for _, event := range events {
		held.AddOrUpdateEvent(event)
	}

	value, err := held.MarshalJSON()
	require.NoError(t, err)

	metadata := map[string]any{"annotations": map[string]any{common.QuarantineHealthEventAnnotationKey: string(value)}}
	patch := map[string]any{"metadata": metadata}

	if cordon {
		metadata["labels"] = map[string]any{
			statemanager.NVSentinelStateLabelKey: string(statemanager.QuarantinedLabelValue),
		}
		patch["spec"] = map[string]any{"unschedulable": true}
	}

	scenarioPatchNode(t, s, node, patch)
}

// scenarioControl quarantines a new node with a fault and waits until node-drainer writes its section for that node.
// The node has no pod, and the custom drain selector of the scenarios does not select it. One worker runs the passes
// of the first lane of the queue in order. So the section proves that each pass of a first-lane node that node-drainer
// queued before has run. node-drainer queues the pass of an earlier input first, unless an informer handler lags its
// cache for the whole setup of the control node. A require.Never scenario calls it after its input, so that it cannot
// pass when no pass runs.
func scenarioControl(t *testing.T, s *drainerScenario) {
	t.Helper()

	node := scenarioNode(t, "control", nil)
	s.apply(t, scenarioFault(node))
	s.quarantine(t, node)

	require.Eventually(t, func() bool { return s.section(node) != nil }, scenarioWait, scenarioPoll,
		"node-drainer must decide the fault of the control node %s", node)
}

// scenarioTrigger queues a pass of node as the platform connector does. It writes a new fault that fault-quarantine
// does not hold, so each call changes the spec of the object. A repeat of an open fault would change nothing.
func scenarioTrigger(t *testing.T, s *drainerScenario, node string) {
	t.Helper()

	scenarioTriggerIn(t.Context(), t, s, node)
}

// scenarioTriggerIn is scenarioTrigger with the context ctx, which ends the write.
func scenarioTriggerIn(ctx context.Context, t *testing.T, s *drainerScenario, node string) {
	t.Helper()

	s.applyIn(ctx, t, scenarioFault(node, func(e *protos.HealthEvent) { e.CheckName = scenarioUnheldCheck },
		scenarioCode(fmt.Sprintf("SCENARIO_TRIGGER_%d", scenarioTriggers.Add(1)))))
}

// scenarioTriggerUntil queues passes of node until condition is true, for at most scenarioWait. A long backoff of node
// can delay its next pass. So each try writes a trigger as scenarioTrigger does, and then it polls condition for a
// short time. The writes run on the test goroutine, so a failed write stops the test at once. condition only reads,
// with the context that it gets. The writes and the reads end when the wait ends.
func scenarioTriggerUntil(t *testing.T, s *drainerScenario, node string, condition func(context.Context) bool,
	msg string) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), scenarioWait)
	defer cancel()

	for ctx.Err() == nil {
		scenarioTriggerIn(ctx, t, s, node)

		if err := wait.PollUntilContextTimeout(ctx, scenarioPoll, scenarioTriggerEvery, true,
			func(ctx context.Context) (bool, error) { return condition(ctx), nil }); err == nil {
			return
		}
	}

	require.FailNow(t, msg)
}

// scenarioNever is require.Never for a condition that uses t. require.Never can return while a check of the condition
// still runs, and the test can end before that check does. So scenarioNever waits for a running check, and no check
// starts after it returns. A check that require.Never did not wait for still fails the test when it sees the state.
func scenarioNever(t *testing.T, condition func() bool, msg string) {
	t.Helper()

	var (
		mu       sync.Mutex
		ended    bool
		occurred bool
	)

	defer func() { // also after a failure, which ends the goroutine of the test
		mu.Lock()
		ended = true
		mu.Unlock()
	}()

	require.Never(t, func() bool {
		mu.Lock()
		defer mu.Unlock()

		occurred = occurred || (!ended && condition())

		return occurred
	}, scenarioNeverWindow, scenarioPoll, msg)

	mu.Lock()
	ended = true
	seen := occurred
	mu.Unlock()

	require.False(t, seen, msg)
}

// scenarioWaitPass waits until a pass of node-drainer reads the whole input of node: the Node and the NodeHealth object
// as the API server has them when the wait starts. node-drainer writes nothing for a node that it must not act on. So
// a require.Never scenario uses this wait to know that the pass for its input ran. acted reports a wrong act on node.
// It ends the wait early, because an act changes the input, so the require.Never check after the wait reports it.
func scenarioWaitPass(t *testing.T, s *drainerScenario, node string, acted func() bool) {
	t.Helper()

	n, err := s.kube.CoreV1().Nodes().Get(t.Context(), node, metav1.GetOptions{})
	require.NoError(t, err)

	object, err := scenarioGetObject(s, node)
	require.NoError(t, err)

	var view string
	if object != nil {
		view = object.ResourceVersion
	}

	require.Eventually(t, func() bool { return s.passes.Load().read(node, n.ResourceVersion, view) || acted() },
		scenarioWait, scenarioPoll, "a pass of node-drainer must read the whole input of node %s", node)
}

// scenarioGetObject reads the NodeHealth object of node from the API server. It returns nil and no error when the
// object is not there.
func scenarioGetObject(s *drainerScenario, node string) (*v1alpha1.NodeHealth, error) {
	object := &v1alpha1.NodeHealth{}

	err := s.nh.Get(context.Background(), client.ObjectKey{Name: node}, object)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}

	if err != nil {
		return nil, fmt.Errorf("read the NodeHealth object of node %s: %w", node, err)
	}

	return object, nil
}

// scenarioSeqs returns the seq of each open fault of node, in the order of the object, which must exist.
func scenarioSeqs(t *testing.T, s *drainerScenario, node string) []int64 {
	t.Helper()

	object, err := scenarioGetObject(s, node)
	require.NoError(t, err)
	require.NotNil(t, object, "node %s must have a NodeHealth object", node)

	var seqs []int64

	for _, check := range object.Spec.Checks {
		for _, device := range check.Devices {
			for _, fault := range device.Faults {
				seqs = append(seqs, fault.Seq)
			}
		}
	}

	return seqs
}

// scenarioRecordOf returns the drain record of section that lists the fault seq, or nil.
func scenarioRecordOf(section *v1alpha1.NodeDrainerStatus, seq int64) *v1alpha1.DrainRecord {
	if section == nil {
		return nil
	}

	for i := range section.Drains {
		for _, listed := range section.Drains[i].Faults {
			if listed == seq {
				return &section.Drains[i]
			}
		}
	}

	return nil
}

// scenarioStateLabel returns the state label of node, read from the API server, and whether the node has one. A failed
// read reports no label and the error.
func scenarioStateLabel(s *drainerScenario, node string) (string, bool, error) {
	n, err := s.kube.CoreV1().Nodes().Get(context.Background(), node, metav1.GetOptions{})
	if err != nil {
		return "", false, fmt.Errorf("read node %s: %w", node, err)
	}

	value, ok := n.Labels[statemanager.NVSentinelStateLabelKey]

	return value, ok, nil
}

// scenarioPodFootprint returns what node-drainer did to the pod namespace/name: the eviction, the delete or the read
// error. It returns "" while the pod is there with no deletion timestamp.
func scenarioPodFootprint(s *drainerScenario, namespace, name string) string {
	pod, err := s.kube.CoreV1().Pods(namespace).Get(context.Background(), name, metav1.GetOptions{})

	switch {
	case apierrors.IsNotFound(err):
		return fmt.Sprintf("pod %s/%s is gone", namespace, name)
	case err != nil:
		return fmt.Sprintf("read pod %s/%s: %v", namespace, name, err)
	case pod.DeletionTimestamp != nil:
		return fmt.Sprintf("pod %s/%s has a deletion timestamp", namespace, name)
	}

	return ""
}

// scenarioDrainRequests returns the DrainRequests of node.
func scenarioDrainRequests(node string) ([]unstructured.Unstructured, error) {
	list, err := scenarioDynamic.Resource(drainRequestGVR()).Namespace(scenarioDrainNamespace).List(
		context.Background(), metav1.ListOptions{LabelSelector: customdrain.NodeNameLabelKey + "=" + node})
	if err != nil {
		return nil, fmt.Errorf("list the DrainRequests of node %s: %w", node, err)
	}

	return list.Items, nil
}

// scenarioDrainRequestNames returns the names of the DrainRequests of node, or nil when the list fails.
func scenarioDrainRequestNames(node string) []string {
	requests, err := scenarioDrainRequests(node)
	if err != nil {
		return nil
	}

	names := []string{}
	for _, request := range requests {
		names = append(names, request.GetName())
	}

	return names
}

// scenarioDrainRequest reads the DrainRequest with the name of a drain record, as node-drainer does. It returns nil
// and no error when the DrainRequest is not there.
func scenarioDrainRequest(name string) (*unstructured.Unstructured, error) {
	return scenarioDrainRequestIn(context.Background(), name)
}

// scenarioDrainRequestIn is scenarioDrainRequest with the context ctx, which ends the read.
func scenarioDrainRequestIn(ctx context.Context, name string) (*unstructured.Unstructured, error) {
	request, err := scenarioDynamic.Resource(drainRequestGVR()).Namespace(scenarioDrainNamespace).Get(
		ctx, name, metav1.GetOptions{})

	switch {
	case apierrors.IsNotFound(err):
		return nil, nil
	case err != nil:
		return nil, fmt.Errorf("read the DrainRequest %s: %w", name, err)
	}

	return request, nil
}

// scenarioDrainRequestExists reports whether the DrainRequest name exists.
func scenarioDrainRequestExists(name string) (bool, error) {
	request, err := scenarioDrainRequest(name)

	return request != nil, err
}

// scenarioCompleteDrainRequest sets the Complete condition of the DrainRequest name, as a drain controller does when it
// finishes.
func scenarioCompleteDrainRequest(t *testing.T, name string) {
	t.Helper()

	request, err := scenarioDrainRequest(name)
	require.NoError(t, err)
	require.NotNil(t, request, "the DrainRequest %s must exist", name)

	require.NoError(t, unstructured.SetNestedSlice(request.Object, []any{map[string]any{
		"type": "Complete", "status": "True", "reason": "DrainSucceeded", "message": "All pods drained",
		"lastTransitionTime": time.Now().UTC().Format(time.RFC3339),
	}}, "status", "conditions"))

	_, err = scenarioDynamic.Resource(drainRequestGVR()).Namespace(scenarioDrainNamespace).UpdateStatus(t.Context(),
		request, metav1.UpdateOptions{})
	require.NoError(t, err)
}

// scenarioEvicted reports whether the pod namespace/name is evicted: it has a deletion timestamp, or it is gone. A
// failed read counts as not evicted, so a condition of require.Eventually cannot pass on a read error.
func scenarioEvicted(s *drainerScenario, namespace, name string) bool {
	pod, err := s.kube.CoreV1().Pods(namespace).Get(context.Background(), name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return true
	}

	return err == nil && pod.DeletionTimestamp != nil
}

// scenarioRecord is the part of a drain record that a scenario expects. The times differ in each run.
type scenarioRecord struct {
	Scope   *v1alpha1.Entity
	State   v1alpha1.RecordState
	Faults  []int64
	Request string
	Force   bool
	DryRun  bool
}

// scenarioRecordsAre returns a condition that is true when the drain records of node are want, in their order.
func scenarioRecordsAre(s *drainerScenario, node string, want ...scenarioRecord) func() bool {
	return func() bool {
		section := s.section(node)
		if section == nil || len(section.Drains) != len(want) {
			return false
		}

		for i, record := range section.Drains {
			got := scenarioRecord{Scope: record.Scope, State: record.State, Faults: record.Faults,
				Request: record.Request, Force: record.Force, DryRun: record.DryRun}
			if !reflect.DeepEqual(got, want[i]) {
				return false
			}
		}

		return true
	}
}

// scenarioFootprint returns what node-drainer left for node: its section, a DrainRequest, or an eviction or a delete
// of the pod named pod in scenarioApps. It returns "" when it finds none. A failed read counts as a footprint, so a
// require.Never check cannot pass on read errors.
func scenarioFootprint(s *drainerScenario, node, pod string) string {
	object, err := scenarioGetObject(s, node)

	switch {
	case err != nil:
		return err.Error()
	case object != nil && object.Status.NodeDrainer != nil:
		return fmt.Sprintf("node-drainer wrote its section: %+v", *object.Status.NodeDrainer)
	}

	requests, err := scenarioDrainRequests(node)

	switch {
	case err != nil:
		return err.Error()
	case len(requests) > 0:
		return "node-drainer created the DrainRequest " + requests[0].GetName()
	}

	return scenarioPodFootprint(s, scenarioApps, pod)
}

// scenarioStatusPath is the API path of the status of the NodeHealth object of node, where node-drainer writes its
// section.
func scenarioStatusPath(node string) string {
	return "/apis/" + v1alpha1.GroupVersion.String() + "/nodehealths/" + node + "/status"
}

// scenarioObjectPath is the API path of the NodeHealth object of node, which node-drainer reads again before it creates
// a custom drain.
func scenarioObjectPath(node string) string {
	return "/apis/" + v1alpha1.GroupVersion.String() + "/nodehealths/" + node
}

// scenarioNodePath is the API path of the Node node, where node-drainer reads the Node and updates its state label.
func scenarioNodePath(node string) string {
	return "/api/v1/nodes/" + node
}

// scenarioEvictionPath is the API path of the eviction of the pod namespace/name.
func scenarioEvictionPath(namespace, name string) string {
	return "/api/v1/namespaces/" + namespace + "/pods/" + name + "/eviction"
}
