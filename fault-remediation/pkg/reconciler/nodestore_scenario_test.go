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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/resourceversion"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/nvidia/nvsentinel/commons/pkg/ruleset"
	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	fqcommon "github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	fqannotation "github.com/nvidia/nvsentinel/fault-quarantine/pkg/healthEventsAnnotation"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/annotation"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/config"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/remediation"
	"github.com/nvidia/nvsentinel/store-client/api/v1alpha1"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	k8sstore "github.com/nvidia/nvsentinel/store-client/pkg/datastore/providers/kubernetes"
	"github.com/nvidia/nvsentinel/store-client/pkg/testutils"
)

// This file holds the scenario harness of fault-remediation in Kubernetes mode (ADR-067) and the helpers that the
// scenario tests share. The tests drive fault-remediation only through what production uses: the constructors that
// InitializeAll uses, WatchNodeStore and the function that it returns. They change and read the Node objects, the
// NodeHealth objects, the maintenance CRs and the log-collector Jobs. They also read the metrics. In addition, the
// harness injects faults into the API calls of fault-remediation.
//
// fault-quarantine and node-drainer do not run in the scenarios. The harness makes their Node changes and writes their
// sections with their NodeStores, in their order.

const (
	// scenarioTimeout bounds each wait for an act of fault-remediation, for a cache or for a stop. It also bounds each
	// API read in a check of scenarioNever.
	scenarioTimeout = 30 * time.Second
	// scenarioTick is the poll interval of the waits and of the require.Never checks.
	scenarioTick = 100 * time.Millisecond
	// scenarioNeverWindow is the time in which a require.Never scenario watches for a wrong act. A pass of
	// fault-remediation takes milliseconds, and a Pending record gets its next pass after one second.
	scenarioNeverWindow = 3 * time.Second
)

// The GPU of the scenario faults. The GPUReset template of the package tests needs a GPU_UUID entity, and the GPUReset
// CRD checks the UUID format.
const (
	scenarioGPUEntity = "GPU_UUID"
	scenarioGPUUUID   = "GPU-927d8f70-2051-db6c-0430-ffc457bff834"
)

const (
	// scenarioJobNodeLabel and scenarioJobEventLabel are the labels with which the log collector marks the Jobs of a
	// node and of an event.
	scenarioJobNodeLabel  = "dgxc.nvidia.com/node-name"
	scenarioJobEventLabel = "dgxc.nvidia.com/event-id"

	// scenarioRestartGroup is the equivalence group of RESTART_BM in the configuration of the package tests.
	scenarioRestartGroup = "restart"
)

var (
	// scenarioGPUResets is the resource of the GPUReset maintenance CRs. The package tests declare rebootNodeGVR.
	scenarioGPUResets = schema.GroupVersionResource{
		Group: "janitor.dgxc.nvidia.com", Version: "v1alpha1", Resource: "gpuresets",
	}
	// scenarioNodeHealths is the resource of the NodeHealth objects.
	scenarioNodeHealths = v1alpha1.GroupVersion.WithResource("nodehealths")
)

// remediationScenario runs fault-remediation in Kubernetes mode on the package envtest, with no manager and no leader
// election. fq and nd are the NodeStores of fault-quarantine and node-drainer, with which the scenario writes their
// sections.
type remediationScenario struct {
	r    *FaultRemediationReconciler // the fault-remediation under test
	nh   client.Client               // k8sstore.NewClient(testRestConfig): reads the NodeHealth objects with no cache
	fq   datastore.NodeStore         // the NodeStore of fault-quarantine
	nd   datastore.NodeStore         // the NodeStore of node-drainer
	stop func()                      // stops fault-remediation and waits for its loop to return

	// passes records what the passes of the fault-remediation under test read. scenarioLaunch sets it.
	passes *scenarioPasses
}

// scenarioPasses is the NodeStore of the fault-remediation under test. It records the version of each view that a pass
// reads, and the version that each section write of a pass gives. A section write is conditional on the version of the
// view. So after a write, the pass has read each change of the object up to the version of the write.
type scenarioPasses struct {
	datastore.NodeStore

	mu   sync.Mutex
	seen map[string][]string // by node name, the versions that the passes read or wrote
}

// View records the version of the view that the pass reads.
func (p *scenarioPasses) View(ctx context.Context, node string) (*datastore.NodeView, error) {
	v, err := p.NodeStore.View(ctx, node)
	if v != nil {
		p.saw(node, v.Version)
	}

	return v, err
}

// RecordRemediation records the version that a successful section write gives.
func (p *scenarioPasses) RecordRemediation(ctx context.Context, v *datastore.NodeView,
	r datastore.RemediationStatus) error {
	err := p.NodeStore.RecordRemediation(ctx, v, r)
	if err == nil {
		p.saw(v.Node, v.Version)
	}

	return err
}

// saw records that a pass of node read or wrote version.
func (p *scenarioPasses) saw(node, version string) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.seen[node] = append(p.seen[node], version)
}

// read reports whether a pass of node read or wrote version, or a later version of the object.
func (p *scenarioPasses) read(node, version string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()

	return slices.ContainsFunc(p.seen[node], func(seen string) bool {
		order, err := resourceversion.CompareResourceVersion(seen, version)

		return err == nil && order >= 0
	})
}

// remediationOptions configures one start of fault-remediation in a scenario.
type remediationOptions struct {
	DryRun       bool
	MaxAttempts  int                 // maxRemediationAttempts; 0 turns off the cap
	Escalation   bool                // escalation.enabled
	LogCollector bool                // runs the log collector before each maintenance CR
	Faults       []*testutils.Faults // fault injection for each request of fault-remediation to the API server

	// Wrap wraps the transport after Faults, for a test that acts at one given request. A Before hook of Faults runs
	// only at the first matching request.
	Wrap func(http.RoundTripper) http.RoundTripper

	RuleSets *ruleset.Evaluator[config.RemediationRuleSet] // the compiled stop rule sets, or nil for none
	Actions  map[string]config.MaintenanceResource         // maintenance.actions, or nil for the actions of the package
}

// startRemediation starts fault-remediation in Kubernetes mode and returns when its watch has the first list. It also
// starts the NodeStores of fault-quarantine and node-drainer for the writes of the scenario, and it points the log
// collector at a new namespace. The cleanup of the test stops fault-remediation.
func startRemediation(t *testing.T, opts remediationOptions) *remediationScenario {
	t.Helper()

	nh, err := k8sstore.NewClient(testRestConfig)
	require.NoError(t, err)

	ds, err := k8sstore.NewKubernetesDataStore(t.Context(), datastore.DataStoreConfig{
		Provider: datastore.ProviderKubernetes, RESTConfig: testRestConfig,
	})
	require.NoError(t, err)

	s := &remediationScenario{
		nh:   nh,
		fq:   ds.NodeStore(datastore.ConsumerFaultQuarantine),
		nd:   ds.NodeStore(datastore.ConsumerNodeDrainer),
		stop: func() {},
	}

	// A restart keeps the namespace, so the next fault-remediation finds the Jobs of the one before it.
	useLogCollectorNamespace(t.Context(), t, testutils.GenerateTestNodeName("fr-log-collector"))

	// The cleanups run in reverse order, so fault-remediation stops before the namespace goes.
	t.Cleanup(func() { s.stop() })

	scenarioLaunch(t, s, opts)

	for _, store := range []datastore.NodeStore{s.fq, s.nd} {
		nodes, err := store.Watch(t.Context())
		require.NoError(t, err, "the NodeStores of the scenario must watch the NodeHealth objects")

		// The scenario reads no node name from these stores. The watch closes the channel when the test ends.
		go func() {
			for range nodes {
			}
		}()
	}

	return s
}

// restart stops fault-remediation and starts a new one with opts, as after a crash. The new fault-remediation has none
// of the memory of the old one. Call restart from the test that called startRemediation, because the cleanup of that
// test stops the new fault-remediation.
func (s *remediationScenario) restart(t *testing.T, opts remediationOptions) {
	t.Helper()

	s.stop()
	scenarioLaunch(t, s, opts)
}

// scenarioLaunch builds fault-remediation as the Kubernetes branch of InitializeAll builds it, calls WatchNodeStore and
// runs the returned loop in a goroutine. It sets s.r and s.passes, and it sets s.stop to end the loop and wait for it.
func scenarioLaunch(t *testing.T, s *remediationScenario, opts remediationOptions) {
	t.Helper()

	// Each injector wraps the transport of each client of fault-remediation, as the audit wrapper of main.go does in
	// production.
	cfg := rest.CopyConfig(testRestConfig)
	for _, faults := range opts.Faults {
		cfg.Wrap(faults.Wrap)
	}

	if opts.Wrap != nil {
		cfg.Wrap(opts.Wrap)
	}

	// As in production, the remediation client has no cache. So a pass lists the Job that the pass before it created.
	c, err := client.New(cfg, client.Options{Scheme: scheme.Scheme})
	require.NoError(t, err)

	actions := opts.Actions
	if actions == nil {
		actions = restartAndResetRemediationActions
	}

	remediationClient, err := remediation.NewRemediationClient(c, opts.DryRun, config.TomlConfig{
		Template:               config.Template{MountPath: "./templates"},
		RemediationActions:     actions,
		MaxRemediationAttempts: opts.MaxAttempts,
		Escalation:             config.Escalation{Enabled: opts.Escalation},
	})
	require.NoError(t, err)

	clientset, err := kubernetes.NewForConfig(cfg)
	require.NoError(t, err)

	dsConfig := datastore.DataStoreConfig{Provider: datastore.ProviderKubernetes, RESTConfig: cfg}
	ds, err := k8sstore.NewKubernetesDataStore(t.Context(), dsConfig)
	require.NoError(t, err)

	r := NewFaultRemediationReconciler(ds, nil, ds.HealthEventStore(), ReconcilerConfig{
		RemediationClient:      remediationClient,
		StateManager:           statemanager.NewStateManager(clientset),
		NodeReader:             c,
		EnableLogCollector:     opts.LogCollector,
		InProgressRequeueDelay: 200 * time.Millisecond,
		RuleSets:               opts.RuleSets,
	}, opts.DryRun)

	ctx, cancel := context.WithCancel(testContext)

	passes := &scenarioPasses{NodeStore: ds.NodeStore(datastore.ConsumerFaultRemediation), seen: map[string][]string{}}

	// Each start registers the gauges of its queue, so it needs a registry of its own.
	run, err := r.WatchNodeStore(ctx, passes, prometheus.NewRegistry())
	if err != nil {
		cancel()
	}

	require.NoError(t, err, "fault-remediation must watch the NodeHealth objects")

	done := make(chan error, 1)

	go func() { done <- run(ctx) }()

	s.r, s.passes = r, passes
	s.stop = sync.OnceFunc(func() {
		cancel()

		select {
		case err := <-done:
			assert.NoError(t, err, "fault-remediation must stop with no error")
		case <-time.After(scenarioTimeout):
			t.Error("fault-remediation did not stop")
		}
	})
}

// apply writes one batch of health events with the writer of the platform connector. Each apply uses a new writer, so
// the writer reads the object again, as at the first batch of a new connection.
func (s *remediationScenario) apply(t *testing.T, events ...*protos.HealthEvent) {
	t.Helper()

	_, err := k8sstore.NewWriter(s.nh, 0).ApplyHealthEvents(t.Context(), 1, events)
	require.NoError(t, err)
}

// quarantine holds each open fault of node as fault-quarantine does. One Node update writes the annotation of
// fault-quarantine with each open fault and cordons the node. When no session holds the node, the same update sets the
// quarantined state label, and then fault-quarantine records the start of a session.
func (s *remediationScenario) quarantine(t *testing.T, node string) {
	t.Helper()

	scenarioQuarantine(t, s, node, false)
}

// scenarioQuarantine is quarantine for a fault-quarantine in dry run when dryRun is true. In dry run,
// fault-quarantine writes its annotation and its dry-run marker with no cordon and no label, and it records
// WouldQuarantine.
func scenarioQuarantine(t *testing.T, s *remediationScenario, node string, dryRun bool) {
	t.Helper()

	scenarioWrite(t, s, s.fq, node, func(ctx context.Context, v *datastore.NodeView) error {
		events := make([]*protos.HealthEvent, 0, len(v.Faults))
		for _, fault := range v.Faults {
			events = append(events, fault.Event)
		}

		start := !v.Quarantine.Holds()
		if err := scenarioHold(ctx, node, start, dryRun, events...); err != nil || !start {
			return err
		}

		return s.fq.RecordQuarantine(ctx, v, datastore.Quarantine{DryRun: dryRun})
	})
}

// scenarioHold writes on the Node node the quarantine annotation of fault-quarantine that holds events, built as
// fault-quarantine builds it. Out of dry run, the same Node update cordons the node, and at a start it also sets the
// quarantined state label. In dry run, the update writes the dry-run marker of fault-quarantine in place of them.
func scenarioHold(ctx context.Context, node string, start, dryRun bool, events ...*protos.HealthEvent) error {
	held := fqannotation.NewHealthEventsAnnotationMap()
	for _, event := range events {
		held.AddOrUpdateEvent(event)
	}

	value, err := held.MarshalJSON()
	if err != nil {
		return fmt.Errorf("encode the quarantine annotation of node %s: %w", node, err)
	}

	annotations := map[string]any{fqcommon.QuarantineHealthEventAnnotationKey: string(value)}
	metadata := map[string]any{"annotations": annotations}
	patch := map[string]any{"metadata": metadata}

	if dryRun {
		annotations[fqcommon.QuarantineHealthEventDryRunAnnotationKey] = fqcommon.QuarantineHealthEventDryRunAnnotationValue
	} else {
		patch["spec"] = map[string]any{"unschedulable": true}
	}

	if start && !dryRun {
		metadata["labels"] = map[string]any{
			statemanager.NVSentinelStateLabelKey: string(statemanager.QuarantinedLabelValue),
		}
	}

	return scenarioPatchNode(ctx, node, patch)
}

// release ends the session of node as fault-quarantine does. A release removes the annotations and the cordon in one
// Node update, and then records Released. For a cancel, an operator first uncordons the node. Then fault-quarantine
// records Cancelled, and after that it removes its annotations. Unlike fault-quarantine, which removes the state label
// at a release and at a cancel, release keeps the label. So a test sees what fault-remediation does with its own label
// values at the end of a session.
func (s *remediationScenario) release(t *testing.T, node string, cancelled bool) {
	t.Helper()

	removed := map[string]any{
		"annotations": map[string]any{
			fqcommon.QuarantineHealthEventAnnotationKey:       nil,
			fqcommon.QuarantineHealthEventDryRunAnnotationKey: nil,
		},
	}
	uncordoned := map[string]any{"unschedulable": false}

	if cancelled {
		require.NoError(t, scenarioPatchNode(t.Context(), node, map[string]any{"spec": uncordoned}))
		scenarioWrite(t, s, s.fq, node, func(ctx context.Context, v *datastore.NodeView) error {
			return s.fq.RecordRelease(ctx, v, datastore.Release{Cancelled: true})
		})
		require.NoError(t, scenarioPatchNode(t.Context(), node, map[string]any{"metadata": removed}))

		return
	}

	require.NoError(t, scenarioPatchNode(t.Context(), node, map[string]any{"metadata": removed, "spec": uncordoned}))
	scenarioWrite(t, s, s.fq, node, func(ctx context.Context, v *datastore.NodeView) error {
		return s.fq.RecordRelease(ctx, v, datastore.Release{})
	})
}

// drained records a drain that succeeded as a new Succeeded record of the session of fault-quarantine, with scope and
// faults. node-drainer can add the faults to a record of the same scope instead. fault-remediation reads both forms the
// same way. The records of that session stay. A section of an earlier session gives way to a new section, which keeps
// the report-again request. First drained moves the state label to drain-succeeded, as node-drainer does before it
// records the drain.
func (s *remediationScenario) drained(t *testing.T, node string, scope *datastore.Entity,
	faults ...datastore.OrderKey) {
	t.Helper()

	scenarioDrainSucceeded(t, node)
	scenarioWrite(t, s, s.nd, node, func(ctx context.Context, v *datastore.NodeView) error {
		if v.Quarantine == nil {
			return fmt.Errorf("node %s has no quarantine session", node)
		}

		d := datastore.DrainStatus{Session: v.Quarantine.Session}

		switch {
		case v.Drain != nil && v.Drain.Session == v.Quarantine.Session:
			d = *v.Drain
		case v.Drain != nil:
			d.ReportAgainUpTo = v.Drain.ReportAgainUpTo
		}

		now := time.Now()
		d.Drains = append(slices.Clone(d.Drains), datastore.DrainRecord{
			Scope: scope, State: datastore.RecordStateSucceeded, Faults: slices.Clone(faults),
			StartedAt: now, FinishedAt: now,
		})

		return s.nd.RecordDrain(ctx, v, d)
	})
}

// seedDrain writes d as the section of node-drainer of node, as it is. The scenarios seed with it the decisions that
// drained does not write: skipped, stopped, Running, Failed, dry-run or earlier-session records.
func (s *remediationScenario) seedDrain(t *testing.T, node string, d datastore.DrainStatus) {
	t.Helper()

	scenarioWrite(t, s, s.nd, node, func(ctx context.Context, v *datastore.NodeView) error {
		return s.nd.RecordDrain(ctx, v, d)
	})
}

// scenarioDrain opens the fault of event on node, and seeds what fault-quarantine and node-drainer do before
// fault-remediation acts. fault-quarantine holds the fault, and it starts a session when none holds the node. Then
// node-drainer records a succeeded drain of scope that lists the fault. It returns the seq of the fault.
func scenarioDrain(t *testing.T, s *remediationScenario, node string, scope *datastore.Entity,
	event *protos.HealthEvent) datastore.OrderKey {
	t.Helper()

	s.apply(t, event)
	seq := scenarioSeqOf(t, s, node, event)
	s.quarantine(t, node)
	s.drained(t, node, scope, seq)

	return seq
}

// scenarioNodeReads returns an injector for the Node reads of fault-remediation. It fails no read until the test sets
// Fail. Each pass that acts on the node reads the Node at least once, so a higher GET count proves that passes ran.
func scenarioNodeReads(node string) *testutils.Faults {
	return &testutils.Faults{Method: http.MethodGet, Path: "/api/v1/nodes/" + node}
}

// section returns the section of fault-remediation in the NodeHealth object of node, read from the API server. It is
// nil when the object or the section is not there, or when the read fails. It uses no testing.T, so a condition
// function of require.Eventually can call it.
func (s *remediationScenario) section(node string) *v1alpha1.FaultRemediationStatus {
	object, err := scenarioGetObject(s, node)
	if err != nil || object == nil {
		return nil
	}

	return object.Status.FaultRemediation
}

// scenarioWrite writes to the NodeHealth object of node with store, as the module of store does. It runs write on a
// view that is at least as new as the object on the API server. A write that loses to another writer gets
// ErrViewChanged, and scenarioWrite then runs write again on a new view.
func scenarioWrite(t *testing.T, s *remediationScenario, store datastore.NodeStore, node string,
	write func(ctx context.Context, v *datastore.NodeView) error) {
	t.Helper()

	err := wait.PollUntilContextTimeout(t.Context(), scenarioTick, scenarioTimeout, true,
		func(ctx context.Context) (bool, error) {
			v, err := scenarioView(ctx, s, store, node)
			if err != nil || v == nil {
				return false, err
			}

			if err := write(ctx, v); !errors.Is(err, datastore.ErrViewChanged) {
				return err == nil, err
			}

			return false, nil
		})
	require.NoError(t, err, "the write to the NodeHealth object of node %s must succeed", node)
}

// scenarioView returns the view of node from store when the view is at least as new as the object on the API server.
// It returns nil and no error while the cache of store lags the object.
func scenarioView(ctx context.Context, s *remediationScenario, store datastore.NodeStore,
	node string) (*datastore.NodeView, error) {
	object := &v1alpha1.NodeHealth{}
	if err := s.nh.Get(ctx, client.ObjectKey{Name: node}, object); err != nil {
		return nil, fmt.Errorf("read the NodeHealth object of node %s: %w", node, err)
	}

	v, err := store.View(ctx, node)
	if err != nil {
		return nil, fmt.Errorf("read the view of node %s: %w", node, err)
	}

	if v == nil {
		return nil, nil
	}

	order, err := resourceversion.CompareResourceVersion(v.Version, object.ResourceVersion)
	if err != nil {
		return nil, fmt.Errorf("compare the versions of the NodeHealth object of node %s: %w", node, err)
	}

	if order < 0 {
		return nil, nil
	}

	return v, nil
}

// scenarioGetObject reads the NodeHealth object of node from the API server. It returns nil and no error when the
// object is not there.
func scenarioGetObject(s *remediationScenario, node string) (*v1alpha1.NodeHealth, error) {
	ctx, cancel := context.WithTimeout(testContext, scenarioTimeout)
	defer cancel()

	object := &v1alpha1.NodeHealth{}

	err := s.nh.Get(ctx, client.ObjectKey{Name: node}, object)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}

	if err != nil {
		return nil, fmt.Errorf("read the NodeHealth object of node %s: %w", node, err)
	}

	return object, nil
}

// scenarioObject returns the NodeHealth object of node, which must exist.
func scenarioObject(t *testing.T, s *remediationScenario, node string) *v1alpha1.NodeHealth {
	t.Helper()

	object, err := scenarioGetObject(s, node)
	require.NoError(t, err)
	require.NotNil(t, object, "node %s must have a NodeHealth object", node)

	return object
}

// scenarioSeqs returns the seq of each open fault of node, in the order of the NodeHealth object, which is the order
// of the view.
func scenarioSeqs(t *testing.T, s *remediationScenario, node string) []datastore.OrderKey {
	t.Helper()

	var seqs []datastore.OrderKey

	for _, check := range scenarioObject(t, s, node).Spec.Checks {
		for _, device := range check.Devices {
			for _, fault := range device.Faults {
				seqs = append(seqs, datastore.OrderKey(fault.Seq))
			}
		}
	}

	return seqs
}

// scenarioSession returns the session in the section of fault-quarantine of node.
func scenarioSession(t *testing.T, s *remediationScenario, node string) int64 {
	t.Helper()

	section := scenarioObject(t, s, node).Status.FaultQuarantine
	require.NotNil(t, section, "node %s must have a section of fault-quarantine", node)

	return section.Session
}

// scenarioRequestName returns the name of the maintenance CR for the fault seq of node. The templates of the package
// tests name it from the event ID of the fault, and fault-remediation adds the hash of the request's target: the
// GPU of a reset, and none for a reboot.
func scenarioRequestName(t *testing.T, s *remediationScenario, node string, seq datastore.OrderKey) string {
	t.Helper()

	return remediation.RequestCRName("maintenance-"+node+"-"+scenarioEventID(t, s, node, seq),
		scenarioTarget(t, s, node, seq))
}

// scenarioTarget returns the target of the fault seq of node: the GPU_UUID of its device for a reset, and none
// otherwise.
func scenarioTarget(t *testing.T, s *remediationScenario, node string, seq datastore.OrderKey) string {
	t.Helper()

	for _, check := range scenarioObject(t, s, node).Spec.Checks {
		for _, device := range check.Devices {
			for _, fault := range device.Faults {
				if datastore.OrderKey(fault.Seq) != seq {
					continue
				}

				if fault.RecommendedAction != protos.RecommendedAction_COMPONENT_RESET.String() {
					return ""
				}

				for _, entity := range device.Entities {
					if entity.Type == scenarioGPUEntity {
						return entity.Value
					}
				}

				require.Failf(t, "no GPU", "the reset fault %d of node %s has no %s entity", seq, node, scenarioGPUEntity)
			}
		}
	}

	require.Failf(t, "no fault", "node %s has no fault with seq %d", node, seq)

	return ""
}

// scenarioEventID returns the event ID of the fault seq of node: the UID of the NodeHealth object, a dash and the seq.
// ADR-067 defines it in "The input of the decision code". The records, the log-collector Jobs and the names of the
// maintenance CRs use it.
func scenarioEventID(t *testing.T, s *remediationScenario, node string, seq datastore.OrderKey) string {
	t.Helper()

	return string(scenarioObject(t, s, node).UID) + "-" + strconv.FormatInt(int64(seq), 10)
}

// scenarioSeqOf returns the seq of the open fault of event on node. The fault has the check, the entities and the
// first error code of event.
func scenarioSeqOf(t *testing.T, s *remediationScenario, node string, event *protos.HealthEvent) datastore.OrderKey {
	t.Helper()

	sameEntity := func(stored v1alpha1.Entity, entity *protos.Entity) bool {
		return stored.Type == entity.GetEntityType() && stored.Value == entity.GetEntityValue()
	}

	for _, check := range scenarioObject(t, s, node).Spec.Checks {
		if check.Check != event.GetCheckName() {
			continue
		}

		for _, device := range check.Devices {
			if !slices.EqualFunc(device.Entities, event.GetEntitiesImpacted(), sameEntity) {
				continue
			}

			for _, fault := range device.Faults {
				if fault.ErrorCode == event.GetErrorCode()[0] {
					return datastore.OrderKey(fault.Seq)
				}
			}
		}
	}

	require.FailNow(t, "the fault is not open", "node %s, check %s, error code %v", node, event.GetCheckName(),
		event.GetErrorCode())

	return 0
}

// scenarioLatest returns spec.seq of the NodeHealth object of node, which is the Latest of a view.
func scenarioLatest(t *testing.T, s *remediationScenario, node string) int64 {
	t.Helper()

	return scenarioObject(t, s, node).Spec.Seq
}

// scenarioRecord returns the remediation record of the fault seq of node. It returns nil when there is no such record
// or the read fails, so a condition function of require.Eventually can call it. A check that a record is not there
// reads the section first and then calls scenarioRecordIn, so that a failed read cannot pass the check.
func scenarioRecord(s *remediationScenario, node string, seq datastore.OrderKey) *v1alpha1.RemediationRecord {
	return scenarioRecordIn(s.section(node), seq)
}

// scenarioRecordIn returns the remediation record of the fault seq in section, or nil when section is nil or has no
// such record.
func scenarioRecordIn(section *v1alpha1.FaultRemediationStatus, seq datastore.OrderKey) *v1alpha1.RemediationRecord {
	if section == nil {
		return nil
	}

	for i := range section.Remediations {
		if section.Remediations[i].Fault == int64(seq) {
			return &section.Remediations[i]
		}
	}

	return nil
}

// scenarioWaitState waits until the record of the fault seq of node is in state, and returns the record as it was then.
func scenarioWaitState(t *testing.T, s *remediationScenario, node string, seq datastore.OrderKey,
	state v1alpha1.RecordState, msg string) v1alpha1.RemediationRecord {
	t.Helper()

	var found v1alpha1.RemediationRecord

	require.Eventually(t, func() bool {
		rec := scenarioRecord(s, node, seq)
		if rec == nil || rec.State != state {
			return false
		}

		found = *rec

		return true
	}, scenarioTimeout, scenarioTick, msg)

	return found
}

// scenarioReportAgain raises the report-again request of fault-quarantine for node to upTo, as fault-quarantine does
// after a reset of its circuit breaker. The write changes the section of fault-quarantine, so it queues a pass of
// fault-remediation that finds no new fault. upTo must be above the report-again request of fault-quarantine and at or
// below spec.seq.
func scenarioReportAgain(t *testing.T, s *remediationScenario, node string, upTo datastore.OrderKey) {
	t.Helper()

	scenarioWrite(t, s, s.fq, node, func(ctx context.Context, v *datastore.NodeView) error {
		if v.Quarantine == nil || upTo <= v.Quarantine.ReportAgainUpTo {
			return fmt.Errorf("the report-again request %d does not raise the report-again request of node %s", upTo,
				node)
		}

		return s.fq.RequestReportAgain(ctx, v, upTo)
	})
}

// scenarioPatchNode applies a JSON merge patch to the Node node.
func scenarioPatchNode(ctx context.Context, node string, patch map[string]any) error {
	data, err := json.Marshal(patch)
	if err != nil {
		return fmt.Errorf("encode the patch of node %s: %w", node, err)
	}

	if _, err := testClient.CoreV1().Nodes().Patch(ctx, node, types.MergePatchType, data,
		metav1.PatchOptions{}); err != nil {
		return fmt.Errorf("patch node %s: %w", node, err)
	}

	return nil
}

// scenarioRecordCordon writes on the Node node the annotation with which fault-quarantine records its cordon. It does
// not cordon the node. fault-quarantine writes the annotation in the Node update that cordons the node. In dry run, it
// writes the annotation and does not cordon the node. scenarioHold does not write the annotation, so only the tests
// that need it call scenarioRecordCordon.
func scenarioRecordCordon(t *testing.T, node string) {
	t.Helper()

	require.NoError(t, scenarioPatchNode(t.Context(), node, map[string]any{"metadata": map[string]any{
		"annotations": map[string]any{
			fqcommon.QuarantineHealthEventIsCordonedAnnotationKey: fqcommon.QuarantineHealthEventIsCordonedAnnotationValueTrue,
		},
	}}))
}

// scenarioRecordTaint puts taint on the Node node and writes the annotation with which fault-quarantine records the
// taints that it applied. fault-quarantine writes the annotation in the Node update that taints the node.
func scenarioRecordTaint(t *testing.T, node string, taint map[string]any) {
	t.Helper()

	applied, err := json.Marshal([]map[string]any{taint})
	require.NoError(t, err)

	require.NoError(t, scenarioPatchNode(t.Context(), node, map[string]any{
		"metadata": map[string]any{"annotations": map[string]any{
			fqcommon.QuarantineHealthEventAppliedTaintsAnnotationKey: string(applied),
		}},
		"spec": map[string]any{"taints": []any{taint}},
	}))
}

// scenarioDrainSucceeded moves the state label of node to drain-succeeded, as node-drainer does before it records a
// drain that succeeded. It moves only the values that node-drainer moves, so an outcome label of fault-remediation
// stays.
func scenarioDrainSucceeded(t *testing.T, node string) {
	t.Helper()

	_, err := statemanager.NewStateManager(testClient).UpdateNVSentinelStateNodeLabelIfMatch(t.Context(), node,
		statemanager.DrainSucceededLabelValue, statemanager.QuarantinedLabelValue, statemanager.DrainingLabelValue,
		statemanager.DrainStoppedLabelValue)
	require.NoError(t, err)
}

// scenarioLabel returns the state label of the Node node, read from the API server, or "" when the read fails. It uses
// no testing.T, so a condition function can call it.
func scenarioLabel(node string) string {
	if n := scenarioLiveNode(node); n != nil {
		return n.Labels[statemanager.NVSentinelStateLabelKey]
	}

	return ""
}

// scenarioNodeLabel returns the state label of the Node node, read from the API server, or "" when the Node has no
// state label. The read must succeed, so a failed read cannot pass a check for no label.
func scenarioNodeLabel(t *testing.T, node string) string {
	t.Helper()

	n := scenarioLiveNode(node)
	require.NotNil(t, n, "node %s must be readable", node)

	return n.Labels[statemanager.NVSentinelStateLabelKey]
}

// scenarioLiveNode reads the Node node from the API server. It returns nil when the read fails, so that a condition
// function can call it.
func scenarioLiveNode(node string) *corev1.Node {
	ctx, cancel := context.WithTimeout(testContext, scenarioTimeout)
	defer cancel()

	n, err := testClient.CoreV1().Nodes().Get(ctx, node, metav1.GetOptions{})
	if err != nil {
		return nil
	}

	return n
}

// scenarioAnnotations returns the annotation manager of fault-remediation on a client with no cache. It reads and
// writes the attempt counts that fault-remediation keeps in the annotation of a Node.
func scenarioAnnotations(t *testing.T) *annotation.NodeAnnotationManager {
	t.Helper()

	c, err := client.New(testRestConfig, client.Options{Scheme: scheme.Scheme})
	require.NoError(t, err)

	return annotation.NewNodeAnnotationManager(c)
}

// scenarioRecordAttempts records n remediation attempts of group in the annotation of fault-remediation on node, as
// earlier attempts of the session leave them.
func scenarioRecordAttempts(t *testing.T, node, group string, n int) {
	t.Helper()

	attempts := scenarioAnnotations(t)

	for range n {
		_, err := attempts.RecordRemediationAttempt(t.Context(), node, group)
		require.NoError(t, err)
	}
}

// scenarioRemediationState returns the annotation of fault-remediation on n, and false when n has none or it does not
// parse.
func scenarioRemediationState(n *corev1.Node) (annotation.RemediationStateAnnotation, bool) {
	var state annotation.RemediationStateAnnotation

	value, ok := n.Annotations[annotation.AnnotationKey]

	return state, ok && json.Unmarshal([]byte(value), &state) == nil
}

// scenarioAttemptCount returns the attempt count of group in the annotation of fault-remediation on n. It returns 0
// when n has no such annotation or the annotation has no count for group. An annotation that does not parse gives
// math.MaxInt32. So a check for no attempts fails on it, as a check fails on a read that fails.
func scenarioAttemptCount(n *corev1.Node, group string) int {
	state, ok := scenarioRemediationState(n)
	if _, annotated := n.Annotations[annotation.AnnotationKey]; annotated && !ok {
		return math.MaxInt32
	}

	return state.EquivalenceGroups[group].AttemptCount
}

// scenarioNode creates a Node with a new name, and deletes it, its NodeHealth object and its maintenance CRs when the
// test ends. The package TestMain also runs a fault-remediation of database mode on the same API server, so each
// scenario uses new nodes. The Node has a label, as each Node of a cluster has, because the state label writes of
// commons need a label map.
func scenarioNode(t *testing.T, prefix string) string {
	t.Helper()

	node := testutils.GenerateTestNodeName(prefix)
	createTestNode(t.Context(), node, nil, map[string]string{"kubernetes.io/os": "linux"})

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), scenarioTimeout)
		defer cancel()

		err := testClient.CoreV1().Nodes().Delete(ctx, node, metav1.DeleteOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			t.Errorf("delete node %s: %v", node, err)
		}

		// envtest runs no garbage collector, so the dependents of the Node stay.
		err = testDynamic.Resource(scenarioNodeHealths).Delete(ctx, node, metav1.DeleteOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			t.Errorf("delete the NodeHealth object of node %s: %v", node, err)
		}

		for _, gvr := range []schema.GroupVersionResource{rebootNodeGVR, scenarioGPUResets} {
			requests, err := scenarioRequests(gvr)
			if err != nil {
				t.Errorf("list the maintenance CRs of node %s: %v", node, err)

				continue
			}

			for _, name := range requests[node] {
				err := testDynamic.Resource(gvr).Delete(ctx, name, metav1.DeleteOptions{})
				if err != nil && !apierrors.IsNotFound(err) {
					t.Errorf("delete the maintenance CR %s: %v", name, err)
				}
			}
		}
	})

	return node
}

// scenarioRecreateNode deletes the Node node and creates it again, so the Node gets a new UID. envtest runs no garbage
// collector, so the NodeHealth object of the earlier Node stays, as it does in a cluster until the collector runs.
func scenarioRecreateNode(t *testing.T, node string) {
	t.Helper()

	require.NoError(t, scenarioReplaceNode(t.Context(), node), "replace node %s", node)
}

// scenarioReplaceNode is scenarioRecreateNode with no testing.T, so a hook in an API call of fault-remediation can call
// it. The new Node has only the label of scenarioNode, as a new Node of a cluster has no state of NVSentinel.
func scenarioReplaceNode(ctx context.Context, node string) error {
	ctx, cancel := context.WithTimeout(ctx, scenarioTimeout)
	defer cancel()

	if err := testClient.CoreV1().Nodes().Delete(ctx, node, metav1.DeleteOptions{}); err != nil {
		return fmt.Errorf("delete the Node: %w", err)
	}

	err := wait.PollUntilContextCancel(ctx, scenarioTick, true, func(ctx context.Context) (bool, error) {
		_, err := testClient.CoreV1().Nodes().Get(ctx, node, metav1.GetOptions{})

		return apierrors.IsNotFound(err), nil
	})
	if err != nil {
		return fmt.Errorf("wait until the earlier Node is gone: %w", err)
	}

	_, err = testClient.CoreV1().Nodes().Create(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{
		Name: node, Labels: map[string]string{"kubernetes.io/os": "linux"},
	}}, metav1.CreateOptions{})
	if err != nil {
		return fmt.Errorf("create the new Node: %w", err)
	}

	return nil
}

// scenarioCancelIn records Cancelled in the section of fault-quarantine of node, as fault-quarantine does at an
// uncordon, and changes no Node. Then it waits until the cache of the fault-remediation under test has the cancel. It
// uses no testing.T, so a hook in an API call of fault-remediation can call it.
func scenarioCancelIn(ctx context.Context, s *remediationScenario, node string) error {
	ctx, cancel := context.WithTimeout(ctx, scenarioTimeout)
	defer cancel()

	err := wait.PollUntilContextCancel(ctx, scenarioTick, true, func(ctx context.Context) (bool, error) {
		v, err := scenarioView(ctx, s, s.fq, node)
		if err != nil || v == nil {
			return false, err
		}

		err = s.fq.RecordRelease(ctx, v, datastore.Release{Cancelled: true})
		if errors.Is(err, datastore.ErrViewChanged) {
			return false, nil
		}

		return err == nil, err
	})
	if err != nil {
		return fmt.Errorf("record the cancel: %w", err)
	}

	err = wait.PollUntilContextCancel(ctx, scenarioTick, true, func(ctx context.Context) (bool, error) {
		v, err := s.passes.NodeStore.View(ctx, node)

		return v != nil && v.Quarantine != nil && v.Quarantine.State == datastore.QuarantineStateCancelled, err
	})
	if err != nil {
		return fmt.Errorf("wait until fault-remediation reads the cancel: %w", err)
	}

	return nil
}

// scenarioClearIn writes the healthy event of fault, as the connector does when the fault clears. Then it waits until
// the cache of the fault-remediation under test has the change. It uses no testing.T, so a hook in an API call of
// fault-remediation can call it.
func scenarioClearIn(ctx context.Context, s *remediationScenario, fault *protos.HealthEvent) error {
	ctx, cancel := context.WithTimeout(ctx, scenarioTimeout)
	defer cancel()

	before, err := s.passes.NodeStore.View(ctx, fault.NodeName)
	if err != nil {
		return fmt.Errorf("read the view of node %s: %w", fault.NodeName, err)
	}

	if before == nil {
		return fmt.Errorf("node %s has no view", fault.NodeName)
	}

	_, err = k8sstore.NewWriter(s.nh, 0).ApplyHealthEvents(ctx, 1, []*protos.HealthEvent{scenarioHealthy(fault)})
	if err != nil {
		return fmt.Errorf("clear the fault of node %s: %w", fault.NodeName, err)
	}

	err = wait.PollUntilContextCancel(ctx, scenarioTick, true, func(ctx context.Context) (bool, error) {
		v, err := s.passes.NodeStore.View(ctx, fault.NodeName)

		return v == nil || v.Generation != before.Generation, err
	})
	if err != nil {
		return fmt.Errorf("wait until fault-remediation reads the clear: %w", err)
	}

	return nil
}

// scenarioRoundTripper is an http.RoundTripper from a function, for remediationOptions.Wrap.
type scenarioRoundTripper func(*http.Request) (*http.Response, error)

// RoundTrip runs the function.
func (f scenarioRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

// scenarioEventOpt changes a health event of a scenario.
type scenarioEventOpt func(*protos.HealthEvent)

// scenarioCodes are the XID error codes of the scenario faults, one for each recommended action. Two faults of one GPU
// with different actions then have different error codes, so the writer keeps them as two faults.
var scenarioCodes = map[protos.RecommendedAction]string{
	protos.RecommendedAction_RESTART_BM:      "79",
	protos.RecommendedAction_COMPONENT_RESET: "48",
	protos.RecommendedAction_NONE:            "13",
}

// scenarioFault returns a fatal XID event on the GPU of the scenarios of node, with action, as syslog-health-monitor
// sends it.
func scenarioFault(node string, action protos.RecommendedAction, opts ...scenarioEventOpt) *protos.HealthEvent {
	e := &protos.HealthEvent{
		Agent: "syslog-health-monitor", CheckName: "SysLogsXIDError", ComponentClass: "GPU", Version: 1,
		NodeName: node, IsFatal: true, ErrorCode: []string{scenarioCodes[action]}, RecommendedAction: action,
		EntitiesImpacted:   []*protos.Entity{{EntityType: scenarioGPUEntity, EntityValue: scenarioGPUUUID}},
		GeneratedTimestamp: timestamppb.Now(), ProcessingStrategy: protos.ProcessingStrategy_EXECUTE_REMEDIATION,
	}

	for _, opt := range opts {
		opt(e)
	}

	return e
}

// scenarioCode sets the error code of the event, so that the event reports another fault of the same GPU.
func scenarioCode(code string) scenarioEventOpt {
	return func(e *protos.HealthEvent) { e.ErrorCode = []string{code} }
}

// scenarioOnGPU sets the GPU of the event, so that the event reports a fault of another GPU.
func scenarioOnGPU(gpu string) scenarioEventOpt {
	return func(e *protos.HealthEvent) {
		e.EntitiesImpacted = []*protos.Entity{{EntityType: scenarioGPUEntity, EntityValue: gpu}}
	}
}

// scenarioGPU returns the UUID of GPU n, in the format that the GPUReset CRD accepts.
func scenarioGPU(n int) string {
	return fmt.Sprintf("GPU-00000000-0000-0000-0000-%012d", n)
}

// scenarioScope returns the scope of a partial drain of the GPU.
func scenarioScope(gpu string) *datastore.Entity {
	return &datastore.Entity{EntityType: scenarioGPUEntity, EntityValue: gpu}
}

// scenarioHealthy returns the healthy event that clears the fault of the unhealthy event e.
func scenarioHealthy(e *protos.HealthEvent) *protos.HealthEvent {
	healthy := proto.CloneOf(e)
	healthy.IsHealthy, healthy.IsFatal = true, false
	healthy.GeneratedTimestamp = timestamppb.Now()

	return healthy
}

// scenarioRepeat returns a repeat of the unhealthy event e with the forcePublish key, so that the platform connector
// writes it. The writer then gives the open fault a new seq.
func scenarioRepeat(e *protos.HealthEvent) *protos.HealthEvent {
	repeat := proto.CloneOf(e)
	repeat.GeneratedTimestamp = timestamppb.Now()

	if repeat.Metadata == nil {
		repeat.Metadata = map[string]string{}
	}

	repeat.Metadata[model.MetadataForcePublish] = "true"

	return repeat
}

// scenarioRequests lists the maintenance CRs of the resources gvrs, or of RebootNodes and GPUResets when gvrs is empty.
// It returns their names by the node in their spec. It uses no testing.T, so a condition function can call it.
func scenarioRequests(gvrs ...schema.GroupVersionResource) (map[string][]string, error) {
	if len(gvrs) == 0 {
		gvrs = []schema.GroupVersionResource{rebootNodeGVR, scenarioGPUResets}
	}

	ctx, cancel := context.WithTimeout(testContext, scenarioTimeout)
	defer cancel()

	names := map[string][]string{}

	for _, gvr := range gvrs {
		list, err := testDynamic.Resource(gvr).List(ctx, metav1.ListOptions{})
		if err != nil {
			return nil, fmt.Errorf("list the %s: %w", gvr.Resource, err)
		}

		for _, item := range list.Items {
			node, _, err := unstructured.NestedString(item.Object, "spec", "nodeName")
			if err != nil {
				return nil, fmt.Errorf("read the node of %s %s: %w", gvr.Resource, item.GetName(), err)
			}

			names[node] = append(names[node], item.GetName())
		}
	}

	return names, nil
}

// scenarioRequestsDiff returns "" when the maintenance CRs of gvr for node have exactly the names want, in any order,
// and else what differs. It uses no testing.T, so a condition function can call it.
func scenarioRequestsDiff(node string, gvr schema.GroupVersionResource, want ...string) string {
	requests, err := scenarioRequests(gvr)
	if err != nil {
		return err.Error()
	}

	if !slices.Equal(slices.Sorted(slices.Values(requests[node])), slices.Sorted(slices.Values(want))) {
		return fmt.Sprintf("node %s has the %s %v, want %v", node, gvr.Resource, requests[node], want)
	}

	return ""
}

// scenarioJobs lists the log-collector Jobs in each namespace, by the node in their label. It uses no testing.T, so a
// condition function can call it.
func scenarioJobs() (map[string][]batchv1.Job, error) {
	ctx, cancel := context.WithTimeout(testContext, scenarioTimeout)
	defer cancel()

	list, err := testClient.BatchV1().Jobs(metav1.NamespaceAll).List(ctx,
		metav1.ListOptions{LabelSelector: scenarioJobNodeLabel})
	if err != nil {
		return nil, fmt.Errorf("list the log-collector Jobs: %w", err)
	}

	jobs := map[string][]batchv1.Job{}
	for _, job := range list.Items {
		jobs[job.Labels[scenarioJobNodeLabel]] = append(jobs[job.Labels[scenarioJobNodeLabel]], job)
	}

	return jobs, nil
}

// scenarioWaitJobs waits until node has n log-collector Jobs, and returns them.
func scenarioWaitJobs(t *testing.T, node string, n int) []batchv1.Job {
	t.Helper()

	require.Eventually(t, func() bool {
		jobs, err := scenarioJobs()

		return err == nil && len(jobs[node]) == n
	}, scenarioTimeout, scenarioTick, "node %s must get %d log-collector Jobs", node, n)

	jobs, err := scenarioJobs()
	require.NoError(t, err)
	require.Len(t, jobs[node], n)

	return jobs[node]
}

// scenarioCompleteJobs marks each log-collector Job of node complete, as the Job controller does when the pod of the
// Job succeeds. envtest runs no Job controller. A Job that is already complete stays as it is.
func scenarioCompleteJobs(t *testing.T, node string) {
	t.Helper()

	jobs, err := scenarioJobs()
	require.NoError(t, err)
	require.NotEmpty(t, jobs[node], "node %s must have a log-collector Job", node)

	for _, job := range jobs[node] {
		if job.Status.CompletionTime != nil {
			continue
		}

		started, finished := metav1.NewTime(time.Now().Add(-time.Second)), metav1.Now()
		job.Status.StartTime, job.Status.CompletionTime, job.Status.Succeeded = &started, &finished, 1
		job.Status.Conditions = append(job.Status.Conditions,
			batchv1.JobCondition{Type: batchv1.JobSuccessCriteriaMet, Status: corev1.ConditionTrue,
				LastProbeTime: finished, LastTransitionTime: finished},
			batchv1.JobCondition{Type: batchv1.JobComplete, Status: corev1.ConditionTrue,
				LastProbeTime: finished, LastTransitionTime: finished})

		_, err := testClient.BatchV1().Jobs(job.Namespace).UpdateStatus(t.Context(), &job, metav1.UpdateOptions{})
		require.NoError(t, err, "complete the log-collector Job %s", job.Name)
	}
}

// scenarioActed returns one act of fault-remediation on nodes. An act is a remediation record, a stop, a maintenance CR
// or a log-collector Job. It returns "" when fault-remediation acted on none of the nodes. A read that fails returns
// the error, so that a require.Never cannot pass while the test cannot see the cluster. It uses no testing.T, so a
// condition function can call it.
func scenarioActed(s *remediationScenario, nodes ...string) string {
	ctx, cancel := context.WithTimeout(testContext, scenarioTimeout)
	defer cancel()

	objects := &v1alpha1.NodeHealthList{}
	if err := s.nh.List(ctx, objects); err != nil {
		return fmt.Sprintf("list the NodeHealth objects: %v", err)
	}

	requests, err := scenarioRequests()
	if err != nil {
		return err.Error()
	}

	jobs, err := scenarioJobs()
	if err != nil {
		return err.Error()
	}

	for _, object := range objects.Items {
		if section := object.Status.FaultRemediation; slices.Contains(nodes, object.Name) && section != nil &&
			len(section.Remediations)+len(section.Stopped) > 0 {
			return fmt.Sprintf("node %s has the remediation records %+v and the stops %v", object.Name,
				section.Remediations, section.Stopped)
		}
	}

	for _, node := range nodes {
		if len(requests[node]) > 0 {
			return fmt.Sprintf("node %s has the maintenance CRs %v", node, requests[node])
		}

		if len(jobs[node]) > 0 {
			return fmt.Sprintf("node %s has %d log-collector Jobs", node, len(jobs[node]))
		}
	}

	return ""
}

// scenarioNever fails the test when check returns a text within scenarioNeverWindow. The text says what
// fault-remediation did wrong. assert.Never can return while a check runs, so scenarioNever waits for that check, and
// no check starts after it returns. So check can use testing.T. A check that assert.Never did not wait for still fails
// the test when it returns a text.
//
// The read helpers of the checks end each API call within scenarioTimeout. So the wait for a running check ends, and a
// read that times out fails the check.
func scenarioNever(t *testing.T, check func() string) {
	t.Helper()

	var (
		mu    sync.Mutex
		ended bool
		found string
	)

	defer func() { // also after a failure, which ends the goroutine of the test
		mu.Lock()
		ended = true
		mu.Unlock()
	}()

	never := assert.Never(t, func() bool {
		mu.Lock()
		defer mu.Unlock()

		if !ended {
			found = check()
		}

		return found != ""
	}, scenarioNeverWindow, scenarioTick)

	mu.Lock()
	ended = true
	what := found
	mu.Unlock()

	if !never || what != "" {
		require.FailNow(t, "fault-remediation did what it must not do", what)
	}
}

// scenarioWaitPass waits until a pass of fault-remediation reads the NodeHealth object of each node, and until that
// pass ends. The pass must read the version that the API server has when the wait for the node starts, or a later
// version. A require.Never scenario calls it after its input. So the check cannot pass while the pass for the input has
// not run.
func scenarioWaitPass(t *testing.T, s *remediationScenario, nodes ...string) {
	t.Helper()

	passes := s.passes
	read := func(node string) {
		version := scenarioObject(t, s, node).ResourceVersion

		require.Eventually(t, func() bool { return passes.read(node, version) }, scenarioTimeout, scenarioTick,
			"a pass of fault-remediation must read version %s of the NodeHealth object of node %s", version, node)
	}

	for _, node := range nodes {
		read(node)
	}

	// One worker runs the passes one at a time, and each pass reads its view first. So the pass that reads a new
	// control node starts after each pass that the waits above saw ends.
	control := scenarioNode(t, "fr-control")
	s.apply(t, scenarioFault(control, protos.RecommendedAction_NONE))
	read(control)
}
