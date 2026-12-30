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

package reconciler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/workqueue"

	annotationutil "github.com/nvidia/nvsentinel/commons/pkg/annotation"
	cordonlabels "github.com/nvidia/nvsentinel/commons/pkg/labels"
	"github.com/nvidia/nvsentinel/commons/pkg/nodeloop"
	"github.com/nvidia/nvsentinel/commons/pkg/server"
	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/commons/pkg/tracing"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/breaker"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/coldstart"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/config"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/evaluator"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/eventwatcher"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/healthEventsAnnotation"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/informer"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/metrics"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/validation"
	"github.com/nvidia/nvsentinel/store-client/pkg/client"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

const (
	EventProcessingStatusSkipped         = "skipped"
	EventProcessingStatusHalted          = "halted"
	EventProcessingStatusPartialRecovery = "partial_recovery"
)

type ReconcilerConfig struct {
	TomlConfig            config.TomlConfig
	DryRun                bool
	CircuitBreakerEnabled bool
	DataStoreConfig       *datastore.DataStoreConfig
	TokenConfig           client.TokenConfig
	DatabasePipeline      any
}

type rulesetsConfig struct {
	TaintConfigMap     map[string]*config.Taint
	LabelConfigMap     map[string]*config.Label
	CordonConfigMap    map[string]bool
	RuleSetPriorityMap map[string]int
	RuleSetOrderMap    map[string]int
}

// keyValTaint represents a taint key-value pair used for deduplication and priority tracking
type keyValTaint struct {
	Key   string
	Value string
}

// keyEffectTaint identifies a node taint the way the API server does: a node holds at most one taint per key and
// effect.
type keyEffectTaint struct {
	Key    string
	Effect string
}

type selectedLabel struct {
	Value    string
	Priority int
	Order    int
}

type Reconciler struct {
	config                    ReconcilerConfig
	k8sClient                 *informer.FaultQuarantineClient
	lastProcessedObjectID     atomic.Value
	cb                        breaker.CircuitBreaker
	eventWatcher              eventwatcher.EventWatcherInterface
	taintInitKeys             []keyValTaint // Pre-computed taint keys for map initialization
	taintUpdateMu             sync.Mutex    // Protects taint priority updates
	labelUpdateMu             sync.Mutex    // Protects label priority updates
	resetResumeTokenForCreate func(
		context.Context, client.DatabaseClient, client.TokenConfig, func() error,
	) (client.ResumeControlDecision, error)
	setColdStartCutoff func(context.Context, string, time.Time) error
	// validationClient is nil when validation.enabled is false or no validation.ruleSets are configured
	validationClient *validation.ValidationClient

	// Label keys
	cordonedByLabelKey        string
	cordonedReasonLabelKey    string
	cordonedTimestampLabelKey string

	uncordonedByLabelKey        string
	uncordonedReasonLabelKey    string
	uncordonedTimestampLabelKey string
	readinessChecker            *server.DatastoreReadinessChecker

	// cancelQueue holds the nodes whose quarantine was ended by hand and still has to be
	// cancelled in the datastore and cleaned (cancel_retry.go).
	cancelQueue workqueue.TypedRateLimitingInterface[string]
	// Database mode only: retry staged native validation requests independently of the event stream.
	handoffQueue workqueue.TypedRateLimitingInterface[handoffRetry]
	handoffLocks sync.Map
	// sessionEndLocks has one lock per node, because the worker of cancelQueue and the event
	// path can both handle the same node.
	sessionEndLocks sync.Map
	// pendingCancels tracks the queued nodes that aren't finished yet.
	pendingCancels pendingCancellations

	// lastCountedCordon is the time of the last node update of this start that applied a cordon which the circuit
	// breaker counted, in Unix nanoseconds. It is zero until there is one.
	lastCountedCordon atomic.Int64
	// failedCordon is the cordon that the circuit breaker counted for a health event whose node update has not worked
	// yet. It is nil when there is none.
	failedCordon atomic.Pointer[countedCordon]

	// Kubernetes mode (ADR-067, nodestore_loop.go). All four are zero with a database.
	nodeStore    datastore.NodeStore
	loop         *nodeloop.Loop
	ruleSetEvals []evaluator.RuleSetEvaluatorIface
	rulesets     rulesetsConfig
}

var (
	// Compile regex once at package initialization for efficiency
	labelValueRegex = regexp.MustCompile(`[^a-zA-Z0-9_.-]`)

	// Sentinel errors for better error handling
	errNoQuarantineAnnotation = fmt.Errorf("no quarantine annotation")
	errUnconfirmedHandoff     = errors.New("unconfirmed validation handoff")
	// errQuarantinedNodeNotUpdated marks an event on an already-quarantined node whose node update did not happen.
	errQuarantinedNodeNotUpdated = errors.New("quarantined node was not updated")

	manualUnquarantineAnnotationKeys = []string{
		common.QuarantineHealthEventAppliedTaintsAnnotationKey,
		common.QuarantineHealthEventAnnotationKey,
		common.QuarantineHealthEventIsCordonedAnnotationKey,
		common.QuarantineHealthEventCordonPreExistingAnnotationKey,
		common.QuarantineValidationHealthEventAnnotationKey,
		common.QuarantineHealthEventDryRunAnnotationKey,
	}
)

func NewReconciler(
	cfg ReconcilerConfig,
	k8sClient *informer.FaultQuarantineClient,
	circuitBreaker breaker.CircuitBreaker,
) *Reconciler {
	r := &Reconciler{
		config:                    cfg,
		k8sClient:                 k8sClient,
		cb:                        circuitBreaker,
		resetResumeTokenForCreate: client.ResetResumeTokenForCreate,
		setColdStartCutoff:        client.SetColdStartCutoff,
		cancelQueue:               newRetryQueue[string](),
	}

	return r
}

func (r *Reconciler) SetLabelKeys(labelKeyPrefix string) {
	r.cordonedByLabelKey = cordonlabels.Key(labelKeyPrefix, cordonlabels.CordonedBySuffix)
	r.cordonedReasonLabelKey = cordonlabels.Key(labelKeyPrefix, cordonlabels.CordonedReasonSuffix)
	r.cordonedTimestampLabelKey = cordonlabels.Key(labelKeyPrefix, cordonlabels.CordonedTimestampSuffix)

	r.uncordonedByLabelKey = cordonlabels.Key(labelKeyPrefix, cordonlabels.UncordonedBySuffix)
	r.uncordonedReasonLabelKey = cordonlabels.Key(labelKeyPrefix, cordonlabels.UncordonedReasonSuffix)
	r.uncordonedTimestampLabelKey = cordonlabels.Key(labelKeyPrefix, cordonlabels.UncordonedTimestampSuffix)
}

func (r *Reconciler) StoreLastProcessedObjectID(objID string) {
	r.lastProcessedObjectID.Store(objID)
}

func (r *Reconciler) LoadLastProcessedObjectID() (string, bool) {
	lastObjID := r.lastProcessedObjectID.Load()
	if lastObjID == nil {
		return "", false
	}

	objID, ok := lastObjID.(string)

	return objID, ok
}

func (r *Reconciler) SetEventWatcher(eventWatcher eventwatcher.EventWatcherInterface) {
	r.eventWatcher = eventWatcher
}

// SetReadinessChecker configures the datastore readiness checker.
func (r *Reconciler) SetReadinessChecker(checker *server.DatastoreReadinessChecker) {
	r.readinessChecker = checker
}

func (r *Reconciler) Start(ctx context.Context) error {
	ds, err := datastore.NewDataStore(ctx, *r.config.DataStoreConfig)
	if err != nil {
		return fmt.Errorf("failed to create datastore: %w", err)
	}
	defer ds.Close(ctx)

	if ds.Provider() == datastore.ProviderKubernetes {
		return r.runNodeStoreLoop(ctx, ds)
	}

	return r.runDatabaseLoop(ctx, ds)
}

// runDatabaseLoop runs fault-quarantine with a database: it handles each health event of the change stream.
func (r *Reconciler) runDatabaseLoop(ctx context.Context, ds datastore.DataStore) error {
	// Get database client and change stream watcher from datastore
	datastoreAdapter, ok := ds.(interface {
		GetDatabaseClient() client.DatabaseClient
		CreateChangeStreamWatcher(
			ctx context.Context, clientName string, pipeline any,
		) (datastore.ChangeStreamWatcher, error)
	})
	if !ok {
		return fmt.Errorf("datastore does not support required operations (GetDatabaseClient and CreateChangeStreamWatcher)")
	}

	databaseClient := datastoreAdapter.GetDatabaseClient()

	// Handle circuit breaker cursor mode BEFORE creating change stream watcher
	// This ensures resume token is deleted (if cursor=CREATE) before the stream opens
	// Note: We don't check if tripped here because that requires the node informer to be synced
	startFreshFromBreaker, err := r.handleCircuitBreakerCursorMode(ctx, databaseClient)
	if err != nil {
		return fmt.Errorf("failed to handle circuit breaker cursor mode: %w", err)
	}

	oldWatcher, resumeControlDecision, err := r.setupChangeStreamWatcher(ctx, datastoreAdapter)
	if err != nil {
		return err
	}

	if r.readinessChecker != nil {
		r.readinessChecker.SetWatcher(oldWatcher)
	}

	// Create event watcher with the new signature
	eventWatcher := eventwatcher.NewEventWatcher(
		oldWatcher,
		databaseClient,
		time.Second*30, // 30 second metric update interval
		r,              // Reconciler implements LastProcessedObjectIDStore interface
	)
	eventWatcher.SetHealthEventStore(ds.HealthEventStore(), ds.Provider())

	if window, ok := r.breakerWindow(); ok {
		eventWatcher.SetLiveEventRetryWindow(window)
	}

	r.eventWatcher = eventWatcher

	r.SetupNodeInformerCallbacks()

	slog.InfoContext(ctx, "Starting node informer")

	go func() {
		if err := r.k8sClient.NodeInformer.Run(ctx.Done()); err != nil {
			slog.ErrorContext(ctx, "Node informer failed", "error", err)
		}
	}()

	// Wait for the informer cache to sync before proceeding
	if !r.k8sClient.NodeInformer.WaitForSync(ctx) {
		return fmt.Errorf("failed to sync NodeInformer cache")
	}

	slog.InfoContext(ctx, "Node informer started and synced")

	ruleSetEvals, rulesetsConfig, err := r.prepareEventProcessing(ctx, ds)
	if err != nil {
		return err
	}

	// The informer's stale-state check has already queued the nodes that were uncordoned while
	// FQ was down, or whose cancel wasn't written before the restart. The worker starts here
	// because the node cleanup needs the label keys set above.
	go r.runCancelQueue(ctx)

	r.eventWatcher.SetProcessEventCallback(
		func(ctx context.Context, event *model.HealthEventWithStatus) (*model.Status, error) {
			return r.ProcessEvent(ctx, event, ruleSetEvals, rulesetsConfig)
		},
	)

	r.eventWatcher.SetFetchDocIDsFn(r.sourceDocIDsFromAnnotation)

	r.configureColdStart(
		ctx,
		startFreshFromBreaker,
		resumeControlDecision.StartFresh,
		resumeControlDecision.ColdStartCutoff,
		ds.HealthEventStore(),
	)

	if err := r.watchWithHandoffRetries(ctx, eventWatcher); err != nil {
		return fmt.Errorf("event watcher failed: %w", err)
	}

	slog.InfoContext(ctx, "Event watcher stopped, exiting fault-quarantine reconciler.")

	return nil
}

func (r *Reconciler) prepareEventProcessing(ctx context.Context,
	ds datastore.DataStore) ([]evaluator.RuleSetEvaluatorIface, rulesetsConfig, error) {
	ruleSetEvals, err := r.initializeRuleSetEvaluators()
	if err != nil {
		return nil, rulesetsConfig{}, fmt.Errorf("failed to initialize rule set evaluators: %w", err)
	}

	validationClient, err := r.newValidationClient(ds)
	if err != nil {
		return nil, rulesetsConfig{}, fmt.Errorf("failed to initialize validation client: %w", err)
	}

	r.validationClient = validationClient

	r.setupLabelKeys()

	cfg := r.buildRulesetsConfig()

	r.precomputeTaintInitKeys(ctx, ruleSetEvals, cfg)

	r.initializeQuarantineMetrics(ctx)

	return ruleSetEvals, cfg, nil
}

// newValidationClient returns the ADR-049 validation client. In Kubernetes mode, a full drain is a Succeeded drain
// record of the session with no scope (ADR-067). With a database, it is the drain history of the events, as today.
func (r *Reconciler) newValidationClient(ds datastore.DataStore) (*validation.ValidationClient, error) {
	if ds.Provider() == datastore.ProviderKubernetes {
		return validation.NewValidationClientWithDrainCheck(r.config.TomlConfig, r.k8sClient, r.fullyDrainedInSession)
	}

	return validation.NewValidationClient(r.config.TomlConfig, r.k8sClient, ds.HealthEventStore())
}

func (r *Reconciler) configureColdStart(
	ctx context.Context,
	startFreshFromBreaker bool,
	startFreshFromResumeControl bool,
	coldStartAfter time.Time,
	healthEventStore datastore.HealthEventStore,
) {
	if startFreshFromBreaker || startFreshFromResumeControl {
		slog.InfoContext(ctx, "Skipping cold start because CREATE cursor mode was consumed")

		return
	}

	effectiveColdStartAfter := coldStartAfter

	seedColdStartCutoff := effectiveColdStartAfter.IsZero()
	if seedColdStartCutoff {
		// Capture a real lower watermark before the live watcher opens. This bounds
		// the first-upgrade scan without collapsing it to the later upper boundary.
		effectiveColdStartAfter = time.Now().UTC()
	}

	recoverEvents := func(ctx context.Context) error {
		coldStartUntil := time.Now().UTC()

		completed, err := coldstart.Handle(ctx, coldstart.Dependencies{
			HealthEventStore:   healthEventStore,
			EventProcessor:     r.eventWatcher,
			ColdStartAfterTime: effectiveColdStartAfter,
			ColdStartUntilTime: coldStartUntil,
		})
		if err != nil {
			return err
		}

		if !seedColdStartCutoff {
			return nil
		}

		cutoff := coldStartUntil
		if !completed {
			// The breaker refused an event, so the scan stopped before its
			// upper bound: persist the window's lower bound instead, or the
			// next startup starts above events this scan never finished.
			// Skipping the save would not fix it - the next startup would
			// seed a new lower bound at its own startup time. Events that
			// did complete re-scan cheaply: they carry terminal decisions
			// the scan skips.
			cutoff = effectiveColdStartAfter

			slog.InfoContext(ctx, "Cold-start seed scan stopped early; persisting the window's lower bound as the cutoff")
		}

		if err := r.setColdStartCutoff(ctx, r.config.TokenConfig.ClientName, cutoff); err != nil {
			return fmt.Errorf("failed to persist initial fault-quarantine cold-start cutoff: %w", err)
		}

		return nil
	}

	r.eventWatcher.SetColdStartCallback(func(ctx context.Context) error {
		err := recoverEvents(ctx)
		if err != nil {
			r.waitOutBreakerWindow(ctx)
		}

		return err
	})
}

// waitOutBreakerWindow waits until the window of the circuit breaker has passed since the last cordon that a node got
// in this start and that the breaker counted (noteAppliedCordon). A start that fails stops after it, and the next
// start has an empty window. So the stop drops no such cordon that the breaker still counts, as for the stop after a
// live health event (breakerWindow). Without the wait, each start cordons into an empty window, and the breaker never
// counts the cordons of two starts together.
//
// It returns at once when no node got such a cordon in this start, which includes dry run, a disabled breaker and a
// start whose only cordon failed, and when fault-quarantine shuts down.
func (r *Reconciler) waitOutBreakerWindow(ctx context.Context) {
	last := r.lastCountedCordon.Load()
	if last == 0 {
		return
	}

	window, ok := r.breakerWindow()
	if !ok {
		return
	}

	wait := time.Until(time.Unix(0, last).Add(window))
	if wait <= 0 {
		return
	}

	slog.WarnContext(ctx, "Startup failed after it cordoned a node; waiting for the circuit breaker window before "+
		"the stop", "wait", wait)

	timer := time.NewTimer(wait)
	defer timer.Stop()

	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

// setupChangeStreamWatcher creates and unwraps the change stream watcher
func (r *Reconciler) setupChangeStreamWatcher(
	ctx context.Context,
	datastoreAdapter interface {
		CreateChangeStreamWatcher(ctx context.Context, clientName string, pipeline any) (
			datastore.ChangeStreamWatcher, error)
	},
) (client.ChangeStreamWatcher, client.ResumeControlDecision, error) {
	changeStreamWatcher, err := datastoreAdapter.CreateChangeStreamWatcher(
		ctx, "fault-quarantine", r.config.DatabasePipeline)
	if err != nil {
		return nil, client.ResumeControlDecision{}, fmt.Errorf("failed to create change stream watcher: %w", err)
	}

	var resumeControlDecision client.ResumeControlDecision

	type resumeControlDecisionProvider interface {
		ResumeControlDecision() client.ResumeControlDecision
	}

	if provider, ok := changeStreamWatcher.(resumeControlDecisionProvider); ok {
		resumeControlDecision = provider.ResumeControlDecision()
	}

	// Unwrap to get client.ChangeStreamWatcher for EventWatcher compatibility
	type unwrapper interface {
		Unwrap() client.ChangeStreamWatcher
	}

	unwrapable, ok := changeStreamWatcher.(unwrapper)
	if !ok {
		return nil, client.ResumeControlDecision{}, fmt.Errorf(
			"watcher does not support unwrapping to client.ChangeStreamWatcher")
	}

	return unwrapable.Unwrap(), resumeControlDecision, nil
}

// setupNodeInformerCallbacks configures callbacks on the already-created node informer
func (r *Reconciler) SetupNodeInformerCallbacks() {
	r.k8sClient.NodeInformer.SetOnQuarantinedNodeDeletedCallback(func(nodeName string) {
		metrics.CurrentQuarantinedNodes.WithLabelValues(nodeName).Set(0)
		slog.Info("Set currentQuarantinedNodes to 0 for deleted quarantined node", "node", nodeName)
	})

	r.k8sClient.NodeInformer.SetOnLastManagedNodeDeletedCallback(func() {
		if r.breakerActive() {
			r.forgetDeletedNodes()
		}
	})

	r.k8sClient.NodeInformer.SetOnManualUncordonCallback(r.queueManualUncordon)
	r.k8sClient.NodeInformer.SetOnManualUntaintCallback(r.queueManualUntaint)
}

// forgetDeletedNodes removes the cordons of deleted nodes from the circuit breaker window once
// no GPU nodes remain, so the GPU nodes that come back start with a full budget. While any GPU
// node remains, deleted nodes keep counting, so nodes that are replaced after quarantine still
// count toward the breaker.
func (r *Reconciler) forgetDeletedNodes() {
	if err := r.cb.ForgetDeletedNodes(context.Background()); err != nil {
		slog.Warn("Keeping deleted nodes' cordons in the circuit breaker window", "error", err)

		return
	}

	slog.Info("Removed deleted nodes' cordons from the circuit breaker window: no GPU nodes remain")
}

// initializeRuleSetEvaluators initializes all rule set evaluators from config
func (r *Reconciler) initializeRuleSetEvaluators() ([]evaluator.RuleSetEvaluatorIface, error) {
	ruleSetMetas := make([]config.RuleSetMeta, len(r.config.TomlConfig.RuleSets))
	for i, ruleSet := range r.config.TomlConfig.RuleSets {
		ruleSetMetas[i] = ruleSet.RuleSetMeta
	}

	ruleSetEvals, err := evaluator.InitializeRuleSetEvaluators(ruleSetMetas, r.k8sClient.NodeInformer)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize all rule set evaluators: %w", err)
	}

	return ruleSetEvals, nil
}

// setupLabelKeys configures label keys for cordon/uncordon tracking
func (r *Reconciler) setupLabelKeys() {
	r.SetLabelKeys(r.config.TomlConfig.LabelPrefix)
	r.k8sClient.SetLabelKeys(r.cordonedReasonLabelKey, r.uncordonedReasonLabelKey)
}

// buildRulesetsConfig builds the rulesets configuration maps from TOML config
func (r *Reconciler) buildRulesetsConfig() rulesetsConfig {
	taintConfigMap := make(map[string]*config.Taint)
	labelConfigMap := make(map[string]*config.Label)
	cordonConfigMap := make(map[string]bool)
	ruleSetPriorityMap := make(map[string]int)
	ruleSetOrderMap := make(map[string]int)

	for order, ruleSet := range r.config.TomlConfig.RuleSets {
		ruleSetOrderMap[ruleSet.Name] = order
		if ruleSet.Taint.Key != "" {
			taintConfigMap[ruleSet.Name] = &ruleSet.Taint
		}

		if ruleSet.Label.Key != "" {
			labelConfigMap[ruleSet.Name] = &ruleSet.Label
		}

		if ruleSet.Cordon.ShouldCordon {
			cordonConfigMap[ruleSet.Name] = true
		}

		if ruleSet.Priority > 0 {
			ruleSetPriorityMap[ruleSet.Name] = ruleSet.Priority
		}
	}

	return rulesetsConfig{
		TaintConfigMap:     taintConfigMap,
		LabelConfigMap:     labelConfigMap,
		CordonConfigMap:    cordonConfigMap,
		RuleSetPriorityMap: ruleSetPriorityMap,
		RuleSetOrderMap:    ruleSetOrderMap,
	}
}

// precomputeTaintInitKeys pre-computes taint keys from rulesets for efficient map initialization
func (r *Reconciler) precomputeTaintInitKeys(
	ctx context.Context,
	ruleSetEvals []evaluator.RuleSetEvaluatorIface,
	rulesetsConfig rulesetsConfig,
) {
	r.taintInitKeys = make([]keyValTaint, 0, len(ruleSetEvals))

	for _, eval := range ruleSetEvals {
		taintConfig := rulesetsConfig.TaintConfigMap[eval.GetName()]
		if taintConfig != nil {
			keyVal := keyValTaint{
				Key:   taintConfig.Key,
				Value: taintConfig.Value,
			}
			r.taintInitKeys = append(r.taintInitKeys, keyVal)
		}
	}

	slog.InfoContext(ctx, "Pre-computed taint initialization keys", "count", len(r.taintInitKeys))
}

// initializeQuarantineMetrics initializes metrics for already quarantined nodes
func (r *Reconciler) initializeQuarantineMetrics(ctx context.Context) {
	totalNodes, quarantinedNodesMap, err := r.k8sClient.NodeInformer.GetNodeCounts()
	if err != nil {
		slog.ErrorContext(ctx, "Failed to get initial node counts", "error", err)
		return
	}

	for nodeName := range quarantinedNodesMap {
		metrics.CurrentQuarantinedNodes.WithLabelValues(nodeName).Set(1)
	}

	slog.InfoContext(ctx, "Initial state", "totalNodes", totalNodes, "quarantinedNodes", len(quarantinedNodesMap),
		"quarantinedNodesMap", quarantinedNodesMap)
}

func (r *Reconciler) handleCircuitBreakerCursorMode(
	ctx context.Context,
	dbClient client.DatabaseClient,
) (bool, error) {
	if !r.breakerActive() {
		return false, nil
	}

	cursorMode, err := r.cb.GetCursorMode(ctx)
	if err != nil {
		slog.ErrorContext(ctx, "Failed to read cursor mode, defaulting to RESUME", "error", err)
		return false, fmt.Errorf("failed to read cursor mode: %w", err)
	}

	if cursorMode == breaker.CursorModeCreate {
		slog.InfoContext(ctx, "Circuit breaker cursor is CREATE, deleting resume token to skip accumulated events")

		_, err := r.resetResumeTokenForCreate(ctx, dbClient, r.config.TokenConfig, func() error {
			return r.cb.SetCursorMode(ctx, breaker.CursorModeResume)
		})
		if err != nil {
			slog.ErrorContext(ctx, "Failed to consume circuit breaker CREATE cursor", "error", err)
			return false, fmt.Errorf("failed to consume circuit breaker CREATE cursor: %w", err)
		}

		slog.InfoContext(ctx, "Resume token deleted, will start from latest events")
	} else {
		slog.InfoContext(ctx, "Circuit breaker cursor is RESUME, will process accumulated events")
	}

	return cursorMode == breaker.CursorModeCreate, nil
}

// ProcessEvent processes a single health event
func (r *Reconciler) ProcessEvent(
	ctx context.Context,
	event *model.HealthEventWithStatus,
	ruleSetEvals []evaluator.RuleSetEvaluatorIface,
	rulesetsConfig rulesetsConfig,
) (*model.Status, error) {
	span := tracing.SpanFromContext(ctx)

	if shouldHalt, err := r.checkCircuitBreakerAndHaltWithout(ctx, r.cordonOfFailedTry(event)); shouldHalt {
		span.SetAttributes(attribute.String("fault_quarantine.event.processing_status", EventProcessingStatusHalted))

		return nil, err
	}

	slog.DebugContext(ctx, "Processing event", "checkName", event.HealthEvent.CheckName)

	if r.handoffQueue != nil {
		unlock := r.lockHandoff(event.HealthEvent.NodeName)
		defer unlock()
	}

	isNodeQuarantined, err := r.handleEvent(ctx, event, ruleSetEvals, rulesetsConfig)

	if isNodeQuarantined == nil {
		slog.DebugContext(ctx, "Skipped processing event for node, no status update needed",
			"node", event.HealthEvent.NodeName)
		span.SetAttributes(
			attribute.String("fault_quarantine.event.processing_status", EventProcessingStatusSkipped),
			attribute.String("fault_quarantine.skip.reason", "No status update needed"),
		)
	} else if *isNodeQuarantined == model.Quarantined ||
		*isNodeQuarantined == model.UnQuarantined ||
		*isNodeQuarantined == model.AlreadyQuarantined {
		metrics.TotalEventsSuccessfullyProcessed.Inc()

		processingStatus := string(*isNodeQuarantined)
		// A healthy event that leaves the node quarantined is a partial recovery. It is
		// propagated as AlreadyQuarantined, so surface the more specific status on the span
		// instead of the generic wire value.
		if *isNodeQuarantined == model.AlreadyQuarantined && event.HealthEvent.IsHealthy {
			processingStatus = EventProcessingStatusPartialRecovery
		}

		span.SetAttributes(
			attribute.String("fault_quarantine.event.processing_status", processingStatus),
		)
	}

	return isNodeQuarantined, err
}

// checkCircuitBreakerAndHalt checks if circuit breaker is tripped and returns true if processing should halt
func (r *Reconciler) checkCircuitBreakerAndHalt(ctx context.Context) (bool, error) {
	return r.checkCircuitBreakerAndHaltWithout(ctx, "")
}

// checkCircuitBreakerAndHaltWithout is checkCircuitBreakerAndHalt for a health event that is tried again. The breaker
// leaves out the cordon that it counted for failedCordonNode in the try that failed (cordonOfFailedTry). An empty
// failedCordonNode leaves out nothing.
func (r *Reconciler) checkCircuitBreakerAndHaltWithout(ctx context.Context, failedCordonNode string) (bool, error) {
	span := tracing.SpanFromContext(ctx)

	if !r.breakerActive() {
		return false, nil
	}

	tripped, err := r.cb.IsTrippedWithout(ctx, failedCordonNode)
	if err != nil {
		slog.ErrorContext(ctx, "Error checking if circuit breaker is tripped", "error", err)
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("fault_quarantine.error.type", "check_circuit_breaker_state_error"),
			attribute.String("fault_quarantine.error.message", err.Error()),
		)

		if coldstart.IsRecoveryContext(ctx) {
			return true, fmt.Errorf("check circuit breaker state: %w", err)
		}

		<-ctx.Done()

		return true, nil
	}

	if tripped {
		slog.ErrorContext(ctx, "Circuit breaker TRIPPED. Halting event processing until the breaker is reset; "+
			"restarting alone has no effect - reset procedure: docs/runbooks/circuit-breaker.md.")

		span.SetAttributes(
			attribute.String("fault_quarantine.circuit_breaker.state", "tripped"),
			attribute.Bool("fault_quarantine.circuit_breaker.tripped", true),
		)

		if coldstart.IsRecoveryContext(ctx) {
			return true, coldstart.ErrBreakerRefused
		}

		<-ctx.Done()

		return true, nil
	}

	return false, nil
}

func (r *Reconciler) handleEvent(
	ctx context.Context,
	event *model.HealthEventWithStatus,
	ruleSetEvals []evaluator.RuleSetEvaluatorIface,
	rulesetsConfig rulesetsConfig,
) (*model.Status, error) {
	ctx, span := tracing.StartSpan(ctx, "fault_quarantine.handle_event")
	defer span.End()

	// Finish a cancel that's still owed on this node first. Otherwise the event would join the
	// old quarantine and be cancelled with it.
	if err := r.endSessionBeforeEvent(ctx, event.HealthEvent, ruleSetEvals); err != nil {
		slog.ErrorContext(ctx, "Failed to finish the pending cancellation of the node",
			"node", event.HealthEvent.NodeName, "error", err)

		return nil, err
	}

	annotations, quarantineAnnotationExists, err := r.hasExistingQuarantine(ctx, event.HealthEvent.NodeName)
	if err != nil {
		slog.ErrorContext(ctx, "Failed to determine existing node quarantine",
			"node", event.HealthEvent.NodeName, "error", err)

		return nil, err
	}

	if quarantineAnnotationExists {
		slog.DebugContext(ctx, "Node already has active quarantine annotation, skipping fresh quarantine",
			"node", event.HealthEvent.NodeName,
			"checkName", event.HealthEvent.CheckName)

		return r.handleAlreadyQuarantinedNode(ctx, event.HealthEvent, ruleSetEvals, rulesetsConfig)
	}

	// For healthy events, if there's no existing quarantine annotation,
	// skip processing as there's no transition from unhealthy to healthy
	if event.HealthEvent.IsHealthy {
		slog.DebugContext(ctx, "Skipping healthy event for node as there's no existing quarantine annotation",
			"node", event.HealthEvent.NodeName, "event", event.HealthEvent)
		span.SetAttributes(
			attribute.String("fault_quarantine.event.processing_status", EventProcessingStatusSkipped),
			attribute.String("fault_quarantine.skip.reason", "No existing quarantine annotation found for node"),
		)

		return nil, nil
	}

	actions, evaluationErr := r.evaluateSessionActions(ctx, event.HealthEvent, ruleSetEvals, rulesetsConfig)
	if shouldDeferRecoveryActions(ctx, evaluationErr) {
		// Rule evaluation has no Kubernetes side effects. During recovery, wait
		// until every transient evaluation succeeds before applying any collected
		// actions, so the retry stays on the fresh-node path and cannot lose an
		// action after a partial quarantine.
		return nil, evaluationErr
	}

	node, err := r.getNode(ctx, event.HealthEvent.NodeName)
	if err != nil {
		slog.ErrorContext(ctx, "Failed to get node", "node", event.HealthEvent.NodeName, "error", err)
		metrics.ProcessingErrors.WithLabelValues("get_node_error").Inc()
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("fault_quarantine.error.type", "get_node_error"),
			attribute.String("fault_quarantine.error.message", err.Error()),
		)

		return nil, errors.Join(evaluationErr, err)
	}

	start, isNodeQuarantined := r.buildQuarantineStart(ctx, node, actions)

	// Dry run skips the same events as a live run, so it records only quarantines that would happen.
	if !isNodeQuarantined {
		span.SetAttributes(
			attribute.String("fault_quarantine.event.processing_status", EventProcessingStatusSkipped),
			attribute.String("fault_quarantine.skip.reason", "No quarantine actions required"),
		)

		return nil, evaluationErr
	}

	status, quarantineErr := r.applyQuarantine(ctx, event, annotations, start)

	return status, errors.Join(evaluationErr, quarantineErr)
}

// buildQuarantineStart returns the update that starts a quarantine on node for the actions of an event, and whether
// the actions quarantine the node. It does not change node or actions.
func (r *Reconciler) buildQuarantineStart(
	ctx context.Context,
	node *corev1.Node,
	actions sessionActionUpdate,
) (sessionActionUpdate, bool) {
	// Decide whether the rules quarantine the node before reconciling taints with the node's own taints, so
	// a fault whose only action is a taint the node already carries still starts a session and gets the
	// quarantined status. reconcileTaintsWithNode then drops such a taint so applyTaints does not overwrite
	// the operator's own taint and removeTaints does not delete it at unquarantine.
	isNodeQuarantined := len(actions.taints) > 0 || len(actions.appliedLabels) > 0 || actions.cordon

	start := sessionActionUpdate{
		taints:        reconcileTaintsWithNode(ctx, node, actions.taints),
		cordon:        actions.cordon,
		labels:        make(map[string]string, len(actions.labels)),
		appliedLabels: actions.appliedLabels,
	}
	maps.Copy(start.labels, actions.labels)

	start.annotations = r.prepareAnnotations(
		ctx, node, start.taints, start.appliedLabels, start.labels, start.cordon, isNodeQuarantined,
	)

	return start, isNodeQuarantined
}

func shouldDeferRecoveryActions(ctx context.Context, err error) bool {
	return coldstart.IsRecoveryContext(ctx) && err != nil && !coldstart.IsPermanentError(err)
}

// permanentIfRefused marks the error of a failed node update as permanent when the API server or an admission webhook
// refused the content of the update. That is a 422, 400 or 403, as isRefusedContent tells it in Kubernetes mode. A
// retry or a replay of the health event sends the same update and is refused the same way, so the event is not tried
// again.
func permanentIfRefused(err error) error {
	if isRefusedContent(err) {
		return coldstart.PermanentError(err)
	}

	return err
}

func recoveryEffectFilter(ctx context.Context) func(healthEventsAnnotation.HealthEventKey) bool {
	return func(key healthEventsAnnotation.HealthEventKey) bool {
		return coldstart.ShouldRecoverEffect(
			ctx, key.EntityType, key.EntityValue, key.ErrorCode)
	}
}

func (r *Reconciler) hasExistingQuarantine(
	ctx context.Context,
	nodeName string,
) (map[string]string, bool, error) {
	annotations, err := r.getNodeQuarantineAnnotations(ctx, nodeName)
	if err != nil {
		return nil, false, fmt.Errorf("failed to fetch annotations for node %s: %w", nodeName, err)
	}

	if annotations == nil {
		return make(map[string]string), false, nil
	}

	annotationVal, exists := annotations[common.QuarantineHealthEventAnnotationKey]

	return annotations, exists && !isEmptyHealthEventAnnotation(annotationVal), nil
}

func isEmptyHealthEventAnnotation(annotationVal string) bool {
	return annotationutil.IsEmptyValue(annotationVal)
}

func (r *Reconciler) sourceDocIDsFromAnnotation(ctx context.Context, nodeName string) []string {
	healthEventsMap, _, err := r.getHealthEventsFromAnnotation(ctx, &protos.HealthEvent{NodeName: nodeName})

	if err != nil || healthEventsMap == nil {
		return nil
	}

	seen := make(map[string]struct{}, len(healthEventsMap.Events))
	ids := make([]string, 0, len(healthEventsMap.Events))

	for _, evt := range healthEventsMap.Events {
		if evt.Id == "" {
			continue
		}

		if _, dup := seen[evt.Id]; dup {
			continue
		}

		seen[evt.Id] = struct{}{}
		ids = append(ids, evt.Id)
	}

	return ids
}

// handleAlreadyQuarantinedNode handles events for nodes that are already quarantined
func (r *Reconciler) handleAlreadyQuarantinedNode(
	ctx context.Context,
	event *protos.HealthEvent,
	ruleSetEvals []evaluator.RuleSetEvaluatorIface,
	rulesetsConfig rulesetsConfig,
) (*model.Status, error) {
	ctx, span := tracing.StartSpan(ctx, "fault_quarantine.handle_already_quarantined_node")
	defer span.End()

	shouldProcess, eligibilityErr := r.shouldProcessAlreadyQuarantinedEvent(ctx, event, ruleSetEvals)
	if !shouldProcess {
		return nil, eligibilityErr
	}

	// Event will modify FQ annotations, proceed with quarantine handling
	stayQuarantined, processingErr := r.handleQuarantinedNode(ctx, event, ruleSetEvals, rulesetsConfig)
	if errors.Is(processingErr, validation.ErrObsoleteRecovery) {
		// Complete the replay without changing the new quarantine or publishing a recovery.
		return nil, eligibilityErr
	}

	// As when the first quarantine fails, write no status, so that cold start replays the event and applies it
	// again. A replay is safe: the event is skipped where it is already tracked or its actions already applied.
	if errors.Is(processingErr, errQuarantinedNodeNotUpdated) {
		return nil, errors.Join(eligibilityErr, processingErr)
	}

	return r.resolveAlreadyQuarantinedStatus(ctx, event, stayQuarantined), errors.Join(eligibilityErr, processingErr)
}

// shouldProcessAlreadyQuarantinedEvent decides whether an event for an already-quarantined
// node will modify FQ annotations and therefore must continue through quarantine handling.
// Returning false short-circuits processing to avoid unnecessary MongoDB writes and
// downstream propagation.
func (r *Reconciler) shouldProcessAlreadyQuarantinedEvent(
	ctx context.Context,
	event *protos.HealthEvent,
	ruleSetEvals []evaluator.RuleSetEvaluatorIface,
) (bool, error) {
	span := tracing.SpanFromContext(ctx)

	healthEventsAnnotationMap, _, err := r.getHealthEventsFromAnnotation(ctx, event)

	switch {
	case err != nil:
		if errors.Is(err, errNoQuarantineAnnotation) {
			tracing.RecordError(span, err)
			span.SetAttributes(
				attribute.String("fault_quarantine.error.type", "no_quarantine_annotations"),
				attribute.String("fault_quarantine.error.message", err.Error()),
			)

			return false, nil
		}

		metrics.ProcessingErrors.WithLabelValues("get_node_annotations_error").Inc()
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("fault_quarantine.error.type", "get_node_annotations_error"),
			attribute.String("fault_quarantine.error.message", err.Error()),
		)

		return false, err
	case event.IsHealthy:
		if _, hasExistingCheck := healthEventsAnnotationMap.GetEvent(event); !hasExistingCheck {
			span.SetAttributes(
				attribute.String("fault_quarantine.event.processing_status", EventProcessingStatusSkipped),
				attribute.String("fault_quarantine.skip.reason", "No tracking check found for healthy event"),
			)

			return false, nil
		}

		return true, nil
	}

	if r.isForceQuarantine(event) {
		return true, nil
	}

	matched, err := r.eventMatchesAnyRule(ctx, event, ruleSetEvals)
	if !matched {
		span.SetAttributes(
			attribute.String("fault_quarantine.event.processing_status", EventProcessingStatusSkipped),
			attribute.String("fault_quarantine.skip.reason", "No rules matched and no force quarantine override specified"),
		)

		return false, err
	}

	return true, err
}

// resolveAlreadyQuarantinedStatus maps the outcome of quarantine handling to the node
// quarantine status that should be propagated downstream (or nil to keep it local to FQ).
func (r *Reconciler) resolveAlreadyQuarantinedStatus(
	ctx context.Context,
	event *protos.HealthEvent,
	stayQuarantined bool,
) *model.Status {
	span := tracing.SpanFromContext(ctx)

	// Partial recovery: a healthy event cleared a tracked failure but other failures keep
	// the node quarantined. Tag it for observability; it still propagates as AlreadyQuarantined.
	if event.IsHealthy && stayQuarantined {
		span.SetAttributes(
			attribute.String("fault_quarantine.event.processing_status", EventProcessingStatusPartialRecovery),
			attribute.String("fault_quarantine.skip.reason", "Node is partially recovered"),
		)
	}

	status := model.UnQuarantined
	if stayQuarantined {
		// Healthy partial recovery and unhealthy events alike keep the node quarantined
		// and propagate as AlreadyQuarantined.
		status = model.AlreadyQuarantined
	}

	return &status
}

// evaluateRulesets evaluates all rulesets against the health event in parallel.
func (r *Reconciler) evaluateRulesets(
	ctx context.Context,
	event *protos.HealthEvent,
	ruleSetEvals []evaluator.RuleSetEvaluatorIface,
	rulesetsConfig rulesetsConfig,
	taintAppliedMap map[keyValTaint]string,
	labelsMap *sync.Map,
	appliedLabelsMap *sync.Map,
	selectedLabels map[string]selectedLabel,
	isCordoned *atomic.Bool,
	taintEffectPriorityMap map[keyValTaint]int,
) error {
	ctx, span := tracing.StartSpan(ctx, "fault_quarantine.evaluate_rulesets")
	defer span.End()

	// Handle quarantine override (force quarantine without rule evaluation)
	if event.QuarantineOverrides != nil && event.QuarantineOverrides.Force {
		isCordoned.Store(true)

		creatorID := event.Metadata["creator_id"]
		labelsMap.LoadOrStore(r.cordonedByLabelKey, event.Agent+"-"+creatorID)

		// A view of Kubernetes mode has no message, so the reason there is the check name (ADR-067).
		reason := event.Message
		if r.nodeStore != nil {
			reason = event.CheckName
		}

		labelsMap.Store(r.cordonedReasonLabelKey,
			formatCordonOrUncordonReasonValue(reason, 63))

		span.SetAttributes(attribute.String("fault_quarantine.ruleset.override", "force_quarantine"))
	}

	var (
		wg    sync.WaitGroup
		errCh = make(chan error, len(ruleSetEvals))
	)

	for _, eval := range ruleSetEvals {
		wg.Add(1)

		go func(eval evaluator.RuleSetEvaluatorIface) {
			defer wg.Done()

			slog.InfoContext(ctx, "Handling event for ruleset", "event", event, "ruleset", eval.GetName())

			matched, err := evaluateRuleAgainstRecoveryEffects(ctx, event, eval)

			if matched {
				r.handleSuccessfulRuleEvaluation(
					eval, rulesetsConfig, labelsMap, appliedLabelsMap, selectedLabels,
					isCordoned, taintAppliedMap, taintEffectPriorityMap,
				)
			}

			if err != nil {
				r.handleRuleEvaluationError(ctx, event, eval.GetName(), err)

				errCh <- err
			}

			if !matched && err == nil {
				metrics.RulesetEvaluations.WithLabelValues(eval.GetName(), metrics.StatusFailed).Inc()
			}
		}(eval)
	}

	wg.Wait()
	close(errCh)

	var evaluationErr error
	for err := range errCh {
		evaluationErr = errors.Join(evaluationErr, err)
	}

	return evaluationErr
}

func evaluateRuleAgainstRecoveryEffects(
	ctx context.Context,
	event *protos.HealthEvent,
	eval evaluator.RuleSetEvaluatorIface,
) (bool, error) {
	var (
		matched       bool
		evaluationErr error
	)

	projectedEvents, err := coldstart.ProjectHealthEvent(ctx, event)
	if err != nil {
		return false, err
	}

	for _, projected := range projectedEvents {
		result, err := eval.Evaluate(ctx, projected)
		if err != nil {
			evaluationErr = errors.Join(evaluationErr, err)
			continue
		}

		if result == common.RuleEvaluationSuccess {
			matched = true
		}
	}

	return matched, evaluationErr
}

// handleSuccessfulRuleEvaluation processes a successful rule evaluation result
func (r *Reconciler) handleSuccessfulRuleEvaluation(
	eval evaluator.RuleSetEvaluatorIface,
	rulesetsConfig rulesetsConfig,
	labelsMap *sync.Map,
	appliedLabelsMap *sync.Map,
	selectedLabels map[string]selectedLabel,
	isCordoned *atomic.Bool,
	taintAppliedMap map[keyValTaint]string,
	taintEffectPriorityMap map[keyValTaint]int,
) {
	metrics.RulesetEvaluations.WithLabelValues(eval.GetName(), metrics.StatusPassed).Inc()

	shouldCordon := rulesetsConfig.CordonConfigMap[eval.GetName()]
	if shouldCordon {
		isCordoned.Store(true)

		newCordonReason := eval.GetName()

		if oldReasonVal, exist := labelsMap.Load(r.cordonedReasonLabelKey); exist {
			oldCordonReason := oldReasonVal.(string)
			newCordonReason = oldCordonReason + "-" + newCordonReason
		}

		labelsMap.Store(r.cordonedReasonLabelKey, formatCordonOrUncordonReasonValue(newCordonReason, 63))
	}

	taintConfig := rulesetsConfig.TaintConfigMap[eval.GetName()]
	if taintConfig != nil {
		r.updateTaintMaps(eval.GetName(), taintConfig, rulesetsConfig, taintAppliedMap, taintEffectPriorityMap)
	}

	labelConfig := rulesetsConfig.LabelConfigMap[eval.GetName()]
	if labelConfig != nil {
		r.labelUpdateMu.Lock()
		selectRuleLabel(
			selectedLabels,
			*labelConfig,
			rulesetsConfig.RuleSetPriorityMap[eval.GetName()],
			rulesetsConfig.RuleSetOrderMap[eval.GetName()],
		)

		selected := selectedLabels[labelConfig.Key]
		labelsMap.Store(labelConfig.Key, selected.Value)
		appliedLabelsMap.Store(labelConfig.Key, config.AppliedLabel{
			Key:      labelConfig.Key,
			Value:    selected.Value,
			Priority: selected.Priority,
			Order:    selected.Order,
		})
		r.labelUpdateMu.Unlock()
	}
}

func selectRuleLabel(selected map[string]selectedLabel, candidate config.Label, priority, order int) {
	current, exists := selected[candidate.Key]
	if exists && (current.Priority > priority || (current.Priority == priority && current.Order > order)) {
		return
	}

	selected[candidate.Key] = selectedLabel{Value: candidate.Value, Priority: priority, Order: order}
}

// updateTaintMaps updates taint maps with priority-based logic to handle multiple rulesets
// affecting the same taint key-value pair.
func (r *Reconciler) updateTaintMaps(
	evalName string,
	taintConfig *config.Taint,
	rulesetsConfig rulesetsConfig,
	taintAppliedMap map[keyValTaint]string,
	taintEffectPriorityMap map[keyValTaint]int,
) {
	keyVal := keyValTaint{Key: taintConfig.Key, Value: taintConfig.Value}
	newPriority := rulesetsConfig.RuleSetPriorityMap[evalName]

	r.taintUpdateMu.Lock()
	defer r.taintUpdateMu.Unlock()

	currentEffect := taintAppliedMap[keyVal]
	currentPriority := taintEffectPriorityMap[keyVal]

	if currentEffect == "" || newPriority > currentPriority {
		taintEffectPriorityMap[keyVal] = newPriority
		taintAppliedMap[keyVal] = taintConfig.Effect
	}
}

// handleRuleEvaluationError handles errors during rule evaluation
func (r *Reconciler) handleRuleEvaluationError(
	ctx context.Context,
	event *protos.HealthEvent,
	evalName string,
	err error,
) {
	_, span := tracing.StartSpan(ctx, "fault_quarantine.rule_evaluation_error")
	defer span.End()

	tracing.RecordError(span, err)
	span.SetAttributes(
		attribute.String("fault_quarantine.error.type", "rule_evaluation_error"),
		attribute.String("fault_quarantine.error.message", err.Error()),
	)
	slog.ErrorContext(ctx, "Rule evaluation failed", "ruleset", evalName, "node", event.NodeName, "error", err)

	metrics.ProcessingErrors.WithLabelValues("ruleset_evaluation_error").Inc()
	metrics.RulesetEvaluations.WithLabelValues(evalName, metrics.StatusFailed).Inc()
}

// collectTaintsToApply collects all taints that should be applied from the taint map
func (r *Reconciler) collectTaintsToApply(taintAppliedMap map[keyValTaint]string) []config.Taint {
	taintsToBeApplied := make([]config.Taint, 0, len(taintAppliedMap))

	for keyVal, effect := range taintAppliedMap {
		if effect != "" {
			taintsToBeApplied = append(taintsToBeApplied, config.Taint{
				Key:    keyVal.Key,
				Value:  keyVal.Value,
				Effect: effect,
			})
		}
	}

	return taintsToBeApplied
}

func collectLabelsToApply(labelsMap *sync.Map) []config.AppliedLabel {
	labels := []config.AppliedLabel{}

	labelsMap.Range(func(_, value any) bool {
		label, ok := value.(config.AppliedLabel)

		if ok {
			labels = append(labels, label)
		}

		return true
	})

	return labels
}

// prepareAnnotations prepares annotations and labels to be applied if any
func (r *Reconciler) prepareAnnotations(
	ctx context.Context,
	node *corev1.Node,
	taintsToBeApplied []config.Taint,
	labelsToBeApplied []config.AppliedLabel,
	labels map[string]string,
	cordon bool,
	quarantined bool,
) map[string]string {
	annotationsMap := map[string]string{}

	if len(taintsToBeApplied) > 0 {
		taintsJsonStr, err := json.Marshal(taintsToBeApplied)
		if err != nil {
			slog.ErrorContext(ctx, "Failed to marshal taints for annotation", "error", err)
		} else {
			annotationsMap[common.QuarantineHealthEventAppliedTaintsAnnotationKey] = string(taintsJsonStr)
		}
	}

	if len(labelsToBeApplied) > 0 {
		labelsJSON, err := json.Marshal(labelsToBeApplied)
		if err != nil {
			slog.ErrorContext(ctx, "Failed to marshal labels for annotation", "error", err)
		} else {
			annotationsMap[common.QuarantineHealthEventAppliedLabelsAnnotationKey] = string(labelsJSON)
		}
	}

	if cordon {
		annotationsMap[common.QuarantineHealthEventIsCordonedAnnotationKey] =
			common.QuarantineHealthEventIsCordonedAnnotationValueTrue

		// The cordon-by and cordon-reason labels would have already been set in evaluateRulesets. We will remove
		// them from the set of labels we're applying if the node has a pre-existing cordon.
		if node.Spec.Unschedulable {
			annotationsMap[common.QuarantineHealthEventCordonPreExistingAnnotationKey] =
				common.QuarantineHealthEventCordonPreExistingAnnotationValue

			delete(labels, r.cordonedByLabelKey)
			delete(labels, r.cordonedReasonLabelKey)
		} else {
			if _, exists := labels[r.cordonedByLabelKey]; !exists {
				labels[r.cordonedByLabelKey] = cordonlabels.ServiceName
			}

			labels[r.cordonedTimestampLabelKey] = time.Now().UTC().Format(cordonlabels.TimestampFormat)
		}
	}

	// Use the pre-filter quarantine decision so a fault whose only action is a taint the node already
	// carries (dropped by reconcileTaintsWithNode) still gets the quarantined state label.
	if quarantined {
		labels[string(statemanager.NVSentinelStateLabelKey)] = string(statemanager.QuarantinedLabelValue)
	}

	return annotationsMap
}

// markPreExistingTaints sets PreExisting on any taint that already exists with the same key, value, and effect.
// reconcileTaintsWithNode reconciles the taints to apply with the node's current taints and returns the
// set to apply. Both the fresh-quarantine path (handleEvent) and the already-quarantined path
// (sessionTaintsToAdd) use it so they stay in sync:
//   - A taint already on the node with the same key, value and effect is kept and marked PreExisting, so
//     the session-end release leaves it in place.
//   - A taint whose key and effect are already on the node with a different value is dropped with a
//     warning, so applyTaints does not overwrite an operator's own taint and removeTaints does not
//     delete it at unquarantine.
func reconcileTaintsWithNode(ctx context.Context, node *corev1.Node, desired []config.Taint) []config.Taint {
	onNodeValue := make(map[keyEffectTaint]string, len(node.Spec.Taints))
	for _, t := range node.Spec.Taints {
		onNodeValue[keyEffectTaint{Key: t.Key, Effect: string(t.Effect)}] = t.Value
	}

	taints := make([]config.Taint, 0, len(desired))

	for _, t := range desired {
		if value, exists := onNodeValue[keyEffectTaint{Key: t.Key, Effect: t.Effect}]; exists {
			if value != t.Value {
				slog.WarnContext(ctx, "Skipping rule taint because the node has the same taint key with another value",
					"node", node.Name, "taint", t, "nodeTaintValue", value)

				continue
			}

			t.PreExisting = true
		}

		taints = append(taints, t)
	}

	return taints
}

// applyQuarantine applies quarantine actions to a node (taints, cordon, annotations)
func (r *Reconciler) applyQuarantine(
	ctx context.Context,
	event *model.HealthEventWithStatus,
	annotations map[string]string,
	start sessionActionUpdate,
) (*model.Status, error) {
	ctx, span := tracing.StartSpan(ctx, "fault_quarantine.apply_quarantine")
	defer span.End()

	r.recordCordonEventInCircuitBreaker(event)

	added, err := r.addQuarantineAnnotations(ctx, start.annotations, event.HealthEvent)
	if err != nil || !added {
		return nil, err
	}

	// Remove manual uncordon/untaint annotations if present before applying new quarantine
	for _, annotationKey := range []string{
		common.QuarantinedNodeUncordonedManuallyAnnotationKey,
		common.QuarantinedNodeIsUntaintedManuallyAnnotationKey,
	} {
		if err := r.cleanupManualAnnotation(ctx, event.HealthEvent.NodeName, annotations, annotationKey); err != nil {
			slog.ErrorContext(ctx, "Failed to cleanup manual annotation",
				"error", err, "node", event.HealthEvent.NodeName, "annotation", annotationKey)
			metrics.ProcessingErrors.WithLabelValues("cleanup_manual_annotation_error").Inc()
			tracing.RecordError(span, err)
			span.SetAttributes(
				attribute.String("fault_quarantine.error.type", "cleanup_manual_annotation_error"),
				attribute.String("fault_quarantine.error.message", err.Error()),
			)

			return nil, permanentIfRefused(err)
		}
	}

	if !r.breakerActive() {
		slog.InfoContext(ctx, "Circuit breaker is disabled, proceeding with quarantine action without protection",
			"node", event.HealthEvent.NodeName)
	}

	alreadyQuarantined, err := r.k8sClient.QuarantineNodeAndSetAnnotations(
		ctx,
		event.HealthEvent.NodeName,
		start.taints,
		start.cordon,
		start.annotations,
		start.labels,
	)
	if err != nil {
		slog.ErrorContext(ctx, "Failed to taint and cordon node", "node", event.HealthEvent.NodeName, "error", err)
		metrics.ProcessingErrors.WithLabelValues("taint_and_cordon_error").Inc()
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("fault_quarantine.error.type", "taint_and_cordon_error"),
			attribute.String("fault_quarantine.error.message", err.Error()),
		)

		return nil, permanentIfRefused(err)
	}

	slog.DebugContext(ctx, "QuarantineNodeAndSetAnnotations completed successfully", "node", event.HealthEvent.NodeName)

	r.noteAppliedCordon(event)
	r.updateQuarantineMetrics(event.HealthEvent.NodeName, start.taints, start.appliedLabels, start.cordon)

	status := model.Quarantined
	if alreadyQuarantined {
		status = model.AlreadyQuarantined
	}

	return &status, nil
}

// addQuarantineAnnotations adds the event, the dry-run marker and the validation tests of the event to the annotations
// that start a quarantine. It reports false when the recovery filter keeps no key of the event.
func (r *Reconciler) addQuarantineAnnotations(
	ctx context.Context,
	annotationsMap map[string]string,
	event *protos.HealthEvent,
) (bool, error) {
	span := tracing.SpanFromContext(ctx)

	healthEvents := healthEventsAnnotation.NewHealthEventsAnnotationMap()
	updated := healthEvents.AddOrUpdateEventFiltered(event, recoveryEffectFilter(ctx))

	if !updated {
		slog.InfoContext(ctx, "Health event already exists for node, skipping quarantine", "node", event.NodeName)
		span.SetAttributes(
			attribute.String("fault_quarantine.event.processing_status", EventProcessingStatusSkipped),
			attribute.String("fault_quarantine.skip.reason", "Health event already exists for node"),
		)

		return false, nil
	}

	if r.config.DryRun {
		annotationsMap[common.QuarantineHealthEventDryRunAnnotationKey] = common.QuarantineHealthEventDryRunAnnotationValue
	}

	if err := r.addHealthEventAnnotation(healthEvents, annotationsMap); err != nil {
		slog.ErrorContext(ctx, "Failed to add health event annotation", "error", err, "node", event.NodeName)
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("fault_quarantine.error.type", "add_health_event_annotation_error"),
			attribute.String("fault_quarantine.error.message", err.Error()),
		)

		return false, err
	}

	slog.DebugContext(ctx, "Added health event annotation successfully", "node", event.NodeName)

	// Case 1: on Quarantine events, we evaluate if we need to update the quarantineValidationHealthEvent annotation
	// if the initial unhealthy event requires post-remediation validation tests.
	if err := r.updateValidationAnnotation(ctx, annotationsMap, event); err != nil {
		slog.ErrorContext(ctx, "Failed to add validation annotation", "error", err, "node", event.NodeName)
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("fault_quarantine.error.type", "add_validation_annotation_error"),
			attribute.String("fault_quarantine.error.message", err.Error()),
		)

		return false, err
	}

	return true, nil
}

func syncMapToStringMap(m *sync.Map) map[string]string {
	result := make(map[string]string)

	m.Range(func(key, value any) bool {
		if strKey, ok := key.(string); ok {
			if strValue, ok := value.(string); ok {
				result[strKey] = strValue
			}
		}

		return true
	})

	return result
}

// breakerActive reports whether the circuit breaker applies. Dry run never cordons, so it
// neither feeds nor is halted by the breaker, even when one was constructed.
func (r *Reconciler) breakerActive() bool {
	return r.config.CircuitBreakerEnabled && !r.config.DryRun
}

// breakerWindow returns the window of the circuit breaker, circuitBreaker.duration. The event watcher tries a live
// health event that got no status again for this long before it stops. Nothing is cordoned while it waits, so the
// restart after the stop drops no cordon that the breaker still counts. It reports false when the configuration has
// no valid window. The event watcher then keeps its default, which is the default window of the breaker.
func (r *Reconciler) breakerWindow() (time.Duration, bool) {
	window, err := time.ParseDuration(r.config.TomlConfig.CircuitBreaker.Duration)
	if err != nil || window <= 0 {
		return 0, false
	}

	return window, true
}

// recordCordonEventInCircuitBreaker records a cordon event in the circuit breaker if enabled
func (r *Reconciler) recordCordonEventInCircuitBreaker(event *model.HealthEventWithStatus) {
	if r.countsInCircuitBreaker(event) {
		r.cb.AddCordonEvent(event.HealthEvent.NodeName)
		r.failedCordon.Store(&countedCordon{eventID: event.HealthEvent.GetId(), nodeName: event.HealthEvent.NodeName})
	}
}

// countedCordon is a cordon that the circuit breaker counted for the health event eventID.
type countedCordon struct {
	eventID  string
	nodeName string
}

// cordonOfFailedTry returns the node of the event when the circuit breaker counted its cordon in an earlier try of the
// same event and the node update of that try did not work. The breaker counts a cordon before the node update. So the
// cordon of the failed try is still in the window when the event watcher tries the event again, and on a cluster one
// cordon below the threshold it would trip the breaker on its own next try. It returns "" for any other event.
func (r *Reconciler) cordonOfFailedTry(event *model.HealthEventWithStatus) string {
	failed := r.failedCordon.Load()
	if failed == nil || failed.eventID == "" || failed.eventID != event.HealthEvent.GetId() ||
		failed.nodeName != event.HealthEvent.NodeName {
		return ""
	}

	return failed.nodeName
}

// countsInCircuitBreaker reports whether the circuit breaker counts the cordon of the event. It does not in dry run,
// with the breaker off, or for an event with the force override.
func (r *Reconciler) countsInCircuitBreaker(event *model.HealthEventWithStatus) bool {
	return r.breakerActive() &&
		(event.HealthEvent.QuarantineOverrides == nil || !event.HealthEvent.QuarantineOverrides.Force)
}

// noteAppliedCordon notes the time at which the node got a cordon that the circuit breaker counted. The breaker counts
// the cordon before the node update, so a cordon that fails is counted too, and it is not noted here. A failed start
// waits only for the cordons that nodes got (waitOutBreakerWindow). The cordon is no longer one of a failed try
// (cordonOfFailedTry).
func (r *Reconciler) noteAppliedCordon(event *model.HealthEventWithStatus) {
	if r.countsInCircuitBreaker(event) {
		r.lastCountedCordon.Store(time.Now().UnixNano())
		r.failedCordon.Store(nil)
	}
}

// addHealthEventAnnotation adds health event annotation to the annotations map
func (r *Reconciler) addHealthEventAnnotation(
	healthEvents *healthEventsAnnotation.HealthEventsAnnotationMap,
	annotationsMap map[string]string,
) error {
	eventJsonStr, err := json.Marshal(healthEvents)
	if err != nil {
		return fmt.Errorf("failed to marshal health events: %w", err)
	}

	annotationsMap[common.QuarantineHealthEventAnnotationKey] = string(eventJsonStr)

	return nil
}

// updateQuarantineMetrics updates Prometheus metrics after quarantining a node. Dry run
// applied nothing, so it is counted separately.
func (r *Reconciler) updateQuarantineMetrics(
	nodeName string,
	taintsToBeApplied []config.Taint,
	labelsToBeApplied []config.AppliedLabel,
	cordon bool,
) {
	if r.config.DryRun {
		metrics.DryRunActions.WithLabelValues(metrics.DryRunActionQuarantine).Inc()
		return
	}

	metrics.TotalNodesQuarantined.WithLabelValues(nodeName).Inc()
	metrics.CurrentQuarantinedNodes.WithLabelValues(nodeName).Set(1)

	for _, taint := range taintsToBeApplied {
		metrics.TaintsApplied.WithLabelValues(taint.Key, taint.Effect).Inc()
	}

	for _, label := range labelsToBeApplied {
		metrics.LabelsApplied.WithLabelValues(label.Key).Inc()
	}

	if cordon {
		metrics.CordonsApplied.Inc()
	}
}

// eventMatchesAnyRule checks if an event matches at least one configured ruleset
func (r *Reconciler) eventMatchesAnyRule(
	ctx context.Context,
	event *protos.HealthEvent,
	ruleSetEvals []evaluator.RuleSetEvaluatorIface,
) (bool, error) {
	var (
		matched       bool
		evaluationErr error
	)

	for _, eval := range ruleSetEvals {
		evalMatched, err := evaluateRuleAgainstRecoveryEffects(ctx, event, eval)
		evaluationErr = errors.Join(evaluationErr, err)

		if evalMatched {
			matched = true
		}
	}

	return matched, evaluationErr
}

// isForceQuarantine checks if the event has the force quarantine override set
func (r *Reconciler) isForceQuarantine(event *protos.HealthEvent) bool {
	return event.QuarantineOverrides != nil && event.QuarantineOverrides.Force
}

// handleUnhealthyEventOnQuarantinedNode handles unhealthy events on already-quarantined nodes
func (r *Reconciler) handleUnhealthyEventOnQuarantinedNode(
	ctx context.Context,
	event *protos.HealthEvent,
	ruleSetEvals []evaluator.RuleSetEvaluatorIface,
	rulesetsConfig rulesetsConfig,
	healthEventsAnnotationMap *healthEventsAnnotation.HealthEventsAnnotationMap,
) (bool, error) {
	var (
		matched       bool
		evaluationErr error
	)
	if !r.isForceQuarantine(event) {
		matched, evaluationErr = r.eventMatchesAnyRule(ctx, event, ruleSetEvals)
	}

	if !r.isForceQuarantine(event) && !matched {
		slog.InfoContext(ctx, "Unhealthy event on node doesn't match any rules, skipping annotation update",
			"checkName", event.CheckName, "node", event.NodeName)

		return true, evaluationErr
	}

	added := healthEventsAnnotationMap.AddOrUpdateEventFiltered(event, recoveryEffectFilter(ctx))

	if added || r.validationClient.UsesHandoff() {
		slog.DebugContext(ctx, "Checking entity failures for node",
			"checkName", event.CheckName, "node", event.NodeName, "totalTrackedEntities", healthEventsAnnotationMap.Count())

		if err := r.addEventToAnnotation(ctx, event); err != nil {
			slog.ErrorContext(ctx, "Failed to update health events annotation", "error", err)

			return true, errors.Join(evaluationErr,
				permanentIfRefused(fmt.Errorf("%w: %w", errQuarantinedNodeNotUpdated, err)))
		}
	} else {
		slog.DebugContext(ctx, "All entities already tracked for check on node",
			"checkName", event.CheckName, "node", event.NodeName)
	}

	if err := r.applyRuleActionsForEvent(ctx, event, ruleSetEvals, rulesetsConfig); err != nil {
		slog.ErrorContext(ctx, "Failed to apply session rule actions for quarantined node",
			"checkName", event.CheckName, "node", event.NodeName, "error", err)
		metrics.ProcessingErrors.WithLabelValues("apply_session_rule_labels_error").Inc()

		return true, errors.Join(evaluationErr, err)
	}

	return true, evaluationErr
}

// sessionActionUpdate holds taints, a cordon, annotations, and labels for a node.
// evaluateSessionActions returns what an event's rule sets require. buildQuarantineStart makes that the start of a
// quarantine, and buildSessionActionUpdate narrows it to what an already quarantined node does not have yet.
type sessionActionUpdate struct {
	taints      []config.Taint
	cordon      bool
	annotations map[string]string
	labels      map[string]string
	// appliedLabels holds the rule labels that the rule sets select. Only evaluateSessionActions and
	// buildQuarantineStart set it.
	appliedLabels []config.AppliedLabel
}

func (u sessionActionUpdate) isEmpty() bool {
	return len(u.taints) == 0 && !u.cordon && len(u.annotations) == 0 && len(u.labels) == 0
}

// applyRuleActionsForEvent applies the taints, the cordon, and the rule labels that a later unhealthy event requires on
// a node that is already quarantined. It only adds: a taint or a cordon that the session annotations already list is
// left as it is, and nothing is removed before the session ends.
func (r *Reconciler) applyRuleActionsForEvent(
	ctx context.Context,
	event *protos.HealthEvent,
	ruleSetEvals []evaluator.RuleSetEvaluatorIface,
	rulesetsConfig rulesetsConfig,
) error {
	required, evaluationErr := r.evaluateSessionActions(ctx, event, ruleSetEvals, rulesetsConfig)
	if shouldDeferRecoveryActions(ctx, evaluationErr) {
		// As on the fresh-node path, apply nothing until every transient evaluation succeeds. The event is
		// already tracked, so the retry reaches this function again and applies the complete set.
		return errors.Join(evaluationErr, errQuarantinedNodeNotUpdated)
	}

	node, err := r.getNode(ctx, event.NodeName)
	if err != nil {
		return errors.Join(evaluationErr,
			fmt.Errorf("%w: get node %s: %w", errQuarantinedNodeNotUpdated, event.NodeName, err))
	}

	update, err := r.buildSessionActionUpdate(ctx, node, required)
	if err != nil {
		return errors.Join(evaluationErr, fmt.Errorf("%w: %w", errQuarantinedNodeNotUpdated, err))
	}

	if update.isEmpty() {
		return evaluationErr
	}

	if update.cordon {
		r.recordCordonEventInCircuitBreaker(&model.HealthEventWithStatus{HealthEvent: event})
	}

	if _, err := r.k8sClient.QuarantineNodeAndSetAnnotations(
		ctx, event.NodeName, update.taints, update.cordon, update.annotations, update.labels,
	); err != nil {
		return errors.Join(evaluationErr, permanentIfRefused(fmt.Errorf("%w: apply session actions to node %s: %w",
			errQuarantinedNodeNotUpdated, event.NodeName, err)))
	}

	if update.cordon {
		r.noteAppliedCordon(&model.HealthEventWithStatus{HealthEvent: event})
	}

	r.updateSessionActionMetrics(update)

	return evaluationErr
}

// evaluateSessionActions evaluates every rule set against the event and returns the actions of the ones that match.
func (r *Reconciler) evaluateSessionActions(
	ctx context.Context,
	event *protos.HealthEvent,
	ruleSetEvals []evaluator.RuleSetEvaluatorIface,
	rulesetsConfig rulesetsConfig,
) (sessionActionUpdate, error) {
	taintAppliedMap := make(map[keyValTaint]string, len(r.taintInitKeys))
	taintEffectPriorityMap := make(map[keyValTaint]int, len(r.taintInitKeys))

	for _, keyVal := range r.taintInitKeys {
		taintAppliedMap[keyVal] = ""
		taintEffectPriorityMap[keyVal] = -1
	}

	var (
		labelsMap        sync.Map
		appliedLabelsMap sync.Map
		isCordoned       atomic.Bool
	)

	evaluationErr := r.evaluateRulesets(
		ctx, event, ruleSetEvals, rulesetsConfig,
		taintAppliedMap, &labelsMap, &appliedLabelsMap, make(map[string]selectedLabel), &isCordoned,
		taintEffectPriorityMap,
	)

	required := sessionActionUpdate{
		taints:        r.collectTaintsToApply(taintAppliedMap),
		cordon:        isCordoned.Load(),
		annotations:   map[string]string{},
		labels:        syncMapToStringMap(&labelsMap),
		appliedLabels: collectLabelsToApply(&appliedLabelsMap),
	}

	if len(required.appliedLabels) > 0 {
		appliedLabelsJSON, err := json.Marshal(required.appliedLabels)
		if err != nil {
			return sessionActionUpdate{}, errors.Join(evaluationErr, fmt.Errorf("marshal session applied labels: %w", err))
		}

		required.annotations[common.QuarantineHealthEventAppliedLabelsAnnotationKey] = string(appliedLabelsJSON)
	}

	return required, evaluationErr
}

// buildSessionActionUpdate returns the required actions that the node does not have yet. node can come from the
// informer cache, so it must not be modified.
func (r *Reconciler) buildSessionActionUpdate(
	ctx context.Context,
	node *corev1.Node,
	required sessionActionUpdate,
) (sessionActionUpdate, error) {
	update := sessionActionUpdate{
		annotations: maps.Clone(required.annotations),
		labels:      maps.Clone(required.labels),
	}

	if update.annotations == nil {
		update.annotations = map[string]string{}
	}

	if update.labels == nil {
		update.labels = map[string]string{}
	}

	// In dry run, write taint and cordon annotations only on a dry-run session, which carries its own marker. On a
	// live session, an annotation for a taint or a cordon that was never applied looks like a manual untaint or
	// uncordon after the next restart, and that would end the session.
	_, dryRunSession := node.Annotations[common.QuarantineHealthEventDryRunAnnotationKey]
	recordActions := !r.config.DryRun || dryRunSession

	if recordActions {
		taints, err := r.sessionTaintsToAdd(ctx, node, required.taints)
		if err != nil {
			return sessionActionUpdate{}, err
		}

		if len(taints) > 0 {
			taintsJSON, err := json.Marshal(taints)
			if err != nil {
				return sessionActionUpdate{}, fmt.Errorf("marshal session applied taints: %w", err)
			}

			update.taints = taints
			update.annotations[common.QuarantineHealthEventAppliedTaintsAnnotationKey] = string(taintsJSON)
		}
	}

	r.addSessionCordon(node, required.cordon, recordActions, &update)

	return update, nil
}

// sessionTaintsToAdd returns the desired taints whose key and effect are not in the
// quarantineHealthEventAppliedTaints annotation yet:
//   - If the node already has the same taint, it is returned marked PreExisting, so the session-end release keeps it.
//   - If the node has the same key and effect with a different value, it is skipped, so the other value is not
//     overwritten.
func (r *Reconciler) sessionTaintsToAdd(
	ctx context.Context,
	node *corev1.Node,
	desired []config.Taint,
) ([]config.Taint, error) {
	recorded := map[keyEffectTaint]bool{}

	if recordedJSON := node.Annotations[common.QuarantineHealthEventAppliedTaintsAnnotationKey]; recordedJSON != "" {
		var recordedTaints []config.Taint
		if err := json.Unmarshal([]byte(recordedJSON), &recordedTaints); err != nil {
			return nil, fmt.Errorf("unmarshal applied taints annotation for node %s: %w", node.Name, err)
		}

		for _, t := range recordedTaints {
			recorded[keyEffectTaint{Key: t.Key, Effect: t.Effect}] = true
		}
	}

	notRecorded := make([]config.Taint, 0, len(desired))

	for _, t := range desired {
		if recorded[keyEffectTaint{Key: t.Key, Effect: t.Effect}] {
			continue
		}

		notRecorded = append(notRecorded, t)
	}

	// Reconcile the not-yet-recorded taints with the node the same way the fresh-quarantine path does.
	return reconcileTaintsWithNode(ctx, node, notRecorded), nil
}

// addSessionCordon adds a cordon to update when the event's rule sets require one and the
// quarantineHealthEventIsCordoned annotation is not set yet. If the node is already unschedulable, the cordon is
// marked pre-existing, so the session-end release does not uncordon the node.
func (r *Reconciler) addSessionCordon(
	node *corev1.Node,
	requiresCordon bool,
	recordActions bool,
	update *sessionActionUpdate,
) {
	sessionCordoned := node.Annotations[common.QuarantineHealthEventIsCordonedAnnotationKey] ==
		common.QuarantineHealthEventIsCordonedAnnotationValueTrue

	if !requiresCordon || sessionCordoned || !recordActions {
		// This event adds no cordon, so drop the cordon labels from its evaluation. Any cordon labels already on the
		// node stay as they are.
		r.deleteCordonLabels(update.labels)

		return
	}

	update.annotations[common.QuarantineHealthEventIsCordonedAnnotationKey] =
		common.QuarantineHealthEventIsCordonedAnnotationValueTrue

	if node.Spec.Unschedulable {
		update.annotations[common.QuarantineHealthEventCordonPreExistingAnnotationKey] =
			common.QuarantineHealthEventCordonPreExistingAnnotationValue

		r.deleteCordonLabels(update.labels)

		return
	}

	update.cordon = true

	if _, exists := update.labels[r.cordonedByLabelKey]; !exists {
		update.labels[r.cordonedByLabelKey] = cordonlabels.ServiceName
	}

	update.labels[r.cordonedTimestampLabelKey] = time.Now().UTC().Format(cordonlabels.TimestampFormat)
}

func (r *Reconciler) deleteCordonLabels(labels map[string]string) {
	delete(labels, r.cordonedByLabelKey)
	delete(labels, r.cordonedReasonLabelKey)
	delete(labels, r.cordonedTimestampLabelKey)
}

// updateSessionActionMetrics counts the taints and the cordon that applyRuleActionsForEvent applied. The node itself
// was counted as quarantined when the session started.
func (r *Reconciler) updateSessionActionMetrics(update sessionActionUpdate) {
	if r.config.DryRun {
		return
	}

	for _, taint := range update.taints {
		metrics.TaintsApplied.WithLabelValues(taint.Key, taint.Effect).Inc()
	}

	// A pre-existing cordon is recorded in the annotations but was not applied by fault-quarantine.
	if update.cordon {
		metrics.CordonsApplied.Inc()
	}
}

// recoveryNotUpdated returns the error of a failed node update for a healthy health event. It marks the error with
// errQuarantinedNodeNotUpdated, so the event gets no status and cold start replays it, as for a failed quarantine.
// Nothing retries an event that has a status, and the node would keep the check that recovered.
//
// The API server or an admission webhook can refuse the content of the update. That is a 422, 400 or 403, as
// isRefusedContent tells it in Kubernetes mode. A replay sends the same update and is refused the same way. So such an
// error is permanent. The event keeps its AlreadyQuarantined status, and a cold start that replays it does not stop.
func recoveryNotUpdated(err error) error {
	if isRefusedContent(err) {
		return coldstart.PermanentError(err)
	}

	return fmt.Errorf("%w: %w", errQuarantinedNodeNotUpdated, err)
}

func (r *Reconciler) handleQuarantinedNode(
	ctx context.Context,
	event *protos.HealthEvent,
	ruleSetEvals []evaluator.RuleSetEvaluatorIface,
	rulesetsConfig rulesetsConfig,
) (bool, error) {
	ctx, span := tracing.StartSpan(ctx, "fault_quarantine.handle_quarantined_node")
	defer span.End()

	healthEventsAnnotationMap, annotations, err := r.getHealthEventsFromAnnotation(ctx, event)
	if err != nil {
		metrics.ProcessingErrors.WithLabelValues("get_node_annotations_error").Inc()
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("fault_quarantine.error.type", "get_node_annotations_error"),
			attribute.String("fault_quarantine.error.message", err.Error()),
		)

		if errors.Is(err, errNoQuarantineAnnotation) {
			return false, nil
		}

		return true, err
	}

	_, hasExistingCheck := healthEventsAnnotationMap.GetEvent(event)

	if !event.IsHealthy {
		return r.handleUnhealthyEventOnQuarantinedNode(
			ctx, event, ruleSetEvals, rulesetsConfig, healthEventsAnnotationMap,
		)
	}

	if !hasExistingCheck {
		slog.DebugContext(ctx, "Received healthy event for untracked check (other checks may still be failing)",
			"check", event.CheckName,
			"node", event.NodeName)

		span.SetAttributes(
			attribute.String("fault_quarantine.event.processing_status", EventProcessingStatusSkipped),
			attribute.String("fault_quarantine.skip.reason", "Received healthy event for untracked check"),
		)

		return true, nil
	}

	// Remove the specific entities that have recovered
	// With entity-level tracking, each entity is handled independently
	removedCount := healthEventsAnnotationMap.RemoveEventFiltered(event, recoveryEffectFilter(ctx))

	if removedCount > 0 {
		slog.InfoContext(ctx, "Removed recovered entities for check on node",
			"removedCount", removedCount,
			"check", event.CheckName,
			"node", event.NodeName,
			"remainingEntities", healthEventsAnnotationMap.Count())
	} else {
		slog.DebugContext(ctx, "No matching entities to remove for check on node",
			"check", event.CheckName,
			"node", event.NodeName)
	}

	updatedHealthEventsMap, err := r.removeEventFromAnnotation(ctx, event)
	if errors.Is(err, validation.ErrObsoleteRecovery) {
		return true, err
	}

	if err != nil {
		slog.ErrorContext(ctx, "Failed to update health events annotation after recovery", "error", err)
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("fault_quarantine.error.type", "update_health_events_annotation_error"),
			attribute.String("fault_quarantine.error.message", err.Error()),
		)

		return true, recoveryNotUpdated(err)
	}

	if updatedHealthEventsMap.IsEmpty() {
		slog.InfoContext(ctx, "All health checks recovered for node, proceeding with uncordon",
			"node", event.NodeName)

		isUncordoned, err := r.performUncordon(ctx, event, annotations)
		if err != nil {
			slog.ErrorContext(ctx, "Failed to uncordon node", "error", err, "node", event.NodeName)
			metrics.ProcessingErrors.WithLabelValues("uncordon_error").Inc()
			tracing.RecordError(span, err)
			span.SetAttributes(
				attribute.String("fault_quarantine.error.type", "uncordon_error"),
				attribute.String("fault_quarantine.error.message", err.Error()),
			)
		}

		return isUncordoned, r.handoffError(ctx, event, annotations, err)
	}

	slog.InfoContext(ctx, "Node remains quarantined with failing checks",
		"node", event.NodeName,
		"failingChecksCount", updatedHealthEventsMap.Count(),
		"checks", updatedHealthEventsMap.GetAllCheckNames())

	span.SetAttributes(
		attribute.String("fault_quarantine.event.processing_status", EventProcessingStatusPartialRecovery),
		attribute.Int("fault_quarantine.remaining_failing_checks", updatedHealthEventsMap.Count()),
	)

	return true, nil
}

func (r *Reconciler) getHealthEventsFromAnnotation(
	ctx context.Context,
	event *protos.HealthEvent,
) (*healthEventsAnnotation.HealthEventsAnnotationMap, map[string]string, error) {
	ctx, span := tracing.StartSpan(ctx, "fault_quarantine.get_health_events_from_annotation")
	defer span.End()

	annotations, err := r.getNodeQuarantineAnnotations(ctx, event.NodeName)
	if err != nil {
		slog.ErrorContext(ctx, "Failed to get node annotations for node", "node", event.NodeName, "error", err)
		metrics.ProcessingErrors.WithLabelValues("get_node_annotations_error").Inc()
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("fault_quarantine.error.type", "get_node_annotations_error"),
			attribute.String("fault_quarantine.error.message", err.Error()),
		)

		return nil, nil, fmt.Errorf("failed to get annotations: %w", err)
	}

	quarantineAnnotationStr, exists := annotations[common.QuarantineHealthEventAnnotationKey]
	if !exists || quarantineAnnotationStr == "" {
		slog.DebugContext(ctx, "No quarantine annotation found for node", "node", event.NodeName)
		span.SetAttributes(attribute.String("fault_quarantine.event.processing_status", EventProcessingStatusSkipped),
			attribute.String("fault_quarantine.skip.reason", "No existing quarantine annotation found for node"),
		)

		return nil, nil, errNoQuarantineAnnotation
	}

	// Try to unmarshal as HealthEventsAnnotationMap first
	var healthEventsMap healthEventsAnnotation.HealthEventsAnnotationMap

	err = json.Unmarshal([]byte(quarantineAnnotationStr), &healthEventsMap)
	if err != nil {
		var singleHealthEvent protos.HealthEvent

		if err2 := json.Unmarshal([]byte(quarantineAnnotationStr), &singleHealthEvent); err2 == nil {
			slog.InfoContext(ctx, "Found old format annotation for node, converting locally", "node", event.NodeName)

			healthEventsMap = *healthEventsAnnotation.NewHealthEventsAnnotationMap()
			healthEventsMap.AddOrUpdateEvent(&singleHealthEvent)
		} else {
			tracing.RecordError(span, err)
			span.SetAttributes(
				attribute.String("fault_quarantine.error.type", "unmarshal_annotation_error"),
				attribute.String("fault_quarantine.error.message", err.Error()),
			)

			// The annotation fails in the same way on each try and on each replay.
			return nil, nil, coldstart.PermanentError(
				fmt.Errorf("failed to unmarshal annotation for node %s: %w", event.NodeName, err))
		}
	}

	return &healthEventsMap, annotations, nil
}

// decodeQuarantine also accepts the legacy single-event format.
func decodeQuarantine(raw string, events *healthEventsAnnotation.HealthEventsAnnotationMap) error {
	if err := json.Unmarshal([]byte(raw), events); err != nil {
		var single protos.HealthEvent
		if err2 := json.Unmarshal([]byte(raw), &single); err2 != nil {
			return fmt.Errorf("failed to parse existing annotation (tried both formats): %w", err)
		}

		events.AddOrUpdateEvent(&single)
	}

	return nil
}

// addEventToAnnotation adds or updates a health event in the node's quarantine annotation
func (r *Reconciler) addEventToAnnotation(
	ctx context.Context,
	event *protos.HealthEvent,
) error {
	updateFn := func(node *corev1.Node) error {
		return r.addEventToNodeAnnotation(ctx, node, event, nil)
	}

	return r.k8sClient.UpdateNode(ctx, event.NodeName, updateFn)
}

// addEventToNodeAnnotation adds or updates a health event in the quarantine annotation of node, which an UpdateNode
// mutator holds. newer is nil in database mode. See joinFilter.
func (r *Reconciler) addEventToNodeAnnotation(
	ctx context.Context,
	node *corev1.Node,
	event *protos.HealthEvent,
	newer func(entry *protos.HealthEvent) bool,
) error {
	if node.Annotations == nil {
		node.Annotations = make(map[string]string)
	}

	// See QuarantineNode: a live event makes the quarantine real.
	if !r.config.DryRun {
		delete(node.Annotations, common.QuarantineHealthEventDryRunAnnotationKey)
	}

	if r.validationClient.UsesHandoff() {
		if err := validation.Suspend(node); err != nil {
			return err
		}
	}

	healthEventsMap := healthEventsAnnotation.NewHealthEventsAnnotationMap()
	existingAnnotation := node.Annotations[common.QuarantineHealthEventAnnotationKey]

	if existingAnnotation != "" {
		if err := decodeQuarantine(existingAnnotation, healthEventsMap); err != nil {
			return err
		}
	}

	added := healthEventsMap.AddOrUpdateEventFiltered(event, joinFilter(ctx, healthEventsMap, event, newer))
	if !added {
		slog.DebugContext(ctx, "Event already exists for node, no annotation update needed", "node", event.NodeName)

		return nil
	}

	annotationBytes, err := json.Marshal(healthEventsMap)
	if err != nil {
		return fmt.Errorf("failed to marshal health events: %w", err)
	}

	node.Annotations[common.QuarantineHealthEventAnnotationKey] = string(annotationBytes)

	slog.DebugContext(ctx, "Added/updated event for node",
		"node", event.NodeName, "totalEntityLevelEvents", healthEventsMap.Count())

	// Case 2: on AlreadyQuarantined events that result in a new event being added to the quarantineHealthEvent
	// annotation, we evaluate if we need to also update the quarantineValidationHealthEvent annotation if this
	// subsequent unhealthy event requires post-remediation validation tests.
	return r.updateValidationAnnotation(ctx, node.Annotations, event)
}

// joinFilter returns the filter of the keys of event that a join adds to held. In Kubernetes mode, an entry with
// another action keeps its key when newer accepts it, so an older fault does not take the key from a newer one
// (ADR-067 step 2). newer is nil in database mode, which keeps only the filter of a cold start.
func joinFilter(
	ctx context.Context,
	held *healthEventsAnnotation.HealthEventsAnnotationMap,
	event *protos.HealthEvent,
	newer func(entry *protos.HealthEvent) bool,
) func(healthEventsAnnotation.HealthEventKey) bool {
	recovered := recoveryEffectFilter(ctx)
	if newer == nil {
		return recovered
	}

	return func(key healthEventsAnnotation.HealthEventKey) bool {
		entry, ok := held.Events[key]
		kept := ok && !healthEventsAnnotation.SameAction(entry, event) && newer(entry)

		return recovered(key) && !kept
	}
}

// updateValidationAnnotation adds or updates a HealthEvent to the node's quarantineValidationHealthEvent if
// validation is enabled, one or more validation.ruleSets exist, and the given HealthEvent requires one or more tests
// when evaluated against validation.ruleSets.
func (r *Reconciler) updateValidationAnnotation(ctx context.Context, annotationsMap map[string]string,
	event *protos.HealthEvent) error {
	if r.validationClient == nil {
		return nil
	}

	existing := annotationsMap[common.QuarantineValidationHealthEventAnnotationKey]

	updated, err := r.validationClient.UpdateQuarantineValidationAnnotation(ctx, existing, event)
	if err != nil {
		return fmt.Errorf("failed to merge validation annotation for node %s: %w", event.NodeName, err)
	}

	if len(updated) != 0 {
		annotationsMap[common.QuarantineValidationHealthEventAnnotationKey] = updated
	}

	return nil
}

// removeEventFromAnnotation removes entities from a health event in the node's quarantine annotation
// Returns the updated healthEventsAnnotationMap from fresh K8s data and any error
func (r *Reconciler) removeEventFromAnnotation(
	ctx context.Context,
	event *protos.HealthEvent,
) (*healthEventsAnnotation.HealthEventsAnnotationMap, error) {
	ctx, span := tracing.StartSpan(ctx, "fault_quarantine.remove_event_from_annotation")
	defer span.End()

	// Capture the updated map based on the ACTUAL state after removal
	updatedMap := healthEventsAnnotation.NewHealthEventsAnnotationMap()

	updateFn := func(node *corev1.Node) error {
		existingAnnotation := node.Annotations[common.QuarantineHealthEventAnnotationKey]
		if existingAnnotation == "" {
			updatedMap = healthEventsAnnotation.NewHealthEventsAnnotationMap()

			return nil
		}

		healthEventsMap := healthEventsAnnotation.NewHealthEventsAnnotationMap()
		if err := decodeQuarantine(existingAnnotation, healthEventsMap); err != nil {
			return err
		}

		if err := r.validationClient.CheckRecovery(node, event.GetId()); err != nil {
			return err
		}

		removed := healthEventsMap.RemoveEventFiltered(event, recoveryEffectFilter(ctx))
		if removed == 0 {
			slog.DebugContext(ctx, "No matching entities to remove for node, no annotation update needed",
				"node", event.NodeName)

			updatedMap = healthEventsMap

			return nil
		}

		if healthEventsMap.IsEmpty() {
			// Keep the final tracked event until the single unquarantine update
			// succeeds. If that API call fails transiently, recovery can retry the
			// same healthy event instead of seeing an empty annotation and writing
			// the event off while the node remains cordoned or tainted.
			updatedMap = healthEventsMap

			return r.validationClient.TrackRecovery(ctx, node, event.GetId(), "")
		}

		annotationBytes, err := json.Marshal(healthEventsMap)
		if err != nil {
			return fmt.Errorf("failed to marshal health events after removal: %w", err)
		}

		remaining := string(annotationBytes)
		if err := r.validationClient.TrackRecovery(ctx, node, event.GetId(), remaining); err != nil {
			return err
		}

		node.Annotations[common.QuarantineHealthEventAnnotationKey] = remaining

		slog.DebugContext(ctx, "Removed entities for node",
			"node", event.NodeName, "remainingEntityLevelEvents", healthEventsMap.Count())

		updatedMap = healthEventsMap

		return nil
	}

	err := r.k8sClient.UpdateNode(ctx, event.NodeName, updateFn)
	if err != nil && !errors.Is(err, validation.ErrObsoleteRecovery) {
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("fault_quarantine.error.type", "update_node_error"),
			attribute.String("fault_quarantine.error.message", err.Error()),
		)
	}

	return updatedMap, err
}

func (r *Reconciler) handoffError(ctx context.Context, event *protos.HealthEvent,
	annotations map[string]string, err error) error {
	if err == nil || !r.validationClient.UsesHandoff() ||
		annotations[common.QuarantineValidationHealthEventAnnotationKey] == "" {
		return err
	}

	if transientHandoffError(err) {
		if r.handoffQueue != nil {
			node, readErr := r.k8sClient.NodeInformer.GetNodeDirect(ctx, event.NodeName)
			if readErr == nil && r.enqueueHandoff(node, event.GetId()) {
				return errors.Join(eventwatcher.ErrHandoffQueued, errQuarantinedNodeNotUpdated, err)
			}
		}

		return errors.Join(eventwatcher.ErrRetryHandoff, errQuarantinedNodeNotUpdated, err)
	}

	return err
}

func transientHandoffError(err error) bool {
	var networkError net.Error

	return apierrors.IsTimeout(err) || apierrors.IsServerTimeout(err) || apierrors.IsServiceUnavailable(err) ||
		apierrors.IsInternalError(err) || apierrors.IsTooManyRequests(err) || apierrors.IsConflict(err) ||
		errors.As(err, &networkError) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}

func (r *Reconciler) performUncordon(
	ctx context.Context,
	event *protos.HealthEvent,
	annotations map[string]string,
) (bool, error) {
	return r.finishRecovery(ctx, event, annotations, func() (bool, validation.Cleanup, error) {
		return r.createValidationRequestIfRequested(ctx, event, annotations)
	})
}

func (r *Reconciler) finishRecovery(
	ctx context.Context,
	event *protos.HealthEvent,
	annotations map[string]string,
	prepare func() (bool, validation.Cleanup, error),
) (bool, error) {
	ctx, span := tracing.StartSpan(ctx, "fault_quarantine.perform_uncordon")
	defer span.End()

	slog.InfoContext(ctx, "All entities recovered for check - proceeding with uncordon",
		"check", event.CheckName,
		"node", event.NodeName)

	// Prepare uncordon parameters
	taintsToBeRemoved, annotationsToBeRemoved, ruleLabelsToRemove, isUnCordon, labelsMap, err := r.prepareUncordonParams(
		event, annotations)
	if err != nil {
		slog.ErrorContext(ctx, "Failed to prepare uncordon params for node", "node", event.NodeName, "error", err)

		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("fault_quarantine.error.type", "prepare_uncordon_params_error"),
			attribute.String("fault_quarantine.error.message", err.Error()),
		)

		return true, fmt.Errorf("failed to prepare uncordon params for node %s: %w", event.NodeName, err)
	}

	annotationsToBeRemoved = appendIfPresent(annotations, annotationsToBeRemoved,
		common.QuarantineHealthEventAnnotationKey, common.QuarantineHealthEventDryRunAnnotationKey)

	if !isUnCordon && len(taintsToBeRemoved)+len(ruleLabelsToRemove)+len(annotationsToBeRemoved) == 0 {
		span.SetAttributes(attribute.String("fault_quarantine.event.processing_status", EventProcessingStatusSkipped),
			attribute.String("fault_quarantine.skip.reason", "No quarantine taints or annotations present to remove"),
		)

		return false, nil
	}

	validationRequestCreated, cleanup, err := prepare()
	if errors.Is(err, validation.ErrHandoffNotDrained) {
		slog.WarnContext(ctx, "Keeping quarantine until the validation session has a full drain", "node", event.NodeName)

		return true, nil
	}

	if err != nil {
		metrics.ProcessingErrors.WithLabelValues("create_validation_request_error").Inc()
		tracing.RecordError(span, err)

		return true, err
	}

	annotationsToBeRemoved = appendIfPresent(annotations, annotationsToBeRemoved,
		common.QuarantineValidationHealthEventAnnotationKey)

	if validationRequestCreated {
		taintsToBeRemoved = nil
		isUnCordon = false

		span.SetAttributes(attribute.Bool("fault_quarantine.validation_request.created", true))
	} else {
		cleanup = r.checkUnconfirmedHandoffs
	}

	if !r.breakerActive() {
		slog.InfoContext(ctx, "Circuit breaker is disabled, proceeding with unquarantine action for node",
			"node", event.NodeName)
	}

	labelsToRemove := r.buildUncordonLabelsToRemove(ruleLabelsToRemove, validationRequestCreated)

	if err := r.k8sClient.UnQuarantineNodeAndRemoveAnnotations(
		ctx,
		event.NodeName,
		taintsToBeRemoved,
		isUnCordon,
		annotationsToBeRemoved,
		labelsToRemove,
		labelsMap,
		cleanup,
	); err != nil {
		if errors.Is(err, errUnconfirmedHandoff) {
			slog.WarnContext(ctx, "Keeping quarantine for an unfinished validation handoff",
				"node", event.NodeName, "error", err)

			return true, nil
		}

		slog.ErrorContext(ctx, "Failed to untaint and uncordon node", "node", event.NodeName, "error", err)
		countProcessingError(err, "untaint_and_uncordon_error")
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("fault_quarantine.error.type", "untaint_and_uncordon_error"),
			attribute.String("fault_quarantine.error.message", err.Error()),
		)

		// As when the annotation update fails, the event gets no status unless the update was refused, so cold start
		// replays it. Otherwise the node would stay cordoned although every check recovered.
		return true, recoveryNotUpdated(fmt.Errorf("failed to untaint and uncordon node %s: %w", event.NodeName, err))
	}

	r.updateUncordonMetrics(ctx, event.NodeName, taintsToBeRemoved, ruleLabelsToRemove, isUnCordon)

	span.SetAttributes(
		attribute.Bool("fault_quarantine.action.uncordon", isUnCordon),
		attribute.Bool("fault_quarantine.taints.removed", len(taintsToBeRemoved) > 0),
	)

	return false, nil
}

// A restart can disable validation after a request was sent but before its
// creation was confirmed. Do not remove the quarantine that protects the retry.
func (r *Reconciler) checkUnconfirmedHandoffs(node *corev1.Node) error {
	if r.nodeStore != nil {
		return nil // NodeHealth does not use the database handoff.
	}

	h, err := annotationutil.ReadHandoffs(node.Annotations[annotationutil.HandoffKey])
	if err != nil {
		return fmt.Errorf("%w: %w", errUnconfirmedHandoff, err)
	}

	for _, entry := range h.Entries {
		if entry.State != annotationutil.Confirmed {
			return fmt.Errorf("%w: request %q is %s", errUnconfirmedHandoff, entry.RequestName, entry.State)
		}
	}

	return nil
}

func (r *Reconciler) buildUncordonLabelsToRemove(ruleLabelsToRemove []config.Label,
	validationRequestCreated bool) []string {
	labelsToRemove := []string{statemanager.NVSentinelStateLabelKey}
	if !validationRequestCreated {
		labelsToRemove = append(labelsToRemove, r.cordonedByLabelKey, r.cordonedReasonLabelKey, r.cordonedTimestampLabelKey)
	}

	for _, label := range ruleLabelsToRemove {
		labelsToRemove = append(labelsToRemove, label.Key)
	}

	return labelsToRemove
}

func (r *Reconciler) createValidationRequestIfRequested(ctx context.Context, event *protos.HealthEvent,
	annotations map[string]string) (bool, validation.Cleanup, error) {
	sources := annotations[common.QuarantineValidationHealthEventAnnotationKey]
	if r.validationClient == nil || sources == "" {
		return false, nil, nil
	}

	node, err := r.getNode(ctx, event.NodeName)
	if err != nil {
		return false, nil, err
	}

	tests, session, err := r.validationClient.FetchValidationTestsFromQuarantineSession(ctx, node, sources)
	if err != nil {
		return false, nil, fmt.Errorf("aggregate validation session: %w", err)
	}

	if len(tests) == 0 {
		return false, nil, nil
	}

	traceID := tracing.TraceIDFromMetadata(event.GetMetadata())

	spanID := tracing.SpanIDFromSpan(tracing.SpanFromContext(ctx))
	if r.validationClient.UsesHandoff() {
		cleanup, err := r.validationClient.PrepareHandoff(ctx, node, annotations, tests, session,
			event.GetId(), traceID, spanID)

		return true, cleanup, err
	}

	return true, nil, r.validationClient.CreateValidationRequest(ctx, node, tests, session, traceID, spanID)
}

// prepareUncordonParams prepares parameters for uncordoning a node
func (r *Reconciler) prepareUncordonParams(
	event *protos.HealthEvent,
	annotations map[string]string,
) ([]config.Taint, []string, []config.Label, bool, map[string]string, error) {
	var (
		annotationsToBeRemoved = []string{}
		taintsToBeRemoved      []config.Taint
		isUnCordon             = false
		labelsMap              = map[string]string{}
	)

	quarantineAnnotationEventTaintsAppliedStr, taintsExists :=
		annotations[common.QuarantineHealthEventAppliedTaintsAnnotationKey]
	if taintsExists && quarantineAnnotationEventTaintsAppliedStr != "" {
		annotationsToBeRemoved = append(annotationsToBeRemoved,
			common.QuarantineHealthEventAppliedTaintsAnnotationKey)

		var allTaints []config.Taint
		if err := json.Unmarshal([]byte(quarantineAnnotationEventTaintsAppliedStr), &allTaints); err != nil {
			return nil, nil, nil, false, nil, fmt.Errorf(
				"failed to unmarshal taints annotation for node %s: %w", event.NodeName, err,
			)
		}

		for _, t := range allTaints {
			if !t.PreExisting {
				taintsToBeRemoved = append(taintsToBeRemoved, t)
			}
		}
	}

	labelsToBeRemoved, labelAnnotationsToRemove, err := appliedLabelsRemovalParams(annotations)
	if err != nil {
		return nil, nil, nil, false, nil, fmt.Errorf(
			"failed to unmarshal labels annotation for node %s: %w", event.NodeName, err,
		)
	}

	annotationsToBeRemoved = append(annotationsToBeRemoved, labelAnnotationsToRemove...)

	quarantineAnnotationEventIsCordonStr, cordonExists :=
		annotations[common.QuarantineHealthEventIsCordonedAnnotationKey]
	if cordonExists && quarantineAnnotationEventIsCordonStr == common.QuarantineHealthEventIsCordonedAnnotationValueTrue {
		annotationsToBeRemoved = append(annotationsToBeRemoved,
			common.QuarantineHealthEventIsCordonedAnnotationKey)

		cordonPreExistingStr := annotations[common.QuarantineHealthEventCordonPreExistingAnnotationKey]
		if cordonPreExistingStr == common.QuarantineHealthEventCordonPreExistingAnnotationValue {
			annotationsToBeRemoved = append(annotationsToBeRemoved,
				common.QuarantineHealthEventCordonPreExistingAnnotationKey)
		} else {
			isUnCordon = true
			labelsMap[r.uncordonedByLabelKey] = cordonlabels.ServiceName
			labelsMap[r.uncordonedTimestampLabelKey] = time.Now().UTC().Format(cordonlabels.TimestampFormat)
		}
	}

	return taintsToBeRemoved, annotationsToBeRemoved, labelsToBeRemoved, isUnCordon, labelsMap, nil
}

func (r *Reconciler) updateUncordonMetrics(
	ctx context.Context,
	nodeName string,
	taintsToBeRemoved []config.Taint,
	labelsToBeRemoved []config.Label,
	isUnCordon bool,
) {
	if r.config.DryRun {
		metrics.DryRunActions.WithLabelValues(metrics.DryRunActionUnquarantine).Inc()
		return
	}

	metrics.TotalNodesUnquarantined.WithLabelValues(nodeName).Inc()
	metrics.CurrentQuarantinedNodes.WithLabelValues(nodeName).Set(0)
	slog.InfoContext(ctx, "Set currentQuarantinedNodes to 0 for unquarantined node", "node", nodeName)

	for _, taint := range taintsToBeRemoved {
		metrics.TaintsRemoved.WithLabelValues(taint.Key, taint.Effect).Inc()
	}

	for _, label := range labelsToBeRemoved {
		metrics.LabelsRemoved.WithLabelValues(label.Key).Inc()
	}

	if isUnCordon {
		metrics.CordonsRemoved.Inc()
	}
}

func formatCordonOrUncordonReasonValue(input string, length int) string {
	formatted := labelValueRegex.ReplaceAllString(input, "-")

	if len(formatted) > length {
		formatted = formatted[:length]
	}

	// Ensure it starts and ends with an alphanumeric character
	formatted = strings.Trim(formatted, "-")

	return formatted
}

// getNodeQuarantineAnnotations retrieves the node's quarantine annotations.
func (r *Reconciler) getNodeQuarantineAnnotations(ctx context.Context, nodeName string) (map[string]string, error) {
	node, err := r.getNode(ctx, nodeName)
	if err != nil {
		return nil, fmt.Errorf("failed to get node: %w", err)
	}

	slog.DebugContext(ctx, "Retrieved quarantine annotations for node", "node", nodeName)

	return quarantineAnnotationsOf(node), nil
}

// quarantineAnnotationsOf returns only the quarantine annotations of a node.
func quarantineAnnotationsOf(node *corev1.Node) map[string]string {
	quarantineAnnotations := make(map[string]string)

	for _, key := range common.QuarantineAnnotationKeys {
		if value, exists := node.Annotations[key]; exists {
			quarantineAnnotations[key] = value
		}
	}

	return quarantineAnnotations
}

// getNode bypasses the informer during recovery so reconciliation uses current node state.
// A node deleted before replay is a permanent event error. Outside recovery the
// client checks whether the informer has caught up with its writes, and a node
// that neither the informer nor the API server has is a permanent event error too.
func (r *Reconciler) getNode(ctx context.Context, nodeName string) (*corev1.Node, error) {
	if coldstart.IsRecoveryContext(ctx) {
		node, err := coldstart.GetRecoveryNode(ctx, nodeName, func() (*corev1.Node, error) {
			return r.k8sClient.Clientset.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		})
		if err != nil {
			wrappedErr := fmt.Errorf("failed to get node from API server during cold start: %w", err)
			if apierrors.IsNotFound(err) {
				return nil, coldstart.PermanentError(wrappedErr)
			}

			return nil, wrappedErr
		}

		return node, nil
	}

	return r.k8sClient.GetNode(ctx, nodeName)
}

func (r *Reconciler) cleanupManualAnnotation(ctx context.Context, nodeName string,
	annotations map[string]string, annotationKey string) error {
	if _, exists := annotations[annotationKey]; !exists {
		return nil
	}

	slog.InfoContext(ctx, "Removing manual annotation from node before applying new quarantine",
		"node", nodeName, "annotation", annotationKey)

	updateFn := func(node *corev1.Node) error {
		if node.Annotations == nil {
			return nil
		}

		delete(node.Annotations, annotationKey)

		return nil
	}

	if err := r.k8sClient.UpdateNode(ctx, nodeName, updateFn); err != nil {
		return fmt.Errorf("failed to remove manual annotation %s from node %s: %w", annotationKey, nodeName, err)
	}

	return nil
}

// handleManualUncordon cleans a node that was manually uncordoned while having FQ annotations.
// annotations are the node's quarantine annotations as read from the API server. The caller
// cancels the events in the datastore before this (cancel_retry.go). It returns the annotation
// keys it removed.
func (r *Reconciler) handleManualUncordon(
	ctx context.Context,
	nodeName string,
	annotations map[string]string,
) ([]string, error) {
	ctx, span := tracing.StartSpan(ctx, "fault_quarantine.manual_uncordon")
	defer span.End()

	span.SetAttributes(attribute.String("fault_quarantine.node_name", nodeName))

	// Remove the applied taints annotation (but keep the taints themselves on the node).
	annotationsToRemove := appendIfPresent(annotations, nil, manualUnquarantineAnnotationKeys...)
	labelsToRemove := []string{statemanager.NVSentinelStateLabelKey}

	// The rule labels are deliberately left on the node, as the taints are: a
	// manual uncordon means an operator took the node over, so fault-quarantine
	// leaves the fault markings in place. TestE2ECordonAndTaint_ManualUncordon
	// asserts this.
	//
	// The cordon bookkeeping labels (cordon-by/cordon-reason/cordon-timestamp)
	// are removed here, as the automatic uncordon path already does. The manual
	// path historically left them behind, so a node returned to service kept
	// cordon-by=NVSentinel and any consumer attributing a cordon would
	// mis-attribute the node's next cordon. They are removed only when NVSentinel
	// still owns the cordon-by label: some users reuse the same key for their own
	// purposes and a blind removal would drop their label. The ownership guard is
	// carried into the update callback (see ConditionalLabelRemoval) so it is
	// re-checked against the freshly fetched Node on every conflict retry, not
	// decided once from a possibly stale cache.
	cordonLabels := &informer.ConditionalLabelRemoval{
		Keys:       []string{r.cordonedByLabelKey, r.cordonedReasonLabelKey, r.cordonedTimestampLabelKey},
		GuardKey:   r.cordonedByLabelKey,
		GuardValue: cordonlabels.ServiceName,
	}

	labelAnnotationsToRemove, _, err := appliedLabelCleanupParams(annotations)
	if err != nil {
		return nil, fmt.Errorf("failed to read applied labels for manually uncordoned node %s: %w", nodeName, err)
	}

	annotationsToRemove = append(annotationsToRemove, labelAnnotationsToRemove...)

	slog.DebugContext(ctx, "Prepared annotations to remove", "node", nodeName, "count", len(annotationsToRemove))

	newAnnotations := map[string]string{
		common.QuarantinedNodeUncordonedManuallyAnnotationKey: common.QuarantinedNodeUncordonedManuallyAnnotationValue,
	}

	if err := r.k8sClient.HandleManualUncordonCleanup(
		ctx,
		nodeName,
		annotationsToRemove,
		newAnnotations,
		labelsToRemove,
		cordonLabels,
	); err != nil {
		slog.ErrorContext(ctx, "Failed to clean up manually uncordoned node", "node", nodeName, "error", err)
		countProcessingError(err, "manual_uncordon_cleanup_error")

		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("fault_quarantine.error.type", "manual_uncordon_cleanup_error"),
			attribute.String("fault_quarantine.error.message", err.Error()),
		)

		return nil, fmt.Errorf("failed to clean up manually uncordoned node %s: %w", nodeName, err)
	}

	slog.DebugContext(ctx, "Successfully completed K8s cleanup for manual uncordon", "node", nodeName)

	slog.InfoContext(ctx, "Set currentQuarantinedNodes to 0 for manually uncordoned node", "node", nodeName)
	metrics.CurrentQuarantinedNodes.WithLabelValues(nodeName).Set(0)
	metrics.TotalNodesManuallyUncordoned.WithLabelValues(nodeName).Inc()

	slog.InfoContext(ctx, "Successfully completed manual uncordon handling", "node", nodeName)

	return annotationsToRemove, nil
}

// handleDryRunQuarantineOnNodeChange handles a cordon or taint change on a node whose
// quarantine was recorded in dry run. Nothing was cordoned or tainted, so it is not a
// manual uncordon or untaint. In dry run the record is kept. Otherwise dry run has been
// switched off. The caller cancels its events first (cancel_retry.go) and the record is
// discarded here, so node-drainer does not act on a quarantine that was never applied. It
// returns the annotation keys it removed.
func (r *Reconciler) handleDryRunQuarantineOnNodeChange(
	ctx context.Context,
	nodeName string,
	annotations map[string]string,
) ([]string, error) {
	if r.config.DryRun {
		slog.DebugContext(ctx, "Ignoring node change for a dry-run quarantine", "node", nodeName)
		return nil, nil
	}

	annotationsToRemove := appendIfPresent(annotations, nil, manualUnquarantineAnnotationKeys...)

	labelAnnotationsToRemove, _, err := appliedLabelCleanupParams(annotations)
	if err != nil {
		return nil, fmt.Errorf("failed to read applied labels for dry-run quarantine on node %s: %w", nodeName, err)
	}

	annotationsToRemove = append(annotationsToRemove, labelAnnotationsToRemove...)

	if err := r.k8sClient.HandleManualUntaintCleanup(ctx, nodeName, annotationsToRemove, nil, nil); err != nil {
		countProcessingError(err, "dry_run_quarantine_cleanup_error")
		return nil, fmt.Errorf("failed to discard dry-run quarantine on node %s: %w", nodeName, err)
	}

	slog.InfoContext(ctx, "Discarded quarantine recorded in dry run", "node", nodeName)

	return annotationsToRemove, nil
}

func appendIfPresent(annotations map[string]string, toRemove []string, keys ...string) []string {
	for _, key := range keys {
		if _, exists := annotations[key]; exists {
			toRemove = append(toRemove, key)
		}
	}

	return toRemove
}

// handleManualUntaint cleans a node that was manually untainted while having FQ annotations, as
// handleManualUncordon does for an uncordon.
func (r *Reconciler) handleManualUntaint(
	ctx context.Context,
	nodeName string,
	annotations map[string]string,
) ([]string, error) {
	ctx, span := tracing.StartSpan(ctx, "fault_quarantine.manual_untaint")
	defer span.End()

	span.SetAttributes(attribute.String("fault_quarantine.node_name", nodeName))

	labelsToRemove := []string{statemanager.NVSentinelStateLabelKey}

	annotationsToRemove := appendIfPresent(annotations, nil, manualUnquarantineAnnotationKeys...)

	// As on manual uncordon, the rule labels stay on the node by design.
	labelAnnotationsToRemove, _, err := appliedLabelCleanupParams(annotations)
	if err != nil {
		return nil, fmt.Errorf("failed to read applied labels for manually untainted node %s: %w", nodeName, err)
	}

	annotationsToRemove = append(annotationsToRemove, labelAnnotationsToRemove...)

	slog.DebugContext(ctx, "Prepared annotations to remove", "node", nodeName, "count", len(annotationsToRemove))

	newAnnotations := map[string]string{
		common.QuarantinedNodeIsUntaintedManuallyAnnotationKey: common.QuarantinedNodeIsUntaintedManuallyAnnotationValue,
	}

	if err := r.k8sClient.HandleManualUntaintCleanup(
		ctx,
		nodeName,
		annotationsToRemove,
		newAnnotations,
		labelsToRemove,
	); err != nil {
		slog.ErrorContext(ctx, "Failed to clean up manually untainted node", "node", nodeName, "error", err)
		countProcessingError(err, "manual_untaint_cleanup_error")
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("fault_quarantine.error.type", "manual_untaint_cleanup_error"),
			attribute.String("fault_quarantine.error.message", err.Error()),
		)

		return nil, fmt.Errorf("failed to clean up manually untainted node %s: %w", nodeName, err)
	}

	slog.DebugContext(ctx, "Successfully completed K8s cleanup for manual untaint", "node", nodeName)

	// Reset the quarantine gauge metric since the node is no longer quarantined
	metrics.CurrentQuarantinedNodes.WithLabelValues(nodeName).Set(0)
	metrics.TotalNodesManuallyUntainted.WithLabelValues(nodeName).Inc()
	slog.InfoContext(ctx, "Set currentQuarantinedNodes to 0 after manual untaint", "node", nodeName)

	slog.InfoContext(ctx, "Successfully completed manual untaint handling", "node", nodeName)

	return annotationsToRemove, nil
}

func appliedLabelsRemovalParams(annotations map[string]string) ([]config.Label, []string, error) {
	appliedLabelsJSON := annotations[common.QuarantineHealthEventAppliedLabelsAnnotationKey]
	if appliedLabelsJSON == "" {
		return nil, nil, nil
	}

	var persistedLabels []config.AppliedLabel
	if err := json.Unmarshal([]byte(appliedLabelsJSON), &persistedLabels); err != nil {
		return nil, nil, fmt.Errorf("unmarshal applied labels annotation: %w", err)
	}

	appliedLabels := make([]config.Label, 0, len(persistedLabels))
	for _, label := range persistedLabels {
		appliedLabels = append(appliedLabels, config.Label{Key: label.Key, Value: label.Value})
	}

	return appliedLabels, []string{common.QuarantineHealthEventAppliedLabelsAnnotationKey}, nil
}

func appliedLabelCleanupParams(annotations map[string]string) ([]string, []string, error) {
	appliedLabels, annotationKeys, err := appliedLabelsRemovalParams(annotations)
	if err != nil {
		return nil, nil, err
	}

	keys := make([]string, 0, len(appliedLabels))
	for _, label := range appliedLabels {
		if label.Key != "" {
			keys = append(keys, label.Key)
		}
	}

	return annotationKeys, keys, nil
}
