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

// Package initializer bootstraps all node-drainer runtime dependencies
// (Kubernetes clients, datastore, informers, reconciler) and returns
// them as a single Components struct ready for use by main.
package initializer

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"k8s.io/client-go/discovery"
	"k8s.io/client-go/discovery/cached/memory"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/restmapper"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/nvidia/nvsentinel/commons/pkg/auditlogger"
	"github.com/nvidia/nvsentinel/commons/pkg/kubeclient"
	"github.com/nvidia/nvsentinel/commons/pkg/nodecache"
	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/config"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/informers"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/metrics"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/queue"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/reconciler"
	"github.com/nvidia/nvsentinel/store-client/pkg/adapter"
	"github.com/nvidia/nvsentinel/store-client/pkg/client"
	sdkconfig "github.com/nvidia/nvsentinel/store-client/pkg/config"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	_ "github.com/nvidia/nvsentinel/store-client/pkg/datastore/providers"
)

// InitializationParams holds the configuration paths and flags needed to bootstrap the node-drainer.
type InitializationParams struct {
	DatabaseClientCertMountPath string
	KubeconfigPath              string
	TomlConfigPath              string
	MetricsPort                 string
	DryRun                      bool
	KubernetesClientRateLimits  kubeclient.RateLimitConfig
	RequeueBackoffBase          time.Duration
}

// Components holds the initialized runtime dependencies returned by InitializeAll.
type Components struct {
	Informers          *informers.Informers
	EventWatcher       client.ChangeStreamWatcher
	QueueManager       queue.EventQueueManager
	Reconciler         *reconciler.Reconciler
	DatabaseClient     client.DatabaseClient
	DataStore          datastore.DataStore
	CustomDrainEnabled bool
	StartFresh         bool
	ColdStartAfterTime time.Time
	// NodeStore is set only with the kubernetes datastore provider (ADR-067). main.go then runs the NodeStore loop,
	// and EventWatcher and DatabaseClient are nil.
	NodeStore datastore.NodeStore
}

// InitializeAll creates all node-drainer runtime dependencies from the given params and returns them as Components.
func InitializeAll(ctx context.Context, params InitializationParams) (*Components, error) {
	slog.InfoContext(ctx, "Starting node drainer initialization")

	configs, err := loadConfigurations(params)
	if err != nil {
		return nil, fmt.Errorf("failed to load configurations: %w", err)
	}

	pipeline := config.NewQuarantinePipeline()

	if params.DryRun {
		slog.InfoContext(ctx, "Running in dry-run mode")
	}

	configurePartialDrain(ctx, configs.tomlCfg)

	kube, err := initializeKubeComponents(ctx, params, configs.tomlCfg)
	if err != nil {
		return nil, err
	}

	stateManager := initializeStateManager(kube.clientSet)

	// IMPORTANT: Preserves ClientName="node-drainer" for resume token lookups
	clientTokenConfig := client.TokenConfig{
		ClientName:      configs.tokenConfig.ClientName,
		TokenDatabase:   configs.tokenConfig.TokenDatabase,
		TokenCollection: configs.tokenConfig.TokenCollection,
	}

	reconcilerCfg := createReconcilerConfig(
		*configs.tomlCfg, configs.databaseConfig, clientTokenConfig, stateManager,
		params.RequeueBackoffBase,
	)

	if configs.dsConfig.Provider == datastore.ProviderKubernetes {
		return initializeNodeStoreComponents(ctx, params, configs, kube, reconcilerCfg)
	}

	ds, err := datastore.NewDataStore(ctx, *configs.dsConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create datastore: %w", err)
	}

	closeOnErr := true

	defer closeOnError(&closeOnErr, ds.Close, "datastore")

	slog.DebugContext(ctx, "Created datastore", "provider", configs.dsConfig.Provider)

	dsComponents, err := initializeDatastoreComponents(ctx, ds, clientTokenConfig.ClientName, pipeline)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize datastore components: %w", err)
	}

	defer closeOnError(&closeOnErr, dsComponents.databaseClient.Close, "database client")

	reconcilerInstance, err := initializeReconciler(
		reconcilerCfg, params.DryRun, kube.clientSet, kube.informers,
		dsComponents.databaseClient, ds.HealthEventStore(), kube.dynamicClient, kube.restMapper,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize reconciler: %w", err)
	}

	queueManager := reconcilerInstance.GetQueueManager()

	slog.InfoContext(ctx, "Initialization completed successfully")

	closeOnErr = false

	return &Components{
		Informers:          kube.informers,
		EventWatcher:       dsComponents.eventWatcher,
		QueueManager:       queueManager,
		Reconciler:         reconcilerInstance,
		DatabaseClient:     dsComponents.databaseClient,
		DataStore:          ds,
		CustomDrainEnabled: configs.tomlCfg.CustomDrain.Enabled,
		StartFresh:         dsComponents.resumeControlDecision.StartFresh,
		ColdStartAfterTime: dsComponents.resumeControlDecision.ColdStartCutoff,
	}, nil
}

// initializeNodeStoreComponents builds the components of Kubernetes mode (ADR-067). The datastore reads the NodeHealth
// objects with the Kubernetes client configuration of the module: its kubeconfig, QPS, burst and audit wrapper. There
// is no database client and no change stream.
func initializeNodeStoreComponents(ctx context.Context, params InitializationParams, configs *initConfigs,
	kube *kubeComponents, reconcilerCfg config.ReconcilerConfig) (*Components, error) {
	configs.dsConfig.RESTConfig = kube.restConfig

	ds, err := datastore.NewDataStore(ctx, *configs.dsConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create datastore: %w", err)
	}

	reconcilerInstance, err := reconciler.NewReconciler(reconcilerCfg, params.DryRun, kube.clientSet, kube.informers,
		nil, ds.HealthEventStore(), kube.dynamicClient, kube.restMapper)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize reconciler: %w", err)
	}

	slog.InfoContext(ctx, "Initialization completed successfully", "provider", configs.dsConfig.Provider)

	return &Components{
		Informers:          kube.informers,
		QueueManager:       reconcilerInstance.GetQueueManager(),
		Reconciler:         reconcilerInstance,
		DataStore:          ds,
		CustomDrainEnabled: configs.tomlCfg.CustomDrain.Enabled,
		NodeStore:          ds.NodeStore(datastore.ConsumerNodeDrainer),
	}, nil
}

// kubeComponents holds the Kubernetes clients and the informers they feed.
type kubeComponents struct {
	clientSet     kubernetes.Interface
	dynamicClient dynamic.Interface
	restMapper    *restmapper.DeferredDiscoveryRESTMapper
	informers     *informers.Informers
	restConfig    *rest.Config // the client configuration of the module, for the kubernetes datastore
}

// initializeKubeComponents builds the Kubernetes clients and the informers. The pod drain
// policies and the custom drain node selector are compiled here because the informers need
// their label keys: those, plus any fields a Node rule reads, are what the caches keep.
func initializeKubeComponents(
	ctx context.Context, params InitializationParams, tomlCfg *config.TomlConfig,
) (*kubeComponents, error) {
	clientSet, restConfig, err := initializeKubernetesClient(params)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize kubernetes client: %w", err)
	}

	slog.InfoContext(ctx, "Successfully initialized kubernetes client")

	dynamicClient, restMapper, err := initializeDynamicClientAndMapper(restConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize dynamic client and mapper: %w", err)
	}

	podPolicies, err := config.CompilePodDrainPolicies(tomlCfg.PodDrainPolicies)
	if err != nil {
		return nil, fmt.Errorf("failed to compile pod drain policies: %w", err)
	}

	customDrainNodes, err := config.CompileCustomDrainNodeSelector(tomlCfg.CustomDrain)
	if err != nil {
		return nil, fmt.Errorf("failed to compile custom drain node selector: %w", err)
	}

	nodeFields := informers.NodeFieldsWithRules(customDrainNodes.LabelKeys(),
		config.NodeRuleExpressions(tomlCfg.RuleSets))
	logNodeCacheFields(ctx, nodeFields)

	informersInstance, err := initializeInformers(
		clientSet,
		&tomlCfg.NotReadyTimeoutMinutes,
		tomlCfg.DrainOnlyConfiguredDevicePods,
		tomlCfg.PartialRemediationEntityTypes,
		params.DryRun,
		tomlCfg.SystemNamespaces,
		nodeFields,
		podPolicies.LabelKeys()...,
	)
	if err != nil {
		return nil, fmt.Errorf("error while initializing informers: %w", err)
	}

	return &kubeComponents{
		clientSet:     clientSet,
		dynamicClient: dynamicClient,
		restMapper:    restMapper,
		informers:     informersInstance,
		restConfig:    restConfig,
	}, nil
}

// logNodeCacheFields reports which node fields the cache will keep, and warns
// when a Node rule forces every label or reads status. Status is never cached,
// so a rule that reads it sees an empty status. There are no Node rules until
// rule sets are configured, so today this logs the custom-drain label keys,
// the state label, and the annotations node-drainer reads for its own use.
func logNodeCacheFields(ctx context.Context, fields nodecache.Keys) {
	for _, effect := range fields.Effects() {
		logNodeRuleEffect(ctx, effect)
	}

	slog.InfoContext(ctx, "Node cache keeps the fields rules read",
		"labels", fields.RetainedLabelNames(),
		"annotations", fields.RetainedAnnotationNames(),
		"ownLabels", informers.NodeLabelKeys(),
		"ownAnnotations", informers.NodeAnnotationKeys(),
		"spec", fields.HasNodeRule(),
		"managedFields", fields.HasNodeRule() && !fields.PruneManagedFields(),
	)
}

// logNodeRuleEffect warns when one expression makes the cache keep more than
// named keys, or when it reads status that the cache drops.
func logNodeRuleEffect(ctx context.Context, effect nodecache.RuleEffect) {
	if !effect.KeepAllLabels && !effect.KeepAllAnnotations && !effect.ReadsStatus {
		return
	}

	args := []any{
		"expression", effect.Expression,
		"allLabels", effect.KeepAllLabels,
		"allAnnotations", effect.KeepAllAnnotations,
		"readsStatus", effect.ReadsStatus,
	}
	if effect.ParseError != nil {
		args = append(args, "error", effect.ParseError)
	}

	slog.WarnContext(ctx, "Node rule widens the node cache", args...)
}

const cleanupTimeout = 5 * time.Second

func closeOnError(shouldClose *bool, closer func(context.Context) error, resource string) {
	if *shouldClose {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
		defer cancel()

		if cerr := closer(cleanupCtx); cerr != nil {
			slog.Warn("Failed to close resource during error cleanup", "resource", resource, "error", cerr)
		}
	}
}

type initConfigs struct {
	tokenConfig    sdkconfig.TokenConfig
	dsConfig       *datastore.DataStoreConfig
	databaseConfig sdkconfig.DatabaseConfig
	tomlCfg        *config.TomlConfig
}

func loadConfigurations(params InitializationParams) (*initConfigs, error) {
	dsConfig, err := datastore.LoadDatastoreConfig()
	if err != nil {
		return nil, fmt.Errorf("failed to load datastore config: %w", err)
	}

	// Kubernetes mode keeps no resume token, so it needs no database settings (ADR-067).
	var tokenConfig sdkconfig.TokenConfig

	if dsConfig.Provider != datastore.ProviderKubernetes {
		tokenConfig, err = sdkconfig.TokenConfigFromEnv("node-drainer")
		if err != nil {
			return nil, fmt.Errorf("failed to load token configuration: %w", err)
		}
	}

	// Convert to legacy DatabaseConfig interface for compatibility with existing factory.
	// Pass the certificate mount path to the adapter to handle path resolution at runtime.
	databaseConfig := adapter.ConvertDataStoreConfigToLegacyWithCertPath(dsConfig, params.DatabaseClientCertMountPath)

	tomlCfg, err := config.LoadTomlConfig(params.TomlConfigPath)
	if err != nil {
		return nil, fmt.Errorf("error while loading the toml config: %w", err)
	}

	return &initConfigs{
		tokenConfig:    tokenConfig,
		dsConfig:       dsConfig,
		databaseConfig: databaseConfig,
		tomlCfg:        tomlCfg,
	}, nil
}

func initializeDynamicClientAndMapper(
	restConfig *rest.Config,
) (dynamic.Interface, *restmapper.DeferredDiscoveryRESTMapper, error) {
	dynamicClient, err := dynamic.NewForConfig(restConfig)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create dynamic client: %w", err)
	}

	discoveryClient, err := discovery.NewDiscoveryClientForConfig(restConfig)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create discovery client: %w", err)
	}

	cachedClient := memory.NewMemCacheClient(discoveryClient)
	restMapper := restmapper.NewDeferredDiscoveryRESTMapper(cachedClient)

	return dynamicClient, restMapper, nil
}

type datastoreComponents struct {
	databaseClient        client.DatabaseClient
	eventWatcher          client.ChangeStreamWatcher
	resumeControlDecision client.ResumeControlDecision
}

func initializeDatastoreComponents(ctx context.Context, ds datastore.DataStore,
	clientName string, pipeline any) (*datastoreComponents, error) {
	datastoreAdapter, ok := ds.(interface {
		GetDatabaseClient() client.DatabaseClient
		CreateChangeStreamWatcher(
			ctx context.Context, clientName string, pipeline any,
		) (datastore.ChangeStreamWatcher, error)
	})
	if !ok {
		return nil, fmt.Errorf("datastore does not support required operations")
	}

	databaseClient := datastoreAdapter.GetDatabaseClient()

	changeStreamWatcher, err := datastoreAdapter.CreateChangeStreamWatcher(
		ctx, clientName, pipeline)
	if err != nil {
		return nil, fmt.Errorf("failed to create change stream watcher: %w", err)
	}

	var resumeControlDecision client.ResumeControlDecision

	type resumeControlDecisionProvider interface {
		ResumeControlDecision() client.ResumeControlDecision
	}
	if provider, ok := changeStreamWatcher.(resumeControlDecisionProvider); ok {
		resumeControlDecision = provider.ResumeControlDecision()
	}

	// Unwrap for EventWatcher compatibility
	type unwrapper interface {
		Unwrap() client.ChangeStreamWatcher
	}

	unwrapable, ok := changeStreamWatcher.(unwrapper)
	if !ok {
		return nil, fmt.Errorf("watcher does not support unwrapping to client.ChangeStreamWatcher")
	}

	return &datastoreComponents{
		databaseClient:        databaseClient,
		eventWatcher:          unwrapable.Unwrap(),
		resumeControlDecision: resumeControlDecision,
	}, nil
}

func initializeKubernetesClient(params InitializationParams) (kubernetes.Interface, *rest.Config, error) {
	restConfig, err := clientcmd.BuildConfigFromFlags("", params.KubeconfigPath)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to build config: %w", err)
	}

	if err := params.KubernetesClientRateLimits.Apply(restConfig); err != nil {
		return nil, nil, fmt.Errorf("invalid Kubernetes client rate limits: %w", err)
	}

	restConfig.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return auditlogger.NewAuditingRoundTripper(rt)
	})

	clientSet, err := kubernetes.NewForConfig(restConfig)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create kubernetes clientset: %w", err)
	}

	return clientSet, restConfig, nil
}

// initializeInformers creates drain informers with an hourly resync and the configured policy label keys.
func initializeInformers(clientset kubernetes.Interface,
	notReadyTimeoutMinutes *int, drainOnlyConfiguredDevicePods bool, entityTypes model.PartialRemediationEntityTypes,
	dryRun bool, systemNamespaces string, nodeFields nodecache.Keys,
	podLabelKeys ...string) (*informers.Informers, error) {
	return informers.NewInformers(
		clientset,
		time.Hour,
		notReadyTimeoutMinutes,
		drainOnlyConfiguredDevicePods,
		entityTypes,
		dryRun,
		systemNamespaces,
		nodeFields,
		podLabelKeys...,
	)
}

func initializeStateManager(clientSet kubernetes.Interface) statemanager.StateManager {
	return statemanager.NewStateManager(clientSet)
}

func createReconcilerConfig(
	tomlCfg config.TomlConfig,
	databaseConfig sdkconfig.DatabaseConfig,
	tokenConfig client.TokenConfig,
	stateManager statemanager.StateManager,
	requeueBackoffBase time.Duration,
) config.ReconcilerConfig {
	return config.ReconcilerConfig{
		TomlConfig:         tomlCfg,
		DatabaseConfig:     databaseConfig,
		TokenConfig:        tokenConfig,
		StateManager:       stateManager,
		RequeueBackoffBase: requeueBackoffBase,
	}
}

func initializeReconciler(
	cfg config.ReconcilerConfig,
	dryRun bool,
	kubeClient kubernetes.Interface,
	informersInstance *informers.Informers,
	databaseClient client.DatabaseClient,
	healthEventStore datastore.HealthEventStore,
	dynamicClient dynamic.Interface,
	restMapper *restmapper.DeferredDiscoveryRESTMapper,
) (*reconciler.Reconciler, error) {
	// Create adapter to convert client.DatabaseClient to queue.DataStore interface
	dbAdapter := &databaseClientAdapter{client: databaseClient}

	return reconciler.NewReconciler(cfg, dryRun, kubeClient, informersInstance, dbAdapter, healthEventStore,
		dynamicClient, restMapper)
}

// databaseClientAdapter adapts client.DatabaseClient to queue.DataStore interface
type databaseClientAdapter struct {
	client client.DatabaseClient
}

func (a *databaseClientAdapter) UpdateDocument(
	ctx context.Context, filter, update any,
) (*client.UpdateResult, error) {
	return a.client.UpdateDocument(ctx, filter, update)
}

func (a *databaseClientAdapter) FindDocument(
	ctx context.Context, filter any, options *client.FindOneOptions,
) (client.SingleResult, error) {
	return a.client.FindOne(ctx, filter, options)
}

// configurePartialDrain logs the partial drain mode and registers the opt-in entity metric.
func configurePartialDrain(ctx context.Context, tomlCfg *config.TomlConfig) {
	if tomlCfg.PartialDrainEnabled {
		slog.InfoContext(ctx, "Running with partial drain enabled")
	} else {
		slog.InfoContext(ctx, "Running with partial drain disabled")
	}

	if tomlCfg.PartialDrainEntityMetricEnabled {
		metrics.EnablePartialDrainEntityMetric()
		slog.InfoContext(ctx, "Registered node_drainer_partial_drains_total with entity labels")
	}
}
