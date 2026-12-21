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

package initializer

import (
	"context"
	"fmt"

	"log/slog"
	"time"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/metadata"
	"k8s.io/client-go/rest"

	"github.com/nvidia/nvsentinel/commons/pkg/ruleset"
	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/config"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/fleetlimit"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/metrics"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/reconciler"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/remediation"
	"github.com/nvidia/nvsentinel/store-client/pkg/client"
	storeconfig "github.com/nvidia/nvsentinel/store-client/pkg/config"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	_ "github.com/nvidia/nvsentinel/store-client/pkg/datastore/providers"
	"github.com/nvidia/nvsentinel/store-client/pkg/watcher"
	ctrlruntimeClient "sigs.k8s.io/controller-runtime/pkg/client"
	crmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
)

type InitializationParams struct {
	Config             *rest.Config
	TomlConfigPath     string
	DryRun             bool
	EnableLogCollector bool
}

type Components struct {
	FaultRemediationReconciler *reconciler.FaultRemediationReconciler
	// NodeStore is the NodeStore of fault-remediation in Kubernetes mode (ADR-067), and nil with a database. main.go
	// runs the NodeStore loop when it is set.
	NodeStore datastore.NodeStore
	// FleetLimit counts the nodes with a fault past the first tier of its escalation ladder. It is set only when
	// escalation is enabled with a database, and main.go runs it.
	FleetLimit *fleetlimit.Limiter
}

func InitializeAll(
	ctx context.Context,
	params InitializationParams,
	ctrlruntimeClient ctrlruntimeClient.Client,
	nodeReader ctrlruntimeClient.Reader,
) (*Components, error) {
	slog.Info("Starting fault remediation module initialization")

	datastoreConfig, err := datastore.LoadDatastoreConfig()
	if err != nil {
		return nil, fmt.Errorf("failed to load datastore configuration: %w", err)
	}

	if datastoreConfig.Provider == datastore.ProviderKubernetes {
		return initializeNodeStore(ctx, params, ctrlruntimeClient, nodeReader, datastoreConfig)
	}

	tokenConfig, tomlConfig, err := loadTokenAndTomlConfig(params)
	if err != nil {
		return nil, err
	}

	builder := client.GetPipelineBuilder()
	pipeline := builder.BuildQuarantinedAndDrainedNodesPipeline()

	if params.DryRun {
		slog.Info("Running in dry-run mode")
	}

	if params.EnableLogCollector {
		slog.Info("Log collector enabled")
	}

	remediationClient, stateManager, err := initRemediationAndStateManager(params.Config, ctrlruntimeClient,
		params.DryRun, tomlConfig)
	if err != nil {
		return nil, err
	}

	ruleSets, err := ruleset.Compile(tomlConfig.RuleSets)
	if err != nil {
		return nil, fmt.Errorf("failed to compile rule sets: %w", err)
	}

	metrics.RuleSets.Init(ruleSets.Names()...)

	slog.Info("Successfully initialized client")

	ds, watcherInstance, healthEventStore, resumeControlDecision, err := initDatastoreAndWatcher(
		ctx, pipeline, datastoreConfig,
	)
	if err != nil {
		return nil, err
	}

	clientTokenConfig := client.TokenConfig{
		ClientName:      tokenConfig.ClientName,
		TokenDatabase:   tokenConfig.TokenDatabase,
		TokenCollection: tokenConfig.TokenCollection,
	}

	reconcilerCfg := reconciler.ReconcilerConfig{
		DataStoreConfig:    *datastoreConfig,
		TokenConfig:        clientTokenConfig,
		Pipeline:           pipeline,
		RemediationClient:  remediationClient,
		StateManager:       stateManager,
		NodeReader:         nodeReader,
		EnableLogCollector: params.EnableLogCollector,
		UpdateMaxRetries:   tomlConfig.UpdateRetry.MaxRetries,
		UpdateRetryDelay:   time.Duration(tomlConfig.UpdateRetry.RetryDelaySeconds) * time.Second,
		StartFresh:         resumeControlDecision.StartFresh,
		ColdStartAfterTime: resumeControlDecision.ColdStartCutoff,
		RuleSets:           ruleSets,
	}

	limiter, fleetLimit, err := newFleetLimit(params.Config, tomlConfig)
	if err != nil {
		return nil, err
	}

	reconcilerCfg.FleetLimit = fleetLimit

	slog.Info("Initialization completed successfully")

	return &Components{
		FaultRemediationReconciler: reconciler.NewFaultRemediationReconciler(
			ds, watcherInstance, healthEventStore, reconcilerCfg, params.DryRun),
		FleetLimit: limiter,
	}, nil
}

// newFleetLimit returns the limiter of escalation.maxConcurrentNodes, twice: as the limiter that main.go runs and as
// the fleet limit of the reconciler. Both are nil when escalation is disabled.
func newFleetLimit(restConfig *rest.Config,
	tomlConfig *config.TomlConfig) (*fleetlimit.Limiter, reconciler.FleetLimit, error) {
	if !tomlConfig.Escalation.Enabled {
		return nil, nil, nil
	}

	metadataClient, err := metadata.NewForConfig(restConfig)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create the metadata client of the fleet limit: %w", err)
	}

	limiter := fleetlimit.New(metadataClient, tomlConfig.Escalation.MaxConcurrentNodes,
		reconciler.CountsAgainstFleetLimit(tomlConfig.RemediationActions))

	return limiter, limiter, nil
}

// initializeNodeStore builds the components of Kubernetes mode (ADR-067). This mode keeps no resume token, so it reads
// no MongoDB setting and builds no change stream. The NodeStore uses the client configuration of the manager, with its
// audit wrapper. The remediation client reads with no cache.
func initializeNodeStore(
	ctx context.Context,
	params InitializationParams,
	managerClient ctrlruntimeClient.Client,
	nodeReader ctrlruntimeClient.Reader,
	datastoreConfig *datastore.DataStoreConfig,
) (*Components, error) {
	slog.Info("Running in Kubernetes mode", "dryRun", params.DryRun, "logCollector", params.EnableLogCollector)

	tomlConfig, err := config.Load(params.TomlConfigPath)
	if err != nil {
		return nil, err
	}

	// A pass can run right after the pass that created a log-collector Job. The manager client lists Jobs from its
	// cache, which can miss that Job, and the pass then creates a second Job. So this client has no cache.
	liveClient, err := ctrlruntimeClient.New(params.Config, ctrlruntimeClient.Options{
		Scheme: managerClient.Scheme(), Mapper: managerClient.RESTMapper(),
	})
	if err != nil {
		return nil, fmt.Errorf("error creating the client of the remediation client: %w", err)
	}

	remediationClient, stateManager, err := initRemediationAndStateManager(params.Config, liveClient,
		params.DryRun, tomlConfig)
	if err != nil {
		return nil, err
	}

	ruleSets, err := ruleset.Compile(tomlConfig.RuleSets)
	if err != nil {
		return nil, fmt.Errorf("failed to compile rule sets: %w", err)
	}

	metrics.RuleSets.Init(ruleSets.Names()...)

	datastoreConfig.RESTConfig = params.Config
	datastoreConfig.MetricsRegisterer = crmetrics.Registry

	ds, err := datastore.NewDataStore(ctx, *datastoreConfig)
	if err != nil {
		return nil, fmt.Errorf("error initializing datastore: %w", err)
	}

	reconcilerCfg := reconciler.ReconcilerConfig{
		RemediationClient:  remediationClient,
		StateManager:       stateManager,
		NodeReader:         nodeReader,
		EnableLogCollector: params.EnableLogCollector,
		RuleSets:           ruleSets,
	}

	return &Components{
		FaultRemediationReconciler: reconciler.NewFaultRemediationReconciler(
			ds, nil, ds.HealthEventStore(), reconcilerCfg, params.DryRun),
		NodeStore: ds.NodeStore(datastore.ConsumerFaultRemediation),
	}, nil
}

func loadTokenAndTomlConfig(params InitializationParams) (*storeconfig.TokenConfig, *config.TomlConfig, error) {
	tokenConfig, err := storeconfig.TokenConfigFromEnv("fault-remediation")
	if err != nil {
		return nil, nil, fmt.Errorf("failed to load token configuration: %w", err)
	}

	tomlConfig, err := config.Load(params.TomlConfigPath)
	if err != nil {
		return nil, nil, err
	}

	return &tokenConfig, tomlConfig, nil
}

func initRemediationAndStateManager(
	restConfig *rest.Config,
	ctrlruntimeClient ctrlruntimeClient.Client,
	dryRun bool,
	tomlConfig *config.TomlConfig,
) (*remediation.FaultRemediationClient, statemanager.StateManager, error) {
	remediationClient, err := remediation.NewRemediationClient(ctrlruntimeClient, dryRun, *tomlConfig)
	if err != nil {
		return nil, nil, fmt.Errorf("error while initializing remediation client: %w", err)
	}

	kubeClient, err := kubernetes.NewForConfig(restConfig)
	if err != nil {
		return nil, nil, fmt.Errorf("error init kube client for state manager: %w", err)
	}

	stateManager := statemanager.NewStateManager(kubeClient)

	return remediationClient, stateManager, nil
}

func initDatastoreAndWatcher(
	ctx context.Context,
	pipeline datastore.Pipeline,
	datastoreConfig *datastore.DataStoreConfig,
) (
	datastore.DataStore,
	datastore.ChangeStreamWatcher,
	datastore.HealthEventStore,
	client.ResumeControlDecision,
	error,
) {
	// This service serves only controller-runtime's registry, so store-client's change stream
	// metrics have to be registered there or they never reach /metrics.
	datastoreConfig.MetricsRegisterer = crmetrics.Registry

	ds, err := datastore.NewDataStore(ctx, *datastoreConfig)
	if err != nil {
		return nil, nil, nil, client.ResumeControlDecision{}, fmt.Errorf("error initializing datastore: %w", err)
	}

	watcherConfig := watcher.WatcherConfig{
		Pipeline:       pipeline,
		CollectionName: "HealthEvents",
		ClientName:     "fault-remediation",
	}

	watcherInstance, err := watcher.CreateChangeStreamWatcher(ctx, ds, watcherConfig)
	if err != nil {
		return nil, nil, nil, client.ResumeControlDecision{},
			fmt.Errorf("error initializing change stream watcher: %w", err)
	}

	var resumeControlDecision client.ResumeControlDecision

	type resumeControlDecisionProvider interface {
		ResumeControlDecision() client.ResumeControlDecision
	}

	if provider, ok := watcherInstance.(resumeControlDecisionProvider); ok {
		resumeControlDecision = provider.ResumeControlDecision()
	}

	healthEventStore := ds.HealthEventStore()

	return ds, watcherInstance, healthEventStore, resumeControlDecision, nil
}
