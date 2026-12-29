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
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/nvidia/nvsentinel/commons/pkg/configmanager"
	"github.com/nvidia/nvsentinel/commons/pkg/kubeclient"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/breaker"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/config"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/informer"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/nodecache"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/nodegroup"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/reconciler"
	"github.com/nvidia/nvsentinel/store-client/pkg/client"
	storeconfig "github.com/nvidia/nvsentinel/store-client/pkg/config"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	_ "github.com/nvidia/nvsentinel/store-client/pkg/datastore/providers"
)

type InitializationParams struct {
	KubeconfigPath              string
	TomlConfigPath              string
	DryRun                      bool
	CircuitBreakerEnabled       bool
	DatabaseClientCertMountPath string
	ManagedNodeLabelKey         string
	ManagedNodeLabelValue       string
	KubernetesClientRateLimits  kubeclient.RateLimitConfig
}

type Components struct {
	Reconciler      *reconciler.Reconciler
	K8sClient       *informer.FaultQuarantineClient
	CircuitBreaker  breaker.CircuitBreaker
	DatastoreConfig *datastore.DataStoreConfig
	Pipeline        any
	TomlConfig      config.TomlConfig
}

func InitializeAll(ctx context.Context, params InitializationParams) (*Components, error) {
	slog.InfoContext(ctx, "Starting fault quarantine module initialization")

	// Load datastore configuration using new pattern
	datastoreConfig, err := datastore.LoadDatastoreConfig()
	if err != nil {
		return nil, fmt.Errorf("failed to load datastore configuration: %w", err)
	}

	// Kubernetes mode keeps no resume token, so it needs no MongoDB settings (ADR-067).
	var tokenConfig storeconfig.TokenConfig

	if datastoreConfig.Provider != datastore.ProviderKubernetes {
		tokenConfig, err = storeconfig.TokenConfigFromEnv("fault-quarantine")
		if err != nil {
			return nil, fmt.Errorf("failed to load token configuration: %w", err)
		}
	}

	builder := client.GetPipelineBuilder()
	pipeline := builder.BuildProcessableHealthEventInsertsPipeline()

	tomlCfg, err := loadTomlConfig(ctx, params.TomlConfigPath)
	if err != nil {
		return nil, err
	}

	if params.DryRun {
		slog.InfoContext(ctx, "Running in dry-run mode")
	}

	// Derived here because the informer sets its cache transform when it is
	// constructed, on the next line, and the rules are already loaded. The
	// evaluators compile the same expressions later, after the cache has
	// synced, which is far too late to decide what the cache keeps.
	retained := nodecache.Derive(tomlCfg, nodecache.Operational{
		ManagedNodeLabelKey: params.ManagedNodeLabelKey,
	})

	k8sClient, err := informer.NewFaultQuarantineClient(
		params.KubeconfigPath, params.DryRun, 30*time.Minute,
		params.ManagedNodeLabelKey, params.ManagedNodeLabelValue, params.KubernetesClientRateLimits,
		retained,
	)
	if err != nil {
		return nil, fmt.Errorf("error while initializing kubernetes client: %w", err)
	}

	slog.InfoContext(ctx, "Successfully initialized kubernetes client with embedded node informer")

	if datastoreConfig.Provider == datastore.ProviderKubernetes {
		// The kubernetes provider builds its NodeHealth client from the client configuration of the module (ADR-067).
		datastoreConfig.RESTConfig = k8sClient.RESTConfig()
		tomlCfg.CircuitBreaker.StandingFloor = 2
	}

	circuitBreaker, err := setupCircuitBreaker(ctx, params, tomlCfg, k8sClient)
	if err != nil {
		return nil, err
	}

	reconcilerCfg := createReconcilerConfig(
		tomlCfg,
		params.DryRun,
		params.CircuitBreakerEnabled,
		datastoreConfig,
		tokenConfig,
		pipeline,
	)

	reconcilerInstance := reconciler.NewReconciler(
		reconcilerCfg,
		k8sClient,
		circuitBreaker,
	)

	slog.InfoContext(ctx, "Initialization completed successfully")

	return &Components{
		Reconciler:      reconcilerInstance,
		K8sClient:       k8sClient,
		CircuitBreaker:  circuitBreaker,
		DatastoreConfig: datastoreConfig,
		Pipeline:        pipeline,
		TomlConfig:      tomlCfg,
	}, nil
}

// loadTomlConfig reads the configuration file. It returns an error for a file that has the
// nodeGroups key, and it logs the warnings of the node group configuration.
func loadTomlConfig(ctx context.Context, path string) (config.TomlConfig, error) {
	var tomlCfg config.TomlConfig

	tomlMetadata, err := configmanager.LoadTOMLConfigWithMetadata(path, &tomlCfg)
	if err != nil {
		return config.TomlConfig{}, fmt.Errorf("error while loading the toml config: %w", err)
	}

	if err := rejectNodeGroupsKey(tomlMetadata.Keys()); err != nil {
		return config.TomlConfig{}, err
	}

	// With no node groups, the only warning is for a key of the fallback breaker, which
	// has no use (ADR-073).
	for _, warning := range nodegroup.Warnings(tomlCfg) {
		slog.WarnContext(ctx, "Node group configuration", "warning", warning)
	}

	return tomlCfg, nil
}

// errNodeGroupsNotActive is the error of a configuration that has the nodeGroups key.
var errNodeGroupsNotActive = errors.New("node groups are not active in this version of fault-quarantine")

// rejectNodeGroupsKey returns an error when the configuration has the nodeGroups key, in
// any spelling of case and with any value (ADR-073). fault-quarantine does not build the
// breaker for node groups yet, so the key would have no effect. A start with it would let
// the operator read the limits of the node groups as active. The change that builds the
// breaker for node groups replaces this check with the validation of the node groups.
//
// keys has the keys of the configuration file, each as the parts of its path. The type
// parameter lets the caller give the key list of the decoder with no conversion.
func rejectNodeGroupsKey[K ~[]string](keys []K) error {
	for _, key := range keys {
		if len(key) > 0 && strings.EqualFold(key[0], "nodeGroups") {
			return fmt.Errorf("%w: remove the %s key from the configuration", errNodeGroupsNotActive, key[0])
		}
	}

	return nil
}

func createReconcilerConfig(
	tomlCfg config.TomlConfig,
	dryRun bool,
	circuitBreakerEnabled bool,
	datastoreConfig *datastore.DataStoreConfig,
	tokenConfig storeconfig.TokenConfig,
	pipeline any,
) reconciler.ReconcilerConfig {
	// Convert store config types to the types expected by reconciler
	clientTokenConfig := client.TokenConfig{
		ClientName:      tokenConfig.ClientName,
		TokenDatabase:   tokenConfig.TokenDatabase,
		TokenCollection: tokenConfig.TokenCollection,
	}

	return reconciler.ReconcilerConfig{
		TomlConfig:            tomlCfg,
		DryRun:                dryRun,
		CircuitBreakerEnabled: circuitBreakerEnabled,
		DataStoreConfig:       datastoreConfig,
		TokenConfig:           clientTokenConfig,
		DatabasePipeline:      pipeline,
	}
}

func setupCircuitBreaker(
	ctx context.Context,
	params InitializationParams,
	tomlCfg config.TomlConfig,
	k8sClient *informer.FaultQuarantineClient,
) (breaker.CircuitBreaker, error) {
	if !params.CircuitBreakerEnabled {
		slog.InfoContext(ctx, "Circuit breaker is disabled, skipping initialization")
		return nil, nil
	}

	// Dry run never cordons, so there is nothing for the breaker to bound.
	if params.DryRun {
		slog.InfoContext(ctx, "Circuit breaker is not created in dry-run mode")
		return nil, nil
	}

	// Use command line parameters if provided, otherwise fall back to TOML config
	cbConfig := tomlCfg.CircuitBreaker

	cb, err := initializeCircuitBreaker(ctx, k8sClient, cbConfig)
	if err != nil {
		return nil, fmt.Errorf("error while initializing circuit breaker: %w", err)
	}

	slog.InfoContext(ctx, "Successfully initialized circuit breaker")

	return cb, nil
}

func initializeCircuitBreaker(
	ctx context.Context,
	k8sClient *informer.FaultQuarantineClient,
	cbConfig config.CircuitBreaker,
) (breaker.CircuitBreaker, error) {
	circuitBreakerName := "circuit-breaker"

	namespace := os.Getenv("POD_NAMESPACE")

	duration, err := time.ParseDuration(cbConfig.Duration)
	if err != nil {
		return nil, fmt.Errorf("invalid circuit breaker duration %q: %w", cbConfig.Duration, err)
	}

	// Bounds are validated by NewSlidingWindowBreaker below, so a caller that builds the
	// config directly cannot bypass the check.

	slog.InfoContext(ctx, "Initializing circuit breaker",
		"configMap", circuitBreakerName,
		"namespace", namespace,
		"percentage", cbConfig.Percentage,
		"maxNodes", cbConfig.MaxNodes,
		"maxCordonedNodes", cbConfig.MaxCordonedNodes,
		"maxCordonedPercentage", cbConfig.MaxCordonedPercentage,
		"duration", cbConfig.Duration)

	cb, err := breaker.NewSlidingWindowBreaker(ctx, breaker.Config{
		Window:                    duration,
		TripPercentage:            float64(cbConfig.Percentage),
		TripMaxNodes:              cbConfig.MaxNodes,
		TripMaxCordonedNodes:      cbConfig.MaxCordonedNodes,
		TripMaxCordonedPercentage: float64(cbConfig.MaxCordonedPercentage),
		StandingFloor:             cbConfig.StandingFloor,
		K8sClient:                 k8sClient,
		ConfigMapName:             circuitBreakerName,
		ConfigMapNamespace:        namespace,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to initialize circuit breaker: %w", err)
	}

	return cb, nil
}
