// Copyright (c) 2026, NVIDIA CORPORATION.  All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// nvhv-health-monitor polls NVHV (health-validation serve) over loopback gRPC
// for a node verdict and turns it into NVSentinel health events.
package main

import (
	"cmp"
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/nvidia/nvsentinel/commons/pkg/logger"
	featureflags "github.com/nvidia/nvsentinel/commons/pkg/metrics"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/initializer"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/monitor"
)

const defaultAgentName = "nvhv-health-monitor"

var (
	version = "dev"
	commit  = "none"
	date    = "unknown"

	nvhvAddress = flag.String("nvhv-address", "127.0.0.1:8080",
		"Loopback address of NVHV's gRPC verdict API")
	pollInterval = flag.Duration("poll-interval", 15*time.Second,
		"How often to call NVHV")
	requestTimeout = flag.Duration("request-timeout", 160*time.Second,
		"Timeout of one NVHV call. A call normally returns well within the poll interval, and polls never overlap: "+
			"a slow call only delays the next poll. Keep it above NVHV's own request timeout, so NVHV can report "+
			"a stuck source as a collection failure before the call ends")
	nodeName = flag.String("node-name", os.Getenv("NODE_NAME"),
		"Node name. Defaults to the NODE_NAME environment variable")
	unreachableAfter = flag.Duration("unreachable-threshold", 5*time.Minute,
		"How long NVHV may stay unreachable before an NVHVUnreachable event is sent")
	collectionFailureAfter = flag.Duration("collection-failure-threshold", 5*time.Minute,
		"How long DCGM connectivity, GPU health collection, or a non-DCGM category may keep failing "+
			"while NVHV answers before NVHVDcgmConnectivityFailure, NVHVGpuDcgmCollectionFailure, or "+
			"NVHV<kind>CollectionFailure is sent")
	stateFile = flag.String("state-file", "/var/lib/nvhv-health-monitor/state.json",
		"Keeps which outage events (NVHVUnreachable, NVHV<kind>CollectionFailure, actionable DCGM outages) are raised, "+
			"the Xid window position, the boot and the GPU inventory, so a restarted monitor continues where it stopped. "+
			"Empty disables it")
	processingStrategy = flag.String("processing-strategy", "STORE_ONLY",
		"Processing strategy of every event but NVHVXIDError and DCGM checks: STORE_ONLY (record only) or "+
			"EXECUTE_REMEDIATION. Faults of NVHV's other checks get no recovery event, so only use "+
			"EXECUTE_REMEDIATION if something else clears them")
	xidEnabled = flag.Bool("xid-enabled", false,
		"Publish NVHV's Xid results as NVHVXIDError events, cleared by a GPU reset, Xid 154 back to None or "+
			"a reboot. When off, Xid results are dropped and the Xid window still moves")
	xidProcessingStrategy = flag.String("xid-processing-strategy", "",
		"Processing strategy of NVHVXIDError events: STORE_ONLY or EXECUTE_REMEDIATION. Empty uses "+
			"--processing-strategy")
	xidBootLookback = flag.Duration("xid-boot-lookback-window", monitor.DefaultBootLookback,
		"How far back the first Xid window after a node reboot starts, so that the Xids logged before the "+
			"monitor started are not missed. Longer windows are read 30 minutes per poll, oldest first")
	dcgmEnabled = flag.Bool("dcgm-enabled", false,
		"Enable DCGM passive health-watch handling (dcgm_health_* watches and DCGM outage tracking)")
	dcgmProcessingStrategy = flag.String("dcgm-processing-strategy", "",
		"Processing strategy for DCGM events (STORE_ONLY or EXECUTE_REMEDIATION). "+
			"Empty inherits --processing-strategy")
	dcgmConfigPath = flag.String("dcgm-config", "",
		"Path to YAML file with DCGM suppressedErrorCodes and actionOverrides. Empty uses none")
	metadataPath = flag.String("metadata-path", "",
		"GPU metadata file of NVSentinel's metadata collector, for the GPU UUID when NVHV cannot name the GPU, "+
			"the PCI address of a reset GPU, and the chassis serial. Empty disables it")
	metricsPort = flag.Int("metrics-port", 2112,
		"Port for Prometheus metrics and the /healthz endpoint")
	platformConnectorSocket = flag.String("platform-connector-socket", "unix:///var/run/nvsentinel.sock",
		"Platform connector target; HEALTH_PUBLISH_TARGET selects a central connector instead")
	platformConnectorTokenPath = flag.String("platform-connector-token-path", "",
		"Path to a projected ServiceAccount token presented to the platform connector. Empty disables it")
)

func main() {
	flag.Parse()

	logger.SetDefaultStructuredLogger(defaultAgentName, version)
	slog.Info("Starting nvhv-health-monitor", "version", version, "commit", commit, "date", date)

	if err := run(); err != nil {
		slog.Error("Fatal error", "error", err)
		os.Exit(1)
	}
}

func run() error {
	flags := featureflags.NewRegistry(defaultAgentName)
	flags.SetStoreOnlyMode(*processingStrategy)
	// NVHVXIDError and DCGM events have their own strategies, or the monitor's when unset.
	flags.Set("xid_store_only_mode", cmp.Or(*xidProcessingStrategy, *processingStrategy) == "STORE_ONLY")
	flags.Set("dcgm_enabled", *dcgmEnabled)
	flags.Set("dcgm_store_only_mode", cmp.Or(*dcgmProcessingStrategy, *processingStrategy) == "STORE_ONLY")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	components, err := initializer.InitializeAll(initializer.Params{
		NVHVAddress:             *nvhvAddress,
		NodeName:                *nodeName,
		PollInterval:            *pollInterval,
		RequestTimeout:          *requestTimeout,
		UnreachableAfter:        *unreachableAfter,
		CollectionFailureAfter:  *collectionFailureAfter,
		MetricsPort:             *metricsPort,
		StateFile:               *stateFile,
		ProcessingStrategy:      *processingStrategy,
		XidEnabled:              *xidEnabled,
		XidProcessingStrategy:   *xidProcessingStrategy,
		XidBootLookback:         *xidBootLookback,
		DCGMEnabled:             *dcgmEnabled,
		DCGMProcessingStrategy:  *dcgmProcessingStrategy,
		DCGMConfigPath:          *dcgmConfigPath,
		MetadataPath:            *metadataPath,
		PlatformConnectorSocket: *platformConnectorSocket,
		PlatformConnectorToken:  *platformConnectorTokenPath,
	})
	if err != nil {
		return fmt.Errorf("failed to initialize components: %w", err)
	}

	defer components.Close()

	g, gCtx := errgroup.WithContext(ctx)

	g.Go(func() error {
		slog.Info("Starting metrics server", "port", *metricsPort)

		if err := components.Server.Serve(gCtx); err != nil {
			slog.Error("Metrics server failed - continuing without metrics", "error", err)
		}

		return nil
	})

	g.Go(func() error {
		slog.Info("Polling NVHV", "address", *nvhvAddress, "interval", *pollInterval)
		components.Poller.Run(gCtx)

		return nil
	})

	return g.Wait()
}
