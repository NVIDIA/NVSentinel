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

package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	"golang.org/x/sync/errgroup"

	"github.com/nvidia/nvsentinel/commons/pkg/auditlogger"

	"github.com/nvidia/nvsentinel/commons/pkg/flags"
	"github.com/nvidia/nvsentinel/commons/pkg/kubeclient"
	"github.com/nvidia/nvsentinel/commons/pkg/logger"
	metrics "github.com/nvidia/nvsentinel/commons/pkg/metrics"
	"github.com/nvidia/nvsentinel/commons/pkg/server"
	"github.com/nvidia/nvsentinel/commons/pkg/tracing"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/initializer"
)

var (
	// These variables will be populated during the build process
	version = "dev"
	commit  = "none"
	date    = "unknown"
)

func main() {
	logger.SetDefaultStructuredLoggerWithTraceCorrelation("fault-quarantine", version)
	slog.Info("Starting fault-quarantine", "version", version, "commit", commit, "date", date)

	if err := auditlogger.InitAuditLogger("fault-quarantine"); err != nil {
		slog.Warn("Failed to initialize audit logger", "error", err)
	}

	// Initialize OpenTelemetry tracing
	if err := tracing.InitTracing(tracing.ServiceFaultQuarantine, tracing.WithServiceVersion(version)); err != nil {
		slog.Warn("Failed to initialize tracing", "error", err)
	}

	if err := run(); err != nil {
		slog.Error("Application encountered a fatal error", "error", err)

		if closeErr := auditlogger.CloseAuditLogger(); closeErr != nil {
			slog.Warn("Failed to close audit logger", "error", closeErr)
		}

		os.Exit(1)
	}

	if err := auditlogger.CloseAuditLogger(); err != nil {
		slog.Warn("Failed to close audit logger", "error", err)
	}

	if err := tracing.ShutdownTracing(context.Background()); err != nil {
		slog.Warn("Failed to shutdown tracing", "error", err)
	}
}

func run() error {
	metricsPort, databaseClientCertMountPath, kubeconfigPath, dryRun, circuitBreakerEnabled,
		tomlConfigPath, managedNodeLabelKey, managedNodeLabelValue, rateLimits := parseFlags()

	ff := metrics.NewRegistry("fault-quarantine")
	ff.Set("dry_run", *dryRun)
	ff.Set("circuit_breaker", *circuitBreakerEnabled)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	portInt, err := strconv.Atoi(*metricsPort)
	if err != nil {
		return fmt.Errorf("invalid metrics port: %w", err)
	}

	readinessChecker := server.NewDatastoreReadinessChecker(nil)

	srv := server.NewServer(
		server.WithPort(portInt),
		server.WithPrometheusMetrics(),
		server.WithSimpleHealth(),
		server.WithReadinessCheck(readinessChecker),
	)

	params := initializer.InitializationParams{
		DatabaseClientCertMountPath: databaseClientCertMountPath,
		KubeconfigPath:              *kubeconfigPath,
		TomlConfigPath:              *tomlConfigPath,
		DryRun:                      *dryRun,
		CircuitBreakerEnabled:       *circuitBreakerEnabled,
		ManagedNodeLabelKey:         *managedNodeLabelKey,
		ManagedNodeLabelValue:       *managedNodeLabelValue,
		KubernetesClientRateLimits:  *rateLimits,
	}

	components, err := initializer.InitializeAll(ctx, params)
	if err != nil {
		return fmt.Errorf("initialization failed: %w", err)
	}

	components.Reconciler.SetReadinessChecker(readinessChecker)

	for _, rs := range components.TomlConfig.RuleSets {
		ff.Set(rs.Name, rs.Enabled)
	}

	g, gCtx := errgroup.WithContext(ctx)

	g.Go(func() error {
		slog.Info("Starting metrics server", "port", portInt)

		if err := srv.Serve(gCtx); err != nil {
			slog.Error("Metrics server failed - continuing without metrics", "error", err)
		}

		return nil
	})

	g.Go(func() error {
		return components.Reconciler.Start(gCtx)
	})

	return g.Wait()
}

const (
	managedNodeLabelFlag = "managed-node-label"
	// gpuNodeLabelFlag is the deprecated name of managedNodeLabelFlag.
	gpuNodeLabelFlag = "gpu-node-label"
)

func parseFlags() (
	metricsPort *string,
	databaseClientCertMountPath string,
	kubeconfigPath *string,
	dryRun, circuitBreakerEnabled *bool,
	tomlConfigPath *string,
	managedNodeLabelKey *string,
	managedNodeLabelValue *string,
	rateLimits *kubeclient.RateLimitConfig,
) {
	metricsPort = flag.String("metrics-port", "2112", "port to expose Prometheus metrics on")

	// Register database certificate flags using common package
	certConfig := flags.RegisterDatabaseCertFlags()

	kubeconfigPath = flag.String("kubeconfig-path", "", "path to kubeconfig file")

	tomlConfigPath = flag.String("config-path", "/etc/config/config.toml",
		"path where the fault quarantine config file is present")

	dryRun = flag.Bool("dry-run", false, "flag to run fault quarantine module in dry-run mode")

	circuitBreakerEnabled = flag.Bool("circuit-breaker-enabled", true,
		"enable or disable fault quarantine circuit breaker")

	managedNodeLabel := flag.String(managedNodeLabelFlag, "",
		"Required. Label (key=value) that selects the nodes the circuit breaker counts. "+
			"Example: nvidia.com/gpu.present=true")
	gpuNodeLabel := flag.String(gpuNodeLabelFlag, "",
		"Deprecated: use --"+managedNodeLabelFlag+". If both are set, --"+managedNodeLabelFlag+" is used.")
	rateLimits = kubeclient.RegisterRateLimitFlags()

	flag.Parse()

	set := map[string]bool{}

	flag.Visit(func(f *flag.Flag) { set[f.Name] = true })

	flagName, label := resolveManagedNodeLabel(*managedNodeLabel, set[managedNodeLabelFlag],
		*gpuNodeLabel, set[gpuNodeLabelFlag])

	key, value, ok := strings.Cut(label, "=")
	if !ok || key == "" {
		slog.Error("--"+flagName+" must be set, in key=value format", "got", label)
		os.Exit(1)
	}

	managedNodeLabelKey = &key
	managedNodeLabelValue = &value

	// Resolve the certificate path using common logic
	databaseClientCertMountPath = certConfig.ResolveCertPath()

	return
}

// resolveManagedNodeLabel returns the name of the flag that sets the managed node label, and
// the label. --managed-node-label wins over the deprecated --gpu-node-label, which is used
// only when it is the one set.
func resolveManagedNodeLabel(managed string, managedSet bool, gpu string, gpuSet bool) (string, string) {
	switch {
	case gpuSet && managedSet:
		slog.Warn("--"+gpuNodeLabelFlag+" is deprecated and ignored because --"+managedNodeLabelFlag+" is set",
			"managedNodeLabel", managed, "gpuNodeLabel", gpu)

		return managedNodeLabelFlag, managed
	case gpuSet:
		slog.Warn("--"+gpuNodeLabelFlag+" is deprecated, use --"+managedNodeLabelFlag, "gpuNodeLabel", gpu)

		return gpuNodeLabelFlag, gpu
	default:
		return managedNodeLabelFlag, managed
	}
}
