// Copyright (c) 2025, NVIDIA CORPORATION.  All rights reserved.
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

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"

	"github.com/nvidia/nvsentinel/commons/pkg/grpcclient"
	"github.com/nvidia/nvsentinel/commons/pkg/healthpub"
	"github.com/nvidia/nvsentinel/commons/pkg/logger"
	"github.com/nvidia/nvsentinel/commons/pkg/server"
	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/checks"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/checks/counter"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/checks/state"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/config"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/monitor"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/nodeuid"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/statefile"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/sysfs"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/topology"
)

const (
	defaultAgentName            = "nic-health-monitor"
	defaultStatePollingInterval = "1s"
)

var (
	version = "dev"
	commit  = "none"
	date    = "unknown"

	checksList = flag.String("checks",
		"InfiniBandStateCheck,InfiniBandDegradationCheck,InfiniBandCharDeviceCheck,"+
			"EthernetStateCheck,EthernetDegradationCheck",
		"Comma-separated list of checks to enable.")
	platformConnectorSocket = flag.String("platform-connector-socket", "unix:///var/run/nvsentinel.sock",
		"Path to the platform-connector UDS socket")
	platformConnectorTokenPath = flag.String("platform-connector-token-path", "",
		"Path to a projected ServiceAccount token presented to platform-connector. "+
			"This monitor reports health events only for the node it runs on; the token "+
			"lets platform-connector confirm that placement. Empty disables token authentication.")
	nodeNameEnv = flag.String("node-name", os.Getenv("NODE_NAME"),
		"Node name. Defaults to NODE_NAME env var.")
	statePollingIntervalFlag = flag.String("state-polling-interval", defaultStatePollingInterval,
		"Polling interval for state checks (e.g., 1s, 2s).")
	metricsPort = flag.String("metrics-port", "2112",
		"Port to expose Prometheus metrics on")
	configPath = flag.String("config", "/etc/nic-health-monitor/config.toml",
		"Path to TOML configuration file")
	metadataPath = flag.String("metadata-path", "/var/lib/nvsentinel/gpu_metadata.json",
		"Path to the GPU metadata JSON file produced by the metadata collector. "+
			"The NIC Health Monitor fails to start if this file is missing, "+
			"unreadable, or does not contain gpus[] and nic_topology.")
	stateFilePath = flag.String("state-file", statefile.DefaultStateFilePath,
		"Path to the persistent state file (hostPath-backed JSON). Used to "+
			"seed previous-poll port state across pod restarts and to emit "+
			"healthy baselines after host reboots. Missing or corrupt files "+
			"are treated as a fresh boot; monitoring continues regardless.")
	bootIDPath = flag.String("boot-id-path", statefile.DefaultBootIDPath,
		"Path to the kernel boot ID file. Used to detect host reboots (state "+
			"is cleared and healthy baselines are emitted when it changes).")
	processingStrategyFlag = flag.String("processing-strategy", "EXECUTE_REMEDIATION",
		"Event processing strategy: EXECUTE_REMEDIATION or STORE_ONLY")
	pollStallDeadline = flag.Duration("poll-stall-deadline", 10*time.Second,
		"Publish a NICPollStallCheck event when a poll has been in flight this long. "+
			"Keep it below the liveness restart window. 0 disables.")
	pollStallStoreOnly = flag.Bool("poll-stall-store-only", true,
		"Emit NICPollStallCheck events as STORE_ONLY instead of with --processing-strategy")
)

func main() {
	logger.SetDefaultStructuredLogger(defaultAgentName, version)
	slog.Info("Starting nic-health-monitor", "version", version, "commit", commit, "date", date)

	if err := run(); err != nil {
		slog.Error("Fatal error", "error", err)
		os.Exit(1)
	}
}

// runtimeConfig groups the parsed inputs that run() produces during
// startup so the various wiring steps can take a single argument.
type runtimeConfig struct {
	nodeName             string
	cfg                  *config.Config
	processingStrategy   pb.ProcessingStrategy
	statePollingInterval time.Duration
	metricsPort          int
}

func run() error {
	flag.Parse()
	slog.Info("Parsed command line flags successfully")

	rc, err := parseRuntimeConfig()
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	reader := sysfs.NewReader(rc.cfg.SysClassInfinibandPath, rc.cfg.SysClassNetPath)

	classifier, err := loadClassifier(reader, rc.cfg)
	if err != nil {
		return err
	}

	stateManager, rebooted, scopeChanged := loadStateManager(rc.cfg)
	nodeUIDWatcher := newNodeUIDWatcher(rc.nodeName)

	client, pubOpt, err := dialPlatformConnector(ctx, *platformConnectorSocket, *platformConnectorTokenPath)
	if err != nil {
		return err
	}

	// State checks re-baseline after both real reboots and discovery-scope
	// changes; counter checks only after real reboots — a scope change
	// neither resets hardware counters nor clears latched breaches.
	enabledChecks := buildChecks(rc.nodeName, reader, rc.cfg, classifier,
		rc.processingStrategy, stateManager, rebooted || scopeChanged, rebooted)
	if len(enabledChecks) == 0 {
		return fmt.Errorf("no checks enabled — set --checks to include at least one of: " +
			"InfiniBandStateCheck, InfiniBandDegradationCheck, InfiniBandCharDeviceCheck, " +
			"InfiniBandPartitionCheck, EthernetStateCheck, EthernetDegradationCheck")
	}

	nicMonitor := monitor.NewNICHealthMonitor(rc.nodeName, client, *platformConnectorSocket,
		enabledChecks, rc.statePollingInterval, pubOpt)
	// Closes the publisher and the connection it owns.
	defer nicMonitor.Close()

	stallStrategy := rc.processingStrategy
	if *pollStallStoreOnly {
		stallStrategy = pb.ProcessingStrategy_STORE_ONLY
	}

	nicMonitor.EnablePollStallDetection(*pollStallDeadline, stallStrategy)

	// Arms the shutdown publish-drain clock: one deadline at the signal
	// that every late publish draws on (see defaultPublishDrain).
	nicMonitor.ArmPublishDrain(ctx)

	if nodeUIDWatcher != nil {
		setNodeUIDSource(enabledChecks, nodeUIDWatcher)
	}

	return runServerAndLoops(ctx, rc, nicMonitor, stateManager, nodeUIDWatcher)
}

// newNodeUIDWatcher builds the watcher of this Node's UID, or returns nil
// when the monitor does not run in a cluster. Without it, outstanding faults
// are not reported again after the Node object is recreated.
func newNodeUIDWatcher(nodeName string) *nodeuid.Watcher {
	client, err := nodeuid.NewInClusterClient()
	if err != nil {
		slog.Warn("Node UID tracking disabled: outstanding faults are not re-reported "+
			"if the Node object is recreated", "error", err)

		return nil
	}

	return nodeuid.NewWatcher(nodeName, client)
}

// setNodeUIDSource hands the Node UID source to every check that reports
// latched faults.
func setNodeUIDSource(enabled []checks.TransactionalCheck, src checks.NodeUIDSource) {
	for _, chk := range enabled {
		if s, ok := chk.(checks.NodeUIDTracker); ok {
			s.SetNodeUIDSource(src)
		}
	}
}

// dialPlatformConnector routes the dial through the shared healthpub
// environment switch: with HEALTH_PUBLISH_TARGET set the client talks to the
// deployment platform connector directly, otherwise today's node-local socket
// dial runs unchanged (the same bounded retry dial, socket presence plus
// readiness wait, against the same target and token path). The option hands
// the connection to the publisher, which closes it in Close.
func dialPlatformConnector(ctx context.Context, socket, tokenPath string) (
	pb.PlatformConnectorClient, healthpub.Option, error,
) {
	_, client, pubOpt, err := healthpub.DialFromEnvOr(func() (*grpc.ClientConn, error) {
		// Legacy socket mode: the bounded socket wait and readiness gate are
		// part of today's startup contract, so dial exactly as before.
		return dialWithRetry(ctx, socket, grpcclient.InsecureDialOptions(tokenPath)...)
	})
	if err != nil {
		return nil, nil, fmt.Errorf("nic-health-monitor: failed to dial platform connector: %w", err)
	}

	return client, pubOpt, nil
}

// discoveryScope fingerprints the configuration that decides which
// devices discovery returns. Port/device state recorded under a
// different fingerprint must be discarded at load: seeding it would
// fabricate device-disappearance FATALs when the scope shrinks
// (inclusion override enabled) and would bypass the first-poll severity
// gate when it grows (override removed). Counter snapshots and breach
// latches survive scope changes — see statefile.MonitorState.Scope.
func discoveryScope(cfg *config.Config) string {
	return fmt.Sprintf("incl=%s;excl=%s",
		strings.TrimSpace(cfg.NicInclusionRegexOverride),
		strings.TrimSpace(cfg.NicExclusionRegex))
}

// loadStateManager constructs the shared persistent-state Manager and
// calls Load. Errors are logged and swallowed: per design the monitor
// continues on a fresh empty state if persistence is unavailable.
//
// rebooted is true when the entire state was discarded (missing/corrupt
// file or host reboot); scopeChanged is true when only the port/device
// state was discarded because the discovery scope changed. State checks
// emit healthy baselines for either; counter checks only for rebooted.
func loadStateManager(cfg *config.Config) (*statefile.Manager, bool, bool) {
	mgr := statefile.NewManagerWithPaths(*stateFilePath, *bootIDPath)
	mgr.SetScope(discoveryScope(cfg))

	if err := mgr.Load(); err != nil {
		slog.Warn("Could not load state file, starting with empty state",
			"path", *stateFilePath, "error", err)
	}

	rebooted := mgr.BootIDChanged()
	scopeChanged := mgr.ScopeChanged()

	slog.Info("State manager initialised",
		"path", *stateFilePath,
		"boot_id_changed", rebooted,
		"scope_changed", scopeChanged,
	)

	return mgr, rebooted, scopeChanged
}

// parseRuntimeConfig validates flags, loads the on-disk config (with a
// default fallback), and parses duration/port values once so run() does
// not repeat the work.
func parseRuntimeConfig() (*runtimeConfig, error) {
	nodeName := *nodeNameEnv
	if nodeName == "" {
		return nil, fmt.Errorf("NODE_NAME env not set and --node-name flag not provided, cannot run")
	}

	slog.Info("Configuration",
		"node", nodeName,
		"checks", *checksList,
		"configPath", *configPath,
		"metadataPath", *metadataPath,
		"platformConnectorSocket", *platformConnectorSocket,
		"statePollingInterval", *statePollingIntervalFlag,
		"processingStrategy", *processingStrategyFlag,
	)

	cfg, err := loadConfig(*configPath)
	if err != nil {
		return nil, err
	}

	slog.Info("Configuration loaded",
		"sysClassNetPath", cfg.SysClassNetPath,
		"sysClassInfinibandPath", cfg.SysClassInfinibandPath,
	)

	processingStrategy, err := parseProcessingStrategy(*processingStrategyFlag)
	if err != nil {
		return nil, err
	}

	statePollingInterval, err := time.ParseDuration(*statePollingIntervalFlag)
	if err != nil {
		return nil, fmt.Errorf("invalid state-polling-interval: %w", err)
	}

	if statePollingInterval <= 0 {
		return nil, fmt.Errorf("state-polling-interval must be > 0, got %s", statePollingInterval)
	}

	portInt, err := strconv.Atoi(*metricsPort)
	if err != nil {
		return nil, fmt.Errorf("invalid metrics port: %w", err)
	}

	return &runtimeConfig{
		nodeName:             nodeName,
		cfg:                  cfg,
		processingStrategy:   processingStrategy,
		statePollingInterval: statePollingInterval,
		metricsPort:          portInt,
	}, nil
}

// loadConfig reads the TOML config. Only a missing file falls back to
// in-memory defaults — that preserves deployments that don't ship the
// ConfigMap. Every other error (malformed TOML, invalid regex, invalid
// counter configuration) fails startup: a silent fallback would disable
// counter monitoring and drop the discovery-scope regexes while the pod
// keeps reporting healthy, and the documented contract for invalid
// configuration is "reject".
func loadConfig(path string) (*config.Config, error) {
	cfg, err := config.LoadConfig(path)
	if err == nil {
		return cfg, nil
	}

	if errors.Is(err, os.ErrNotExist) {
		slog.Warn("Config file not found, using default configuration", "path", path)

		return &config.Config{
			SysClassInfinibandPath: "/nvsentinel/sys/class/infiniband",
			SysClassNetPath:        "/nvsentinel/sys/class/net",
		}, nil
	}

	return nil, fmt.Errorf("invalid configuration at %s (fix or remove the file): %w", path, err)
}

// loadClassifier wraps topology.LoadFromMetadata with an actionable
// error that points operators at the nvidia-metadata-collector DaemonSet.
//
// When the explicit NIC inclusion override is active, missing/invalid
// metadata degrades to an empty classifier instead of a fatal error:
// the override exists precisely for situations where the rest of the
// stack (GPU driver, metadata collector) is broken, and pinned devices
// bypass topology-based classification anyway.
func loadClassifier(reader sysfs.Reader, cfg *config.Config) (*topology.Classifier, error) {
	classifier, err := topology.LoadFromMetadata(*metadataPath, reader)
	if err == nil {
		return classifier, nil
	}

	if strings.TrimSpace(cfg.NicInclusionRegexOverride) != "" {
		slog.Warn("GPU metadata unavailable — continuing because the NIC inclusion "+
			"override is active; pinned devices bypass topology classification",
			"metadata_path", *metadataPath, "error", err)

		return topology.NewOverrideClassifier(reader), nil
	}

	return nil, fmt.Errorf("NIC monitor cannot start without GPU metadata at %s: %w "+
		"(hint: ensure the nvidia-metadata-collector DaemonSet is running and has "+
		"written nic_topology)", *metadataPath, err)
}

// runServerAndLoops runs the metrics server and polling loops, then flushes
// committed counter state on graceful shutdown.
func runServerAndLoops(
	ctx context.Context, rc *runtimeConfig, nicMonitor *monitor.NICHealthMonitor, stateManager *statefile.Manager,
	nodeUIDWatcher *nodeuid.Watcher,
) error {
	// Health checker reports unhealthy if the state polling loop has not
	// completed an iteration within 3x the state polling interval. The
	// counter loop deliberately does not mark it: at its 1s cadence it
	// would mask a frozen state loop.
	healthChecker := server.NewPollingHealthChecker(3 * rc.statePollingInterval)
	// A loop waiting for the deployment platform connector to store a batch is
	// the server being away, not the loop hanging; it must not restart the pod.
	healthChecker.AllowWaitingOn(nicMonitor.WaitingOnServer)

	srv := server.NewServer(
		server.WithPort(rc.metricsPort),
		server.WithPrometheusMetrics(),
		server.WithHealthCheck(healthChecker),
	)

	g, gCtx := errgroup.WithContext(ctx)

	g.Go(func() error {
		slog.Info("Starting metrics server", "port", rc.metricsPort)

		if err := srv.Serve(gCtx); err != nil {
			slog.Error("Metrics server failed - continuing without metrics", "error", err)
		}

		return nil
	})

	g.Go(func() error {
		return pollingLoop(gCtx, "state", rc.statePollingInterval, nicMonitor.RunStateChecks, healthChecker.MarkAlive)
	})

	g.Go(func() error {
		return pollingLoop(gCtx, "counter", monitor.CounterPollingInterval, nicMonitor.RunCounterChecks, nil)
	})

	g.Go(func() error {
		return nicMonitor.RunPollStallWatchdog(gCtx)
	})

	if nodeUIDWatcher != nil {
		g.Go(func() error {
			return nodeUIDWatcher.Run(gCtx)
		})
	}

	if err := g.Wait(); err != nil {
		return err
	}

	if errors.Is(ctx.Err(), context.Canceled) {
		if err := stateManager.FlushPendingCounterState(); err != nil {
			slog.Warn("Failed to flush pending counter state on shutdown", "error", err)
		}
	}

	return nil
}

// buildChecks instantiates the enabled checks.
//
// stateBaselines drives the state checks' first-poll healthy-baseline
// behaviour and is true after a reboot OR a discovery-scope change
// (both discard port/device state). counterBaselines drives the counter
// evaluators' "healthy after reboot" behaviour and is true ONLY after a
// real reboot: hardware counters do not reset on a scope change, and
// latched breaches must survive it.
func buildChecks(
	nodeName string,
	reader sysfs.Reader,
	cfg *config.Config,
	classifier *topology.Classifier,
	processingStrategy pb.ProcessingStrategy,
	stateManager *statefile.Manager,
	stateBaselines, counterBaselines bool,
) []checks.TransactionalCheck {
	var result []checks.TransactionalCheck

	for c := range strings.SplitSeq(*checksList, ",") {
		c = strings.TrimSpace(c)
		if c == "" {
			continue
		}

		if chk := buildCheck(c, nodeName, reader, cfg, classifier,
			processingStrategy, stateManager, stateBaselines, counterBaselines); chk != nil {
			result = append(result, chk)
		}
	}

	return result
}

// buildCheck instantiates a single check by name, or returns nil when the
// name is unknown or a counter check is requested while counter detection
// is disabled.
func buildCheck(
	name, nodeName string,
	reader sysfs.Reader,
	cfg *config.Config,
	classifier *topology.Classifier,
	processingStrategy pb.ProcessingStrategy,
	stateManager *statefile.Manager,
	stateBaselines, counterBaselines bool,
) checks.TransactionalCheck {
	switch name {
	case checks.InfiniBandStateCheckName:
		return state.NewInfiniBandStateCheck(
			nodeName, reader, cfg, classifier, processingStrategy, stateManager, stateBaselines)
	case checks.InfiniBandCharDeviceCheckName:
		return state.NewInfiniBandCharDeviceCheck(
			nodeName, reader, cfg, classifier, processingStrategy, stateManager, stateBaselines)
	case checks.InfiniBandPartitionCheckName:
		return state.NewInfiniBandPartitionCheck(nodeName, reader, cfg, classifier, processingStrategy)
	case checks.EthernetStateCheckName:
		return state.NewEthernetStateCheck(
			nodeName, reader, cfg, classifier, processingStrategy, stateManager, stateBaselines)
	case checks.InfiniBandDegradationCheckName:
		if !cfg.CounterDetection.Enabled {
			slog.Warn("Skipping requested check: counterDetection.enabled is false", "check", name)
			return nil
		}

		return counter.NewInfiniBandDegradationCheck(
			nodeName, reader, cfg, classifier, processingStrategy, stateManager, counterBaselines)
	case checks.EthernetDegradationCheckName:
		if !cfg.CounterDetection.Enabled {
			slog.Warn("Skipping requested check: counterDetection.enabled is false", "check", name)
			return nil
		}

		return counter.NewEthernetDegradationCheck(
			nodeName, reader, cfg, classifier, processingStrategy, stateManager, counterBaselines)
	default:
		slog.Warn("Unknown check, skipping", "check", name)
		return nil
	}
}

// parseProcessingStrategy maps the string flag to the protobuf enum.
func parseProcessingStrategy(s string) (pb.ProcessingStrategy, error) {
	value, ok := pb.ProcessingStrategy_value[s]
	if !ok {
		return 0, fmt.Errorf("unexpected processing strategy value: %q", s)
	}

	return pb.ProcessingStrategy(value), nil
}

// pollingLoop runs fn at interval until ctx is cancelled. If onIteration
// is non-nil it is called after each iteration regardless of success,
// so that liveness probes detect a frozen loop, not a failed dependency.
func pollingLoop(
	ctx context.Context, name string, interval time.Duration,
	fn func(context.Context) error, onIteration func(),
) error {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	slog.Info("Starting polling loop", "name", name, "interval", interval)

	for {
		select {
		case <-ctx.Done():
			slog.Info("Polling loop stopped", "name", name)
			return nil
		case <-ticker.C:
			if err := fn(ctx); err != nil {
				slog.Error("Poll cycle failed", "name", name, "error", err)
			}

			if onIteration != nil {
				onIteration()
			}
		}
	}
}

// dialWithRetry dials a gRPC target with bounded retries and per-attempt
// timeout. Socket-existence is checked up front for unix:// targets so
// we give a clearer error than "connection refused".
func dialWithRetry(ctx context.Context, target string, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
	const (
		maxRetries        = 10
		perAttemptTimeout = 5 * time.Second
	)

	var lastErr error

	for attempt := 1; attempt <= maxRetries; attempt++ {
		slog.Info("Connecting to platform connector",
			"attempt", attempt, "maxRetries", maxRetries, "target", target)

		conn, err := tryDial(ctx, target, perAttemptTimeout, opts...)
		if err == nil {
			slog.Info("Successfully connected to platform connector", "attempt", attempt)
			return conn, nil
		}

		lastErr = err
		slog.Warn("Dial attempt failed", "attempt", attempt, "error", err)

		if attempt < maxRetries {
			if waitErr := backoffWait(ctx, attempt); waitErr != nil {
				return nil, waitErr
			}
		}
	}

	return nil, fmt.Errorf("failed to connect after %d retries: %w", maxRetries, lastErr)
}

// tryDial performs a single connection attempt: socket existence check,
// client creation, and readiness wait.
func tryDial(
	ctx context.Context, target string, timeout time.Duration, opts ...grpc.DialOption,
) (*grpc.ClientConn, error) {
	if after, ok := strings.CutPrefix(target, "unix://"); ok {
		socketPath := after
		if _, err := os.Stat(socketPath); err != nil {
			return nil, fmt.Errorf("socket file not found: %w", err)
		}
	}

	conn, err := grpc.NewClient(target, opts...)
	if err != nil {
		return nil, fmt.Errorf("gRPC NewClient: %w", err)
	}

	if err := waitUntilReady(ctx, conn, timeout); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("client not ready: %w", err)
	}

	return conn, nil
}

// backoffWait sleeps for attempt seconds, aborting early if ctx is cancelled.
func backoffWait(ctx context.Context, attempt int) error {
	t := time.NewTimer(time.Duration(attempt) * time.Second)
	defer t.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// waitUntilReady blocks until a gRPC connection reaches Ready state.
func waitUntilReady(parent context.Context, conn *grpc.ClientConn, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()

	conn.Connect()

	for {
		state := conn.GetState()
		if state == connectivity.Ready {
			return nil
		}

		if !conn.WaitForStateChange(ctx, state) {
			return ctx.Err()
		}
	}
}
