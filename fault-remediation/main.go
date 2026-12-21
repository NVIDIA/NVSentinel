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
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"golang.org/x/sync/errgroup"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/metadata"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/go-logr/logr"
	"github.com/nvidia/nvsentinel/commons/pkg/auditlogger"
	"github.com/nvidia/nvsentinel/commons/pkg/logger"
	metrics "github.com/nvidia/nvsentinel/commons/pkg/metrics"
	"github.com/nvidia/nvsentinel/commons/pkg/server"
	"github.com/nvidia/nvsentinel/commons/pkg/tracing"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/initializer"
	frmetrics "github.com/nvidia/nvsentinel/fault-remediation/pkg/metrics"
	crmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
)

func init() {
	utilruntime.Must(corev1.AddToScheme(scheme))
	utilruntime.Must(batchv1.AddToScheme(scheme))
}

var (
	scheme = runtime.NewScheme()

	// These variables will be populated during the build process
	version = "dev"
	commit  = "none"
	date    = "unknown"

	// These variables are populated by parsing flags
	enableLeaderElection        bool
	leaderElectionLeaseDuration time.Duration
	leaderElectionRenewDeadline time.Duration
	leaderElectionRetryPeriod   time.Duration
	leaderElectionNamespace     string
	metricsAddr                 string
	healthAddr                  string
	tomlConfigPath              string
	dryRun                      bool
	enableLogCollector          bool
)

func main() {
	logger.SetDefaultStructuredLoggerWithTraceCorrelation("fault-remediation", version)
	slog.Info("Starting fault-remediation", "version", version, "commit", commit, "date", date)

	// Set controller-runtime's log sink so manager and controllers can log (required for shutdown, etc.)
	logrLogger := logr.FromSlogHandler(slog.Default().Handler())
	ctrllog.SetLogger(logrLogger)

	if err := auditlogger.InitAuditLogger("fault-remediation"); err != nil {
		slog.Warn("Failed to initialize audit logger", "error", err)
	}

	if err := tracing.InitTracing("fault-remediation", tracing.WithServiceVersion(version)); err != nil {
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
}

func run() error {
	parseFlags()

	ff := metrics.NewRegistry("fault-remediation",
		metrics.WithRegisterer(crmetrics.Registry),
	)
	ff.Set("dry_run", dryRun)
	ff.Set("leader_election", enableLeaderElection)
	ff.Set("log_collector", enableLogCollector)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	err := setupCtrlRuntimeManagement(ctx)
	if err != nil {
		if ctx.Err() != nil {
			slog.Info("Shutdown complete (signal received)", "reason", ctx.Err())
		}

		return err
	}

	return nil
}

func setupCtrlRuntimeManagement(ctx context.Context) error {
	slog.Info("Running in controller runtime managed mode")

	readinessChecker := server.NewDatastoreReadinessChecker(crmetrics.Registry)

	mgr, err := createManager(readinessChecker)
	if err != nil {
		return err
	}

	params := initializer.InitializationParams{
		TomlConfigPath:     tomlConfigPath,
		DryRun:             dryRun,
		EnableLogCollector: enableLogCollector,
		Config:             mgr.GetConfig(),
	}

	g, gCtx := errgroup.WithContext(ctx)

	// Start the manager first so health/metrics endpoints are live immediately.
	// This prevents Kubernetes liveness probes from killing the pod while MongoDB
	// initialization (which may be slow due to stale resume tokens or connectivity
	// issues) is still in progress.
	g.Go(func() error {
		slog.Info("Starting controller runtime controller")

		if err := mgr.Start(gCtx); err != nil {
			slog.Error("Problem running manager", "error", err)
			return err
		}

		return nil
	})

	// Initialize datastore and reconciler concurrently — the manager is already
	// serving health probes, so the pod won't be killed during this phase.
	// cleanupReconciler is set once the reconciler is created so cleanup can run
	// after g.Wait() (i.e., after the manager has fully drained).
	var cleanupReconciler func()

	g.Go(func() error {
		cleanup, initErr := initializeAndWatch(gCtx, params, mgr, readinessChecker)
		cleanupReconciler = cleanup

		return initErr
	})

	err = g.Wait()

	if cleanupReconciler != nil {
		cleanupReconciler()
	}

	return err
}

func createManager(readinessChecker *server.DatastoreReadinessChecker) (ctrl.Manager, error) {
	cfg := ctrl.GetConfigOrDie()
	cfg.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return auditlogger.NewAuditingRoundTripper(rt)
	})

	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme: scheme,
		Metrics: metricsserver.Options{
			BindAddress: metricsAddr,
		},
		// Nodes are only ever read by name (pkg/annotation, pkg/remediation, pkg/reconciler);
		// the only List in this component is over Jobs. Serving those point reads from the
		// manager's cache starts a cluster-wide Node informer on the first remediation, which
		// retains every Node untransformed (~8.5 GB at 53k nodes) and blocks that first
		// reconcile for ~43s while it lists and syncs. Read Nodes live instead.
		Client: client.Options{
			Cache: &client.CacheOptions{
				DisableFor: []client.Object{&corev1.Node{}},
			},
		},
		HealthProbeBindAddress:  healthAddr,
		LeaderElection:          enableLeaderElection,
		LeaseDuration:           &leaderElectionLeaseDuration,
		RenewDeadline:           &leaderElectionRenewDeadline,
		RetryPeriod:             &leaderElectionRetryPeriod,
		LeaderElectionID:        "controller-leader-elect-fault-remediation",
		LeaderElectionNamespace: leaderElectionNamespace,
	})
	if err != nil {
		slog.Error("Unable to start manager", "error", err)
		return nil, err
	}

	if err = mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		slog.Error("Unable to set up health check", "error", err)
		return nil, err
	}

	if err := mgr.AddReadyzCheck("readyz", readinessChecker.Check); err != nil {
		slog.Error("Unable to set up ready check", "error", err)
		return nil, err
	}

	metadataClient, err := metadata.NewForConfig(mgr.GetConfig())
	if err != nil {
		slog.Error("Unable to create metadata client", "error", err)
		return nil, err
	}

	if err := mgr.Add(frmetrics.RemediationStoppedNodesGauge(metadataClient)); err != nil {
		slog.Error("Unable to add the remediation-stopped nodes gauge", "error", err)
		return nil, err
	}

	return mgr, nil
}

const reconcilerCloseTimeout = 30 * time.Second

// initializeAndWatch performs MongoDB initialization, registers the reconciler, and
// blocks until shutdown or unexpected stream death. It returns a cleanup function that
// the caller must invoke after the manager has fully stopped (after g.Wait) so that
// datastore resources are not torn down under in-flight reconciles.
func initializeAndWatch(
	ctx context.Context,
	params initializer.InitializationParams,
	mgr ctrl.Manager,
	readinessChecker *server.DatastoreReadinessChecker,
) (cleanup func(), err error) {
	components, err := initializeComponents(ctx, params, mgr)
	if err != nil {
		return nil, err
	}

	reconciler := components.FaultRemediationReconciler

	if readinessChecker != nil && reconciler != nil {
		readinessChecker.SetWatcher(reconciler.Watcher)
	}

	cleanup = func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), reconcilerCloseTimeout)
		defer cancel()

		if closeErr := reconciler.CloseAll(closeCtx); closeErr != nil {
			slog.Error("failed to close datastore components", "error", closeErr)
		}
	}

	// Kubernetes mode has no watcher, so SetWatcher above changed nothing.
	if components.NodeStore != nil {
		return cleanup, runNodeStore(ctx, mgr, components, readinessChecker)
	}

	watcherDone, setupErr := reconciler.SetupWithManager(ctx, mgr)
	if setupErr != nil {
		return cleanup, fmt.Errorf("SetupWithManager failed: %w", setupErr)
	}

	slog.Info("Initialization completed, reconciler registered with manager")

	reconciler.HandleColdStart(ctx)

	select {
	case <-ctx.Done():
		return cleanup, nil
	case <-watcherDone:
		if ctx.Err() == nil {
			return cleanup, fmt.Errorf("change stream watcher terminated unexpectedly, event processing has stopped")
		}

		return cleanup, nil
	}
}

// initializeComponents builds the components of fault-remediation and adds the fleet limit of escalations to the
// manager. The fleet limit runs on the leader, which is the only replica that escalates. Until it has read the nodes,
// an escalation fails and its event is retried.
func initializeComponents(
	ctx context.Context,
	params initializer.InitializationParams,
	mgr ctrl.Manager,
) (*initializer.Components, error) {
	components, err := initializer.InitializeAll(ctx, params, mgr.GetClient(), mgr.GetAPIReader())
	if err != nil {
		return nil, fmt.Errorf("initialization failed: %w", err)
	}

	if components.FleetLimit != nil {
		if err := mgr.Add(manager.RunnableFunc(components.FleetLimit.Run)); err != nil {
			return nil, fmt.Errorf("failed to add the fleet limit of escalations: %w", err)
		}
	}

	return components, nil
}

// runNodeStore runs fault-remediation in Kubernetes mode (ADR-067) until ctx ends. Every replica watches the NodeHealth
// objects and reports ready, so a rollout does not wait for the lease. The manager runs the loop only on the leader,
// and a loop error stops the manager, so the process exits.
func runNodeStore(
	ctx context.Context,
	mgr ctrl.Manager,
	components *initializer.Components,
	readinessChecker *server.DatastoreReadinessChecker,
) error {
	if components.FaultRemediationReconciler.Config.RemediationClient.GetConfig().Escalation.Enabled {
		slog.WarnContext(ctx, "Kubernetes mode does not escalate, so fault-remediation runs only the first tier of "+
			"each escalation ladder")
	}

	run, err := components.FaultRemediationReconciler.WatchNodeStore(ctx, components.NodeStore, crmetrics.Registry)
	if err != nil {
		return err
	}

	if readinessChecker != nil {
		readinessChecker.SetLagProvider(nodeStoreReady{})
	}

	if err := mgr.Add(manager.RunnableFunc(run)); err != nil {
		return fmt.Errorf("failed to add the NodeStore loop to the manager: %w", err)
	}

	slog.InfoContext(ctx, "Kubernetes mode keeps no resume token, so it does not read resume-control")

	<-ctx.Done()

	return nil
}

// nodeStoreReady is the readiness of Kubernetes mode. runNodeStore sets it after the NodeHealth cache syncs.
type nodeStoreReady struct{}

// LagState returns zero times, because a watch of NodeHealth objects has no lag to report.
func (nodeStoreReady) LagState() (lastEmptyBatch, lastEventRead time.Time) {
	return time.Time{}, time.Time{}
}

func parseFlags() {
	flag.StringVar(
		&metricsAddr,
		"metrics-address",
		":2112",
		"address/port to expose Prometheus metrics on.",
	)
	flag.StringVar(
		&healthAddr,
		"health-address",
		":9440",
		"address/port to expose healthchecks on. Requires controller-runtime mode"+
			" (otherwise metrics and health are on same port).",
	)

	flag.StringVar(&tomlConfigPath, "config-path", "/etc/config/config.toml",
		"path where the fault remediation config file is present")

	flag.BoolVar(&dryRun, "dry-run", false, "flag to run fault remediation module in dry-run mode.")

	flag.BoolVar(
		&enableLeaderElection,
		"leader-elect",
		false,
		"Enable leader election for controller manager. "+
			"Enabling this will ensure there is only one active controller manager. "+
			"Requires controller-runtime enabled.",
	)

	// The timing matches janitor and lifecycle-manager. fault-remediation is not sensitive to a slow
	// leader transition, and it must not lose the lease on a short API server stall.
	flag.DurationVar(
		&leaderElectionLeaseDuration,
		"leader-elect-lease-duration",
		90*time.Second,
		"Interval at which non-leader candidates will wait to force acquire leadership (duration string). "+
			"Requires controller-runtime enabled.",
	)

	flag.DurationVar(
		&leaderElectionRenewDeadline,
		"leader-elect-renew-deadline",
		60*time.Second,
		"Duration that the leading controller manager will retry refreshing leadership "+
			"before giving up (duration string). Requires controller-runtime enabled.",
	)

	flag.DurationVar(
		&leaderElectionRetryPeriod,
		"leader-elect-retry-period",
		5*time.Second,
		"Duration the LeaderElector clients should wait between tries of actions (duration string). "+
			"Requires controller-runtime enabled.",
	)

	flag.StringVar(
		&leaderElectionNamespace,
		"leader-elect-namespace",
		"",
		"Namespace that the controller performs leader election in. "+
			"If unspecified, the controller will discover which namespace it is running in. "+
			"Requires controller-runtime enabled.",
	)

	flag.BoolVar(&enableLogCollector, "enable-log-collector", false,
		"enable log collector feature for gathering logs from affected nodes")

	flag.Parse()

	keepEarlierLeaderElectionDefaults()
}

// keepEarlierLeaderElectionDefaults sets each leader election timing flag that is not set to its earlier
// default, 15s, 10s or 2s, when any of the three is set. Every combination of these flags that started
// with the earlier defaults then starts with the same timing.
func keepEarlierLeaderElectionDefaults() {
	unset := map[string]struct {
		value   *time.Duration
		earlier time.Duration
	}{
		"leader-elect-lease-duration": {&leaderElectionLeaseDuration, 15 * time.Second},
		"leader-elect-renew-deadline": {&leaderElectionRenewDeadline, 10 * time.Second},
		"leader-elect-retry-period":   {&leaderElectionRetryPeriod, 2 * time.Second},
	}
	timingFlags := len(unset)

	flag.Visit(func(f *flag.Flag) { delete(unset, f.Name) })

	if len(unset) == timingFlags {
		return
	}

	for _, d := range unset {
		*d.value = d.earlier
	}
}
