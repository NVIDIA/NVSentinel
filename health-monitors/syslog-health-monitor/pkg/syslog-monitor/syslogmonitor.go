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
package syslogmonitor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/nvidia/nvsentinel/commons/pkg/healthpub"
	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/health-monitors/syslog-health-monitor/pkg/cancellation"
	"github.com/nvidia/nvsentinel/health-monitors/syslog-health-monitor/pkg/gpufallen"
	"github.com/nvidia/nvsentinel/health-monitors/syslog-health-monitor/pkg/nicdriver"
	"github.com/nvidia/nvsentinel/health-monitors/syslog-health-monitor/pkg/stopchannel"
	"github.com/nvidia/nvsentinel/health-monitors/syslog-health-monitor/pkg/sxid"
	"github.com/nvidia/nvsentinel/health-monitors/syslog-health-monitor/pkg/types"
	"github.com/nvidia/nvsentinel/health-monitors/syslog-health-monitor/pkg/xid"
)

// NewSyslogMonitor creates a new SyslogMonitor instance. cancellationsCfg may be nil.
//
// platformConnectorTarget is the gRPC target used to dial pcClient
// (e.g. "unix:///var/run/nvsentinel.sock"); the shared healthpub publisher
// derives its socket-existence gate from it. An empty string disables
// the gate.
func NewSyslogMonitor(
	nodeName string,
	checks []CheckDefinition,
	pcClient pb.PlatformConnectorClient,
	defaultAgentName string,
	defaultComponentClass string,
	pollingInterval string,
	stateFilePath string,
	xidAnalyserEndpoint string,
	metadataPath string,
	processingStrategy pb.ProcessingStrategy,
	nicDriverConfigPath string,
	sysfsRoot string,
	cancellationsCfg *cancellation.Config,
	platformConnectorTarget string,
	bootLookbackWindow time.Duration,
	pubOpts ...healthpub.Option,
) (*SyslogMonitor, error) {
	return NewSyslogMonitorWithFactory(nodeName, checks, pcClient, defaultAgentName,
		defaultComponentClass, pollingInterval, stateFilePath, GetDefaultJournalFactory(),
		xidAnalyserEndpoint, metadataPath,
		processingStrategy,
		nicDriverConfigPath, sysfsRoot,
		cancellationsCfg,
		platformConnectorTarget,
		bootLookbackWindow,
		pubOpts...,
	)
}

// NewSyslogMonitorWithFactory creates a new SyslogMonitor instance with
// a specific journal factory. See NewSyslogMonitor for the meaning of
// platformConnectorTarget.
func NewSyslogMonitorWithFactory(
	nodeName string,
	checks []CheckDefinition,
	pcClient pb.PlatformConnectorClient,
	defaultAgentName string,
	defaultComponentClass string,
	pollingInterval string,
	stateFilePath string,
	journalFactory JournalFactory,
	xidAnalyserEndpoint string,
	metadataPath string,
	processingStrategy pb.ProcessingStrategy,
	nicDriverConfigPath string,
	sysfsRoot string,
	cancellationsCfg *cancellation.Config,
	platformConnectorTarget string,
	bootLookbackWindow time.Duration,
	pubOpts ...healthpub.Option,
) (*SyslogMonitor, error) {
	// Load state from file
	state, err := loadState(stateFilePath)
	if err != nil {
		return nil, fmt.Errorf("failed to load state: %w", err)
	}

	// Get current boot ID
	currentBootID, err := fetchCurrentBootID()
	if err != nil {
		slog.Warn("Failed to get current boot ID", "error", err)

		currentBootID = ""
	}

	sm := &SyslogMonitor{
		nodeName:              nodeName,
		checks:                checks,
		defaultAgentName:      defaultAgentName,
		defaultComponentClass: defaultComponentClass,
		processingStrategy:    processingStrategy,
		pollingInterval:       pollingInterval,
		checkLastCursors:      state.CheckLastCursors,
		journalFactory:        journalFactory,
		currentBootID:         currentBootID,
		stateFilePath:         stateFilePath,
		checkToHandlerMap:     make(map[string]types.Handler),
		xidAnalyserEndpoint:   xidAnalyserEndpoint,
		bootLookbackWindow:    bootLookbackWindow,
	}

	// One long-lived publisher for both modes. The option DialFromEnvOr returns
	// hands it the connection and, when HEALTH_PUBLISH_TARGET is set, puts it
	// in direct mode.
	sm.pub = healthpub.New(pcClient, platformConnectorTarget, defaultAgentName, pubOpts...)

	if err := initHandlers(sm, checks, nodeName, defaultAgentName, defaultComponentClass,
		xidAnalyserEndpoint, metadataPath, processingStrategy,
		nicDriverConfigPath, sysfsRoot, cancellationsCfg); err != nil {
		return nil, err
	}

	initCheckFreshness(nodeName, checks)

	// Handle boot ID changes (system reboot detection)
	sm.handleBootIDChange(state.BootID, currentBootID)

	// Recover postRebootInit from disk: if the previous run persisted the
	// new BootID (healthy events flushed) but crashed before the boot-start
	// scan completed, we must re-run the scan rather than falling back to
	// SeekTail (which would silently skip pre-startup XIDs).
	if !sm.postRebootInit &&
		state.BootID == currentBootID &&
		currentBootID != "" &&
		!state.BootStartScanDone {
		sm.postRebootInit = true

		slog.Info("Recovered postRebootInit from persisted state: boot-start scan was incomplete",
			"bootID", currentBootID)
	}

	slog.Info("SyslogMonitor initialized with persistent state. Each check will resume from last processed cursor.")

	return sm, nil
}

// initHandlers creates and registers a handler for each check. Unsupported check names are logged and skipped.
func initHandlers(
	sm *SyslogMonitor,
	checks []CheckDefinition,
	nodeName string,
	defaultAgentName string,
	defaultComponentClass string,
	xidAnalyserEndpoint string,
	metadataPath string,
	processingStrategy pb.ProcessingStrategy,
	nicDriverConfigPath string,
	sysfsRoot string,
	cancellationsCfg *cancellation.Config,
) error {
	for _, check := range checks {
		handler, err := initHandlerForCheck(check, nodeName, defaultAgentName, defaultComponentClass,
			xidAnalyserEndpoint, metadataPath, processingStrategy,
			nicDriverConfigPath, sysfsRoot, cancellationsCfg)
		if err != nil {
			return err
		}

		if handler == nil {
			slog.Error("Unsupported check", "check", check.Name)
			continue
		}

		sm.checkToHandlerMap[check.Name] = handler
	}

	return nil
}

// initHandlerForCheck creates a Handler for the given check. Returns (nil, nil) for unsupported check names.
func initHandlerForCheck(
	check CheckDefinition,
	nodeName string,
	defaultAgentName string,
	defaultComponentClass string,
	xidAnalyserEndpoint string,
	metadataPath string,
	processingStrategy pb.ProcessingStrategy,
	nicDriverConfigPath string,
	sysfsRoot string,
	cancellationsCfg *cancellation.Config,
) (types.Handler, error) {
	switch check.Name {
	case XIDErrorCheck:
		h, err := xid.NewXIDHandler(nodeName, defaultAgentName, defaultComponentClass, check.Name,
			xidAnalyserEndpoint, metadataPath, processingStrategy)
		if err != nil {
			slog.Error("Error initializing XID handler", "error", err.Error())
			return nil, fmt.Errorf("failed to initialize XID handler: %w", err)
		}

		h.SetCancellationResolver(cancellation.NewResolver(cancellationsCfg.FindCheck(check.Name)))

		return h, nil
	case SXIDErrorCheck:
		h, err := sxid.NewSXIDHandler(nodeName, defaultAgentName, defaultComponentClass, check.Name,
			metadataPath, processingStrategy)
		if err != nil {
			slog.Error("Error initializing SXID handler", "error", err.Error())
			return nil, fmt.Errorf("failed to initialize SXID handler: %w", err)
		}

		return h, nil
	case NICDriverErrorCheck:
		h, err := nicdriver.NewNICDriverHandler(nodeName, defaultAgentName, check.Name,
			nicDriverConfigPath, sysfsRoot, processingStrategy)
		if err != nil {
			slog.Error("Error initializing NIC Driver handler", "error", err.Error())
			return nil, fmt.Errorf("failed to initialize NIC Driver handler: %w", err)
		}

		return h, nil
	default:
		return initGPULineHandler(check, nodeName, defaultAgentName, defaultComponentClass, processingStrategy)
	}
}

// initGPULineHandler creates the Handler of a check that reports one GPU driver line on its own,
// without metadata or configuration. Returns (nil, nil) for other check names.
func initGPULineHandler(
	check CheckDefinition,
	nodeName string,
	defaultAgentName string,
	defaultComponentClass string,
	processingStrategy pb.ProcessingStrategy,
) (types.Handler, error) {
	switch check.Name {
	case GPUFallenOffCheck:
		h, err := gpufallen.NewGPUFallenHandler(nodeName, defaultAgentName, defaultComponentClass, check.Name,
			processingStrategy)
		if err != nil {
			slog.Error("Error initializing GPU Fallen Off handler", "error", err.Error())
			return nil, fmt.Errorf("failed to initialize GPU Fallen Off handler: %w", err)
		}

		return h, nil
	case GPUStopChannelTimeoutCheck:
		return stopchannel.NewHandler(nodeName, defaultAgentName, defaultComponentClass, check.Name,
			processingStrategy), nil
	default:
		return nil, nil
	}
}

// FlushPostReboot delivers the healthy events a reboot left pending, if any.
// main calls it once at start, after the health server is up, so they go out
// as early as they did when the constructor sent them, without a publish that
// may block holding the constructor.
func (sm *SyslogMonitor) FlushPostReboot(ctx context.Context) error {
	sm.runCtx = ctx

	return sm.tryFlushPostRebootBootIDClear()
}

// Run executes all configured checks. If a previous bootID-change had
// to defer its healthy events because platform-connector was missing,
// retry that flush first so recovery is bounded by one polling cadence
// after PC returns rather than by process lifetime.
//
// When the flush is still deferred at the end of this attempt the rest
// of the cycle is skipped: executeCheck calls saveCurrentState which
// would otherwise persist sm.currentBootID (the new BootID) and clobber
// the on-disk old BootID, silently breaking the "retry until delivered"
// guarantee. The next Run() retries the flush.
//
// ctx bounds the run's publishes: when it ends, at shutdown, a publish waiting
// on the deployment platform connector returns with its batch withdrawn.
func (sm *SyslogMonitor) Run(ctx context.Context) error {
	sm.runCtx = ctx

	var jointError error = nil

	if err := sm.tryFlushPostRebootBootIDClear(); err != nil {
		slog.Error("Pending post-reboot bootID flush failed",
			"error", err)

		jointError = errors.Join(jointError, err)
	}

	if sm.pendingPostRebootBootID != "" {
		slog.Warn("Skipping check execution: post-reboot bootID flush still pending. " +
			"Will retry on next cycle; not running checks to avoid persisting the new " +
			"BootID before the post-reboot healthy events have been delivered.")

		return jointError
	}

	for _, check := range sm.checks {
		err := sm.executeCheck(check)
		recordCheckRun(sm.nodeName, check.Name, err)

		if err != nil {
			slog.Error("Check failed during execution",
				"check", check.Name,
				"error", err)

			jointError = errors.Join(jointError, err)
		}
	}

	if jointError != nil {
		return jointError
	}

	// All checks completed successfully. Clear the post-reboot flag so
	// subsequent cycles use normal cursor-based processing.
	if sm.postRebootInit {
		sm.postRebootInit = false

		slog.Info("Post-reboot boot-start scan completed; resuming cursor-based processing")

		// Persist BootStartScanDone: true so a subsequent restart does not
		// re-trigger the recovery path.
		if err := sm.saveCurrentState(); err != nil {
			slog.Warn("Failed to persist BootStartScanDone after scan completion", "error", err)
		}
	}

	slog.Debug("Syslog monitor run cycle completed successfully.")

	return nil
}

// saveState saves the monitor state to a file
func saveState(stateFilePath string, state syslogMonitorState) error {
	data, err := json.Marshal(state)
	if err != nil {
		return fmt.Errorf("failed to marshal syslog monitor state: %w", err)
	}

	if err := os.MkdirAll(filepath.Dir(stateFilePath), 0755); err != nil {
		return fmt.Errorf("failed to create state directory: %w", err)
	}

	if err := os.WriteFile(stateFilePath, data, 0600); err != nil {
		return fmt.Errorf("failed to write state to file: %w", err)
	}

	return nil
}

// loadState loads the monitor state from a file.
func loadState(stateFilePath string) (syslogMonitorState, error) {
	data, err := readStateFile(stateFilePath)
	if err != nil {
		return syslogMonitorState{}, err
	}

	if data == nil {
		return newDefaultState(), nil
	}

	state, ok := parseStateData(stateFilePath, data)
	if !ok {
		return newDefaultState(), nil
	}

	// Version migration needed if not zero and not current
	if state.Version != 0 && state.Version != stateFileVersion {
		return migrateStateVersion(stateFilePath, state)
	}

	return ensureStateInitialized(state), nil
}

// newDefaultState returns a fresh state for first run or after reset.
func newDefaultState() syslogMonitorState {
	return syslogMonitorState{
		Version:          stateFileVersion,
		BootID:           "",
		CheckLastCursors: make(map[string]string),
	}
}

// readStateFile reads the state file. Returns (nil, nil) if file does not exist; (nil, err) on read error.
func readStateFile(stateFilePath string) ([]byte, error) {
	data, err := os.ReadFile(stateFilePath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}

		return nil, fmt.Errorf("failed to read state from file: %w", err)
	}

	return data, nil
}

// parseStateData unmarshals state from data. Returns (state, true) on success; (zero, false) if empty or corrupt.
func parseStateData(stateFilePath string, data []byte) (syslogMonitorState, bool) {
	if len(data) == 0 {
		slog.Warn("State file exists but is empty, treating as non-existent",
			"stateFile", stateFilePath)

		return syslogMonitorState{}, false
	}

	var state syslogMonitorState
	if err := json.Unmarshal(data, &state); err != nil {
		slog.Warn("State file is corrupted, resetting to default",
			"stateFile", stateFilePath,
			"error", err)

		return syslogMonitorState{}, false
	}

	return state, true
}

// verifyStateFields verifies if necessary fields for current state version are present
func verifyStateFields(state syslogMonitorState) bool {
	// For syslog monitor, we mainly need the CheckLastCursors map to exist
	return state.CheckLastCursors != nil
}

// migrateStateVersion updates state to current version if compatible, or returns an error.
func migrateStateVersion(stateFilePath string, state syslogMonitorState) (syslogMonitorState, error) {
	if verifyStateFields(state) {
		slog.Info("State file version mismatch but compatible",
			"expected", stateFileVersion,
			"actual", state.Version)

		state.Version = stateFileVersion
		if err := saveState(stateFilePath, state); err != nil {
			return state, fmt.Errorf("failed to save updated state: %w", err)
		}

		return state, nil
	}

	return state, fmt.Errorf("state file version mismatch: expected %d, got %d", stateFileVersion, state.Version)
}

// ensureStateInitialized ensures required maps are non-nil.
func ensureStateInitialized(state syslogMonitorState) syslogMonitorState {
	if state.CheckLastCursors == nil {
		state.CheckLastCursors = make(map[string]string)
	}

	return state
}

// fetchCurrentBootID returns the current system boot ID
func fetchCurrentBootID() (string, error) {
	data, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return "", fmt.Errorf("failed to read boot_id: %w", err)
	}

	return strings.TrimSpace(string(data)), nil
}

// handleBootIDChange handles system reboot detection and cursor reset.
//
// On reboot the journal cursors persisted on disk no longer point at
// valid offsets, so we clear them and emit one healthy event per check
// to clear any stuck quarantine state in fault-quarantine.
//
// The new BootID is persisted to disk only after every healthy event
// has been delivered. The flush itself runs at the top of each Run(),
// not here: in direct mode a publish can wait up to its retry window,
// which must not happen inside the constructor, before the health
// endpoint is served. Until the flush lands, sm.pendingPostRebootBootID
// stays set and Run() retries it each poll cycle, bounding recovery to
// one polling cadence after the connector returns.
func (sm *SyslogMonitor) handleBootIDChange(oldBootID, newBootID string) {
	if oldBootID == newBootID {
		return
	}

	slog.Info("Detected bootID change",
		"oldBootID", oldBootID,
		"newBootID", newBootID)

	// Clear cursors in memory so the rest of this process polls the
	// journal from its current position. Persistence is deferred to
	// tryFlushPostRebootBootIDClear, conditional on all sends landing.
	for checkName := range sm.checkLastCursors {
		delete(sm.checkLastCursors, checkName)
	}

	// Signal that the next journal scan must start from the beginning of
	// the current boot rather than the tail, so entries emitted between
	// boot and monitor startup are not missed. This includes a start with
	// no saved boot ID: a reboot clears a state file kept under /var/run,
	// so a rebooted node looks like a first install here, and the lookback
	// window bounds what either one reads.
	sm.postRebootInit = true

	sm.pendingPostRebootBootID = newBootID
}

// tryFlushPostRebootBootIDClear emits one healthy event per check for
// the pending bootID change (a check whose handler implements
// types.PostRebootRecovery gets its event scoped to the error codes a reboot
// clears, or none) and persists the new BootID + cleared
// cursors only when all events land. When a batch was not delivered (socket
// absent, retry window ended, publisher closed, any other send error) the
// pending flag is left set so the next poll cycle retries; a batch the
// server refuses for good counts as flushed, since offering it again would
// get the same answer. Only a failed state save is returned.
//
// Idempotent and safe to call repeatedly. A no-op when there is no
// pending bootID change.
func (sm *SyslogMonitor) tryFlushPostRebootBootIDClear() error {
	if sm.pendingPostRebootBootID == "" {
		return nil
	}

	allDelivered := true

	for _, check := range sm.checks {
		message := "No Health Failures"
		errRes := types.ErrorResolution{
			RecommendedAction: pb.RecommendedAction_NONE,
		}

		recovery, scoped := sm.checkToHandlerMap[check.Name].(types.PostRebootRecovery)

		var componentClass string

		var errorCodes []string

		if scoped {
			componentClass, errorCodes = recovery.PostRebootRecovery()
			if len(errorCodes) == 0 {
				slog.Info("No post-reboot healthy event: a reboot clears none of this check's faults",
					"check", check.Name)

				continue
			}
		}

		healthEvents := sm.prepareHealthEventWithAction(check, message, true, errRes)
		if scoped {
			healthEvents.Events[0].ComponentClass = componentClass
			healthEvents.Events[0].ErrorCode = errorCodes
		}

		if err := sm.sendHealthEventWithRetry(healthEvents); err != nil {
			if errors.Is(err, healthpub.ErrPublishRejected) {
				// The connector refuses this batch for good; offering it
				// again every cycle would get the same answer and keep the
				// checks from running.
				slog.Error("Post-reboot healthy event rejected by the platform connector; not retried",
					"check", check.Name, "error", err)

				continue
			}

			// Not delivered: the connector is away or the publisher gave the
			// batch up. Defer and retry on the next cycle.
			slog.Warn("Deferring post-reboot healthy event: not delivered.",
				"check", check.Name, "error", err)

			allDelivered = false

			continue
		}

		slog.Info("Published healthy event after system reboot", "check", check.Name)
	}

	if !allDelivered {
		slog.Warn("Post-reboot healthy events deferred; will retry on next poll cycle.")

		return nil
	}

	state := syslogMonitorState{
		Version:           stateFileVersion,
		BootID:            sm.pendingPostRebootBootID,
		CheckLastCursors:  sm.checkLastCursors,
		BootStartScanDone: false,
	}

	if err := saveState(sm.stateFilePath, state); err != nil {
		return fmt.Errorf("failed to save state after boot ID change: %w", err)
	}

	slog.Info("Cleared all cursors due to system reboot",
		"bootID", sm.pendingPostRebootBootID)

	sm.pendingPostRebootBootID = ""

	return nil
}

// saveCurrentState saves the current state to the state file
func (sm *SyslogMonitor) saveCurrentState() error {
	state := syslogMonitorState{
		Version:           stateFileVersion,
		BootID:            sm.currentBootID,
		CheckLastCursors:  sm.checkLastCursors,
		BootStartScanDone: !sm.postRebootInit,
	}

	return saveState(sm.stateFilePath, state)
}

// executeCheck performs a single log check based on the provided definition
func (sm *SyslogMonitor) executeCheck(check CheckDefinition) error {
	slog.Debug("Executing check", "check", check.Name)

	journal, err := sm.openJournal(check)
	if err != nil {
		return fmt.Errorf("failed to open journal for check %s: %w", check.Name, err)
	}

	defer func() {
		if cerr := journal.Close(); cerr != nil {
			slog.Warn("Error closing journal",
				"check", check.Name,
				"error", cerr)
		}
	}()

	if err := sm.configureTagFilters(journal, check); err != nil {
		return fmt.Errorf("failed to configure tag filters for check %s: %w", check.Name, err)
	}

	if err := sm.processJournalEntries(journal, check); err != nil {
		if errors.Is(err, errSendFailed) {
			// The cursor points at the last delivered entry, so keeping that
			// progress is safe and a restart re-reads only the undelivered one.
			if saveErr := sm.saveCurrentState(); saveErr != nil {
				slog.Warn("Failed to save state after an undelivered event", "check", check.Name, "error", saveErr)
			}
		}

		return fmt.Errorf("failed to process journal entries for check %s: %w", check.Name, err)
	}

	// Save state after successfully processing journal entries
	if err := sm.saveCurrentState(); err != nil {
		slog.Warn("Failed to save state after processing check",
			"check", check.Name,
			"error", err)
	}

	return nil
}

// validateJournalPath validates the journal path on the filesystem
func (sm *SyslogMonitor) validateJournalPath(check CheckDefinition) error {
	fileInfo, err := os.Stat(check.JournalPath)
	if err != nil {
		if os.IsNotExist(err) {
			return fmt.Errorf("check '%s': journal path does not exist: %s", check.Name, check.JournalPath)
		}

		return fmt.Errorf("check '%s': error accessing journal path %s: %w", check.Name, check.JournalPath, err)
	}

	if !fileInfo.IsDir() {
		return fmt.Errorf("check '%s': journal path is not a directory: %s", check.Name, check.JournalPath)
	}

	return nil
}

// openJournal opens the systemd journal with the specified path
func (sm *SyslogMonitor) openJournal(check CheckDefinition) (Journal, error) {
	if check.JournalPath == "" {
		return nil, fmt.Errorf("check '%s': journal path is empty. Path-specific journal expected for checks", check.Name)
	}

	slog.Debug("Verifying journal path",
		"check", check.Name,
		"path", check.JournalPath)

	if sm.journalFactory.RequiresFileSystemCheck() {
		if err := sm.validateJournalPath(check); err != nil {
			return nil, fmt.Errorf("journal path validation failed for check %s: %w", check.Name, err)
		}
	}

	slog.Debug("Opening journal at path",
		"check", check.Name,
		"path", check.JournalPath)

	journal, err := sm.journalFactory.NewJournalFromDir(check.JournalPath)
	if err != nil {
		return nil, fmt.Errorf("check '%s': failed to open journal from dir %s: %w", check.Name, check.JournalPath, err)
	}

	return journal, nil
}

// configureBootFilter sets up the boot filter for the journal
func (sm *SyslogMonitor) configureBootFilter(journal Journal, checkName string) error {
	bootID := sm.getCurrentBootID()
	if bootID != "" {
		matchExpr := FieldBootID + "=" + bootID

		slog.Debug("Applying boot filter",
			"check", checkName,
			"filter", matchExpr)

		if err := journal.AddMatch(matchExpr); err != nil {
			return fmt.Errorf("check '%s': failed to add boot ID match ('%s'): %w", checkName, matchExpr, err)
		}
	} else {
		slog.Warn("Could not determine current boot ID, boot filter not applied", "check", checkName)
	}

	return nil
}

// configureTagFilters sets up the tag-based filters for the journal
//
//nolint:gocognit,cyclop // single switch over tag types; splitting would reduce clarity
func (sm *SyslogMonitor) configureTagFilters(journal Journal, check CheckDefinition) error {
	for j := 0; j < len(check.Tags); j++ {
		trimmedTag := strings.TrimSpace(check.Tags[j])
		if trimmedTag == "" {
			continue
		}

		switch trimmedTag {
		case "-k", "--dmesg":
			// Kernel-transport logs (printk + /dev/kmsg), independent of the
			// syslog facility. This is generic across devices that may not set
			// SYSLOG_FACILITY=kern, and naturally excludes journal/audit noise.
			matchExpr := FieldTransport + "=" + TransportKernel

			slog.Debug("Adding kernel log filter",
				"check", check.Name,
				"tag", trimmedTag,
				"match", matchExpr)

			if err := journal.AddMatch(matchExpr); err != nil {
				return fmt.Errorf("check '%s': failed to add kernel match ('%s'): %w", check.Name, matchExpr, err)
			}

			// GPU reset acknowledgements are emitted through logger rather than
			// the kernel. Keep them visible to the XID handler without admitting
			// unrelated userspace logs:
			// (_TRANSPORT=kernel) OR (SYSLOG_IDENTIFIER=nvsentinel-gpu-reset).
			if check.Name == XIDErrorCheck {
				if err := journal.AddDisjunction(); err != nil {
					return fmt.Errorf("check '%s': failed to add GPU reset filter disjunction: %w", check.Name, err)
				}

				resetMatchExpr := FieldSyslogID + "=" + GPUResetSyslogID
				slog.Debug("Adding GPU reset acknowledgement filter",
					"check", check.Name,
					"match", resetMatchExpr)

				if err := journal.AddMatch(resetMatchExpr); err != nil {
					return fmt.Errorf("check '%s': failed to add GPU reset match ('%s'): %w",
						check.Name, resetMatchExpr, err)
				}
			}
		case "-b", "--boot":
			slog.Debug("Processing explicit boot tag",
				"check", check.Name,
				"tag", trimmedTag)
			// configureBootFilter is already called if check.Boot is true.
			// Calling it again here due to an explicit tag is generally harmless if configureBootFilter is idempotent.
			if err := sm.configureBootFilter(journal, check.Name); err != nil {
				return err // Error message from configureBootFilter should be sufficient
			}
		case "-u", "--unit":
			// Standalone flag: next tag element is the unit name
			if j+1 >= len(check.Tags) {
				slog.Warn("Tag for unit filtering missing unit name (end of list)",
					"check", check.Name,
					"tag", trimmedTag)

				continue
			}

			j++

			unitName := strings.TrimSpace(check.Tags[j])
			if unitName == "" {
				slog.Warn("Tag for unit filtering resulted in empty unit name",
					"check", check.Name,
					"tag", trimmedTag)

				continue
			}

			matchExpr := FieldSystemdUnit + "=" + unitName
			slog.Debug("Adding unit filter",
				"check", check.Name,
				"tag", trimmedTag,
				"match", matchExpr)

			if err := journal.AddMatch(matchExpr); err != nil {
				return fmt.Errorf("check '%s': failed to add unit match for '%s' (using expression '%s'): %w",
					check.Name, unitName, matchExpr, err)
			}
		default:
			if !strings.HasPrefix(trimmedTag, "-u ") && !strings.HasPrefix(trimmedTag, "--unit ") {
				slog.Info("Ignoring unrecognized tag in 'configureTagFilters'",
					"check", check.Name,
					"tag", trimmedTag)

				continue
			}

			// Combined flag: unit name in same element (e.g. "-u containerd.service")
			var unitName string
			if after, ok := strings.CutPrefix(trimmedTag, "-u "); ok {
				unitName = strings.TrimSpace(after)
			} else {
				unitName = strings.TrimSpace(strings.TrimPrefix(trimmedTag, "--unit "))
			}

			if unitName == "" {
				slog.Warn("Tag for unit filtering resulted in empty unit name",
					"check", check.Name,
					"tag", trimmedTag)

				continue
			}

			matchExpr := FieldSystemdUnit + "=" + unitName
			slog.Debug("Adding unit filter",
				"check", check.Name,
				"tag", trimmedTag,
				"match", matchExpr)

			if err := journal.AddMatch(matchExpr); err != nil {
				return fmt.Errorf("check '%s': failed to add unit match for '%s' (using expression '%s'): %w",
					check.Name, unitName, matchExpr, err)
			}
		}
	}

	return nil
}

// processJournalEntries reads and processes journal entries.
func (sm *SyslogMonitor) processJournalEntries(journal Journal, check CheckDefinition) error {
	lastKnownCursor, hasLastCursor := sm.checkLastCursors[check.Name]

	bootID, err := journal.GetBootID()
	if err != nil {
		slog.Warn("Failed to get boot ID", "check", check.Name, "error", err)
	}

	slog.Debug("Boot ID for check", "check", check.Name, "bootID", bootID)

	if !hasLastCursor {
		if sm.postRebootInit {
			return sm.initializeJournalFromBootStart(journal, check)
		}

		return sm.initializeJournalFromTail(journal, check)
	}

	ready, err := sm.resumeFromLastCursor(journal, check, lastKnownCursor)
	if err != nil {
		return err
	}

	if !ready {
		return nil
	}

	return sm.processAllEntries(journal, check)
}

// resumeFromLastCursor seeks to the last known cursor and advances to the first new entry.
// Returns (true, nil) when the journal is positioned at the first new entry to process;
// (false, nil) when there are no new entries or after re-initializing on seek failure;
// (false, err) on error.
func (sm *SyslogMonitor) resumeFromLastCursor(
	journal Journal, check CheckDefinition, lastKnownCursor string,
) (bool, error) {
	slog.Debug("Resuming from last known cursor",
		"check", check.Name,
		"cursor", lastKnownCursor)

	if err := journal.SeekCursor(lastKnownCursor); err != nil {
		slog.Warn("Failed to seek to last known cursor, re-initializing",
			"check", check.Name,
			"cursor", lastKnownCursor,
			"error", err)

		if errSeekTail := journal.SeekTail(); errSeekTail != nil {
			return false, fmt.Errorf("check '%s': failed to seek to journal tail during "+
				"re-initialization after SeekCursor error: %w", check.Name, errSeekTail)
		}

		tailCursor, errGetCursor := journal.GetCursor()
		if errGetCursor != nil {
			return false, fmt.Errorf("check '%s': failed to get cursor at journal tail during re-initialization: %w",
				check.Name, errGetCursor)
		}

		slog.Info("Re-initialized journal processing",
			"check", check.Name,
			"cursor", tailCursor)

		sm.checkLastCursors[check.Name] = tailCursor

		return false, nil // No entries processed on this re-initialization run.
	}

	// Successfully sought to lastKnownCursor. Now advance to the *next* entry.
	// This is crucial: we process entries *after* the lastKnownCursor.
	advanced, nextErr := journal.Next()
	if nextErr != nil && !errors.Is(nextErr, io.EOF) {
		return false, fmt.Errorf("check '%s': error advancing from resumed cursor '%s': %w",
			check.Name, lastKnownCursor, nextErr)
	}

	if errors.Is(nextErr, io.EOF) || advanced == 0 {
		slog.Debug("No new entries since last cursor",
			"check", check.Name,
			"cursor", lastKnownCursor)

		return false, nil
	}

	ready, err := sm.skipBookmarkedEntryIfPresent(journal, check, lastKnownCursor)
	if err != nil {
		return false, err
	}

	return ready, nil
}

// skipBookmarkedEntryIfPresent advances past lastKnownCursor when a filtered
// journal read returns the bookmarked entry itself after SeekCursor+Next.
// systemd may return the entry at the cursor on the first Next() after
// SeekCursor when journal matches (e.g. _TRANSPORT=kernel for "-k") are active.
// Without this skip, the last processed kernel XID is re-read every poll cycle.
func (sm *SyslogMonitor) skipBookmarkedEntryIfPresent(
	journal Journal, check CheckDefinition, lastKnownCursor string,
) (bool, error) {
	cur, err := journal.GetCursor()
	if err != nil {
		return false, fmt.Errorf("check '%s': failed to get cursor after resume advance: %w", check.Name, err)
	}

	if cur != lastKnownCursor {
		return true, nil
	}

	slog.Debug("Skipping bookmarked journal entry re-read after filtered resume",
		"check", check.Name,
		"cursor", lastKnownCursor)

	advanced, nextErr := journal.Next()
	if nextErr != nil && !errors.Is(nextErr, io.EOF) {
		return false, fmt.Errorf("check '%s': error advancing past bookmarked cursor '%s': %w",
			check.Name, lastKnownCursor, nextErr)
	}

	if errors.Is(nextErr, io.EOF) || advanced == 0 {
		slog.Debug("No new entries since last cursor",
			"check", check.Name,
			"cursor", lastKnownCursor)

		return false, nil
	}

	return true, nil
}

// processAllEntries processes journal entries from the current cursor to the end.
// The journal must already be positioned at the first entry to process.
func (sm *SyslogMonitor) processAllEntries(journal Journal, check CheckDefinition) error {
	for {
		currentEntryCursor, err := journal.GetCursor()
		if err != nil {
			breakLoop, retErr := sm.recoverFromGetCursorError(journal, check)
			if retErr != nil {
				return retErr
			}

			if breakLoop {
				break
			}

			continue
		}

		message, err := sm.getJournalMessage(journal, check.Name)
		if err != nil {
			breakLoop, retErr := sm.recoverFromMessageError(journal, check, currentEntryCursor, err)
			if retErr != nil {
				return retErr
			}

			if breakLoop {
				break
			}

			continue
		}

		breakLoop, retErr := sm.processOneEntryAndAdvance(journal, check, currentEntryCursor, message)
		if retErr != nil {
			return retErr
		}

		if breakLoop {
			break
		}
	}

	finalCursor := sm.checkLastCursors[check.Name]
	slog.Debug("Finished processing journal entries",
		"check", check.Name,
		"nextCursor", finalCursor)

	return nil
}

// recoverFromGetCursorError attempts to advance past the current entry after a GetCursor error.
// Returns (true, nil) if end of journal; (false, err) on advance error; (false, nil) to continue.
func (sm *SyslogMonitor) recoverFromGetCursorError(journal Journal, check CheckDefinition) (bool, error) {
	slog.Warn("Failed to get cursor for current entry, attempting to advance",
		"check", check.Name,
		"lastStoredCursor", sm.checkLastCursors[check.Name])

	advancedNext, advErr := journal.Next()
	if errors.Is(advErr, io.EOF) || advancedNext == 0 {
		slog.Info("Reached end of journal while recovering from GetCursor error",
			"check", check.Name,
			"nextCursor", sm.checkLastCursors[check.Name])

		return true, nil
	}

	if advErr != nil {
		slog.Error("Error advancing journal after GetCursor error, stopping",
			"check", check.Name,
			"error", advErr,
			"nextCursor", sm.checkLastCursors[check.Name])

		return false, fmt.Errorf("error advancing after GetCursor error for check '%s' "+
			"(last stored cursor for next run %s): %w",
			check.Name, sm.checkLastCursors[check.Name], advErr)
	}

	return false, nil
}

// recoverFromMessageError attempts to advance past the current entry after a getJournalMessage error.
// Returns (true, nil) if end of journal; (false, err) on advance error; (false, nil) to continue.
func (sm *SyslogMonitor) recoverFromMessageError(
	journal Journal, check CheckDefinition, currentEntryCursor string, messageErr error,
) (bool, error) {
	slog.Warn("Failed to get journal message, skipping entry",
		"check", check.Name,
		"cursor", currentEntryCursor,
		"error", messageErr,
		"nextCursor", sm.checkLastCursors[check.Name])

	advancedNext, advErr := journal.Next()
	if errors.Is(advErr, io.EOF) || advancedNext == 0 {
		slog.Info("Reached end of journal while recovering from message error",
			"check", check.Name,
			"entryCursor", currentEntryCursor,
			"nextCursor", sm.checkLastCursors[check.Name])

		return true, nil
	}

	if advErr != nil {
		slog.Error("Error advancing journal after message error, stopping",
			"check", check.Name,
			"entryCursor", currentEntryCursor,
			"error", advErr,
			"nextCursor", sm.checkLastCursors[check.Name])

		return false, fmt.Errorf("error advancing after getJournalMessage for check '%s' "+
			"(entry cursor %s, last stored cursor for next run %s): %v",
			check.Name, currentEntryCursor, sm.checkLastCursors[check.Name], advErr)
	}

	return false, nil
}

// processOneEntryAndAdvance updates cursor for the entry, handles the message, and advances.
// Returns (true, nil) if end of journal; (true, err) when the pass stops because a health
// event was not delivered; (false, err) on advance error; (false, nil) to continue.
func (sm *SyslogMonitor) processOneEntryAndAdvance(
	journal Journal, check CheckDefinition, currentEntryCursor string, message string,
) (bool, error) {
	if message == "" {
		sm.checkLastCursors[check.Name] = currentEntryCursor
		slog.Debug("Check, read empty message", "name", check.Name,
			"message", message,
			"cursor", currentEntryCursor)
	} else {
		err := sm.handleSingleLine(check, message)

		switch {
		case errors.Is(err, healthpub.ErrPublishRejected):
			// The platform connector refuses this batch for good (it failed
			// validation or names a node this monitor may not report on).
			// Offering it again on every poll would get the same answer, so
			// the entry is skipped like one the handler cannot process.
			slog.Error("Skipping journal entry: the platform connector rejected its health event",
				"check", check.Name,
				"cursor", currentEntryCursor,
				"error", err)
		case errors.Is(err, errSendFailed):
			// The batch was not delivered (connector unavailable, retries
			// exhausted). Stop this pass without advancing the cursor and
			// report it: the next poll resumes at this entry instead of
			// re-running the handler on it in a tight loop, and a post-reboot
			// scan cut short here is not recorded as complete.
			return true, fmt.Errorf("check %s stopped at cursor %s: %w", check.Name, currentEntryCursor, err)
		case err != nil:
			// A line the handler cannot process is skipped, like any other
			// entry; the cursor moves past it.
			slog.Warn("Skipping journal entry the handler could not process",
				"check", check.Name,
				"cursor", currentEntryCursor,
				"error", err)
		}

		sm.checkLastCursors[check.Name] = currentEntryCursor
		slog.Debug("Check processed", "name", check.Name,
			"message", message,
			"cursor", currentEntryCursor)
	}

	advancedNext, advErr := journal.Next()
	if errors.Is(advErr, io.EOF) || advancedNext == 0 {
		slog.Debug("Check no more", "name", check.Name, "cursor", currentEntryCursor)

		return true, nil
	}

	if advErr != nil {
		slog.Error("Error reading next journal entry, stopping",
			"check", check.Name,
			"cursor", currentEntryCursor,
			"error", advErr)

		return false, fmt.Errorf("check '%s': error reading next journal entry after cursor %s: %w",
			check.Name, currentEntryCursor, advErr)
	}

	return false, nil
}

// initializeJournalFromTail seeks to the journal tail, sets the resume cursor, and returns.
// Used when there is no last known cursor (first run or no saved state). Returns nil on success.
func (sm *SyslogMonitor) initializeJournalFromTail(journal Journal, check CheckDefinition) error {
	slog.Debug("No last known cursor, seeking to journal tail", "check", check.Name)

	if err := journal.SeekTail(); err != nil {
		return fmt.Errorf("check '%s': failed to seek to journal tail for initialization: %w", check.Name, err)
	}

	count, errPrev := journal.Previous()
	if errPrev != nil && !errors.Is(errPrev, io.EOF) {
		return fmt.Errorf("seek previous: %w", errPrev)
	}

	if count == 0 {
		slog.Debug("Journal is empty, nothing to do", "check", check.Name)

		return nil
	}

	cursor, err := journal.GetCursor()
	if err != nil {
		if isRetryableJournalError(err) {
			slog.Warn("Transient journal read error, will retry on next run",
				"check", check.Name,
				"error", err)

			return nil
		}

		return fmt.Errorf("get cursor: %w", err)
	}

	slog.Info("Initialized. Journal processing will start from entries after cursor on the next run",
		"check", check.Name,
		"cursor", cursor)

	sm.checkLastCursors[check.Name] = cursor

	return nil
}

// initializeJournalFromBootStart seeks to the beginning of the current boot's
// journal and processes all entries forward. Used after a boot-ID change when
// persisted cursors have been cleared: unlike initializeJournalFromTail (which
// skips everything before the tail), this ensures entries emitted between boot
// and monitor startup are not missed.
//
// Boot-scoping is done at the application level (isStaleBootEntry) rather than
// via journal-level AddMatch(_BOOT_ID=...), because the existing tag filters use
// OR disjunctions and AddMatch would only AND with the last group.
func (sm *SyslogMonitor) initializeJournalFromBootStart(journal Journal, check CheckDefinition) error {
	lookback := sm.bootLookbackWindow

	// Determine seek position based on lookback window.
	// A zero window means unlimited: seek to the absolute journal head
	// so no XIDs are missed regardless of how long the boot took.
	if lookback == 0 {
		slog.Info("Post-reboot: unlimited lookback, scanning from journal head",
			"check", check.Name)

		if err := journal.SeekHead(); err != nil {
			return fmt.Errorf("check '%s': failed to seek to journal head: %w", check.Name, err)
		}
	} else {
		if sm.bootScanSeekTarget.IsZero() {
			sm.bootScanSeekTarget = time.Now().Add(-lookback)
		}

		seekTarget := sm.bootScanSeekTarget

		slog.Info("Post-reboot: lookback window active, entries before seekTarget will be skipped",
			"check", check.Name,
			"lookbackWindow", lookback,
			"seekTarget", seekTarget.Format(time.RFC3339))

		seekUsec := max(seekTarget.UnixMicro(), 0)

		//nolint:gosec // G115: seekUsec is guarded >= 0 above
		if err := journal.SeekRealtimeUsec(uint64(seekUsec)); err != nil {
			return fmt.Errorf("check '%s': failed to seek to lookback target: %w", check.Name, err)
		}
	}

	// Advance to the first matching entry (journal.Next respects match filters).
	advanced, err := journal.Next()
	if err != nil && !errors.Is(err, io.EOF) {
		return fmt.Errorf("check '%s': error advancing from seek position: %w", check.Name, err)
	}

	if errors.Is(err, io.EOF) || advanced == 0 {
		slog.Info("Post-reboot: no journal entries found", "check", check.Name)

		// No entries yet; fall back to tail initialization so the next
		// cycle starts fresh (same as a start with no boot ID change).
		return sm.initializeJournalFromTail(journal, check)
	}

	// Process entries, filtering by boot ID at the application level.
	// We do NOT use journal-level AddMatch(_BOOT_ID=...) because the
	// existing tag filters use OR disjunctions:
	//   (_TRANSPORT=kernel) OR (SYSLOG_IDENTIFIER=nvsentinel-gpu-reset)
	// Adding _BOOT_ID via AddMatch would only AND with the last group,
	// leaving kernel-transport entries from previous boots unfiltered.
	return sm.processBootFilteredEntries(journal, check)
}

// isStaleBootEntry returns true if the current journal entry belongs to a
// previous boot and should be skipped during the post-reboot scan.
//
// A real journal returns the whole field, "_BOOT_ID=<id>", and journald
// writes the ID without dashes, while currentBootID is read from
// /proc/sys/kernel/random/boot_id, which has them. Both are put in
// journald's form before they are compared.
func (sm *SyslogMonitor) isStaleBootEntry(journal Journal) bool {
	entryBootID, err := journal.GetData(FieldBootID)
	if err != nil {
		return false
	}

	entryBootID = journaldBootID(strings.TrimPrefix(entryBootID, FieldBootID+"="))
	currentBootID := journaldBootID(sm.currentBootID)

	if entryBootID == "" || currentBootID == "" {
		return false
	}

	return entryBootID != currentBootID
}

// journaldBootID returns a boot ID the way journald writes it, without dashes.
func journaldBootID(bootID string) string {
	return strings.ReplaceAll(bootID, "-", "")
}

// skipStaleBootEntry advances past a stale-boot entry, updating the cursor.
// Returns (true, nil) if the journal is exhausted; (false, err) on error;
// (false, nil) if successfully advanced.
func (sm *SyslogMonitor) skipStaleBootEntry(journal Journal, check CheckDefinition, cursor string) (bool, error) {
	sm.checkLastCursors[check.Name] = cursor

	advanced, err := journal.Next()
	if errors.Is(err, io.EOF) || advanced == 0 {
		return true, nil
	}

	if err != nil {
		return false, fmt.Errorf("check '%s': error advancing past stale-boot entry: %w", check.Name, err)
	}

	return false, nil
}

// processBootFilteredEntries processes journal entries while skipping any
// entry whose _BOOT_ID does not match the current boot. This provides
// correct boot-scoping regardless of the journal match filter structure.
func (sm *SyslogMonitor) processBootFilteredEntries(journal Journal, check CheckDefinition) error {
	for {
		breakLoop, retErr := sm.processOneBootFilteredEntry(journal, check)
		if retErr != nil {
			return retErr
		}

		if breakLoop {
			break
		}
	}

	finalCursor := sm.checkLastCursors[check.Name]
	slog.Info("Finished processing boot-filtered journal entries",
		"check", check.Name,
		"nextCursor", finalCursor)

	return nil
}

// processOneBootFilteredEntry handles a single journal entry during the
// post-reboot boot-filtered scan. Returns (true, nil) when the journal is
// exhausted; (false, err) on error; (false, nil) to continue the loop.
func (sm *SyslogMonitor) processOneBootFilteredEntry(journal Journal, check CheckDefinition) (bool, error) {
	currentEntryCursor, err := journal.GetCursor()
	if err != nil {
		return sm.recoverFromGetCursorError(journal, check)
	}

	if sm.isStaleBootEntry(journal) {
		return sm.skipStaleBootEntry(journal, check, currentEntryCursor)
	}

	message, msgErr := sm.getJournalMessage(journal, check.Name)
	if msgErr != nil {
		return sm.recoverFromMessageError(journal, check, currentEntryCursor, msgErr)
	}

	return sm.processOneEntryAndAdvance(journal, check, currentEntryCursor, message)
}

// getJournalMessage attempts to read a message from the journal with retry logic
func (sm *SyslogMonitor) getJournalMessage(journal Journal, checkName string) (string, error) {
	var message string

	var err error

	maxRetries := 3
	retryDelay := 100 * time.Millisecond

	for i := range maxRetries {
		// Try to read the message
		message, err = journal.GetData(FieldMessage)
		if err == nil {
			// journald returns MESSAGE as raw bytes, and a kernel line can hold
			// bytes that are not UTF-8, such as a task name. A health event
			// built from them cannot be encoded (proto3 strings must be UTF-8),
			// so the check would stop at this entry on every poll.
			return strings.ToValidUTF8(message, "\uFFFD"), nil
		}

		// If it's not a retryable error, return immediately
		if !isRetryableJournalError(err) {
			return "", fmt.Errorf("non-retryable error reading journal message for check %s: %w", checkName, err)
		}

		// Log retry attempt
		if i < maxRetries-1 {
			slog.Debug("Retrying journal message read",
				"check", checkName,
				"attempt", i+1,
				"maxRetries", maxRetries,
				"error", err)
			time.Sleep(retryDelay)
		}
	}

	return "", fmt.Errorf("failed to read journal message after %d attempts: %w", maxRetries, err)
}

// isRetryableJournalError determines if a journal error is retryable
func isRetryableJournalError(err error) bool {
	if err == nil {
		return false
	}

	errStr := err.Error()

	return strings.Contains(errStr, "cannot assign requested address") ||
		strings.Contains(errStr, "connection reset by peer") ||
		strings.Contains(errStr, "broken pipe") ||
		strings.Contains(errStr, "resource temporarily unavailable") ||
		strings.Contains(errStr, "no such file or directory") ||
		strings.Contains(errStr, "permission denied")
}

// getCurrentBootID returns the current system boot ID
func (sm *SyslogMonitor) getCurrentBootID() string {
	journal, err := sm.journalFactory.NewJournal()
	if err != nil {
		slog.Warn("Failed to open system journal for boot ID", "error", err)
		return ""
	}

	defer func() {
		if cerr := journal.Close(); cerr != nil {
			slog.Warn("Error closing system journal after getting boot ID", "error", cerr)
		}
	}()

	bootID, err := journal.GetBootID()
	if err != nil {
		slog.Warn("Failed to get boot ID", "error", err)
		return ""
	}

	return bootID
}

// prepareHealthEventWithAction creates a health event with an explicit RecommendedAction
func (sm *SyslogMonitor) prepareHealthEventWithAction(
	check CheckDefinition, message string, isHealthy bool, errRes types.ErrorResolution) *pb.HealthEvents {
	slog.Info("Preparing health event with override action",
		"check", check.Name,
		"message", message,
		"healthy", isHealthy,
		"fatal", false,
		"action", errRes.RecommendedAction)

	event := &pb.HealthEvent{
		Version:            1,
		Agent:              sm.defaultAgentName,
		CheckName:          check.Name,
		ComponentClass:     sm.defaultComponentClass,
		GeneratedTimestamp: timestamppb.New(time.Now()),
		Message:            message,
		IsFatal:            false,
		IsHealthy:          isHealthy,
		NodeName:           sm.nodeName,
		RecommendedAction:  errRes.RecommendedAction,
		ProcessingStrategy: sm.processingStrategy,
	}

	return &pb.HealthEvents{
		Version: 1,
		Events:  []*pb.HealthEvent{event},
	}
}

// sendHealthEventWithRetry forwards health events through the shared
// healthpub publisher, which retries in place (in socket mode with its default
// policy, in direct mode within the batch's retry window) and logs each
// outcome itself.
func (sm *SyslogMonitor) sendHealthEventWithRetry(healthEvents *pb.HealthEvents) error {
	// Bounded by the context of the current run; Background when a check
	// runs outside Run, as in tests.
	ctx := sm.runCtx
	if ctx == nil {
		ctx = context.Background()
	}

	if err := sm.pub.Publish(ctx, healthEvents); err != nil {
		return fmt.Errorf("failed to send health events: %w", err)
	}

	return nil
}

// Close shuts down the publisher and the connection it owns.
func (sm *SyslogMonitor) Close() {
	sm.pub.CloseOrWarn()
}

// WaitingOnServer reports whether a publish is waiting for the deployment
// platform connector within its retry window, so the liveness check can tell
// a loop that waits from one that hangs. False in socket mode.
func (sm *SyslogMonitor) WaitingOnServer() bool {
	return sm.pub.WaitingOnServer()
}

// errSendFailed marks a handleSingleLine error caused by the publish, not by
// the line: the entry is retried on the next poll instead of skipped.
var errSendFailed = errors.New("health event send failed")

func (sm *SyslogMonitor) handleSingleLine(check CheckDefinition, lineToEvaluate string) error {
	if handler, ok := sm.checkToHandlerMap[check.Name]; ok {
		healthEvents, err := handler.ProcessLine(lineToEvaluate)
		if err != nil {
			return fmt.Errorf("error processing line %s: %w", lineToEvaluate, err)
		}

		if healthEvents != nil {
			if err := sm.sendHealthEventWithRetry(healthEvents); err != nil {
				return fmt.Errorf("%w: %w", errSendFailed, err)
			}
		}
	}

	return nil
}
