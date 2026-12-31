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

// Package initializer wires nvhv-health-monitor together: the NVHV client, the
// platform connector publisher, the monitor, the poller and the metrics server.
package initializer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/nvidia/nvsentinel/commons/pkg/grpcclient"
	"github.com/nvidia/nvsentinel/commons/pkg/healthpub"
	"github.com/nvidia/nvsentinel/commons/pkg/server"
	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/boot"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/gpumetadata"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/gpureset"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/monitor"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/nvhvclient"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/poller"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/publisher"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/statefile"
)

// Params holds the command-line parameters.
type Params struct {
	NVHVAddress            string
	NodeName               string
	PollInterval           time.Duration
	RequestTimeout         time.Duration
	UnreachableAfter       time.Duration
	CollectionFailureAfter time.Duration
	MetricsPort            int
	StateFile              string
	ProcessingStrategy     string
	// XidEnabled turns on NVHVXIDError events.
	XidEnabled bool
	// XidProcessingStrategy applies to NVHVXIDError events; empty uses ProcessingStrategy.
	XidProcessingStrategy string
	// XidBootLookback is how far back the first Xid window after a reboot
	// starts; zero uses the monitor's default.
	XidBootLookback time.Duration
	// DCGMEnabled turns on DCGM passive health-watch handling.
	DCGMEnabled bool
	// DCGMProcessingStrategy applies to DCGM events; empty uses ProcessingStrategy.
	DCGMProcessingStrategy string
	// DCGMConfigPath points to the YAML file with DCGM suppression and action overrides.
	DCGMConfigPath string
	// MetadataPath is the GPU metadata file from NVSentinel's metadata collector.
	MetadataPath            string
	PlatformConnectorSocket string
	PlatformConnectorToken  string
}

// Components holds the initialized runtime components.
type Components struct {
	Poller *poller.Poller
	Server server.Server

	publisher *publisher.Publisher
	nvhvConn  *grpc.ClientConn
}

// Close releases the publisher and the NVHV connection.
func (c *Components) Close() {
	c.publisher.Close()

	if err := c.nvhvConn.Close(); err != nil {
		slog.Warn("Close NVHV connection", "error", err)
	}
}

var bootIDPath = boot.DefaultIDPath

// InitializeAll validates the parameters and builds every component.
func InitializeAll(params Params) (*Components, error) {
	validated, err := validate(params)
	if err != nil {
		return nil, err
	}

	slog.Info("Event handling strategy configured",
		"processingStrategy", params.ProcessingStrategy,
		"xidEnabled", params.XidEnabled,
		"xidProcessingStrategy", params.XidProcessingStrategy,
		"xidBootLookback", params.XidBootLookback,
		"dcgmEnabled", params.DCGMEnabled,
		"dcgmProcessingStrategy", validated.dcgmStrategy.String())

	bootID, err := boot.ReadID(bootIDPath)
	if err != nil {
		return nil, err
	}

	resets := &gpureset.Reader{BootID: bootID}

	// Fail at once on a build or mount that cannot read the host journal.
	if params.XidEnabled {
		now := time.Now()
		if _, err := resets.Resets(context.Background(), now, now); err != nil {
			return nil, fmt.Errorf("failed to read the GPU reset lines that Xid detection needs: %w", err)
		}
	}

	// A long Xid window can exceed gRPC's default 4 MiB reply.
	nvhvConn, err := grpc.NewClient(params.NVHVAddress, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxNVHVReply)))
	if err != nil {
		return nil, fmt.Errorf("failed to create the gRPC client for NVHV at %s: %w", params.NVHVAddress, err)
	}

	// With HEALTH_PUBLISH_TARGET set the client talks to the deployment platform
	// connector directly; otherwise it dials the node-local socket. The option
	// hands the connection to the publisher, which closes it in Close.
	_, pcClient, pubOpt, err := healthpub.DialFromEnvOr(func() (*grpc.ClientConn, error) {
		return grpc.NewClient(params.PlatformConnectorSocket,
			grpcclient.InsecureDialOptions(params.PlatformConnectorToken)...)
	})
	if err != nil {
		_ = nvhvConn.Close()

		return nil, fmt.Errorf("failed to connect to the platform connector at %s: %w", params.PlatformConnectorSocket, err)
	}

	pub := publisher.New(pcClient, params.PlatformConnectorSocket, params.NodeName, pubOpt)

	saved, save := loadState(statefile.File{Path: params.StateFile})

	meta := gpumetadata.NewReader(params.MetadataPath)

	// Healthy while polls complete, even failed NVHV calls: a restart would not
	// fix NVHV. Waiting on the platform connector is not hung.
	healthChecker := server.NewPollingHealthChecker(3*params.PollInterval + params.RequestTimeout)
	healthChecker.AllowWaitingOn(pub.WaitingOnServer)

	m := monitor.New(monitor.Config{
		Agent:                  publisher.AgentName,
		NodeName:               params.NodeName,
		Evaluate:               nvhvclient.New(nvhvConn).Evaluate,
		RequestTimeout:         params.RequestTimeout,
		UnreachableAfter:       params.UnreachableAfter,
		CollectionFailureAfter: params.CollectionFailureAfter,
		Publish:                pub.Publish,
		ProcessingStrategy:     validated.strategy,
		SavedState:             saved,
		Save:                   save,
		Xid: monitor.XidConfig{
			Enabled:            params.XidEnabled,
			BootLookback:       params.XidBootLookback,
			ProcessingStrategy: validated.xidStrategy,
			Metadata:           meta,
			Resets:             resets,
		},
		DCGM: monitor.DCGMConfig{
			Enabled:            params.DCGMEnabled,
			ProcessingStrategy: validated.dcgmStrategy,
			Policy:             validated.dcgmPolicy,
			ChassisSerial:      meta.ChassisSerial,
		},
		BootID: bootID,
	})

	return &Components{
		Poller: &poller.Poller{
			Poll: func(ctx context.Context) {
				m.Poll(ctx)
				healthChecker.MarkAlive()
			},
			Interval: params.PollInterval,
		},
		Server: server.NewServer(
			server.WithPort(params.MetricsPort),
			server.WithPrometheusMetrics(),
			server.WithHealthCheck(healthChecker),
		),
		publisher: pub,
		nvhvConn:  nvhvConn,
	}, nil
}

// loadState returns the saved state and the function that saves it, nil when the
// file must not be overwritten: a file that cannot be read can still hold
// open faults that nothing else would clear. Broken JSON holds nothing to keep.
func loadState(f statefile.File) (statefile.State, func(statefile.State) error) {
	saved, err := f.ReadSavedState()

	var syntaxErr *json.SyntaxError

	switch {
	case err == nil:
	case errors.As(err, &syntaxErr):
		slog.Warn("State file is not valid JSON; starting without it and replacing it", "path", f.Path, "error", err)
	default:
		slog.Error("Read state file; starting without it and saving no state until a restart can read it",
			"path", f.Path, "error", err)

		return saved, nil
	}

	return saved, f.WriteState
}

type validatedConfig struct {
	strategy     pb.ProcessingStrategy
	xidStrategy  pb.ProcessingStrategy
	dcgmStrategy pb.ProcessingStrategy
	dcgmPolicy   *monitor.DCGMPolicy
}

// validate checks the parameters and returns the resolved strategies and DCGM
// policy configuration. xidStrategy is UNSPECIFIED when unset; dcgmStrategy
// inherits strategy when unset.
func validate(params Params) (validatedConfig, error) {
	if params.NodeName == "" {
		return validatedConfig{}, errors.New("node name is required (--node-name or NODE_NAME)")
	}

	if params.PollInterval <= 0 {
		return validatedConfig{}, errors.New("poll-interval must be positive")
	}

	if params.RequestTimeout <= 0 {
		return validatedConfig{}, errors.New("request-timeout must be positive")
	}

	strategy, err := parseStrategy("processingStrategy", params.ProcessingStrategy)
	if err != nil {
		return validatedConfig{}, err
	}

	var xidStrategy pb.ProcessingStrategy
	if params.XidProcessingStrategy != "" {
		if xidStrategy, err = parseStrategy("xidProcessingStrategy", params.XidProcessingStrategy); err != nil {
			return validatedConfig{}, err
		}
	}

	dcgmStrategy, dcgmPolicy, err := validateDCGM(params, strategy)
	if err != nil {
		return validatedConfig{}, err
	}

	return validatedConfig{
		strategy:     strategy,
		xidStrategy:  xidStrategy,
		dcgmStrategy: dcgmStrategy,
		dcgmPolicy:   dcgmPolicy,
	}, nil
}

func validateDCGM(params Params, fallback pb.ProcessingStrategy) (pb.ProcessingStrategy, *monitor.DCGMPolicy, error) {
	if !params.DCGMEnabled {
		return fallback, nil, nil
	}

	dcgmStrategy := fallback

	if params.DCGMProcessingStrategy != "" {
		var err error

		if dcgmStrategy, err = parseStrategy("dcgm-processing-strategy", params.DCGMProcessingStrategy); err != nil {
			return 0, nil, err
		}
	}

	dcgmPolicy, err := monitor.LoadDCGMPolicy(params.DCGMConfigPath)
	if err != nil {
		return 0, nil, err
	}

	return dcgmStrategy, dcgmPolicy, nil
}

func parseStrategy(name, value string) (pb.ProcessingStrategy, error) {
	v, ok := pb.ProcessingStrategy_value[value]
	if !ok || pb.ProcessingStrategy(v) == pb.ProcessingStrategy_UNSPECIFIED {
		return 0, fmt.Errorf("unexpected %s value: %q", name, value)
	}

	return pb.ProcessingStrategy(v), nil
}

const maxNVHVReply = 64 << 20
