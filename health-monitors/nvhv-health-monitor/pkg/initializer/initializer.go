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
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/monitor"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/nvhvclient"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/poller"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/publisher"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/resetlog"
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

// InitializeAll validates the parameters and builds every component.
func InitializeAll(params Params) (*Components, error) {
	strategy, xidStrategy, err := validate(params)
	if err != nil {
		return nil, err
	}

	slog.Info("Event handling strategy configured", "processingStrategy", params.ProcessingStrategy,
		"xidEnabled", params.XidEnabled, "xidProcessingStrategy", params.XidProcessingStrategy)

	bootID, err := readBootID(boot.DefaultIDPath)
	if err != nil {
		return nil, err
	}

	resets := &resetlog.Reader{BootID: bootID}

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

	stateFile := statefile.File{Path: params.StateFile}

	saved, err := stateFile.ReadSavedState()
	if err != nil {
		slog.Warn("Read state file; starting without it", "path", params.StateFile, "error", err)
	}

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
		ProcessingStrategy:     strategy,
		SavedState:             saved,
		Save:                   stateFile.WriteState,
		Xid: monitor.XidConfig{
			Enabled:            params.XidEnabled,
			ProcessingStrategy: xidStrategy,
			Metadata:           gpumetadata.NewReader(params.MetadataPath),
			Resets:             resets,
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

// validate returns the processing strategies; the Xid one is UNSPECIFIED when unset.
func validate(params Params) (strategy, xidStrategy pb.ProcessingStrategy, err error) {
	if params.NodeName == "" {
		return 0, 0, errors.New("node name is required (--node-name or NODE_NAME)")
	}

	if params.PollInterval <= 0 {
		return 0, 0, errors.New("poll-interval must be positive")
	}

	if params.RequestTimeout <= 0 {
		return 0, 0, errors.New("request-timeout must be positive")
	}

	strategy, err = parseStrategy("processingStrategy", params.ProcessingStrategy)
	if err != nil {
		return 0, 0, err
	}

	if params.XidProcessingStrategy != "" {
		if xidStrategy, err = parseStrategy("xidProcessingStrategy", params.XidProcessingStrategy); err != nil {
			return 0, 0, err
		}
	}

	return strategy, xidStrategy, nil
}

func parseStrategy(name, value string) (pb.ProcessingStrategy, error) {
	v, ok := pb.ProcessingStrategy_value[value]
	if !ok || pb.ProcessingStrategy(v) == pb.ProcessingStrategy_UNSPECIFIED {
		return 0, fmt.Errorf("unexpected %s value: %q", name, value)
	}

	return pb.ProcessingStrategy(v), nil
}

const maxNVHVReply = 64 << 20

// readBootID reads the boot ID, which tells a reboot from a restart.
func readBootID(path string) (string, error) {
	id, err := boot.ID(path)
	if err != nil {
		return "", fmt.Errorf("failed to read the boot ID: %w", err)
	}

	return id, nil
}
