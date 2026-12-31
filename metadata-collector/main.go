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
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"slices"
	"syscall"

	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/errgroup"

	"github.com/nvidia/nvsentinel/commons/pkg/logger"
	"github.com/nvidia/nvsentinel/commons/pkg/server"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/metadata-collector/pkg/collector"
	"github.com/nvidia/nvsentinel/metadata-collector/pkg/nvml"
	"github.com/nvidia/nvsentinel/metadata-collector/pkg/writer"
)

const (
	defaultAgentName  = "metadata-collector"
	defaultOutputPath = "/var/lib/nvsentinel/gpu_metadata.json"

	// Matches every other NVSentinel component, and the chart's PodMonitor scrapes a container
	// port named "metrics" rather than a number.
	defaultMetricsPort = 2112
)

// movedFlags belonged to the pod device mapper, which runs in pod-device-mapper since ADR-072. metadata-collector
// still accepts them, so that an older pod spec or host setup keeps starting, and ignores them.
var movedFlags = []string{
	"kubeconfig", "kubelet-kubeconfig", "config", "pod-mapper-max-consecutive-failures",
}

// movedBoolFlag is registered as a boolean, so that a bare --pod-mapper-enabled still parses.
const movedBoolFlag = "pod-mapper-enabled"

var (
	version = "dev"
	commit  = "none"
	date    = "unknown"

	outputPath = flag.String("output-path", defaultOutputPath, "Path to write the GPU metadata JSON file")

	metricsPort = flag.Int("metrics-port", defaultMetricsPort,
		"Port for the Prometheus metrics endpoint. 0 disables it, which matters here because this "+
			"runs with hostNetwork and so binds on the node.")
)

func init() {
	for _, name := range movedFlags {
		flag.String(name, "", "Ignored. The pod device mapper runs in pod-device-mapper.")
	}

	flag.Bool(movedBoolFlag, true, "Ignored. The pod device mapper runs in pod-device-mapper.")
}

func main() {
	flag.Parse()

	logger.SetDefaultStructuredLogger(defaultAgentName, version)
	slog.Info("Starting metadata-collector", "version", version, "commit", commit, "date", date)

	if set := setMovedFlags(flag.CommandLine); len(set) > 0 {
		slog.Warn("Ignoring the flags of the pod device mapper, which runs in pod-device-mapper", "flags", set)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)

	collectionCompleted := newCollectionCompletedGauge(prometheus.DefaultRegisterer)

	// The metrics endpoint starts before collection, not after it. Collection calls into the GPU
	// driver, which can block indefinitely when the driver is wedged, and a pod stuck there should
	// still be scraped and show the stall through collectionCompleted rather than go dark.
	group, groupCtx := errgroup.WithContext(ctx)

	if *metricsPort > 0 {
		group.Go(func() error {
			err := server.NewServer(
				server.WithPort(*metricsPort),
				server.WithPrometheusMetrics(),
			).Serve(groupCtx)
			// Deliberately not returned. The port is on the host network here, so a collision
			// with a node service (kube-vip also uses 2112) would otherwise crash-loop this
			// DaemonSet fleet-wide. Losing metrics is worth strictly less than losing the collector.
			if err != nil {
				slog.Error("Metrics endpoint stopped; continuing without it", "error", err)
			}

			return nil
		})
	}

	if _, err := runCollector(ctx, newNvidiaSmiFailuresCounter(prometheus.DefaultRegisterer)); err != nil {
		slog.Error("Metadata collector failed", "error", err)
		cancel()
		os.Exit(1)
	}

	collectionCompleted.SetToCurrentTime()

	slog.Info("Metadata collector completed successfully")

	// The process stays up after the collection: it runs as a DaemonSet, so returning would restart it in a loop.
	<-ctx.Done()

	if err := group.Wait(); err != nil {
		slog.Error("Metrics endpoint failed", "error", err)
	}

	cancel()
}

// setMovedFlags returns the moved flags that the command line sets.
func setMovedFlags(flags *flag.FlagSet) []string {
	var set []string

	flags.Visit(func(f *flag.Flag) {
		if f.Name == movedBoolFlag || slices.Contains(movedFlags, f.Name) {
			set = append(set, f.Name)
		}
	})

	return set
}

func runCollector(ctx context.Context, nvidiaSmiFailures *prometheus.CounterVec) (*model.GPUMetadata, error) {
	slog.Info("Initializing NVML")

	nvmlWrapper := &nvml.NVMLWrapper{}
	if err := nvmlWrapper.Init(); err != nil {
		return nil, fmt.Errorf("failed to initialize NVML: %w", err)
	}

	defer func() {
		if err := nvmlWrapper.Shutdown(); err != nil {
			slog.Error("Failed to shutdown NVML", "error", err)
		}
	}()

	slog.Info("Collecting GPU metadata")

	metadataCollector := collector.NewCollector(nvmlWrapper, collector.NewDefaultTopoCollector(),
		collector.WithSkippedGPUCounter(newSkippedGPUCounter(prometheus.DefaultRegisterer)))

	metadata, err := metadataCollector.Collect(ctx)

	// Counted before the error check: a failed collection can still have failed nvidia-smi steps.
	failedSteps := metadataCollector.FailedSteps()
	for _, step := range failedSteps {
		nvidiaSmiFailures.WithLabelValues(step).Inc()
	}

	if err != nil {
		return nil, fmt.Errorf("failed to collect GPU metadata: %w", err)
	}

	slog.Info("GPU metadata collected",
		"node", metadata.NodeName,
		"gpu_count", len(metadata.GPUs),
		"nvswitch_count", len(metadata.NVSwitches),
	)

	if !prepareWrite(ctx, *outputPath, metadata, failedSteps) {
		slog.Warn("nvidia-smi steps failed while shutting down; not writing the metadata file",
			"steps", failedSteps, "output_path", *outputPath)

		return metadata, nil
	}

	slog.Info("Writing metadata to file", "output_path", *outputPath)

	metadataWriter, err := writer.NewWriter(*outputPath)
	if err != nil {
		return nil, fmt.Errorf("failed to create metadata writer: %w", err)
	}

	if err := metadataWriter.Write(metadata); err != nil {
		return nil, fmt.Errorf("failed to write metadata: %w", err)
	}

	slog.Info("Successfully wrote GPU metadata", "output_path", *outputPath)

	return metadata, nil
}

// prepareWrite reports whether a run should write its metadata, and before that fills the fields
// of failed nvidia-smi steps from the previous file. During shutdown the steps fail because ctx is
// cancelled, not because of the node, so nothing is written and the next start collects again.
func prepareWrite(ctx context.Context, path string, metadata *model.GPUMetadata, failedSteps []string) bool {
	if len(failedSteps) == 0 {
		return true
	}

	if ctx.Err() != nil {
		return false
	}

	carried := carryOverFailedSteps(path, metadata, failedSteps)
	slog.Warn("nvidia-smi steps failed; their fields are taken from the previous metadata file where it has them",
		"steps", failedSteps, "carried_over", carried, "output_path", path)

	return true
}

// carryOverFailedSteps fills the fields of each failed nvidia-smi step from the metadata file at
// path, written by an earlier run, and returns the steps it filled. Every other field stays from
// this run. The previous file is used only with the same driver version and the same GPUs by UUID
// in the same order, since nic_topology rows and NUMA nodes follow GPU order. Unreadable files are
// not used. Consumers such as nic-health-monitor cannot start without nic_topology, and
// syslog-health-monitor needs the remote link IDs.
func carryOverFailedSteps(path string, metadata *model.GPUMetadata, failedSteps []string) []string {
	previous := readMatchingPrevious(path, metadata)
	if previous == nil {
		return nil
	}

	var carried []string

	for _, step := range failedSteps {
		switch step {
		case collector.StepTopo:
			if len(previous.NICTopology) == 0 {
				continue
			}

			metadata.NICTopology = previous.NICTopology
			metadata.NICTopologyPCIAddresses = previous.NICTopologyPCIAddresses

			for i := range metadata.GPUs {
				metadata.GPUs[i].NUMANode = previous.GPUs[i].NUMANode
			}
		case collector.StepNVLink:
			for i := range metadata.GPUs {
				carryOverRemoteLinkIDs(metadata.GPUs[i].NVLinks, previous.GPUs[i].NVLinks)
			}
		}

		carried = append(carried, step)
	}

	return carried
}

// readMatchingPrevious returns the metadata file at path when it has the same driver version and
// the same GPUs by UUID in the same order as metadata, or nil.
func readMatchingPrevious(path string, metadata *model.GPUMetadata) *model.GPUMetadata {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil
	}

	var previous model.GPUMetadata
	if err := json.Unmarshal(data, &previous); err != nil {
		return nil
	}

	if previous.DriverVersion != metadata.DriverVersion ||
		!slices.EqualFunc(previous.GPUs, metadata.GPUs, func(a, b model.GPUInfo) bool { return a.UUID == b.UUID }) {
		return nil
	}

	return &previous
}

// carryOverRemoteLinkIDs fills each unknown (-1) remote link ID in links from the previous link
// with the same link ID and remote PCI address, when that one is known.
func carryOverRemoteLinkIDs(links, previous []model.NVLink) {
	for i, link := range links {
		if link.RemoteLinkID != -1 {
			continue
		}

		for _, prev := range previous {
			if prev.LinkID == link.LinkID && prev.RemotePCIAddress == link.RemotePCIAddress && prev.RemoteLinkID != -1 {
				links[i].RemoteLinkID = prev.RemoteLinkID

				break
			}
		}
	}
}
