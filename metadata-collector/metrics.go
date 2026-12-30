// Copyright (c) 2026, NVIDIA CORPORATION.  All rights reserved.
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
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/nvidia/nvsentinel/metadata-collector/pkg/collector"
)

// newCollectionCompletedGauge makes a collection that never finishes alertable: the metrics
// endpoint is up before collection starts, so a collector blocked on a wedged driver is a live
// target that keeps reporting 0 here.
func newCollectionCompletedGauge(reg prometheus.Registerer) prometheus.Gauge {
	return promauto.With(reg).NewGauge(prometheus.GaugeOpts{
		Name: "metadata_collector_collection_completed_timestamp_seconds",
		Help: "Unix time GPU metadata collection completed, or 0 while it is still running. " +
			"Collection can block on a wedged GPU driver, so 0 long after process start means it has stalled.",
	})
}

// newSkippedGPUCounter reports degraded inventory even when collection completes.
func newSkippedGPUCounter(reg prometheus.Registerer) prometheus.Counter {
	return promauto.With(reg).NewCounter(prometheus.CounterOpts{
		Name: "metadata_collector_gpus_skipped_total",
		Help: "GPUs that NVML lists but whose handle, UUID, PCI address, or name could not be read. " +
			"A successful collection leaves these GPUs out of gpus in gpu_metadata.json; " +
			"their topology can appear in unidentified_gpus. " +
			"Collection fails if all GPUs are skipped, or if one is skipped and NIC topology cannot be collected.",
	})
}

// newNvidiaSmiFailuresCounter makes a degraded collection visible: collection still completes
// when an nvidia-smi step fails, so the completed timestamp alone reads healthy.
//
// Both series are created at 0, so the first failure is an increase that increase() can see.
func newNvidiaSmiFailuresCounter(reg prometheus.Registerer) *prometheus.CounterVec {
	failures := promauto.With(reg).NewCounterVec(prometheus.CounterOpts{
		Name: "metadata_collector_nvidia_smi_failures_total",
		Help: "nvidia-smi steps whose output could not be used, by command. " +
			"A failed step's fields are taken from the previous metadata file when it is from the same driver version " +
			"and GPUs. Nothing is written when collection is cut short by shutdown.",
	}, []string{"command"})

	failures.WithLabelValues(collector.StepNVLink)
	failures.WithLabelValues(collector.StepTopo)

	return failures
}
