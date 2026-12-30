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

// Package stopchannel reports the driver's NV_ERR_TIMEOUT on NVA06F_CTRL_CMD_STOP_CHANNEL.
//
// When a GPU is wedged, for example after Xid 109 context-switch timeouts, the driver can fail
// to stop a channel during job teardown and logs an assertion with no Xid number:
//
//	NVRM: nvAssertOkFailedNoLog: Assertion failed: Call timed out [NV_ERR_TIMEOUT] (0x00000065)
//	returned from pRmApi->Control(..., NVA06F_CTRL_CMD_STOP_CHANNEL, &stopChannelParams, ...)
//
// Without this check the GPU looks healthy between Xid episodes while the jobs placed on it hang.
package stopchannel

import (
	"regexp"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/health-monitors/syslog-health-monitor/pkg/patterns"
)

// ErrorCode is the error code of the events this check raises.
const ErrorCode = "GPU_STOP_CHANNEL_TIMEOUT"

var (
	// reStopChannelTimeout requires both the timeout status and the stop-channel control, so a
	// timeout on another control or another failure of the stop-channel control does not match.
	reStopChannelTimeout = regexp.MustCompile(`NVRM: .*\[NV_ERR_TIMEOUT\].*\bNVA06F_CTRL_CMD_STOP_CHANNEL\b`)

	// The driver's line names no GPU. These pick up an identifier only when the same journal
	// entry carries one, in the forms the driver uses elsewhere ("(PCI:0000:b3:00.0)",
	// "GPU at PCI:0000:b3:00: GPU-<uuid>"). The GPU is never inferred from other lines.
	rePCIAddress = regexp.MustCompile(`\bPCI:(` + patterns.PCIDeviceAddress + `(?:` + patterns.PCIFunction + `)?)`)
	reGPUUUID    = regexp.MustCompile(`\b(` + patterns.GPUUUID + `)\b`)
)

// Handler raises a non-fatal GPU event for each stop-channel timeout line.
type Handler struct {
	nodeName           string
	agentName          string
	componentClass     string
	checkName          string
	processingStrategy pb.ProcessingStrategy
}

// NewHandler creates a Handler.
func NewHandler(nodeName, agentName, componentClass, checkName string,
	processingStrategy pb.ProcessingStrategy,
) *Handler {
	return &Handler{
		nodeName:           nodeName,
		agentName:          agentName,
		componentClass:     componentClass,
		checkName:          checkName,
		processingStrategy: processingStrategy,
	}
}

// ProcessLine returns a health event when message is a stop-channel timeout, and nil otherwise.
func (h *Handler) ProcessLine(message string) (*pb.HealthEvents, error) {
	if !reStopChannelTimeout.MatchString(message) {
		return nil, nil
	}

	stopChannelTimeoutCounterMetric.WithLabelValues(h.nodeName).Inc()

	event := &pb.HealthEvent{
		Version:            1,
		Agent:              h.agentName,
		CheckName:          h.checkName,
		ComponentClass:     h.componentClass,
		GeneratedTimestamp: timestamppb.New(time.Now()),
		EntitiesImpacted:   entitiesInLine(message),
		Message:            message,
		// One timeout does not prove the GPU is faulty, and the monitor never reports this
		// check healthy except after a reboot, so a fatal event would hold the node until then.
		// Operators can cordon on it or count it in health-events-analyzer rules instead.
		IsFatal:            false,
		IsHealthy:          false,
		NodeName:           h.nodeName,
		RecommendedAction:  pb.RecommendedAction_NONE,
		ErrorCode:          []string{ErrorCode},
		ProcessingStrategy: h.processingStrategy,
	}

	return &pb.HealthEvents{Version: 1, Events: []*pb.HealthEvent{event}}, nil
}

// entitiesInLine returns the GPU identifiers the line itself carries. It returns none for the
// driver's usual line, so the event is then about the node's GPUs as a whole.
func entitiesInLine(message string) []*pb.Entity {
	var entities []*pb.Entity

	if m := rePCIAddress.FindStringSubmatch(message); m != nil {
		entities = append(entities, &pb.Entity{EntityType: "PCI", EntityValue: m[1]})
	}

	if m := reGPUUUID.FindStringSubmatch(message); m != nil {
		entities = append(entities, &pb.Entity{EntityType: "GPU_UUID", EntityValue: m[1]})
	}

	return entities
}
