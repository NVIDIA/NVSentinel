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

package xid

import (
	"regexp"
	"time"

	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/health-monitors/syslog-health-monitor/pkg/cancellation"
	"github.com/nvidia/nvsentinel/health-monitors/syslog-health-monitor/pkg/metadata"
	"github.com/nvidia/nvsentinel/health-monitors/syslog-health-monitor/pkg/xid/parser"
)

var (
	reNvrmMap   = regexp.MustCompile(`NVRM: GPU at PCI:([0-9a-fA-F:.]+): (GPU-[0-9a-fA-F-]+)`)
	gpuResetMap = regexp.MustCompile(`GPU reset executed: (GPU-[0-9a-fA-F-]+), success: (true|false)`)
)

type XIDHandler struct {
	nodeName              string
	defaultAgentName      string
	defaultComponentClass string
	checkName             string
	processingStrategy    pb.ProcessingStrategy

	pciToGPUUUID map[string]string
	// entitiesByPCI lets an XID 154 recovery clear metadata entities emitted by earlier XIDs on that GPU.
	entitiesByPCI  map[string]*trackedEntities
	parser         parser.Parser
	metadataReader *metadata.Reader

	// cancellations is the per-check rule map; nil disables emission.
	cancellations cancellation.Resolver

	// uuidLookupRetryTimeout and uuidLookupRetryInterval bound the retries of a
	// GPU UUID lookup, because the GPU metadata can be missing for a short time
	// after a boot.
	uuidLookupRetryTimeout  time.Duration
	uuidLookupRetryInterval time.Duration
	// uuidLookupFailing is set when a lookup failed after its retries, so that
	// the XIDs that follow do not wait again until a lookup succeeds.
	uuidLookupFailing bool
}

type trackedEntities struct {
	seen     map[string]struct{}
	entities []*pb.Entity
}
