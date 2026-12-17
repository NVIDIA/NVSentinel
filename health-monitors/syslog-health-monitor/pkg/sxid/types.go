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

package sxid

import (
	"regexp"

	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/health-monitors/syslog-health-monitor/pkg/metadata"
)

var (
	// The Link segment is optional: switch-scope SXids (errors about the
	// NVSwitch itself, e.g. 10009 "Firmware recovery mode") carry no Link
	// field, while link-scoped ones look like "Link 28 sourcetrack timeout".
	reSXIDPattern = regexp.MustCompile(
		`nvidia-nvswitch(\d+): SXid \(PCI:([0-9a-fA-F:.]+)\): (\d+), (Fatal|Non-fatal), (?:Link (\d+) )?(.+)`)
)

type SXIDHandler struct {
	nodeName              string
	defaultAgentName      string
	defaultComponentClass string
	checkName             string
	processingStrategy    pb.ProcessingStrategy
	metadataReader        *metadata.Reader
}

type sxidErrorEvent struct {
	ErrorNum  int
	IsFatal   bool
	IsHealthy bool
	NVSwitch  int
	PCI       string
	Link      int // -1 when the line carries no Link segment (switch-scope SXid)
	Message   string
}
