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

// Package gpumetadata reads GPU UUIDs, PCI addresses and the chassis serial from the GPU metadata file.
package gpumetadata

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
)

// GPU is a GPU of the node, as the metadata file names it.
type GPU struct {
	UUID string
	// PCI is the normalized PCI address ([NormalizePCI]).
	PCI string
}

// Reader rereads the file when it changes and keeps the last good copy on error.
type Reader struct {
	path string

	mu     sync.Mutex
	stat   os.FileInfo
	byPCI  map[string]GPU
	byUUID map[string]GPU
	serial string
}

// NewReader returns a Reader of the file at path. An empty path finds nothing.
func NewReader(path string) *Reader {
	return &Reader{path: path}
}

// ByPCI returns the GPU at a PCI address, in any form NormalizePCI accepts.
func (r *Reader) ByPCI(pci string) (GPU, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.refresh()

	g, ok := r.byPCI[NormalizePCI(pci)]

	return g, ok
}

// ByUUID returns the GPU with a UUID.
func (r *Reader) ByUUID(uuid string) (GPU, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.refresh()

	g, ok := r.byUUID[uuid]

	return g, ok
}

// ChassisSerial returns the node's chassis serial, or "" when it is not known.
func (r *Reader) ChassisSerial() string {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.refresh()

	return r.serial
}

func (r *Reader) refresh() {
	if r.path == "" {
		return
	}

	st, err := os.Stat(r.path)
	if err != nil {
		if r.stat == nil {
			slog.Debug("GPU metadata file not readable yet", "path", r.path, "error", err)
		}

		return
	}

	if r.stat != nil && os.SameFile(r.stat, st) && r.stat.Size() == st.Size() && r.stat.ModTime().Equal(st.ModTime()) {
		return
	}

	if err := r.load(st); err != nil {
		slog.Warn("Read GPU metadata file; keeping the last copy", "path", r.path, "error", err)
	}
}

func (r *Reader) load(st os.FileInfo) error {
	data, err := os.ReadFile(r.path)
	if err != nil {
		return fmt.Errorf("failed to read the GPU metadata file %s: %w", r.path, err)
	}

	var md model.GPUMetadata
	if err := json.Unmarshal(data, &md); err != nil {
		return fmt.Errorf("failed to parse the GPU metadata file %s: %w", r.path, err)
	}

	r.byPCI, r.byUUID = map[string]GPU{}, map[string]GPU{}

	for _, info := range md.GPUs {
		g := GPU{UUID: info.UUID, PCI: NormalizePCI(info.PCIAddress)}
		r.byPCI[g.PCI] = g
		r.byUUID[g.UUID] = g
	}

	r.serial = ""
	if md.ChassisSerial != nil {
		r.serial = *md.ChassisSerial
	}

	r.stat = st

	return nil
}

// NormalizePCI returns a PCI address as lowercase domain:bus:device (0000:8a:00),
// so fault and recovery events name a GPU the same way, or recovery won't clear.
func NormalizePCI(pci string) string {
	parts := strings.Split(strings.ToLower(strings.TrimSpace(pci)), ":")
	if len(parts) != 3 {
		return strings.ToLower(pci)
	}

	domain := parts[0]
	if len(domain) > 4 {
		domain = domain[len(domain)-4:]
	}

	device, _, _ := strings.Cut(parts[2], ".")

	return domain + ":" + parts[1] + ":" + device
}
