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

// Package metadata reads optional node-level metadata (chassis_serial) from
// gpu_metadata.json. Per ADR-082, it is never used for GPU entity identities.
package metadata

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"sync"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
)

// Reader caches chassis_serial from gpu_metadata.json and reloads when the file
// changes on disk.
type Reader struct {
	path string

	mu            sync.Mutex
	loaded        bool
	file          os.FileInfo
	chassisSerial string
}

// NewReader creates a Reader for path. An empty path disables metadata reads.
func NewReader(path string) *Reader {
	return &Reader{path: path}
}

// GetChassisSerial returns chassis_serial from gpu_metadata.json, or "" when
// disabled, absent, or unreadable.
func (r *Reader) GetChassisSerial() string {
	if r == nil || r.path == "" {
		return ""
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if err := r.refreshLocked(); err != nil {
		if !r.loaded {
			slog.Debug("GPU metadata file unavailable; continuing without chassis_serial",
				"path", r.path, "error", err)

			return ""
		}

		slog.Warn("Failed to refresh GPU metadata; keeping last successful chassis_serial",
			"path", r.path, "error", err)
	}

	return r.chassisSerial
}

func (r *Reader) refreshLocked() error {
	info, err := os.Stat(r.path)
	if err != nil {
		return fmt.Errorf("stat metadata file %s: %w", r.path, err)
	}

	if r.loaded && sameFileVersion(r.file, info) {
		return nil
	}

	data, err := os.ReadFile(r.path)
	if err != nil {
		return fmt.Errorf("read metadata file %s: %w", r.path, err)
	}

	var md model.GPUMetadata
	if err := json.Unmarshal(data, &md); err != nil {
		return fmt.Errorf("parse metadata file %s: %w", r.path, err)
	}

	serial := ""
	if md.ChassisSerial != nil {
		serial = *md.ChassisSerial
	}

	r.chassisSerial = serial
	r.file = info
	r.loaded = true

	return nil
}

func sameFileVersion(previous, current os.FileInfo) bool {
	return previous != nil &&
		os.SameFile(previous, current) &&
		previous.Size() == current.Size() &&
		previous.ModTime().Equal(current.ModTime())
}
