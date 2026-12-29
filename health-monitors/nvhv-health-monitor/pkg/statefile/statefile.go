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

// Package statefile keeps what a restarted monitor needs to continue: the
// outage events it has raised, so it still sends their healthy events and does
// not send the unhealthy ones again; the end of the last delivered Xid window,
// so it neither skips nor repeats an Xid line; the latest failed GPU reset
// delivered, so it is not sent again; the boot ID, so it can tell a reboot from a
// restart; and the open DCGM watch faults and the GPU inventory, so it can clear
// the faults of a GPU that moved or was replaced.
package statefile

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// GPUOutageState retains the optional PCI address from the fault event.
type GPUOutageState struct {
	PCI string `json:"pci,omitempty"`
}

// WatchFault is an open DCGM watch fault of one GPU. It retains the optional PCI
// address from the fault event, so the healthy event can name the same entities.
type WatchFault struct {
	CheckName string `json:"checkName"`
	ErrorCode string `json:"errorCode"`
	PCI       string `json:"pci,omitempty"`
}

// State is what is saved.
type State struct {
	// UnreachableRaised is true while an NVHVUnreachable event is raised.
	UnreachableRaised bool `json:"unreachableRaised"`
	// GPUResetUnreadableRaised is true while an NVHVGPUResetUnreadable event is raised.
	GPUResetUnreadableRaised bool `json:"gpuResetUnreadableRaised,omitempty"`
	// CollectionRaised lists the categories (the verdict's own category names,
	// such as "xid") with a raised NVHV<kind>CollectionFailure event.
	CollectionRaised []string `json:"collectionRaised"`
	// XidLastToMicros is where the next Xid window starts, in Unix
	// microseconds; zero means none yet.
	XidLastToMicros int64 `json:"xidLastToMicros,omitempty"`
	// LastFailedResetMicros is the time of the latest failed GPU reset
	// delivered, in Unix microseconds, so each is sent once; zero means none.
	LastFailedResetMicros int64 `json:"lastFailedResetMicros,omitempty"`
	// BootID is the boot the state was saved in, to tell a reboot from a
	// restart. Empty means unknown.
	BootID string `json:"bootID,omitempty"`
	// DCGMConnectivity is true while an actionable NVHVDcgmConnectivityFailure is raised.
	DCGMConnectivity bool `json:"dcgmConnectivity,omitempty"`
	// DCGMGPUCollection maps raised actionable collection failures by GPU UUID.
	// The empty key denotes a node-level failure without entities.
	DCGMGPUCollection map[string]GPUOutageState `json:"dcgmGpuCollection,omitempty"`
	// DCGMWatchFaults maps the open DCGM watch faults by GPU UUID. A fault sent with
	// more than one PCI address has an entry for each.
	DCGMWatchFaults map[string][]WatchFault `json:"dcgmWatchFaults,omitempty"`
	// DCGMInventory maps the UUID of each GPU seen to its PCI address, to find
	// the GPUs that were replaced while the monitor was down.
	DCGMInventory map[string]string `json:"dcgmInventory,omitempty"`
	// DCGMReplacedGPUs maps the UUID of each replaced GPU that still has an open
	// fault to the PCI address where the new GPU is.
	DCGMReplacedGPUs map[string]string `json:"dcgmReplacedGPUs,omitempty"`
}

// File is a state file. An empty path disables it: ReadSavedState returns an empty
// State and WriteState does nothing.
type File struct {
	Path string
}

// ReadSavedState reads the state an earlier instance saved. A missing file is an
// empty State, not an error.
func (f File) ReadSavedState() (State, error) {
	var s State

	if f.Path == "" {
		return s, nil
	}

	data, err := os.ReadFile(f.Path)
	if errors.Is(err, os.ErrNotExist) {
		return s, nil
	}

	if err != nil {
		return State{}, fmt.Errorf("failed to read the state file %s: %w", f.Path, err)
	}

	if err := json.Unmarshal(data, &s); err != nil {
		return State{}, fmt.Errorf("failed to parse the state file %s: %w", f.Path, err)
	}

	return s, nil
}

// WriteState writes the state crash-safely. It writes a temporary file in the same
// directory, flushes it to disk, renames it over the state file, and flushes the
// directory, so after a crash or power loss the file holds either the old state
// or the new one, never a partial write.
func (f File) WriteState(s State) error {
	if f.Path == "" {
		return nil
	}

	data, err := json.Marshal(s)
	if err != nil {
		return fmt.Errorf("failed to encode the state to save in %s: %w", f.Path, err)
	}

	dir := filepath.Dir(f.Path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("failed to create the state directory %s: %w", dir, err)
	}

	tmp, err := os.CreateTemp(dir, ".state-*")
	if err != nil {
		return fmt.Errorf("failed to create a temporary state file in %s: %w", dir, err)
	}

	defer os.Remove(tmp.Name())

	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()

		return fmt.Errorf("failed to write the temporary state file %s: %w", tmp.Name(), err)
	}

	// Flush the data before the rename, or a crash could leave the new name
	// pointing at an empty file.
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()

		return fmt.Errorf("failed to sync the temporary state file %s: %w", tmp.Name(), err)
	}

	if err := tmp.Close(); err != nil {
		return fmt.Errorf("failed to close the temporary state file %s: %w", tmp.Name(), err)
	}

	if err := os.Rename(tmp.Name(), f.Path); err != nil {
		return fmt.Errorf("failed to replace the state file %s with the new one: %w", f.Path, err)
	}

	return syncDir(dir)
}

// syncDir flushes the directory entry, so the rename itself survives a crash.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("failed to open the state directory %s: %w", dir, err)
	}

	defer d.Close()

	if err := d.Sync(); err != nil {
		return fmt.Errorf("failed to sync the state directory %s: %w", dir, err)
	}

	return nil
}
