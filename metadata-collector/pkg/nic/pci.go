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

package nic

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// SysClassInfinibandPath is where the kernel lists the RDMA devices.
const SysClassInfinibandPath = "/sys/class/infiniband"

// ReadPCIAddresses returns the PCI address of each RDMA device in dir, by
// device name, from PCI_SLOT_NAME in the device's uevent. A device without
// one, or renamed while dir is read, is left out. A missing dir means the
// node has no RDMA devices.
func ReadPCIAddresses(dir string) (map[string]string, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return map[string]string{}, nil
	}

	if err != nil {
		return nil, fmt.Errorf("list RDMA devices in %s: %w", dir, err)
	}

	addresses := make(map[string]string, len(entries))

	for _, entry := range entries {
		uevent, err := os.ReadFile(filepath.Join(dir, entry.Name(), "device", "uevent"))
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}

		if err != nil {
			return nil, fmt.Errorf("read uevent of RDMA device %s: %w", entry.Name(), err)
		}

		for line := range strings.SplitSeq(string(uevent), "\n") {
			if addr, ok := strings.CutPrefix(line, "PCI_SLOT_NAME="); ok {
				addresses[entry.Name()] = strings.TrimSpace(addr)
			}
		}
	}

	return addresses, nil
}
