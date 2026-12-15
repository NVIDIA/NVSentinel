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

// Package boot reads the host's boot ID from the kernel.
package boot

import (
	"fmt"
	"os"
	"strings"
)

// DefaultIDPath is the kernel file that holds the boot ID.
const DefaultIDPath = "/proc/sys/kernel/random/boot_id"

// ReadID returns the boot ID in the file at path.
func ReadID(path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("failed to read the boot ID from %s: %w", path, err)
	}

	id := strings.TrimSpace(string(data))
	if id == "" {
		return "", fmt.Errorf("the boot ID in %s is empty", path)
	}

	return id, nil
}
