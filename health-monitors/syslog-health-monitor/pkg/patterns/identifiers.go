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

package patterns

// Fragments of identifiers the NVIDIA and NIC drivers print, for handlers to build their own
// patterns from, so each keeps its own log format and capture groups.
const (
	// PCIDeviceAddress matches a PCI domain, bus and device, like "0000:b3:00". The driver prints
	// it without a function in "GPU at PCI:0000:b3:00".
	PCIDeviceAddress = `[0-9a-fA-F]{4}:[0-9a-fA-F]{2}:[0-9a-fA-F]{2}`

	// PCIFunction matches the function suffix of a PCI address, like ".0".
	PCIFunction = `\.[0-9a-fA-F]`

	// GPUUUID matches a GPU UUID, like "GPU-455d8f70-2051-db6c-0430-ffc457bff834".
	GPUUUID = `GPU-[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}`
)
