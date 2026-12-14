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

package customdrain

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// EventIDOf is the inverse of GenerateCRName. In Kubernetes mode, node-drainer gets the event ID of a custom drain back
// from the name in its drain record (ADR-067). So the custom drain keeps its name when the fault is written again.
func TestEventIDOf_Names_GiveBackTheEventIDOfTheNode(t *testing.T) {
	const objectEventID = "0d4b6c3e-2a91-4f7e-b8d5-6c1f0e9a2b47-38" // an object UID, a dash and a seq

	tests := []struct {
		name   string
		crName string
		wantID string
		wantOK bool
	}{
		{name: "a name of the node", crName: GenerateCRName("node-1", objectEventID), wantID: objectEventID, wantOK: true},
		{name: "a name of another node", crName: GenerateCRName("node-2", objectEventID)},
		{name: "a name with no event ID", crName: GenerateCRName("node-1", "")},
		{name: "a name of another format", crName: "maintenance-node-1-" + objectEventID},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotID, gotOK := EventIDOf("node-1", tt.crName)
			require.Equal(t, tt.wantOK, gotOK)
			require.Equal(t, tt.wantID, gotID)
		})
	}
}
