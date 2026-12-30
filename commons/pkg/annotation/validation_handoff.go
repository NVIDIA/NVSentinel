// Copyright (c) 2025, NVIDIA CORPORATION.  All rights reserved.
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

package annotation

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/types"
)

const (
	HandoffKey  = "nvsentinel.nvidia.com/pending-validation-handoff"
	RecoveryKey = "nvsentinel.nvidia.com/validation-recovery-id"
	Creating    = "creating"
	Suspended   = "suspended"
	Confirmed   = "confirmed"
)

type Handoffs struct {
	Entries []Handoff `json:"entries"`
}

// RecoveryPosition preserves the database order and check identity of the
// current recovery even after the event store expires its record.
type RecoveryPosition struct {
	ID             string    `json:"id"`
	CreatedAt      time.Time `json:"createdAt"`
	Agent          string    `json:"agent"`
	ComponentClass string    `json:"componentClass"`
	CheckName      string    `json:"checkName"`
	NodeName       string    `json:"nodeName"`
	Version        uint32    `json:"version"`
}

// RecoveryID identifies the request across retries. A later recovery can
// authorize cleanup, but must not change the identity of an in-flight create.
type Handoff struct {
	NodeUID     types.UID `json:"nodeUID"`
	Session     string    `json:"quarantineSessionID"`
	RecoveryID  string    `json:"recoveryID"`
	Resumed     []string  `json:"resumed,omitempty"`
	RequestName string    `json:"requestName"`
	RequestUID  types.UID `json:"requestUID,omitempty"`
	State       string    `json:"state"`
	Tests       []string  `json:"tests"`
	Snapshot    string    `json:"snapshot,omitempty"`

	// Labels are also saved on the Node before an older controller can consume this entry.
	Labels RuleLabels `json:"labels,omitempty"`

	// Position follows CurrentRecovery, not the immutable request identity.
	Position *RecoveryPosition `json:"recoveryPosition,omitempty"`
}

func (e Handoff) CurrentRecovery() string {
	if len(e.Resumed) > 0 {
		return e.Resumed[len(e.Resumed)-1]
	}

	return e.RecoveryID
}

// Bind the default readiness exemption to the entire recovered record.
func Snapshot(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

func (e Handoff) validIdentity() bool {
	return e.NodeUID != "" && e.Session != "" && e.RecoveryID != "" && e.RequestName != "" && len(e.Tests) > 0
}

func (e Handoff) validState() bool {
	switch e.State {
	case Creating:
		return e.Snapshot != ""
	case Confirmed:
		return e.RequestUID != ""
	case Suspended:
		return true
	}

	return false
}

func ReadHandoffs(raw string) (Handoffs, error) {
	var h Handoffs
	if raw == "" {
		return h, nil
	}

	if err := json.Unmarshal([]byte(raw), &h); err != nil {
		return h, fmt.Errorf("decode pending handoffs: %w", err)
	}

	seen := map[string]bool{}
	for _, e := range h.Entries {
		if !e.validIdentity() || !e.validState() || seen[e.RequestName] {
			return h, fmt.Errorf("invalid handoff identity for %q", e.RequestName)
		}

		seen[e.RequestName] = true
	}

	if len(h.Entries) == 0 {
		return h, fmt.Errorf("empty pending handoff annotation")
	}

	return h, nil
}

func (h Handoffs) Store(a map[string]string) error {
	if len(h.Entries) == 0 {
		delete(a, HandoffKey)
		return nil
	}

	raw, err := json.Marshal(h)
	if err != nil {
		return fmt.Errorf("encode pending handoffs: %w", err)
	}

	a[HandoffKey] = string(raw)

	return nil
}
