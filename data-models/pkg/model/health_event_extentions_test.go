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

package model

import (
	"testing"

	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
)

func TestGetEffectiveAction(t *testing.T) {
	tests := []struct {
		name       string
		event      *protos.HealthEvent
		wantAction protos.RecommendedAction
		wantName   string
		wantCustom string
	}{
		{
			name:       "built-in action",
			event:      &protos.HealthEvent{RecommendedAction: protos.RecommendedAction_RESTART_BM},
			wantAction: protos.RecommendedAction_RESTART_BM,
			wantName:   "RESTART_BM",
		},
		{
			name:       "no action",
			event:      &protos.HealthEvent{},
			wantAction: protos.RecommendedAction_NONE,
			wantName:   "NONE",
		},
		{
			name: "custom action",
			event: &protos.HealthEvent{
				RecommendedAction:       protos.RecommendedAction_CUSTOM,
				CustomRecommendedAction: "drain-and-reimage",
			},
			wantAction: protos.RecommendedAction_CUSTOM,
			wantName:   "drain-and-reimage",
			wantCustom: "drain-and-reimage",
		},
		{
			name: "ladder with a built-in first tier",
			event: &protos.HealthEvent{
				RecommendedAction: protos.RecommendedAction_USE_ESCALATION_LADDER,
				EscalationActions: []string{"COMPONENT_RESET", "RESTART_BM", "CONTACT_SUPPORT"},
			},
			wantAction: protos.RecommendedAction_COMPONENT_RESET,
			wantName:   "COMPONENT_RESET",
		},
		{
			name: "ladder with a custom first tier",
			event: &protos.HealthEvent{
				RecommendedAction: protos.RecommendedAction_USE_ESCALATION_LADDER,
				EscalationActions: []string{"drain-and-reimage", "CONTACT_SUPPORT"},
			},
			wantAction: protos.RecommendedAction_CUSTOM,
			wantName:   "drain-and-reimage",
			wantCustom: "drain-and-reimage",
		},
		{
			name:       "ladder with no entries",
			event:      &protos.HealthEvent{RecommendedAction: protos.RecommendedAction_USE_ESCALATION_LADDER},
			wantAction: protos.RecommendedAction_USE_ESCALATION_LADDER,
			wantName:   "USE_ESCALATION_LADDER",
		},
		{
			name: "entries without the ladder action are ignored",
			event: &protos.HealthEvent{
				RecommendedAction: protos.RecommendedAction_RESTART_VM,
				EscalationActions: []string{"COMPONENT_RESET"},
			},
			wantAction: protos.RecommendedAction_RESTART_VM,
			wantName:   "RESTART_VM",
		},
		{
			name:       "nil event",
			event:      nil,
			wantAction: protos.RecommendedAction_NONE,
			wantName:   "NONE",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := GetEffectiveAction(tt.event); got != tt.wantAction {
				t.Errorf("GetEffectiveAction() = %v, want %v", got, tt.wantAction)
			}

			if got := GetEffectiveActionName(tt.event); got != tt.wantName {
				t.Errorf("GetEffectiveActionName() = %q, want %q", got, tt.wantName)
			}

			if got := GetEffectiveCustomAction(tt.event); got != tt.wantCustom {
				t.Errorf("GetEffectiveCustomAction() = %q, want %q", got, tt.wantCustom)
			}
		})
	}
}

func TestValidateEscalationActions(t *testing.T) {
	ladder := protos.RecommendedAction_USE_ESCALATION_LADDER

	tests := []struct {
		name    string
		event   *protos.HealthEvent
		wantErr bool
	}{
		{name: "action without a ladder", event: &protos.HealthEvent{RecommendedAction: protos.RecommendedAction_RESTART_BM}},
		{name: "no action", event: &protos.HealthEvent{}},
		{
			name:  "ladder of built-in and custom actions",
			event: &protos.HealthEvent{RecommendedAction: ladder, EscalationActions: []string{"COMPONENT_RESET", "reimage"}},
		},
		{name: "ladder with no entries", event: &protos.HealthEvent{RecommendedAction: ladder}, wantErr: true},
		{
			name:    "entries on another action",
			event:   &protos.HealthEvent{RecommendedAction: protos.RecommendedAction_RESTART_BM, EscalationActions: []string{"RESTART_BM"}},
			wantErr: true,
		},
		{
			name:    "empty entry",
			event:   &protos.HealthEvent{RecommendedAction: ladder, EscalationActions: []string{"COMPONENT_RESET", ""}},
			wantErr: true,
		},
		{
			name:    "NONE entry",
			event:   &protos.HealthEvent{RecommendedAction: ladder, EscalationActions: []string{"NONE"}},
			wantErr: true,
		},
		{
			name:    "CUSTOM entry",
			event:   &protos.HealthEvent{RecommendedAction: ladder, EscalationActions: []string{"CUSTOM"}},
			wantErr: true,
		},
		{
			name:    "UNKNOWN entry",
			event:   &protos.HealthEvent{RecommendedAction: ladder, EscalationActions: []string{"UNKNOWN"}},
			wantErr: true,
		},
		{
			name:    "nested ladder entry",
			event:   &protos.HealthEvent{RecommendedAction: ladder, EscalationActions: []string{"USE_ESCALATION_LADDER"}},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateEscalationActions(tt.event)
			if (err != nil) != tt.wantErr {
				t.Errorf("ValidateEscalationActions() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}
