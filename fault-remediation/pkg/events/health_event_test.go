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

package events

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
)

func TestActionName(t *testing.T) {
	restart := &protos.HealthEvent{RecommendedAction: protos.RecommendedAction_RESTART_BM}
	custom := &protos.HealthEvent{
		RecommendedAction:       protos.RecommendedAction_CUSTOM,
		CustomRecommendedAction: "EXTERNAL_REPAIR",
	}

	tests := []struct {
		name string
		doc  HealthEventDoc
		want string
	}{
		{
			name: "no status uses the action of the event",
			doc:  HealthEventDoc{HealthEventWithStatus: model.HealthEventWithStatus{HealthEvent: restart}},
			want: "RESTART_BM",
		},
		{
			name: "no recorded action uses the custom action of a CUSTOM event",
			doc: HealthEventDoc{HealthEventWithStatus: model.HealthEventWithStatus{
				HealthEvent: custom, HealthEventStatus: &protos.HealthEventStatus{},
			}},
			want: "EXTERNAL_REPAIR",
		},
		{
			name: "a stop has no action, so the action of the event is used",
			doc: HealthEventDoc{HealthEventWithStatus: model.HealthEventWithStatus{
				HealthEvent: restart,
				HealthEventStatus: &protos.HealthEventStatus{
					RemediationDecision: &protos.RemediationDecision{RuleSet: "off", Stopped: true},
				},
			}},
			want: "RESTART_BM",
		},
		{
			name: "a recorded action wins over the action of the event",
			doc: HealthEventDoc{HealthEventWithStatus: model.HealthEventWithStatus{
				HealthEvent: restart,
				HealthEventStatus: &protos.HealthEventStatus{
					RemediationDecision: &protos.RemediationDecision{Action: "EXTERNAL_REPAIR"},
				},
			}},
			want: "EXTERNAL_REPAIR",
		},
		{
			name: "a selected action wins over the recorded action",
			doc: HealthEventDoc{
				Action: "REPLACE_VM",
				HealthEventWithStatus: model.HealthEventWithStatus{
					HealthEvent: restart,
					HealthEventStatus: &protos.HealthEventStatus{
						RemediationDecision: &protos.RemediationDecision{Action: "EXTERNAL_REPAIR"},
					},
				},
			},
			want: "REPLACE_VM",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.doc.ActionName())
		})
	}
}
