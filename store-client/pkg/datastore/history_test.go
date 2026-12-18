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

package datastore

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestHealthEventHistoryQueryValidate(t *testing.T) {
	at := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)

	tests := []struct {
		name    string
		query   HealthEventHistoryQuery
		wantErr string
	}{
		{name: "window of one second", query: HealthEventHistoryQuery{NodeName: "node-1", From: at, To: at}},
		{name: "window of one hour", query: HealthEventHistoryQuery{NodeName: "node-1", From: at.Add(-time.Hour), To: at}},
		{
			name: "sub-second end before start is the same second",
			query: HealthEventHistoryQuery{
				NodeName: "node-1", From: at.Add(500 * time.Millisecond), To: at.Add(100 * time.Millisecond),
			},
		},
		{name: "no node", query: HealthEventHistoryQuery{From: at, To: at}, wantErr: "the node name is empty"},
		{
			name:    "end before start",
			query:   HealthEventHistoryQuery{NodeName: "node-1", From: at, To: at.Add(-time.Second)},
			wantErr: "before it starts",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.query.Validate()
			if tt.wantErr == "" {
				assert.NoError(t, err)

				return
			}

			assert.ErrorContains(t, err, tt.wantErr)
		})
	}
}
