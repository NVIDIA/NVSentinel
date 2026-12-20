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

package client

import (
	"errors"
	"fmt"
	"testing"
)

func TestIsNoDocumentsError(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "nil error",
			err:  nil,
			want: false,
		},
		{
			name: "ErrNoDocuments sentinel",
			err:  ErrNoDocuments,
			want: true,
		},
		{
			name: "wrapped ErrNoDocuments",
			err:  fmt.Errorf("query failed: %w", ErrNoDocuments),
			want: true,
		},
		{
			name: "mongo no documents message",
			err:  errors.New("mongo: no documents in result"),
			want: true,
		},
		{
			name: "generic no documents message",
			err:  errors.New("no documents in result"),
			want: true,
		},
		{
			name: "unrelated error",
			err:  errors.New("connection refused"),
			want: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsNoDocumentsError(tc.err); got != tc.want {
				t.Fatalf("IsNoDocumentsError(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}
