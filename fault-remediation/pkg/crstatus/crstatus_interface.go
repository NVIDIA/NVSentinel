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

// Package crstatus provides interfaces and implementations for checking
// the status of Custom Resources to determine whether new CRs should be created.
package crstatus

import (
	"context"
	"time"
)

type CRStatusCheckerInterface interface {
	GetCRState(ctx context.Context, actionName, crName, group string) (CRState, error)

	// GetCRResult is GetCRState that also returns the lastTransitionTime of the complete condition of a CR that
	// finished. The time is zero for a CR that has not finished or does not exist, or that has no such time.
	GetCRResult(ctx context.Context, actionName, crName, group string) (CRState, time.Time, error)
}
