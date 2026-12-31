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

package nicdriver

import (
	"regexp"
	"testing"

	"github.com/stretchr/testify/assert"

	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
)

// Every built-in fatal pattern asks for a replacement today, so a reboot
// clears none of them.
func TestPostRebootRecovery_BuiltInPatternsClearNothing(t *testing.T) {
	var patterns []CompiledPattern
	for name, def := range patternDefinitions {
		patterns = append(patterns, CompiledPattern{
			Name: name, Re: def.re, IsFatal: def.isFatal, RecommendedAction: def.recommendedAction,
		})
	}

	class, codes := makeHandler(t, patterns, newMockResolver(nil)).PostRebootRecovery()

	assert.Equal(t, componentClassNIC, class)
	assert.Empty(t, codes)
}

// Only fatal patterns whose action is a reboot are cleared, the soft-lockup
// pattern included.
func TestPostRebootRecovery_ReturnsFatalRebootPatterns(t *testing.T) {
	re := regexp.MustCompile("x")
	patterns := []CompiledPattern{
		{Name: "unrecoverable_err", Re: re, IsFatal: true, RecommendedAction: pb.RecommendedAction_REPLACE_VM},
		{Name: "cmd_exec_timeout", Re: re, IsFatal: true, RecommendedAction: pb.RecommendedAction_RESTART_VM},
		{Name: softLockupPatternName, Re: re, IsFatal: true, RecommendedAction: pb.RecommendedAction_RESTART_BM},
		{Name: "netdev_watchdog", Re: re, IsFatal: false, RecommendedAction: pb.RecommendedAction_RESTART_VM},
	}

	class, codes := makeHandler(t, patterns, newMockResolver(nil)).PostRebootRecovery()

	assert.Equal(t, componentClassNIC, class)
	assert.Equal(t, []string{"cmd_exec_timeout", softLockupPatternName}, codes)
}
