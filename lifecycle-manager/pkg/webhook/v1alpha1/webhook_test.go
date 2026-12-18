// Copyright (c) 2026, NVIDIA CORPORATION. All rights reserved.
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

package v1alpha1

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/lifecycle-manager/api/v1alpha1"
)

func TestValidationRequestValidator_ProviderIdentity_ImmutableAfterAssignment(t *testing.T) {
	validator := ValidationRequestValidator{Enabled: true}
	vr := &v1alpha1.ValidationRequest{}
	key := v1alpha1.ValidationProvidersAnnotation

	assigned := vr.DeepCopy()
	assigned.Annotations = map[string]string{key: "original"}

	_, err := validator.ValidateCreate(t.Context(), assigned)
	require.ErrorContains(t, err, key)

	vr.Status.Phase, assigned.Status.Phase = v1alpha1.PhasePending, v1alpha1.PhasePending
	_, err = validator.ValidateUpdate(t.Context(), vr, assigned)
	require.NoError(t, err)

	for _, phase := range []v1alpha1.Phase{v1alpha1.PhasePending, v1alpha1.PhaseRunning} {
		assigned.Status.Phase = phase
		changed := assigned.DeepCopy()
		changed.Annotations["other"] = "value"
		_, err = validator.ValidateUpdate(t.Context(), assigned, changed)
		require.NoError(t, err)
		changed.Annotations[key] = "other"
		_, err = validator.ValidateUpdate(t.Context(), assigned, changed)
		require.ErrorContains(t, err, key)
		delete(changed.Annotations, key)
		_, err = validator.ValidateUpdate(t.Context(), assigned, changed)
		require.ErrorContains(t, err, key)
	}
}
