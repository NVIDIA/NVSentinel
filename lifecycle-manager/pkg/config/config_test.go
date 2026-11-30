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

package config

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	utilerrors "k8s.io/apimachinery/pkg/util/errors"

	"github.com/nvidia/nvsentinel/lifecycle-manager/api/v1alpha1"
)

// TestValidateSchedulingGate_LabelSyntax_UsesKubernetesRules checks label key and value boundaries.
func TestValidateSchedulingGate_LabelSyntax_UsesKubernetesRules(t *testing.T) {
	tests := []struct {
		name  string
		key   string
		value string
		field string
	}{
		{name: "qualified key", key: "example.com/fault", value: "active"},
		{name: "unqualified key", key: "fault", value: "active"},
		{name: "empty value", key: "example.com/fault"},
		{name: "name punctuation", key: "example.com/Fault_v1.2", value: "Active_v1.2"},
		{name: "maximum name length", key: strings.Repeat("a", 63), value: "active"},
		{name: "maximum value length", key: "fault", value: strings.Repeat("a", 63)},
		{name: "empty key", value: "active", field: "key"},
		{name: "empty prefix", key: "/fault", field: "key"},
		{name: "empty name", key: "example.com/", field: "key"},
		{name: "invalid prefix", key: "Example.com/fault", field: "key"},
		{name: "multiple slashes", key: "example.com/gpu/fault", field: "key"},
		{name: "key whitespace", key: "fault key", field: "key"},
		{name: "key leading punctuation", key: "-fault", field: "key"},
		{name: "name too long", key: strings.Repeat("a", 64), field: "key"},
		{name: "prefix too long", key: strings.Repeat("a.", 127) + "a/fault", field: "key"},
		{name: "value whitespace", key: "fault", value: "not active", field: "value"},
		{name: "value slash", key: "fault", value: "gpu/active", field: "value"},
		{name: "value trailing punctuation", key: "fault", value: "active-", field: "value"},
		{name: "value too long", key: "fault", value: strings.Repeat("a", 64), field: "value"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, remove := range []bool{false, true} {
				cfg := &v1alpha1.ValidationConfiguration{}
				cfg.Spec.SchedulingGate = &v1alpha1.SchedulingGateConfig{
					Labels: []v1alpha1.LabelConfig{{Key: tt.key, Value: tt.value, Remove: remove}},
				}
				errs := validateSchedulingGate(cfg)
				if tt.field == "" {
					require.Empty(t, errs, "remove=%v", remove)
				} else {
					require.Len(t, errs, 1, "remove=%v", remove)
					require.ErrorContains(t, errs[0], "spec.schedulingGate.labels[0]."+tt.field)
				}
			}
		})
	}
}

// TestValidateSchedulingGate_NoLabels_PreservesExistingConfiguration checks optional label configuration.
func TestValidateSchedulingGate_NoLabels_PreservesExistingConfiguration(t *testing.T) {
	for _, gate := range []*v1alpha1.SchedulingGateConfig{
		nil,
		{},
		{Taints: []v1alpha1.TaintConfig{{Key: "fault", Value: "active", Effect: corev1.TaintEffectNoSchedule}}},
	} {
		cfg := &v1alpha1.ValidationConfiguration{}
		cfg.Spec.SchedulingGate = gate
		require.Empty(t, validateSchedulingGate(cfg))
	}
}

// TestValidate_InvalidSchedulingGate_AggregatesIndexedErrors checks startup validation and existing taint checks.
func TestValidate_InvalidSchedulingGate_AggregatesIndexedErrors(t *testing.T) {
	cfg := &v1alpha1.ValidationConfiguration{}
	cfg.Spec.SchedulingGate = &v1alpha1.SchedulingGateConfig{
		Taints: []v1alpha1.TaintConfig{{}},
		Labels: []v1alpha1.LabelConfig{
			{Key: "", Value: "bad/value"},
			{Key: "fault", Value: "bad value"},
		},
	}
	errs := validateSchedulingGate(cfg)
	require.Len(t, errs, 4)
	var err error = utilerrors.NewAggregate(errs)
	require.ErrorContains(t, err, "spec.schedulingGate.taints[0].key")
	require.ErrorContains(t, err, "spec.schedulingGate.labels[0].key")
	require.ErrorContains(t, err, "spec.schedulingGate.labels[0].value")
	require.ErrorContains(t, err, "spec.schedulingGate.labels[1].value")

	err = validate(cfg)
	require.ErrorContains(t, err, "spec.schedulingGate.labels[0].key")
	require.ErrorContains(t, err, "spec.schedulingGate.labels[1].value")
}
