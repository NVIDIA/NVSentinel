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

package helpers

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/e2e-framework/klient"

	"github.com/nvidia/nvsentinel/store-client/api/v1alpha1"
)

const (
	// TTLControllerName is the Deployment of the TTL controller, which the chart renders only in Kubernetes mode.
	TTLControllerName = "nvsentinel-ttl-controller"

	// datastoreConfigMapName is the datastore ConfigMap that the chart renders for the Tilt release nvsentinel.
	datastoreConfigMapName = "nvsentinel-datastore-config"
)

// KubernetesModeDeployed reports whether the run deployed Kubernetes mode (tilt with USE_KUBERNETES_DATASTORE=1). It
// reads DATASTORE_PROVIDER of the datastore ConfigMap, which the chart renders when global.datastore is set. A run
// with no such ConfigMap uses the bundled MongoDB.
func KubernetesModeDeployed(t *testing.T, client klient.Client) bool {
	t.Helper()

	configMap := &v1.ConfigMap{}

	err := client.Resources().Get(t.Context(), datastoreConfigMapName, NVSentinelNamespace, configMap)
	if apierrors.IsNotFound(err) {
		return false
	}

	require.NoError(t, err, "failed to look up the %s ConfigMap", datastoreConfigMapName)

	return configMap.Data["DATASTORE_PROVIDER"] == "kubernetes"
}

// GetNodeHealth reads the NodeHealth object of the node from the API server. The error is NotFound when the node has
// no object.
func GetNodeHealth(ctx context.Context, client klient.Client, nodeName string) (*v1alpha1.NodeHealth, error) {
	object := &unstructured.Unstructured{}
	object.SetGroupVersionKind(v1alpha1.GroupVersion.WithKind("NodeHealth"))

	if err := client.Resources().Get(ctx, nodeName, "", object); err != nil {
		return nil, fmt.Errorf("failed to get the NodeHealth object of node %s: %w", nodeName, err)
	}

	nodeHealth := &v1alpha1.NodeHealth{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(object.Object, nodeHealth); err != nil {
		return nil, fmt.Errorf("failed to decode the NodeHealth object of node %s: %w", nodeName, err)
	}

	return nodeHealth, nil
}

// NodeHealthHasFault reports whether the object has an open fault for each error code of the event, or one fault with
// no error code when the event has none. The faults must be in the check entry of the agent, check, component class
// and version of the event, and in the device entry of the entities of the event, in any order. The helper does not
// apply the detailEntities metadata key, which no test event sets.
func NodeHealthHasFault(nodeHealth *v1alpha1.NodeHealth, event *HealthEventTemplate) bool {
	codes := event.ErrorCode
	if len(codes) == 0 {
		codes = []string{""}
	}

	for _, check := range nodeHealth.Spec.Checks {
		if check.Agent != event.Agent || check.Check != event.CheckName ||
			check.ComponentClass != event.ComponentClass || check.Version != int64(event.Version) {
			continue
		}

		for _, device := range check.Devices {
			if sameEntities(device.Entities, event.EntitiesImpacted) && hasErrorCodes(device.Faults, codes) {
				return true
			}
		}
	}

	return false
}

func sameEntities(stored []v1alpha1.Entity, sent []EntityImpacted) bool {
	if len(stored) != len(sent) {
		return false
	}

	for _, entity := range sent {
		if !slices.Contains(stored, v1alpha1.Entity{Type: entity.EntityType, Value: entity.EntityValue}) {
			return false
		}
	}

	return true
}

func hasErrorCodes(faults []v1alpha1.Fault, codes []string) bool {
	for _, code := range codes {
		if !slices.ContainsFunc(faults, func(fault v1alpha1.Fault) bool { return fault.ErrorCode == code }) {
			return false
		}
	}

	return true
}

// nodeHealthStored reports whether the NodeHealth object of the node of the event has the fault of the event.
func nodeHealthStored(ctx context.Context, t *testing.T, client klient.Client, event *HealthEventTemplate) bool {
	t.Helper()

	nodeHealth, err := GetNodeHealth(ctx, client, event.NodeName)
	if err != nil {
		t.Logf("No NodeHealth object to read yet: %v", err)

		return false
	}

	return NodeHealthHasFault(nodeHealth, event)
}

// nodeHealthDrainMethod reads status.nodeDrainer.method of the NodeHealth object of the node while the section is for
// the session of fault-quarantine and a drain record of it has state Succeeded. ok is false until then. Kubernetes
// mode keeps one drain method for the session, not one for each health event.
func nodeHealthDrainMethod(ctx context.Context, t *testing.T, client klient.Client, nodeName string) (string, bool) {
	t.Helper()

	nodeHealth, err := GetNodeHealth(ctx, client, nodeName)
	if err != nil {
		t.Logf("No NodeHealth object to read yet: %v", err)

		return "", false
	}

	quarantine, drainer := nodeHealth.Status.FaultQuarantine, nodeHealth.Status.NodeDrainer
	if quarantine == nil || drainer == nil || drainer.Session != quarantine.Session || drainer.Method == "" {
		return "", false
	}

	succeeded := slices.ContainsFunc(drainer.Drains, func(drain v1alpha1.DrainRecord) bool {
		return drain.State == v1alpha1.RecordStateSucceeded
	})
	if !succeeded {
		return "", false
	}

	return drainer.Method, true
}
