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

package informer

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/breaker"
	"github.com/nvidia/nvsentinel/store-client/pkg/testutils"
)

var _ breaker.TripStore = (*FaultQuarantineClient)(nil)

// newTripConfigMap makes a circuit breaker ConfigMap that only this test uses.
func newTripConfigMap(ctx context.Context, t *testing.T, client *FaultQuarantineClient) string {
	t.Helper()

	name := testutils.GenerateTestNodeName("cb-tripped-by")
	require.NoError(t, client.EnsureCircuitBreakerConfigMap(ctx, name, "default", breaker.StateClosed))
	t.Cleanup(func() {
		_ = testClient.CoreV1().ConfigMaps("default").Delete(context.Background(), name, metav1.DeleteOptions{})
	})

	return name
}

func tripConfigMapData(ctx context.Context, t *testing.T, name string) map[string]string {
	t.Helper()

	cm, err := testClient.CoreV1().ConfigMaps("default").Get(ctx, name, metav1.GetOptions{})
	require.NoError(t, err)

	return cm.Data
}

// A trip sets status and trippedBy in one update of the ConfigMap. A watch sees each
// update, so the first update that it reports must have the two keys.
func TestWriteCircuitBreakerTrip_ClosedBreaker_SetsStatusAndTrippedByInOneUpdate(t *testing.T) {
	ctx := t.Context()
	client := setupTestClient(t)
	name := newTripConfigMap(ctx, t, client)

	before, err := testClient.CoreV1().ConfigMaps("default").Get(ctx, name, metav1.GetOptions{})
	require.NoError(t, err)

	watcher, err := testClient.CoreV1().ConfigMaps("default").Watch(ctx, metav1.ListOptions{
		FieldSelector:   "metadata.name=" + name,
		ResourceVersion: before.ResourceVersion,
	})
	require.NoError(t, err)
	t.Cleanup(watcher.Stop)

	require.NoError(t, client.WriteCircuitBreakerTrip(ctx, name, "default", "lpu/maxNodes"))

	select {
	case event := <-watcher.ResultChan():
		require.Equal(t, watch.Modified, event.Type)

		updated, ok := event.Object.(*v1.ConfigMap)
		require.True(t, ok)
		require.Equal(t, string(breaker.StateTripped), updated.Data["status"])
		require.Equal(t, "lpu/maxNodes", updated.Data["trippedBy"], "the update that sets status has the cause")
		require.Equal(t, string(breaker.CursorModeResume), updated.Data["cursor"], "a trip must not change cursor")
	case <-time.After(30 * time.Second):
		require.Fail(t, "the watch reported no update of the ConfigMap")
	}

	// The keys that a different version reads keep their meaning with trippedBy present.
	state, err := client.ReadCircuitBreakerState(ctx, name, "default")
	require.NoError(t, err)
	require.Equal(t, breaker.StateTripped, state)
}

func TestReadCircuitBreakerTrippedBy_KeyWrittenThenRemoved_ReturnsTheRecordThenNothing(t *testing.T) {
	ctx := t.Context()
	client := setupTestClient(t)
	name := newTripConfigMap(ctx, t, client)

	trippedBy, err := client.ReadCircuitBreakerTrippedBy(ctx, name, "default")
	require.NoError(t, err)
	require.Empty(t, trippedBy, "a ConfigMap with no trippedBy key reads as an empty string")

	require.NoError(t, client.WriteCircuitBreakerTrip(ctx, name, "default", "unplaced/maxNodes"))

	trippedBy, err = client.ReadCircuitBreakerTrippedBy(ctx, name, "default")
	require.NoError(t, err)
	require.Equal(t, "unplaced/maxNodes", trippedBy)

	// A trip with no cause is a state that an operator set: the key is removed.
	require.NoError(t, client.WriteCircuitBreakerTrip(ctx, name, "default", ""))

	data := tripConfigMapData(ctx, t, name)
	require.NotContains(t, data, "trippedBy")
	require.Equal(t, string(breaker.StateTripped), data["status"])

	_, err = client.ReadCircuitBreakerTrippedBy(ctx, "no-such-config-map", "default")
	require.Error(t, err)
}

// Startup removes a trippedBy key that explains no trip. It must not remove the cause of
// a trip: during a rolling update, a different pod can trip between the read of status
// and this removal.
func TestClearStaleCircuitBreakerTrippedBy_StatusNotTripped_RemovesTheKey(t *testing.T) {
	ctx := t.Context()
	client := setupTestClient(t)
	name := newTripConfigMap(ctx, t, client)

	// The key of a trip stays.
	require.NoError(t, client.WriteCircuitBreakerTrip(ctx, name, "default", "lpu/maxNodes"))
	require.NoError(t, client.ClearStaleCircuitBreakerTrippedBy(ctx, name, "default"))
	require.Equal(t, "lpu/maxNodes", tripConfigMapData(ctx, t, name)["trippedBy"],
		"the cause of a trip must stay while status is TRIPPED")

	// After a reset, the key explains no trip.
	require.NoError(t, client.WriteCircuitBreakerState(ctx, name, "default", breaker.StateClosed))
	require.NoError(t, client.ClearStaleCircuitBreakerTrippedBy(ctx, name, "default"))

	data := tripConfigMapData(ctx, t, name)
	require.NotContains(t, data, "trippedBy")
	require.Equal(t, string(breaker.StateClosed), data["status"])
	require.Equal(t, string(breaker.CursorModeResume), data["cursor"])
}

// During a rolling update, a different pod can record a trip between the read and the
// update of this removal. The update then has a conflict, and the second try reads the
// trip and keeps its cause.
func TestClearStaleCircuitBreakerTrippedBy_OtherPodRecordsATripBeforeTheUpdate_KeepsTheCause(t *testing.T) {
	ctx := t.Context()
	configMaps := schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}

	cm := &v1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "circuit-breaker", Namespace: "default"},
		Data:       map[string]string{"status": string(breaker.StateClosed), "trippedBy": "lpu/maxNodes"},
	}
	clientset := fake.NewClientset(cm)

	conflicts := 0

	clientset.PrependReactor("update", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		if conflicts > 0 {
			return false, nil, nil
		}

		conflicts++

		other := cm.DeepCopy()
		other.Data = map[string]string{"status": string(breaker.StateTripped), "trippedBy": "gpu/percentage"}

		if err := clientset.Tracker().Update(configMaps, other, "default"); err != nil {
			return true, nil, err
		}

		return true, nil, apierrors.NewConflict(configMaps.GroupResource(), cm.Name, errors.New("the object changed"))
	})

	client := &FaultQuarantineClient{Clientset: clientset}
	require.NoError(t, client.ClearStaleCircuitBreakerTrippedBy(ctx, cm.Name, "default"))
	require.Equal(t, 1, conflicts)

	got, err := clientset.CoreV1().ConfigMaps("default").Get(ctx, cm.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, map[string]string{"status": string(breaker.StateTripped), "trippedBy": "gpu/percentage"}, got.Data,
		"the removal must not remove the cause of the trip of the other pod")
}

// A ConfigMap that was made by hand can have no data.
func TestWriteCircuitBreakerTrip_ConfigMapWithNoData_WritesTheTrip(t *testing.T) {
	ctx := t.Context()
	clientset := fake.NewClientset(&v1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "circuit-breaker", Namespace: "default"},
	})

	client := &FaultQuarantineClient{Clientset: clientset}
	require.NoError(t, client.WriteCircuitBreakerTrip(ctx, "circuit-breaker", "default", "lpu/maxNodes"))

	got, err := clientset.CoreV1().ConfigMaps("default").Get(ctx, "circuit-breaker", metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, map[string]string{"status": string(breaker.StateTripped), "trippedBy": "lpu/maxNodes"}, got.Data)
}
