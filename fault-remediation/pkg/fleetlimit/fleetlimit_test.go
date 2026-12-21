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

package fleetlimit

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/cache"

	"github.com/nvidia/nvsentinel/fault-remediation/pkg/annotation"
)

// pastFirstTier is the state of a node with a fault past its first tier, as the counts function of the tests reads it.
const pastFirstTier = `{"equivalenceGroups":{},"escalations":{"fault":{"tier":2}}}`

func countsPastFirstTier(state *annotation.RemediationStateAnnotation) bool {
	for _, current := range state.Escalations {
		if current.Tier > 1 {
			return true
		}
	}

	return false
}

// newSyncedLimiter returns a limiter whose cache is synced, with a clock that the test moves.
func newSyncedLimiter(limit int) (*Limiter, *time.Time) {
	l := New(nil, limit, countsPastFirstTier)
	l.synced = func() bool { return true }

	now := time.Now()
	l.now = func() time.Time { return now }

	return l, &now
}

func node(name, state string) *metav1.PartialObjectMetadata {
	n := &metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{Name: name}}
	if state != "" {
		n.Annotations = map[string]string{annotation.AnnotationKey: state}
	}

	return n
}

func TestAdmit_NotSynced_ReturnsAnError(t *testing.T) {
	l := New(nil, 10, countsPastFirstTier)

	_, err := l.Admit("node-a")
	require.ErrorIs(t, err, ErrNotSynced)
}

func TestAdmit_AtTheLimit_AdmitsOnlyNodesThatAlreadyCount(t *testing.T) {
	l, _ := newSyncedLimiter(2)
	l.update(node("counted", pastFirstTier))

	admitted, err := l.Admit("new-1")
	require.NoError(t, err)
	assert.True(t, admitted, "a node under the limit must be admitted")

	admitted, err = l.Admit("new-2")
	require.NoError(t, err)
	assert.False(t, admitted, "the admitted node must count before the cache shows it")

	for _, name := range []string{"counted", "new-1"} {
		admitted, err = l.Admit(name)
		require.NoError(t, err)
		assert.True(t, admitted, "node %s already counts, so it can move to its next tier", name)
	}
}

func TestAdmit_CacheShowsTheNodeOrItsState_EndsTheReservation(t *testing.T) {
	l, _ := newSyncedLimiter(1)

	admitted, _ := l.Admit("node-a")
	require.True(t, admitted)

	l.update(node("node-a", pastFirstTier))
	assert.Empty(t, l.reserved, "the cache now counts the node")

	l.update(node("node-a", ""))

	admitted, _ = l.Admit("node-b")
	assert.True(t, admitted, "a node whose fault left the ladder must free its place")

	l.remove(cache.DeletedFinalStateUnknown{Obj: node("node-b", "")})

	admitted, _ = l.Admit("node-c")
	assert.True(t, admitted, "a deleted node must free its place")
}

func TestAdmit_ReservationExpires_FreesItsPlace(t *testing.T) {
	l, now := newSyncedLimiter(1)

	admitted, _ := l.Admit("node-a")
	require.True(t, admitted)

	admitted, _ = l.Admit("node-b")
	require.False(t, admitted)

	*now = now.Add(reservationTTL + time.Second)

	admitted, _ = l.Admit("node-b")
	assert.True(t, admitted, "a reservation that the cache never confirmed must expire")
}

func TestUpdate_UnreadableState_Counts(t *testing.T) {
	l, _ := newSyncedLimiter(1)
	l.update(node("broken", "{not json"))

	admitted, _ := l.Admit("node-a")
	assert.False(t, admitted, "a state that cannot be read must hold a place")
}

func TestStateTransform_KeepsOnlyNameVersionAndState(t *testing.T) {
	in := &metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{
		Name:            "node-a",
		ResourceVersion: "7",
		Labels:          map[string]string{"a": "b"},
		Annotations:     map[string]string{annotation.AnnotationKey: pastFirstTier, "other": "x"},
		ManagedFields:   []metav1.ManagedFieldsEntry{{Manager: "kubelet"}},
	}}

	out, err := stateTransform(in)
	require.NoError(t, err)

	kept, ok := out.(*metav1.PartialObjectMetadata)
	require.True(t, ok)
	assert.Equal(t, metav1.ObjectMeta{
		Name:            "node-a",
		ResourceVersion: "7",
		Annotations:     map[string]string{annotation.AnnotationKey: pastFirstTier},
	}, kept.ObjectMeta)
}
