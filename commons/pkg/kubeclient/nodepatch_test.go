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

package kubeclient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func node(labels, annotations map[string]string) *v1.Node {
	return &v1.Node{
		Name:            "node-1",
		ResourceVersion: "1",
		Labels:          labels,
		Annotations:     annotations,
	}
}

// TestNodeMergePatch_MetadataOptimisticLock_ProtectsOnlyRequestedWrites preserves the default patch contract.
func TestNodeMergePatch_MetadataOptimisticLock_ProtectsOnlyRequestedWrites(t *testing.T) {
	original := node(nil, map[string]string{"quarantine": "held"})
	modified := original.DeepCopy()
	delete(modified.Annotations, "quarantine")
	patch, err := NodeMergePatch(original, modified)
	require.NoError(t, err)
	require.NotContains(t, string(patch), "resourceVersion")
	patch, err = NodeMergePatchWithOptions(original, modified, OptimisticLock)
	require.NoError(t, err)
	require.JSONEq(t, `{"metadata":{"annotations":{"quarantine":null},"resourceVersion":"1"}}`, string(patch))
	patch, err = NodeMergePatchWithOptions(original, original.DeepCopy(), OptimisticLock)
	require.NoError(t, err)
	require.Nil(t, patch, "optimistic locking must not turn a no-op into a write")
}

// TestNodeMergePatch_EmptyMapTransitions_AreNoOps checks nil and empty metadata under optimistic locking.
func TestNodeMergePatch_EmptyMapTransitions_AreNoOps(t *testing.T) {
	for _, field := range []string{"labels", "annotations"} {
		for _, reverse := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/reverse-%t", field, reverse), func(t *testing.T) {
				original := node(nil, nil)
				modified := original.DeepCopy()
				if field == "labels" {
					modified.Labels = map[string]string{}
				} else {
					modified.Annotations = map[string]string{}
				}
				if reverse {
					original, modified = modified, original
				}
				patch, err := NodeMergePatchWithOptions(original, modified, OptimisticLock)
				require.NoError(t, err)
				require.Nil(t, patch)
			})
		}
	}
}

func TestNodePatcher_CachedNode_UsesPatchAndSkipsNoOp(t *testing.T) {
	current := node(map[string]string{"a": "1"}, nil)
	clientset := fake.NewSimpleClientset(current.DeepCopy())
	var patcher NodePatcher
	mutate := func(node *v1.Node) error {
		node.Labels["b"] = "2"
		return nil
	}

	clientset.ClearActions()
	changed, err := patcher.Patch(
		context.Background(),
		clientset.CoreV1().Nodes(),
		current.Name,
		current,
		mutate,
	)
	require.NoError(t, err)
	require.True(t, changed)
	require.Len(t, clientset.Actions(), 1)
	action, ok := clientset.Actions()[0].(k8stesting.PatchAction)
	require.True(t, ok)
	assert.JSONEq(t, `{"metadata":{"labels":{"b":"2"}}}`, string(action.GetPatch()))

	updated, err := clientset.CoreV1().Nodes().Get(t.Context(), current.Name, metav1.GetOptions{})
	require.NoError(t, err)
	clientset.ClearActions()
	changed, err = patcher.Patch(
		context.Background(),
		clientset.CoreV1().Nodes(),
		current.Name,
		updated,
		mutate,
	)
	require.NoError(t, err)
	assert.False(t, changed)
	assert.Empty(t, clientset.Actions())
}

func TestNodePatcher_NoOpBetweenWrites_KeepsReadingLiveNode(t *testing.T) {
	current := node(nil, map[string]string{"events": "base"})
	clientset := fake.NewSimpleClientset(current.DeepCopy())
	var patcher NodePatcher

	_, err := patcher.Patch(
		context.Background(),
		clientset.CoreV1().Nodes(),
		current.Name,
		current,
		func(node *v1.Node) error {
			node.Annotations["events"] += "|first"
			return nil
		},
	)
	require.NoError(t, err)

	stale := current.DeepCopy()
	stale.ResourceVersion = "stale"
	clientset.ClearActions()
	changed, err := patcher.Patch(
		context.Background(),
		clientset.CoreV1().Nodes(),
		current.Name,
		stale,
		func(*v1.Node) error { return nil },
	)
	require.NoError(t, err)
	assert.False(t, changed)
	require.Len(t, clientset.Actions(), 1)
	assert.Equal(t, "get", clientset.Actions()[0].GetVerb())

	clientset.ClearActions()
	changed, err = patcher.Patch(
		context.Background(),
		clientset.CoreV1().Nodes(),
		current.Name,
		stale,
		func(node *v1.Node) error {
			node.Annotations["events"] += "|second"
			return nil
		},
	)
	require.NoError(t, err)
	assert.True(t, changed)
	require.Len(t, clientset.Actions(), 2)
	assert.Equal(t, "get", clientset.Actions()[0].GetVerb())
	assert.Equal(t, "patch", clientset.Actions()[1].GetVerb())

	updated, err := clientset.CoreV1().Nodes().Get(t.Context(), current.Name, metav1.GetOptions{})
	require.NoError(t, err)
	assert.Equal(t, "base|first|second", updated.Annotations["events"])
}

func TestNodePatcher_LiveReadRetriesTransientFailure(t *testing.T) {
	current := node(map[string]string{"a": "1"}, nil)
	clientset := fake.NewSimpleClientset(current.DeepCopy())
	var patcher NodePatcher
	patcher.pendingVersions.Store(current.Name, "written")

	stale := current.DeepCopy()
	stale.ResourceVersion = "stale"
	getAttempts := 0
	clientset.PrependReactor("get", "nodes", func(k8stesting.Action) (bool, runtime.Object, error) {
		getAttempts++
		if getAttempts == 1 {
			return true, nil, apierrors.NewTooManyRequests("try again", 0)
		}

		return false, nil, nil
	})

	changed, err := patcher.Patch(
		context.Background(),
		clientset.CoreV1().Nodes(),
		current.Name,
		stale,
		func(*v1.Node) error { return nil },
	)
	require.NoError(t, err)
	assert.False(t, changed)
	assert.Equal(t, 2, getAttempts)
}

func TestNodePatcher_Conflict_RefreshesLiveNodeBeforeRetry(t *testing.T) {
	cached := node(map[string]string{"cached": "true"}, nil)
	live := cached.DeepCopy()
	live.ResourceVersion = "2"
	live.Labels["concurrent"] = "preserved"
	clientset := fake.NewSimpleClientset(live)

	patchAttempts := 0
	clientset.PrependReactor("patch", "nodes", func(k8stesting.Action) (bool, runtime.Object, error) {
		patchAttempts++
		if patchAttempts == 1 {
			return true, nil, apierrors.NewConflict(
				schema.GroupResource{Resource: "nodes"},
				cached.Name,
				assert.AnError,
			)
		}

		return false, nil, nil
	})

	var patcher NodePatcher
	changed, err := patcher.Patch(
		context.Background(),
		clientset.CoreV1().Nodes(),
		cached.Name,
		cached,
		func(node *v1.Node) error {
			node.Labels["desired"] = "true"
			return nil
		},
	)
	require.NoError(t, err)
	assert.True(t, changed)
	assert.Equal(t, 2, patchAttempts)

	updated, err := clientset.CoreV1().Nodes().Get(t.Context(), cached.Name, metav1.GetOptions{})
	require.NoError(t, err)
	assert.Equal(t, "preserved", updated.Labels["concurrent"])
	assert.Equal(t, "true", updated.Labels["desired"])
}

// A Versioned patcher puts the resourceVersion of the Node that mutate saw in a
// patch that changes only an annotation, so the patch never lands on a Node that
// changed after that copy. A change of nothing still sends no patch.
func TestNodePatcher_Versioned_EachPatchCarriesTheVersion(t *testing.T) {
	annotate := func(n *v1.Node) error {
		n.Annotations = map[string]string{"a": "1"}

		return nil
	}

	tests := []struct {
		name      string
		versioned bool
		mutate    func(*v1.Node) error
		want      string // the patch, or "" for no patch
	}{
		{
			name:      "an annotation of a Versioned patcher",
			versioned: true,
			mutate:    annotate,
			want:      `{"metadata":{"annotations":{"a":"1"},"resourceVersion":"1"}}`,
		},
		{name: "an annotation", mutate: annotate, want: `{"metadata":{"annotations":{"a":"1"}}}`},
		{name: "no change of a Versioned patcher", versioned: true, mutate: func(*v1.Node) error { return nil }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cached := node(nil, nil)
			clientset := fake.NewSimpleClientset(cached.DeepCopy())

			var patches []string

			clientset.PrependReactor("patch", "nodes", func(action k8stesting.Action) (bool, runtime.Object, error) {
				patches = append(patches, string(action.(k8stesting.PatchAction).GetPatch()))

				return false, nil, nil
			})

			patcher := NodePatcher{Versioned: tt.versioned}
			_, err := patcher.Patch(t.Context(), clientset.CoreV1().Nodes(), cached.Name, cached, tt.mutate)
			require.NoError(t, err)

			if tt.want == "" {
				assert.Empty(t, patches, "a change of nothing must not cost an API call")

				return
			}

			require.Len(t, patches, 1)
			assert.JSONEq(t, tt.want, patches[0])
		})
	}
}

// A shutting-down client fails requests with a wrapped context error. Such a
// failure must surface as an error rather than letting Patch mutate a node it
// never read.
func TestNodePatcher_InterruptedRequest_ReportsError(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{
			name: "cancelled",
			err:  fmt.Errorf("client rate limiter Wait returned an error: %w", context.Canceled),
		},
		{
			name: "deadline exceeded",
			err:  fmt.Errorf("client rate limiter Wait returned an error: %w", context.DeadlineExceeded),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, verb := range []string{"get", "patch"} {
				t.Run(verb, func(t *testing.T) {
					cached := node(map[string]string{"a": "1"}, nil)
					clientset := fake.NewSimpleClientset(cached.DeepCopy())
					clientset.PrependReactor(verb, "nodes", func(k8stesting.Action) (bool, runtime.Object, error) {
						return true, nil, tt.err
					})

					// A pending write forces Patch to read the live node, so the
					// "get" case exercises a failure before any mutation.
					var patcher NodePatcher
					patcher.pendingVersions.Store(cached.Name, "unobserved")

					changed, err := patcher.Patch(
						context.Background(),
						clientset.CoreV1().Nodes(),
						cached.Name,
						cached,
						func(node *v1.Node) error {
							require.NotNil(t, node, "mutate must never receive an unread node")
							node.Labels["b"] = "2"

							return nil
						},
					)
					require.ErrorIs(t, err, tt.err)
					assert.False(t, changed)
				})
			}
		})
	}
}

// urlError wraps err the way client-go returns a request that failed below HTTP.
func urlError(err error) error {
	return &url.Error{Op: "Patch", URL: "https://10.0.0.1:443/api/v1/nodes/node-1", Err: err}
}

var errConnectionReset = urlError(&net.OpError{
	Op: "read", Net: "tcp", Err: &os.SyscallError{Syscall: "read", Err: syscall.ECONNRESET},
})

func TestIsRetryableNodePatchError_RetriesTransientFailuresOnly(t *testing.T) {
	nodes := schema.GroupResource{Resource: "nodes"}

	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "conflict", err: apierrors.NewConflict(nodes, "node-1", assert.AnError), want: true},
		{name: "server timeout", err: apierrors.NewServerTimeout(nodes, "patch", 1), want: true},
		{name: "too many requests", err: apierrors.NewTooManyRequests("try again", 1), want: true},
		{name: "timeout", err: apierrors.NewTimeoutError("request timed out", 1), want: true},
		{name: "service unavailable", err: apierrors.NewServiceUnavailable("restarting"), want: true},
		{name: "connection reset", err: errConnectionReset, want: true},
		{
			name: "connection refused",
			err: urlError(&net.OpError{
				Op: "dial", Net: "tcp", Err: &os.SyscallError{Syscall: "connect", Err: syscall.ECONNREFUSED},
			}),
			want: true,
		},
		{name: "connection closed over HTTP/1.1", err: urlError(io.EOF), want: true},
		{name: "connection closed over HTTP/2", err: urlError(io.ErrUnexpectedEOF), want: true},
		{
			name: "connection closed after GOAWAY",
			err: urlError(errors.New(
				`http2: server sent GOAWAY and closed the connection; LastStreamID=1, ErrCode=NO_ERROR, debug=""`)),
			want: true,
		},
		{name: "HTTP/2 health check failed", err: urlError(errors.New("http2: client connection lost")), want: true},
		{name: "not found", err: apierrors.NewNotFound(nodes, "node-1"), want: false},
		{name: "invalid", err: apierrors.NewInvalid(schema.GroupKind{Kind: "Node"}, "node-1", nil), want: false},
		{name: "forbidden", err: apierrors.NewForbidden(nodes, "node-1", assert.AnError), want: false},
		{name: "request cancelled", err: urlError(context.Canceled), want: false},
		{name: "request deadline exceeded", err: urlError(context.DeadlineExceeded), want: false},
		{
			name: "rate limiter cancelled",
			err:  fmt.Errorf("client rate limiter Wait returned an error: %w", context.Canceled),
			want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Patch wraps the client error before the retry loop sees it.
			err := fmt.Errorf("patch node %q: %w", "node-1", tt.err)
			assert.Equal(t, tt.want, IsRetryableNodePatchError(err))
		})
	}
}

// A connection reset mid-request, as during an API server restart, is retried
// for the live read and for the patch alike.
func TestNodePatcher_ConnectionReset_RetriesAndSucceeds(t *testing.T) {
	for _, verb := range []string{"get", "patch"} {
		t.Run(verb, func(t *testing.T) {
			cached := node(map[string]string{"a": "1"}, nil)
			clientset := fake.NewSimpleClientset(cached.DeepCopy())

			attempts := 0
			clientset.PrependReactor(verb, "nodes", func(k8stesting.Action) (bool, runtime.Object, error) {
				attempts++
				if attempts == 1 {
					return true, nil, errConnectionReset
				}

				return false, nil, nil
			})

			// A pending write makes Patch read the live node, so the "get" case
			// fails before any mutation.
			var patcher NodePatcher
			patcher.pendingVersions.Store(cached.Name, "unobserved")

			changed, err := patcher.Patch(
				context.Background(),
				clientset.CoreV1().Nodes(),
				cached.Name,
				cached,
				func(node *v1.Node) error {
					node.Labels["b"] = "2"
					return nil
				},
			)
			require.NoError(t, err)
			assert.True(t, changed)
			assert.Equal(t, 2, attempts)

			updated, err := clientset.CoreV1().Nodes().Get(t.Context(), cached.Name, metav1.GetOptions{})
			require.NoError(t, err)
			assert.Equal(t, "2", updated.Labels["b"])
		})
	}
}

// A cordon can land and lose its response. The retry carries the old
// resourceVersion, gets a conflict, and then finds nothing left to write. The
// next Current call with the cache from before the cordon must still return
// the cordoned node.
func TestNodePatcher_LostCordonResponse_NextCurrentReadsLiveNode(t *testing.T) {
	cached := node(nil, nil)
	clientset := fake.NewSimpleClientset(cached.DeepCopy())
	nodesResource := v1.SchemeGroupVersion.WithResource("nodes")

	patchAttempts := 0
	clientset.PrependReactor("patch", "nodes", func(action k8stesting.Action) (bool, runtime.Object, error) {
		patchAttempts++

		patchAction, ok := action.(k8stesting.PatchAction)
		require.True(t, ok)
		assert.Contains(t, string(patchAction.GetPatch()), `"resourceVersion":"1"`,
			"a cordon must carry the resourceVersion it was computed from")

		switch patchAttempts {
		case 1:
			landed := cached.DeepCopy()
			landed.ResourceVersion = "2"
			landed.Spec.Unschedulable = true
			require.NoError(t, clientset.Tracker().Update(nodesResource, landed, ""))

			return true, nil, errConnectionReset
		case 2:
			return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "nodes"}, cached.Name, assert.AnError)
		default:
			t.Errorf("unexpected patch attempt %d: the cordon is already on the node", patchAttempts)

			return true, nil, assert.AnError
		}
	})

	var patcher NodePatcher
	changed, err := patcher.Patch(t.Context(), clientset.CoreV1().Nodes(), cached.Name, cached,
		func(node *v1.Node) error {
			node.Spec.Unschedulable = true
			return nil
		})
	require.NoError(t, err)
	assert.False(t, changed, "the retry found the cordon already applied")
	require.Equal(t, 2, patchAttempts)

	clientset.ClearActions()
	current, err := patcher.Current(t.Context(), clientset.CoreV1().Nodes(), cached.Name, cached)
	require.NoError(t, err)
	assert.True(t, current.Spec.Unschedulable, "the decision after a lost response must see the cordon")
	require.Len(t, clientset.Actions(), 1)
	assert.Equal(t, "get", clientset.Actions()[0].GetVerb())
}

// After a live read, a cache at the live resourceVersion has caught up with the
// pending write, even if another writer moved the node past the written version.
func TestNodePatcher_Current_LiveReadAtCachedVersionClearsPendingWrite(t *testing.T) {
	testCases := []struct {
		name      string
		cachedRV  string
		liveRV    string
		newerMark bool
		// secondGets is the number of GETs that a second Current call with the same cache makes.
		secondGets int
	}{
		{
			name:       "a cache at the live version clears the pending write",
			cachedRV:   "3",
			liveRV:     "3",
			secondGets: 0,
		},
		{
			name:       "a cache behind the live version keeps the pending write",
			cachedRV:   "2",
			liveRV:     "3",
			secondGets: 1,
		},
		{
			name:       "a write recorded during the live read is kept",
			cachedRV:   "3",
			liveRV:     "3",
			newerMark:  true,
			secondGets: 1,
		},
		{
			name:       "an empty resourceVersion confirms nothing",
			cachedRV:   "",
			liveRV:     "",
			secondGets: 1,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			live := node(map[string]string{"state": "live"}, nil)
			live.ResourceVersion = tc.liveRV
			clientset := fake.NewSimpleClientset(live)

			cached := node(map[string]string{"state": "cached"}, nil)
			cached.ResourceVersion = tc.cachedRV

			var patcher NodePatcher
			patcher.pendingVersions.Store(cached.Name, "written")

			if tc.newerMark {
				recorded := false
				clientset.PrependReactor("get", "nodes", func(k8stesting.Action) (bool, runtime.Object, error) {
					if !recorded {
						// Another Patch records a newer write while this read is in flight.
						patcher.pendingVersions.Store(cached.Name, "newer")
						recorded = true
					}

					return false, nil, nil
				})
			}

			current, err := patcher.Current(t.Context(), clientset.CoreV1().Nodes(), cached.Name, cached)
			require.NoError(t, err)
			assert.Equal(t, "live", current.Labels["state"], "a pending write must be confirmed with a live read")

			if tc.newerMark {
				written, _ := patcher.pendingVersions.Load(cached.Name)
				assert.Equal(t, "newer", written, "the live read confirms only the write it was made for")
			}

			clientset.ClearActions()
			current, err = patcher.Current(t.Context(), clientset.CoreV1().Nodes(), cached.Name, cached)
			require.NoError(t, err)
			require.Len(t, clientset.Actions(), tc.secondGets)

			if tc.secondGets == 0 {
				assert.Same(t, cached, current, "a cleared pending write must leave reads on the cache")
			}
		})
	}
}

func TestNodeMergePatch_ReturnsExpectedPatch(t *testing.T) {
	resourceVersionOriginal := node(nil, nil)
	resourceVersionOriginal.ResourceVersion = "42"
	resourceVersionModified := resourceVersionOriginal.DeepCopy()
	resourceVersionModified.Spec.Unschedulable = true

	projected := &v1.Node{
		Name:            "node-1",
		ResourceVersion: "1",
		Labels:          map[string]string{"gpu": "true"},
		Annotations:     map[string]string{"kept": "yes"},
	}
	projectedModified := projected.DeepCopy()
	projectedModified.Labels["driver.installed"] = "true"

	specOriginal := node(nil, nil)
	specModified := specOriginal.DeepCopy()
	specModified.Spec.Unschedulable = true
	specModified.Spec.Taints = []v1.Taint{{Key: "held", Effect: v1.TaintEffectNoSchedule}}

	tests := []struct {
		name     string
		original *v1.Node
		modified *v1.Node
		expected string
		excluded []string
	}{
		{
			name:     "no change produces no patch",
			original: node(map[string]string{"a": "1"}, map[string]string{"b": "2"}),
			modified: node(map[string]string{"a": "1"}, map[string]string{"b": "2"}),
			expected: "",
		},
		{
			name:     "adds a label",
			original: node(map[string]string{"a": "1"}, nil),
			modified: node(map[string]string{"a": "1", "b": "2"}, nil),
			expected: `{"metadata":{"labels":{"b":"2"}}}`,
		},
		{
			name:     "changes a label without mentioning the others",
			original: node(map[string]string{"a": "1", "b": "2"}, nil),
			modified: node(map[string]string{"a": "9", "b": "2"}, nil),
			expected: `{"metadata":{"labels":{"a":"9"}}}`,
		},
		{
			name:     "removes a label with an explicit null",
			original: node(map[string]string{"a": "1", "b": "2"}, nil),
			modified: node(map[string]string{"a": "1"}, nil),
			expected: `{"metadata":{"labels":{"b":null}}}`,
		},
		{
			name:     "adds an annotation",
			original: node(nil, nil),
			modified: node(nil, map[string]string{"bootstrap": "true"}),
			expected: `{"metadata":{"annotations":{"bootstrap":"true"}}}`,
		},
		{
			name:     "carries labels and annotations in a single patch",
			original: node(map[string]string{"a": "1"}, nil),
			modified: node(map[string]string{"a": "2"}, map[string]string{"bootstrap": "true"}),
			expected: `{"metadata":{"annotations":{"bootstrap":"true"},"labels":{"a":"2"}}}`,
		},
		{
			name:     "a nil map and an empty map are the same thing",
			original: node(nil, nil),
			modified: node(map[string]string{}, map[string]string{}),
			expected: "",
		},
		{
			name:     "sets a label onto a node that had none",
			original: node(nil, nil),
			modified: node(map[string]string{"a": "1"}, nil),
			expected: `{"metadata":{"labels":{"a":"1"}}}`,
		},
		{
			name:     "spec change includes original resource version",
			original: resourceVersionOriginal,
			modified: resourceVersionModified,
			expected: `{"metadata":{"resourceVersion":"42"},"spec":{"unschedulable":true}}`,
		},
		{
			name:     "projected fields remain absent",
			original: projected,
			modified: projectedModified,
			expected: `{"metadata":{"labels":{"driver.installed":"true"}}}`,
			excluded: []string{"annotations", "spec"},
		},
		{
			name:     "sets spec fields",
			original: specOriginal,
			modified: specModified,
			expected: `{"metadata":{"resourceVersion":"1"},"spec":{"taints":[{"key":"held","effect":"NoSchedule"}],"unschedulable":true}}`,
		},
		{
			name:     "clears spec fields",
			original: specModified,
			modified: specOriginal,
			expected: `{"metadata":{"resourceVersion":"1"},"spec":{"taints":null,"unschedulable":null}}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			patch, err := NodeMergePatch(tt.original, tt.modified)
			require.NoError(t, err)

			if tt.expected == "" {
				assert.Nil(t, patch, "equivalent nodes must not cost an API call")
				return
			}

			assert.JSONEq(t, tt.expected, string(patch))
			for _, field := range tt.excluded {
				assert.NotContains(t, string(patch), field)
			}
		})
	}
}

func TestNodePatcher_Current_ReadsNodeOnlyForWriteNotInCache(t *testing.T) {
	testCases := []struct {
		name string
		// writeFirst makes the patcher write the node before Current is called.
		writeFirst bool
		// cacheHasWrite passes the written node as the cached one.
		cacheHasWrite bool
		noCache       bool
		expectGet     bool
		expectLabel   string
	}{
		{
			name:        "without a write, the cached node is returned",
			expectLabel: "cached",
		},
		{
			name:        "a write not yet in the cache reads the node",
			writeFirst:  true,
			expectGet:   true,
			expectLabel: "written",
		},
		{
			name:          "a write already in the cache returns the cached node",
			writeFirst:    true,
			cacheHasWrite: true,
			expectLabel:   "written",
		},
		{
			name:        "without a cache, the node is read",
			noCache:     true,
			expectGet:   true,
			expectLabel: "cached",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cached := node(map[string]string{"state": "cached"}, nil)
			clientset := fake.NewSimpleClientset(cached.DeepCopy())
			var patcher NodePatcher

			if tc.writeFirst {
				_, err := patcher.Patch(t.Context(), clientset.CoreV1().Nodes(), cached.Name, cached,
					func(node *v1.Node) error {
						node.Labels["state"] = "written"
						return nil
					})
				require.NoError(t, err)

				// The fake clientset keeps the resourceVersion on a patch, so give the cache an older one.
				cached = cached.DeepCopy()
				cached.ResourceVersion = "0"
			}

			if tc.cacheHasWrite {
				written, err := clientset.CoreV1().Nodes().Get(t.Context(), cached.Name, metav1.GetOptions{})
				require.NoError(t, err)

				cached = written
			}

			if tc.noCache {
				cached = nil
			}

			clientset.ClearActions()
			current, err := patcher.Current(t.Context(), clientset.CoreV1().Nodes(), "node-1", cached)
			require.NoError(t, err)
			assert.Equal(t, tc.expectLabel, current.Labels["state"])

			if !tc.expectGet {
				assert.Empty(t, clientset.Actions(), "the cached node must be returned without an API call")
				assert.Same(t, cached, current)

				return
			}

			require.Len(t, clientset.Actions(), 1)
			assert.Equal(t, "get", clientset.Actions()[0].GetVerb())
		})
	}
}
