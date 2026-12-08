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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	utilnet "k8s.io/apimachinery/pkg/util/net"
	"k8s.io/apimachinery/pkg/util/strategicpatch"
	"k8s.io/apimachinery/pkg/util/wait"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/util/retry"
)

// NodePatcher applies Node mutations with cache-aware retries.
//
// The zero value is ready to use.
type NodePatcher struct {
	pendingVersions sync.Map // map[string]string

	// Versioned puts the resourceVersion of the Node that mutate saw in each
	// patch, also in a patch that changes only labels or annotations. Such a
	// patch then gets a conflict when the Node changed after that copy, also
	// when someone deleted the Node and created it again with the same name,
	// and mutate runs again on the Node from the API server. Set it before the
	// first Patch.
	Versioned bool
}

// NodePatchOption controls concurrency protection without changing default metadata patch behavior.
type NodePatchOption uint8

// OptimisticLock also protects metadata-only changes with the original resourceVersion.
const OptimisticLock NodePatchOption = iota

// Patch applies mutate to a copy of cached and writes only the resulting diff.
// cached may be nil when an informer is unavailable; in that case Patch reads the
// current Node from the API server. A write not yet observed at cached's
// ResourceVersion is also refreshed before the next mutation.
func (p *NodePatcher) Patch(
	ctx context.Context, nodes typedcorev1.NodeInterface, nodeName string,
	cached *v1.Node, mutate func(*v1.Node) error,
) (bool, error) {
	return p.PatchWithOptions(ctx, nodes, nodeName, cached, mutate)
}

// PatchWithOptions adds explicit concurrency protection while preserving Patch's default behavior.
func (p *NodePatcher) PatchWithOptions(
	ctx context.Context,
	nodes typedcorev1.NodeInterface,
	nodeName string,
	cached *v1.Node,
	mutate func(*v1.Node) error,
	options ...NodePatchOption,
) (bool, error) {
	current, err := p.Current(ctx, nodes, nodeName, cached)
	if err != nil {
		return false, err
	}

	changed := false

	err = RetryNodePatch(func() error {
		desired := current.DeepCopy()

		if err := mutate(desired); err != nil {
			return fmt.Errorf("mutate node %q: %w", nodeName, err)
		}

		patch, err := p.mergePatch(current, desired, options...)
		if err != nil {
			return fmt.Errorf("build merge patch for node %q: %w", nodeName, err)
		}

		if patch == nil {
			return nil
		}

		updated, err := nodes.Patch(ctx, nodeName, types.MergePatchType, patch, metav1.PatchOptions{})
		if err == nil {
			p.pendingVersions.Store(nodeName, updated.ResourceVersion)

			changed = true

			return nil
		}

		if errors.IsConflict(err) {
			patchErr := err

			refreshed, err := nodes.Get(ctx, nodeName, metav1.GetOptions{})
			if err != nil {
				return fmt.Errorf("refresh node %q after patch conflict: %w", nodeName, err)
			}

			current = refreshed
			// A previous attempt can land and lose its response. If the retry is a
			// no-op, this GET is the only confirmation of the resulting node version.
			p.pendingVersions.Store(nodeName, refreshed.ResourceVersion)

			return fmt.Errorf("patch node %q: %w", nodeName, patchErr)
		}

		return fmt.Errorf("patch node %q: %w", nodeName, err)
	})
	if err != nil {
		return false, err
	}

	return changed, nil
}

// Current returns cached unless the patcher needs to confirm that the cache
// has observed its last patch or conflict refresh. It reads the API server if
// the versions differ or cached is nil.
//
// Use it to decide from a Node that this patcher may have just written. An
// informer delivers that write only some time after the write returns, and a
// decision from the older copy acts on a state that the write already changed.
// Callers that share a patcher must serialize taking the cache snapshot and
// calling Current or Patch for the same node. A newer snapshot can acknowledge
// the pending version and make an earlier snapshot stale.
func (p *NodePatcher) Current(
	ctx context.Context,
	nodes typedcorev1.NodeInterface,
	nodeName string,
	cached *v1.Node,
) (*v1.Node, error) {
	var current *v1.Node

	err := RetryNodePatch(func() error {
		var err error

		current, err = p.currentNode(ctx, nodes, nodeName, cached)

		return err
	})
	if err != nil {
		return nil, err
	}

	return current, nil
}

func (p *NodePatcher) currentNode(
	ctx context.Context,
	nodes typedcorev1.NodeInterface,
	nodeName string,
	cached *v1.Node,
) (*v1.Node, error) {
	writtenVersionValue, hasPendingWrite := p.pendingVersions.Load(nodeName)
	if !hasPendingWrite {
		if cached != nil {
			return cached, nil
		}

		current, err := nodes.Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return nil, fmt.Errorf("get node %q from API server: %w", nodeName, err)
		}

		return current, nil
	}

	writtenVersion, _ := writtenVersionValue.(string)
	if cacheAtVersion(cached, writtenVersion) {
		p.pendingVersions.CompareAndDelete(nodeName, writtenVersionValue)

		return cached, nil
	}

	current, err := nodes.Get(ctx, nodeName, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("refresh node %q while pending write is not in cache: %w", nodeName, err)
	}

	// Another writer can advance the node past the recorded version before
	// the next cache read. Matching the live version also confirms catch-up.
	if cacheAtVersion(cached, current.ResourceVersion) {
		p.pendingVersions.CompareAndDelete(nodeName, writtenVersionValue)
	}

	return current, nil
}

// mergePatch returns NodeMergePatch of original and modified. With Versioned,
// a patch that is not nil also carries the resourceVersion of original.
func (p *NodePatcher) mergePatch(original, modified *v1.Node, options ...NodePatchOption) ([]byte, error) {
	patch, err := NodeMergePatchWithOptions(original, modified, options...)
	if err != nil || patch == nil || !p.Versioned {
		return patch, err
	}

	decoder := json.NewDecoder(bytes.NewReader(patch))
	decoder.UseNumber()

	var document map[string]any
	if err := decoder.Decode(&document); err != nil {
		return nil, fmt.Errorf("decode merge patch for node %q: %w", original.Name, err)
	}

	metadata, _ := document["metadata"].(map[string]any)
	if metadata == nil {
		metadata = map[string]any{}
		document["metadata"] = metadata
	}

	metadata["resourceVersion"] = original.ResourceVersion

	return json.Marshal(document)
}

func cacheAtVersion(cached *v1.Node, version string) bool {
	return cached != nil && version != "" && cached.ResourceVersion == version
}

// RetryNodePatch retries fn until it succeeds, exhausts the backoff, or fails
// for a non-retryable reason.
//
// retry.OnError replaces a context cancellation or timeout with the last
// retryable error, which is nil when the attempt failed for a non-retryable
// reason. Reporting fn's own error keeps a cancelled attempt from looking like
// a completed one, so callers never continue with an unwritten result.
func RetryNodePatch(fn func() error) error {
	var lastErr error

	err := retry.OnError(NodePatchBackoff(), IsRetryableNodePatchError, func() error {
		lastErr = fn()

		return lastErr
	})

	if err == nil && lastErr != nil {
		return lastErr
	}

	return err
}

func NodePatchBackoff() wait.Backoff {
	return wait.Backoff{
		Steps:    10,
		Duration: 20 * time.Millisecond,
		Factor:   2,
		Jitter:   0.1,
	}
}

// IsRetryableNodePatchError reports whether a node read or patch that failed
// with err is worth another attempt.
//
// That includes a request whose connection failed before the response came
// back, as when the API server restarts or a load balancer drops connections.
// client-go retries those only for reads, because a write may have landed
// anyway. Sending a node patch again is safe: a merge patch applied twice
// leaves the node as one does, and a taint or cordon change carries the
// resourceVersion it was computed from, so if the first write landed the retry
// gets a conflict and the node is read again.
func IsRetryableNodePatchError(err error) bool {
	return errors.IsConflict(err) ||
		errors.IsServerTimeout(err) ||
		errors.IsTooManyRequests(err) ||
		errors.IsTimeout(err) ||
		errors.IsServiceUnavailable(err) ||
		utilnet.IsConnectionReset(err) ||
		utilnet.IsProbableEOF(err) ||
		utilnet.IsHTTP2ConnectionLost(err) ||
		utilnet.IsConnectionRefused(err)
}

// NodeMergePatch builds an RFC 7386 JSON merge patch carrying differences in labels,
// annotations, taints, and unschedulable state. It returns a nil patch when the two
// nodes already agree, so callers can skip a no-op write.
//
// CreateTwoWayMergePatch compares projections containing only the fields this helper
// supports. Excluding every other field from both inputs ensures an informer
// projection cannot patch its gaps back over the live object.
//
// Taints are emitted only when the caller changed them. A projected Node whose Spec
// is empty on both sides therefore cannot erase taints from the real object.
func NodeMergePatch(original, modified *v1.Node) ([]byte, error) {
	return NodeMergePatchWithOptions(original, modified)
}

// NodeMergePatchWithOptions can protect metadata-only changes without changing NodeMergePatch callers.
func NodeMergePatchWithOptions(original, modified *v1.Node, options ...NodePatchOption) ([]byte, error) {
	originalProjection := projectNodePatchableFields(original)
	modifiedProjection := projectNodePatchableFields(modified)

	// A map either side carries is kept on both, so that emptying it diffs entry
	// by entry. A map neither side carries stays absent from both.
	keepMaps := map[string]bool{
		"labels":      original.Labels != nil || modified.Labels != nil,
		"annotations": original.Annotations != nil || modified.Annotations != nil,
	}

	originalJSON, err := patchProjectionJSON(originalProjection, keepMaps)
	if err != nil {
		return nil, fmt.Errorf("marshal original patch projection for node %q: %w", original.Name, err)
	}

	modifiedJSON, err := patchProjectionJSON(modifiedProjection, keepMaps)
	if err != nil {
		return nil, fmt.Errorf("marshal modified patch projection for node %q: %w", original.Name, err)
	}

	patch, err := strategicpatch.CreateTwoWayMergePatch(originalJSON, modifiedJSON, v1.Node{})
	if err != nil {
		return nil, fmt.Errorf("build strategic merge patch for node %q: %w", original.Name, err)
	}

	if bytes.Equal(patch, []byte("{}")) {
		return nil, nil
	}

	if requiresNodeVersion(originalProjection, modifiedProjection, options) {
		// Add the precondition only after the serialized fields have a real diff.
		modifiedProjection.ResourceVersion = original.ResourceVersion

		modifiedJSON, err = patchProjectionJSON(modifiedProjection, keepMaps)
		if err != nil {
			return nil, fmt.Errorf("marshal versioned patch projection for node %q: %w", original.Name, err)
		}

		patch, err = strategicpatch.CreateTwoWayMergePatch(originalJSON, modifiedJSON, v1.Node{})
		if err != nil {
			return nil, fmt.Errorf("build versioned merge patch for node %q: %w", original.Name, err)
		}
	}

	return patch, nil
}

func requiresNodeVersion(original, modified *v1.Node, options []NodePatchOption) bool {
	specChanged := !reflect.DeepEqual(original.Spec.Taints, modified.Spec.Taints) ||
		original.Spec.Unschedulable != modified.Spec.Unschedulable
	lockMetadata := slices.Contains(options, OptimisticLock) && !reflect.DeepEqual(original, modified)

	return specChanged || lockMetadata
}

// patchProjectionJSON marshals a projection, keeping the named metadata maps in
// the document even when they are empty.
//
// ObjectMeta tags both maps omitempty, so a map emptied of its last entry
// marshals away exactly as an unset field does. CreateTwoWayMergePatch cannot
// tell the two apart, and reads the empty map as a field the caller removed: it
// emits "labels": null, which deletes every label on the live node rather than
// the entries the caller deleted. The live node holds labels the projection
// never had — hostname, zone, instance type — so that is unrecoverable.
//
// Keeping the key present on both sides of the diff makes the removal per
// entry. The caller decides which maps to keep, because a map neither side
// carries has to stay absent from both: materialising it on one side alone
// would patch an empty map onto a node that has none, which writes nothing but
// costs a request.
func patchProjectionJSON(projection *v1.Node, keepMaps map[string]bool) ([]byte, error) {
	raw, err := json.Marshal(projection)
	if err != nil {
		return nil, err
	}

	var document map[string]any
	if err := json.Unmarshal(raw, &document); err != nil {
		return nil, err
	}

	metadata, _ := document["metadata"].(map[string]any)
	if metadata == nil {
		metadata = map[string]any{}
	}

	for field, keep := range keepMaps {
		if !keep {
			continue
		}

		if _, present := metadata[field]; !present {
			metadata[field] = map[string]any{}
		}
	}

	if len(metadata) > 0 {
		document["metadata"] = metadata
	}

	return json.Marshal(document)
}

// projectNodePatchableFields restricts patch generation to the Node fields this
// helper intentionally supports, preventing callbacks from patching unrelated fields.
func projectNodePatchableFields(node *v1.Node) *v1.Node {
	return &v1.Node{
		Labels:      node.Labels,
		Annotations: node.Annotations,
		Spec: v1.NodeSpec{
			Taints:        node.Spec.Taints,
			Unschedulable: node.Spec.Unschedulable,
		},
	}
}
