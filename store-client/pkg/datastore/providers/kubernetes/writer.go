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

package kubernetes

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/store-client/api/v1alpha1"
)

const (
	// DefaultCopyIdleTime is how long the writer keeps the copy of the object of a node with no event for the
	// node. It is also how long the writer keeps the state of a connection with no batch.
	DefaultCopyIdleTime = 10 * time.Minute

	// repeatReadAge is the age of a copy at which a repeat that causes no write makes the writer read the
	// object again. So the writer sees a report-again request within about one minute. A clear that finds no
	// open fault of the copy does not wait for this age (see current).
	repeatReadAge = time.Minute

	// sweepInterval is how often the writer drops the copies and connections that were idle too long.
	sweepInterval = time.Minute

	// nodeKind is the kind of the owner of each NodeHealth object.
	nodeKind = "Node"
)

var (
	// ErrNoRoom means that a new fault waits for room in a full NodeHealth object: 256 faults, or 128 device
	// entries for a new device. The deployment platform connector rejects it with RESOURCE_EXHAUSTED.
	ErrNoRoom = errors.New("a new fault waits for room in a full NodeHealth object")

	// ErrTargetNodeUIDMismatch means the target Node of a UID-bound report is no longer live.
	// Retrying the same report against a replacement Node cannot succeed.
	ErrTargetNodeUIDMismatch = errors.New("the target Node UID does not match a live Node")

	// ErrEarlierNode means that the NodeHealth object of the node belongs to an earlier Node with the same
	// name. The garbage collector deletes it. After the delete, the first event that opens a fault creates a
	// new object.
	ErrEarlierNode = errors.New("the NodeHealth object belongs to an earlier Node with the same name")

	// ErrNoNodeOwner means that the NodeHealth object of the node has no Node as its owner. For example, a
	// delete of the Node that orphans its dependents leaves such an object. The garbage collector never
	// deletes such an object, so an operator must delete it.
	ErrNoNodeOwner = errors.New("the NodeHealth object has no Node as its owner")
)

// Result is what a batch wrote.
type Result struct {
	// Writes holds one entry for each node that the batch wrote.
	Writes []NodeWrite
	// NoRoom is the number of new faults that found no room in a full object.
	NoRoom int
}

// NodeWrite is the write of one node.
type NodeWrite struct {
	Node    string
	Reasons []WriteReason
}

// Writer writes the health events that the platform connector receives to the NodeHealth objects of their
// nodes. It makes one write for each node in a batch. It reads NodeHealth objects and Nodes only by name, and
// it never lists or watches them. It keeps a copy of the object of each node that it gets events for, only to
// save reads. So it needs nothing from the copies after a restart.
type Writer struct {
	client       client.Client
	copyIdleTime time.Duration
	now          func() time.Time

	// Known limit: one lock for the copies and connections of all nodes. Shard it by node if profiles show
	// contention on it.
	mu          sync.Mutex
	copies      map[string]*nodeCopy
	connections map[uint64]*connection
	swept       time.Time
}

// nodeCopy is the copy of the object of one node. Its mutex serializes the batches for the node.
type nodeCopy struct {
	mu sync.Mutex
	// valid is true after a read that finds the Node. A failed read or write, or a read that finds no Node, makes
	// it false. So does a plan for an object that the Node does not own.
	valid bool
	// object is nil when the node has no object, and nodeUID is empty when the Node does not exist.
	object  *v1alpha1.NodeHealth
	nodeUID types.UID
	readAt  time.Time
	// checkedAt is the start of the first request that verified the Node and the spec. Only ordinary
	// repeats already queued at that time can share the result. Metadata reads do not refresh readAt for status.
	checkedAt time.Time
	// usedAt is the time of the last batch for the node. Writer.mu guards it.
	usedAt time.Time
}

// connection is the state of one monitor connection. It holds the nodes whose object the writer read again
// for the connection, and the faults that it wrote because of forcePublish. Writer.mu guards it.
type connection struct {
	seen   map[string]bool
	forced map[string]bool
	usedAt time.Time
}

// NewWriter returns a Writer that drops the copy of a node after copyIdleTime with no event for the node;
// zero means DefaultCopyIdleTime. The client needs get on Nodes, and get, create and patch on NodeHealth
// objects.
func NewWriter(c client.Client, copyIdleTime time.Duration) *Writer {
	if copyIdleTime <= 0 {
		copyIdleTime = DefaultCopyIdleTime
	}

	return &Writer{
		client:       c,
		copyIdleTime: copyIdleTime,
		now:          time.Now,
		copies:       map[string]*nodeCopy{},
		connections:  map[uint64]*connection{},
	}
}

// ApplyHealthEvents applies one batch of health events that arrived on connection conn, which identifies
// one monitor connection in this process. The caller passes only the events that can change the cluster
// (EXECUTE_REMEDIATION). The writer skips each unhealthy event that is not fatal, unless it sets
// quarantineOverrides.force. It makes one write for each node, with every event for the node that it can
// write.
//
// The error is for the whole batch. It is the first of these that applies:
//   - The error of ctx, when ctx ends before the last node starts. The writer then stops, so that it does
//     not apply an old event after the monitor sent it again.
//   - The joined errors of the nodes that failed. A node fails when a read or a write fails, or when its
//     object belongs to an earlier Node (ErrEarlierNode) or to no Node (ErrNoNodeOwner). A report with
//     targetNodeUID for a missing, terminating or replaced Node fails with ErrTargetNodeUIDMismatch.
//   - The joined ErrNoRoom errors, one for each node where a new fault found no room.
//   - nil.
//
// Result tells what the batch wrote, also when it returns an error.
func (w *Writer) ApplyHealthEvents(ctx context.Context, conn uint64, events []*protos.HealthEvent) (Result, error) {
	return w.ApplyQueuedHealthEvents(ctx, conn, events, w.now())
}

// ApplyQueuedHealthEvents applies a batch like ApplyHealthEvents. enqueuedAt must come from time.Now in
// this process at queue admission, never from a monitor's event timestamp. Zero means delivery now.
func (w *Writer) ApplyQueuedHealthEvents(
	ctx context.Context, conn uint64, events []*protos.HealthEvent, enqueuedAt time.Time,
) (Result, error) {
	if enqueuedAt.IsZero() {
		enqueuedAt = w.now()
	}

	w.sweep()

	var (
		result       Result
		failed, full []error
	)

	// Known limit: one node at a time, so a batch for many nodes waits for the API calls of each node in turn.
	// Write the nodes in parallel if the latency of such batches matters.
	for _, group := range byNode(events) {
		if err := ctx.Err(); err != nil {
			return result, fmt.Errorf("batch stopped: %w", err)
		}

		write, noRoom, err := w.applyNode(ctx, conn, group, enqueuedAt)
		result.NoRoom += noRoom

		if write != nil {
			result.Writes = append(result.Writes, *write)
		}

		if noRoom > 0 {
			full = append(full, fmt.Errorf("node %s: %w", group.node, ErrNoRoom))
		}

		if err != nil {
			failed = append(failed, err)
		}
	}

	if len(failed) > 0 {
		return result, errors.Join(failed...)
	}

	return result, errors.Join(full...)
}

type nodeEvents struct {
	guarded bool
	node    string
	events  []*protos.HealthEvent
}

// byNode groups the events by node, in the order of the batch. The API server accepts a Node only when its
// name is a DNS subdomain. Skip other names unless a target UID requires an explicit rejection.
// A read by an invalid name can get another resource, such as the list of Nodes.
func byNode(events []*protos.HealthEvent) []nodeEvents {
	var groups []nodeEvents

	index := map[string]int{}

	for _, e := range events {
		node := e.GetNodeName()

		_, guarded := e.GetMetadata()[model.MetadataTargetNodeUID]
		if !guarded && len(validation.IsDNS1123Subdomain(node)) > 0 {
			continue
		}

		i, ok := index[node]
		if !ok {
			i = len(groups)
			index[node] = i
			groups = append(groups, nodeEvents{node: node})
		}

		groups[i].guarded = groups[i].guarded || guarded
		groups[i].events = append(groups[i].events, e)
	}

	return groups
}

// applyNode applies the events of one node, and writes the object when they change it.
func (w *Writer) applyNode(
	ctx context.Context, conn uint64, group nodeEvents, enqueuedAt time.Time,
) (*NodeWrite, int, error) {
	node, events := group.node, group.events
	c, first := w.copyFor(conn, node)

	c.mu.Lock()
	defer c.mu.Unlock()

	// A guarded report must check the live Node even for a previously verified repeat.
	b, err := w.current(ctx, conn, node, c, first || group.guarded, events, enqueuedAt)
	if err != nil || b == nil {
		return nil, 0, err
	}

	if b.changed() {
		if b, err = w.writeOrRetry(ctx, conn, group, c, b); err != nil || b == nil {
			return nil, 0, err
		}
	}

	// Node and NodeHealth are different resources. A replacement during the write
	// leaves the old object bound to its old owner, but cannot count as delivery.
	if group.guarded {
		if _, err := w.nodeUID(ctx, node, events); err != nil {
			c.valid = false

			return nil, 0, err
		}
	}

	w.done(conn, node, b.forcedNow)

	return b.nodeWrite(), b.noRoom(), nil
}

// current applies the events to a copy that is current enough. It reads the Node and the object first when
// the copy is not valid. It also reads them at the first batch for the node on the connection, because
// another replica can have written earlier events. With a valid copy, it reads again in the first of these
// cases that applies:
//   - When a repeat causes no write and the copy is older than repeatReadAge, it reads the Node and the
//     object again. So it sees a report-again request, also in a batch that writes other changes.
//   - Before a write, it reads the Node again. A Node with the same name can have replaced the Node of the
//     copy. The write must check the owner of the object against the Node as it is now.
//   - When the batch writes nothing, it reads the object again if a clear finds no open fault of the copy. It
//     makes the same read if a new fault finds no room. Another writer can have opened the fault or made room.
//     A monitor can send a clear only once, so this read does not wait for the copy to be old. It costs two
//     reads for each such batch. A write needs no such read, because it fails when another writer changed spec.
//   - Before suppressing a repeat, it verifies that the Node still owns the same object and that no
//     other writer cleared the fault. A batch that writes already checks the Node, UID and generation.
func (w *Writer) current(
	ctx context.Context, conn uint64, node string, c *nodeCopy, first bool,
	events []*protos.HealthEvent, enqueuedAt time.Time,
) (*batch, error) {
	if first || !c.valid {
		return w.readAndPlan(ctx, conn, node, c, events)
	}

	b, err := w.plan(conn, node, c, events)

	switch {
	case err != nil || b == nil:
		return b, err
	case w.repeatOfOldCopy(b, c):
		return w.readAndPlan(ctx, conn, node, c, events)
	case b.changed():
		return w.checkNode(ctx, conn, node, c, b, events, w.now())
	case b.unmatchedClear, b.noRoom() > 0:
		return w.readAndPlan(ctx, conn, node, c, events)
	default:
		return w.checkRepeat(ctx, conn, node, c, b, events, enqueuedAt)
	}
}

// repeatOfOldCopy is true when b repeats an open fault without a write and the copy is repeatReadAge old.
func (w *Writer) repeatOfOldCopy(b *batch, c *nodeCopy) bool {
	return b.quietRepeat && w.now().Sub(c.readAt) >= repeatReadAge
}

// checkRepeat reads only metadata. The generation changes with spec, not with consumer status writes.
// The old NodeHealth can outlive its Node until garbage collection, so also check the live Node UID.
func (w *Writer) checkRepeat(
	ctx context.Context, conn uint64, node string, c *nodeCopy, b *batch,
	events []*protos.HealthEvent, enqueuedAt time.Time,
) (*batch, error) {
	// A monitor can set forcePublish after a Node replacement. Even if the connection already
	// used its forced write, check the current Node and object before accepting this repeat.
	if !b.quietRepeat || (!b.forcedRepeat && enqueuedAt.Before(c.checkedAt)) {
		return b, nil
	}

	meta := &metav1.PartialObjectMetadata{}
	meta.SetGroupVersionKind(v1alpha1.GroupVersion.WithKind("NodeHealth"))

	start := w.now()
	err := w.client.Get(ctx, client.ObjectKey{Name: node}, meta)

	switch {
	case apierrors.IsNotFound(err):
		return w.readAndPlan(ctx, conn, node, c, events)
	case err != nil:
		c.valid = false

		return nil, fmt.Errorf("read NodeHealth metadata for node %s: %w", node, err)
	case meta.UID != c.object.UID, meta.Generation != c.object.Generation, !ownedBy(meta, c.nodeUID):
		return w.readAndPlan(ctx, conn, node, c, events)
	default:
		return w.checkNode(ctx, conn, node, c, b, events, start)
	}
}

// checkNode reads the Node before a write or a decision to suppress a repeat. If the Node changed,
// read the new pair and plan again. A repeat queued during either read must check both again.
func (w *Writer) checkNode(
	ctx context.Context, conn uint64, node string, c *nodeCopy, b *batch,
	events []*protos.HealthEvent, start time.Time,
) (*batch, error) {
	uid, err := w.nodeUID(ctx, node, events)
	if err != nil {
		c.valid = false

		return nil, err
	}

	if uid == c.nodeUID {
		c.checkedAt = start

		return b, nil
	}

	return w.readAndPlan(ctx, conn, node, c, events)
}

// writeOrRetry writes the batch. After each failed write, it reads the Node and the object again, and it returns
// the error of that read if the read fails. If the Node owns the object and the object has the spec of the
// batch, it returns the batch as written. If not, after the first failed write, it handles the events once more
// and writes at most once more. If not, after the second failed write, it returns the error of that write. It
// returns the batch that it wrote, the batch of the second pass when that writes nothing, or no batch when the
// Node is gone.
//
// A failed write can be in the object, for example when the API server stored the write but the reply was
// lost. A write of another writer with the same result can also be in the object. writeOrRetry accepts such a
// write, because a second pass, or a retry of the failed batch, applies the events again. For example, either
// one writes a forcePublish repeat once more, with a new number.
//
// After a stored write, a Node with the same name can replace the Node that owns the object. The owner check
// then rejects the write. So the batch fails: with ErrEarlierNode when the stored write is the first write, or
// with the error of the second write.
func (w *Writer) writeOrRetry(
	ctx context.Context, conn uint64, group nodeEvents, c *nodeCopy, b *batch,
) (*batch, error) {
	node, events := group.node, group.events
	err := w.write(ctx, node, c, b, group.guarded)

	for failures := 1; err != nil; failures++ {
		if ctx.Err() != nil {
			return nil, fmt.Errorf("write the NodeHealth object of node %s: %w", node, err)
		}

		if err := w.read(ctx, node, c, events); err != nil {
			return nil, err
		}

		// Known limit: when another writer changes spec after a failed write that was stored, the specs differ. Then
		// the second pass, or a retry of the batch, applies the events again. Compare each fault that the batch writes
		// or removes, in place of the whole spec, if this matters.
		if c.holds(b) {
			return b, nil
		}

		if failures == 2 {
			return nil, fmt.Errorf("write the NodeHealth object of node %s: %w", node, err)
		}

		if b, err = w.plan(conn, node, c, events); err != nil || b == nil || !b.changed() {
			return b, err
		}

		err = w.write(ctx, node, c, b, group.guarded)
	}

	return b, nil
}

// holds reports whether the Node of the copy owns the object of the copy, and the object has the spec of b.
func (c *nodeCopy) holds(b *batch) bool {
	return c.object != nil && ownedBy(c.object, c.nodeUID) && sameSpec(c.object.Spec, b.spec())
}

// sameSpec reports whether two specs hold the same values as the API server stores them. It compares their
// JSON, so it ignores the nanoseconds that metav1.MicroTime keeps in memory, and a nil list or map counts as
// an empty one. An override object that sets no flag counts as no object, as in equalOverrides. A patch keeps
// such an object of the copy, also where the spec of the batch has no object. A spec that JSON cannot encode
// counts as different, so the writer does not accept the failed write.
func sameSpec(a, b v1alpha1.NodeHealthSpec) bool {
	x, err := json.Marshal(withoutEmptyOverrides(a))
	if err != nil {
		return false
	}

	y, err := json.Marshal(withoutEmptyOverrides(b))

	return err == nil && bytes.Equal(x, y)
}

// withoutEmptyOverrides returns a copy of spec with no override object that sets no flag.
func withoutEmptyOverrides(spec v1alpha1.NodeHealthSpec) *v1alpha1.NodeHealthSpec {
	out := spec.DeepCopy()

	for _, check := range out.Checks {
		for _, device := range check.Devices {
			for i := range device.Faults {
				fault := &device.Faults[i]

				if equalOverrides(fault.QuarantineOverrides, nil) {
					fault.QuarantineOverrides = nil
				}

				if equalOverrides(fault.DrainOverrides, nil) {
					fault.DrainOverrides = nil
				}
			}
		}
	}

	return out
}

// readAndPlan reads the Node and the object, and applies the events to the object.
func (w *Writer) readAndPlan(
	ctx context.Context, conn uint64, node string, c *nodeCopy, events []*protos.HealthEvent,
) (*batch, error) {
	if err := w.read(ctx, node, c, events); err != nil {
		return nil, err
	}

	return w.plan(conn, node, c, events)
}

// plan applies the events to the copy and numbers the written faults. It returns no batch and no error when
// the Node does not exist: the events are accepted, and nothing is written.
func (w *Writer) plan(conn uint64, node string, c *nodeCopy, events []*protos.HealthEvent) (*batch, error) {
	if c.nodeUID == "" {
		return nil, nil
	}

	if c.object != nil && !ownedBy(c.object, c.nodeUID) {
		c.valid = false

		return nil, ownerError(node, c.object)
	}

	b := newBatch(node, c.object, w.forced(conn), w.now())
	for _, e := range events {
		b.apply(e)
	}

	b.number()

	return b, nil
}

// copyFor returns the copy of node, and whether this is the first batch for the node on the connection.
func (w *Writer) copyFor(conn uint64, node string) (*nodeCopy, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()

	now := w.now()

	c := w.copies[node]
	if c == nil {
		c = &nodeCopy{}
		w.copies[node] = c
	}

	c.usedAt = now

	return c, !w.connection(conn, now).seen[node]
}

// forced returns a copy of the faults that the connection already wrote because of forcePublish.
//
// Known limit: it copies the whole set for each node of each batch, under w.mu, and the set grows until the
// connection is idle for copyIdleTime. Key the set by node if one connection sets forcePublish on many nodes.
func (w *Writer) forced(conn uint64) map[string]bool {
	w.mu.Lock()
	defer w.mu.Unlock()

	return maps.Clone(w.connection(conn, w.now()).forced)
}

// done records that the connection saw the node, and the faults that it wrote because of forcePublish.
func (w *Writer) done(conn uint64, node string, forced []string) {
	w.mu.Lock()
	defer w.mu.Unlock()

	state := w.connection(conn, w.now())
	state.seen[node] = true

	for _, k := range forced {
		state.forced[k] = true
	}
}

// connection returns the state of conn. The caller holds w.mu.
func (w *Writer) connection(conn uint64, now time.Time) *connection {
	state := w.connections[conn]
	if state == nil {
		state = &connection{seen: map[string]bool{}, forced: map[string]bool{}}
		w.connections[conn] = state
	}

	state.usedAt = now

	return state
}

// sweep drops the copies and the connections that were idle for copyIdleTime, at most once a sweepInterval.
func (w *Writer) sweep() {
	w.mu.Lock()
	defer w.mu.Unlock()

	now := w.now()
	if now.Sub(w.swept) < sweepInterval {
		return
	}

	w.swept = now

	maps.DeleteFunc(w.copies, func(_ string, c *nodeCopy) bool { return now.Sub(c.usedAt) >= w.copyIdleTime })
	maps.DeleteFunc(w.connections, func(_ uint64, s *connection) bool { return now.Sub(s.usedAt) >= w.copyIdleTime })
}

// read reads the Node and the NodeHealth object of node by name. A missing Node leaves the copy not valid,
// so that the next batch reads it again.
func (w *Writer) read(ctx context.Context, node string, c *nodeCopy, events []*protos.HealthEvent) error {
	c.valid = false
	c.checkedAt = w.now()

	uid, err := w.nodeUID(ctx, node, events)
	if err != nil {
		return err
	}

	if uid == "" {
		c.nodeUID, c.object = "", nil

		return nil
	}

	object := &v1alpha1.NodeHealth{}

	switch err := w.client.Get(ctx, client.ObjectKey{Name: node}, object); {
	case apierrors.IsNotFound(err):
		object = nil
	case err != nil:
		return fmt.Errorf("read the NodeHealth object of node %s: %w", node, err)
	}

	c.nodeUID, c.object, c.readAt, c.valid = uid, object, w.now(), true

	return nil
}

// nodeUID checks every guard on each live read, including reads that decide
// whether a failed write actually landed. Unmarked reports still tolerate a missing Node.
func (w *Writer) nodeUID(ctx context.Context, node string, events []*protos.HealthEvent) (types.UID, error) {
	if len(validation.IsDNS1123Subdomain(node)) > 0 {
		return "", ErrTargetNodeUIDMismatch
	}

	meta := &metav1.PartialObjectMetadata{}
	meta.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind(nodeKind))

	err := w.client.Get(ctx, client.ObjectKey{Name: node}, meta)
	if client.IgnoreNotFound(err) != nil {
		return "", fmt.Errorf("read Node %s: %w", node, err)
	}

	for _, event := range events {
		target, guarded := event.GetMetadata()[model.MetadataTargetNodeUID]
		if guarded && (meta.UID == "" || types.UID(target) != meta.UID || meta.DeletionTimestamp != nil) {
			return "", fmt.Errorf("node %s: %w", node, ErrTargetNodeUIDMismatch)
		}
	}

	return meta.UID, nil
}

// write creates the object, or patches the spec of the copy. The patch is conditional on the UID and the
// generation of the copy. The API server changes the generation only when spec changes, so the writes of
// the consumers to status never make it fail. The UID test stops a patch with the indexes of a deleted
// object, because a new object can have the same generation.
func (w *Writer) write(ctx context.Context, node string, c *nodeCopy, b *batch, guarded bool) error {
	if c.object == nil {
		object := &v1alpha1.NodeHealth{
			ObjectMeta: metav1.ObjectMeta{
				Name: node,
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: corev1.SchemeGroupVersion.String(), Kind: nodeKind, Name: node, UID: c.nodeUID,
				}},
			},
			Spec: b.spec(),
		}

		if err := w.client.Create(ctx, object); err != nil {
			c.valid = false

			return fmt.Errorf("create: %w", err)
		}

		c.object, c.readAt = object, w.now()

		return nil
	}

	ops := []patchOp{
		{Op: opTest, Path: "/metadata/uid", Value: c.object.UID},
		{Op: opTest, Path: "/metadata/generation", Value: c.object.Generation},
	}
	if guarded {
		// Owner references can change without a generation change.
		ops = append(ops, patchOp{Op: opTest, Path: "/metadata/ownerReferences", Value: c.object.OwnerReferences})
	}

	ops = append(ops, b.ops()...)

	data, err := json.Marshal(ops)
	if err != nil {
		return fmt.Errorf("encode the patch: %w", err)
	}

	object := c.object.DeepCopy()

	if err := w.client.Patch(ctx, object, client.RawPatch(types.JSONPatchType, data)); err != nil {
		c.valid = false

		return fmt.Errorf("patch: %w", err)
	}

	c.object, c.readAt = object, w.now()

	return nil
}

// ownerError is the error for an object that does not belong to the Node. It is ErrEarlierNode when an
// earlier Node owns the object, and ErrNoNodeOwner when no Node does.
func ownerError(node string, object *v1alpha1.NodeHealth) error {
	for _, ref := range object.OwnerReferences {
		if ref.Kind == nodeKind {
			return fmt.Errorf("node %s: %w", node, ErrEarlierNode)
		}
	}

	return fmt.Errorf("node %s: %w: delete the object, because the garbage collector never deletes it", node,
		ErrNoNodeOwner)
}

// ownedBy reports whether the object belongs to the Node with UID uid.
func ownedBy(object metav1.Object, uid types.UID) bool {
	for _, ref := range object.GetOwnerReferences() {
		if ref.Kind == nodeKind && ref.UID == uid {
			return true
		}
	}

	return false
}
