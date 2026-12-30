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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"reflect"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/resourceversion"
	"k8s.io/client-go/rest"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
	crcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/store-client/api/v1alpha1"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

// resyncPeriod is how often Watch sends every node again. The resync heals a missed change, and it applies a
// changed Node label to an open fault that no rule matched. The Node informer of fault-quarantine uses the same
// period.
const resyncPeriod = 30 * time.Minute

// errNoView is the error of a write with a nil view. A nil view means that the node has no NodeHealth object,
// and the consumers never create one.
var errNoView = errors.New("the view is nil: the consumers never create a NodeHealth object")

// sections holds the JSON name of the status section of each consumer. A consumer that is not in it has no
// NodeStore of this provider.
var sections = map[datastore.Consumer]string{
	datastore.ConsumerFaultQuarantine:  "faultQuarantine",
	datastore.ConsumerNodeDrainer:      "nodeDrainer",
	datastore.ConsumerFaultRemediation: "faultRemediation",
}

// nodeStore is the NodeStore of one consumer. Watch keeps an informer cache of the NodeHealth objects with no
// managedFields. The writes go to the API server, and each write is conditional on the resourceVersion of the view.
type nodeStore struct {
	consumer datastore.Consumer // the store writes only the section of this consumer

	client client.Client // no cache: the CRD check, the live read of Recheck and the writes
	config *rest.Config  // the client configuration of the module, for the cache

	watched atomic.Bool

	mu    sync.Mutex
	cache crcache.Cache // nil until the first list is in the cache

	// written holds, by node name, the object that the last write of this store returned. View returns it while
	// the cache holds an older version of the same object.
	//
	// Known limit: an entry stays until View finds the write or a later state in the cache, or the informer reports
	// the delete. So the store can keep a second copy of each object that it wrote and that the cache still has. When
	// the reply of a write comes after the delete report, its entry stays until the next View of the node or a
	// restart. If the scale test shows that this memory matters, drop the entry in the informer handler when the
	// cache has the write.
	written sync.Map
}

// Watch checks the section of the consumer in the installed CRD. Then it starts the cache and returns after the
// first list is in the cache.
//
// Known limit: Watch checks only that the first list works. With list but without watch in the RBAC rules,
// client-go logs each failed watch and lists all objects again after a backoff of up to a minute. So the store
// sees changes late, and each new list queues every node.
func (s *nodeStore) Watch(ctx context.Context) (<-chan string, error) {
	if !s.watched.CompareAndSwap(false, true) {
		return nil, errors.New("watch the node state once for each NodeStore")
	}

	if err := CheckCRD(ctx, s.client, "status", sections[s.consumer]); err != nil {
		return nil, err
	}

	c, queue, err := s.newCache(ctx)
	if err != nil {
		return nil, err
	}

	watchCtx, stop := context.WithCancel(ctx)

	go func() {
		defer stop() // a cache that stops for any cause closes the channel

		if err := c.Start(watchCtx); err != nil {
			slog.ErrorContext(ctx, "The NodeHealth cache stopped", "error", err)
		}
	}()

	if !c.WaitForCacheSync(watchCtx) {
		stop()

		return nil, fmt.Errorf("the NodeHealth cache did not sync: %w", context.Cause(watchCtx))
	}

	s.mu.Lock()
	s.cache = c // View answers from here
	s.mu.Unlock()

	nodes := make(chan string)
	go forward(watchCtx, queue, nodes)

	return nodes, nil
}

// newCache returns a cache of the NodeHealth objects with no managedFields, and the queue that its handler fills.
// The cache keeps all of spec and status, so the cache never drops a fault, and its transform never fails a list.
func (s *nodeStore) newCache(ctx context.Context) (crcache.Cache, workqueue.TypedInterface[string], error) {
	resync := resyncPeriod

	c, err := crcache.New(s.config, crcache.Options{
		Scheme: s.client.Scheme(), Mapper: s.client.RESTMapper(), SyncPeriod: &resync,
		DefaultTransform: crcache.TransformStripManagedFields(),
	})
	if err != nil {
		return nil, nil, fmt.Errorf("create the NodeHealth cache: %w", err)
	}

	informer, err := c.GetInformer(ctx, &v1alpha1.NodeHealth{}, crcache.BlockUntilSynced(false))
	if err != nil {
		return nil, nil, fmt.Errorf("create the NodeHealth informer: %w", err)
	}

	queue := workqueue.NewTyped[string]() // no name, so the queue exports no workqueue metrics

	if _, err := informer.AddEventHandler(s.handler(queue)); err != nil {
		return nil, nil, fmt.Errorf("watch NodeHealth objects: %w", err)
	}

	return c, queue, nil
}

// forward sends the names that the handler queued until ctx ends, and then closes nodes. It is the only sender on
// nodes, so the close cannot race a send. While the consumer does not read, as on a fault-remediation replica that is
// not the leader, the queue keeps each waiting name once.
func forward(ctx context.Context, queue workqueue.TypedInterface[string], nodes chan<- string) {
	defer close(nodes)

	go func() {
		<-ctx.Done()
		queue.ShutDown()
	}()

	for {
		name, shutdown := queue.Get()
		if shutdown {
			return
		}

		select {
		case nodes <- name:
		case <-ctx.Done():
		}

		queue.Done(name)
	}
}

// handler queues the name of each object that the informer adds or deletes, and of each update that triggers. At a
// delete, it also drops the entry of the deleted object from written.
func (s *nodeStore) handler(queue workqueue.TypedInterface[string]) toolscache.ResourceEventHandler {
	add := func(obj any) {
		name, err := toolscache.DeletionHandlingMetaNamespaceKeyFunc(obj)
		if err != nil {
			slog.Warn("Skipped a NodeHealth notification that has no object name", "error", err)

			return
		}

		queue.Add(name) // the key of a cluster-scoped object is its name
	}

	return toolscache.ResourceEventHandlerFuncs{
		AddFunc: add,
		DeleteFunc: func(obj any) {
			s.forget(obj)
			add(obj)
		},
		UpdateFunc: func(oldObj, newObj any) {
			old, okOld := oldObj.(*v1alpha1.NodeHealth)
			cur, okNew := newObj.(*v1alpha1.NodeHealth)

			if !okOld || !okNew || s.triggers(old, cur) {
				add(newObj)
			}
		},
	}
}

// forget drops the entry of a deleted object from written. It keeps the entry of another object with the same name.
func (s *nodeStore) forget(obj any) {
	if tombstone, ok := obj.(toolscache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}

	gone, ok := obj.(*v1alpha1.NodeHealth)
	if !ok {
		return
	}

	if entry, ok := s.written.Load(gone.Name); ok && entry.(*v1alpha1.NodeHealth).UID == gone.UID {
		s.written.CompareAndDelete(gone.Name, entry)
	}
}

// triggers reports whether an update changes an input of the consumer of s. A resync, a new object with the same
// name and a change of spec trigger for each consumer. node-drainer also reads the section of fault-quarantine, and
// fault-remediation reads the sections of fault-quarantine and node-drainer. A write to the own section of the
// consumer, or to metadata only, does not trigger. The status subresource keeps the generation, so only a spec
// change changes it. A write that changes no value of a section does not trigger, because equality.Semantic compares
// times by value and an empty list equals no list.
func (s *nodeStore) triggers(old, cur *v1alpha1.NodeHealth) bool {
	if old.ResourceVersion == cur.ResourceVersion || old.UID != cur.UID || old.Generation != cur.Generation {
		return true
	}

	if s.consumer == datastore.ConsumerFaultQuarantine {
		return false
	}

	if !equality.Semantic.DeepEqual(old.Status.FaultQuarantine, cur.Status.FaultQuarantine) {
		return true
	}

	return s.consumer == datastore.ConsumerFaultRemediation &&
		!equality.Semantic.DeepEqual(old.Status.NodeDrainer, cur.Status.NodeDrainer)
}

// View reads the object of node from the cache. While the cache holds an older version of the object that this
// store wrote last, View returns the reply of that write. So a pass never decides on a state older than its own
// write.
func (s *nodeStore) View(ctx context.Context, node string) (*datastore.NodeView, error) {
	s.mu.Lock()
	c := s.cache
	s.mu.Unlock()

	if c == nil {
		return nil, datastore.ErrNotSynced
	}

	// View loads the reply before the cache read. A delete report during the read drops the entry, but the read can
	// still return the older version of the object.
	entry, kept := s.written.Load(node)
	obj := &v1alpha1.NodeHealth{}

	err := c.Get(ctx, client.ObjectKey{Name: node}, obj)
	if apierrors.IsNotFound(err) {
		s.written.Delete(node)

		return nil, nil
	}

	if err != nil {
		return nil, fmt.Errorf("read the NodeHealth object of node %s from the cache: %w", node, err)
	}

	if kept {
		if w := entry.(*v1alpha1.NodeHealth); w.UID == obj.UID && newer(w.ResourceVersion, obj.ResourceVersion) {
			obj = w // the cache lags a write of this store; viewOf copies each value, so the view never changes w
		} else {
			s.written.CompareAndDelete(node, entry)
		}
	}

	return viewOf(obj)
}

// newer reports whether resourceVersion a is newer than resourceVersion b. It returns false when a version is not
// a well-formed number, so View then reads the cache.
func newer(a, b string) bool {
	c, err := resourceversion.CompareResourceVersion(a, b)

	return err == nil && c > 0
}

// viewOf returns the view of obj: each fault as a health event, in the order of the object, and the three
// sections. The view shares no slice and no map with obj. A check version out of the range of a health event is
// an error for the node, because a dropped fault reads as a clear.
func viewOf(obj *v1alpha1.NodeHealth) (*datastore.NodeView, error) {
	v := &datastore.NodeView{
		Node:        obj.Name,
		NodeUID:     nodeUIDOf(obj),
		ID:          string(obj.UID),
		Version:     obj.ResourceVersion,
		Generation:  obj.Generation,
		Latest:      datastore.OrderKey(obj.Spec.Seq),
		Quarantine:  quarantineOf(obj.Status.FaultQuarantine),
		Drain:       drainOf(obj.Status.NodeDrainer),
		Remediation: remediationOf(obj.Status.FaultRemediation),
	}

	for _, check := range obj.Spec.Checks {
		if check.Version < 0 || check.Version > math.MaxUint32 {
			return nil, fmt.Errorf("NodeHealth %s: check %s has version %d, which is out of the range of a "+
				"health event version", obj.Name, check.Check, check.Version)
		}

		version := uint32(check.Version)

		for _, device := range check.Devices {
			for _, fault := range device.Faults {
				v.Faults = append(v.Faults, datastore.NodeFault{
					Order: datastore.OrderKey(fault.Seq), Event: eventOf(v, check, version, device.Entities, fault),
				})
			}
		}
	}

	return v, nil
}

// nodeUIDOf returns the UID of the Node that owns obj, or "" when no Node owns it.
func nodeUIDOf(obj *v1alpha1.NodeHealth) string {
	for _, ref := range obj.OwnerReferences {
		if ref.Kind == nodeKind {
			return string(ref.UID)
		}
	}

	return ""
}

// eventOf returns fault as the health event that the decision code of the consumers reads. The event ID is the
// UID of the object, a dash and the seq of the fault. The object keeps no message, and it holds only open faults
// of events that change the cluster.
func eventOf(
	v *datastore.NodeView, check v1alpha1.CheckEntry, version uint32, entities []v1alpha1.Entity, fault v1alpha1.Fault,
) *protos.HealthEvent {
	event := &protos.HealthEvent{
		Id:                      v.ID + "-" + strconv.FormatInt(fault.Seq, 10),
		NodeName:                v.Node,
		Agent:                   check.Agent,
		CheckName:               check.Check,
		ComponentClass:          check.ComponentClass,
		Version:                 version,
		IsFatal:                 fault.IsFatal,
		RecommendedAction:       actionOf(fault.RecommendedAction),
		CustomRecommendedAction: fault.CustomRecommendedAction,
		QuarantineOverrides:     eventOverrides(fault.QuarantineOverrides),
		DrainOverrides:          eventOverrides(fault.DrainOverrides),
		GeneratedTimestamp:      timestamppb.New(fault.GeneratedTimestamp.Time),
		ProcessingStrategy:      protos.ProcessingStrategy_EXECUTE_REMEDIATION,
	}

	// A writer of an earlier release can change the action of a fault and keep the ladder field it does not know.
	if event.RecommendedAction == protos.RecommendedAction_USE_ESCALATION_LADDER {
		event.EscalationActions = slices.Clone(fault.EscalationActions)
	}

	if fault.ErrorCode != "" {
		event.ErrorCode = []string{fault.ErrorCode}
	}

	for _, entity := range entities {
		event.EntitiesImpacted = append(event.EntitiesImpacted,
			&protos.Entity{EntityType: entity.Type, EntityValue: entity.Value})
	}

	// A nil map keeps a custom rule that tests event.metadata for null working as with a database.
	if len(fault.Attributes) > 0 {
		event.Metadata = maps.Clone(fault.Attributes)
	}

	return event
}

// actionOf returns the recommended action of a stored name. The writer stores the name of the action, or a
// decimal number for an action that it does not know. An empty name is NONE. A name that this build does not know
// is UNKNOWN, so the fault stays in the view.
func actionOf(name string) protos.RecommendedAction {
	if name == "" {
		return protos.RecommendedAction_NONE
	}

	if value, ok := protos.RecommendedAction_value[name]; ok {
		return protos.RecommendedAction(value)
	}

	if value, err := strconv.ParseInt(name, 10, 32); err == nil {
		return protos.RecommendedAction(value)
	}

	slog.Warn("A NodeHealth fault has a recommended action that this build does not know; it reads as UNKNOWN",
		"action", name)

	return protos.RecommendedAction_UNKNOWN
}

// eventOverrides returns the overrides of a fault as event overrides. Overrides that set no flag are nil, as in
// an event that has none.
func eventOverrides(o *v1alpha1.BehaviourOverrides) *protos.BehaviourOverrides {
	if o == nil || (!o.Force && !o.Skip) {
		return nil
	}

	return &protos.BehaviourOverrides{Force: o.Force, Skip: o.Skip}
}

// quarantineOf returns the section of fault-quarantine, or nil when the object has none.
func quarantineOf(s *v1alpha1.FaultQuarantineStatus) *datastore.QuarantineStatus {
	if s == nil {
		return nil
	}

	return &datastore.QuarantineStatus{
		Session:         s.Session,
		State:           datastore.QuarantineState(s.State),
		ReportAgainUpTo: datastore.OrderKey(s.ReportAgainUpTo),
		EndedUpTo:       datastore.OrderKey(s.EndedUpTo),
	}
}

// drainOf returns the section of node-drainer, or nil when the object has none.
func drainOf(s *v1alpha1.NodeDrainerStatus) *datastore.DrainStatus {
	if s == nil {
		return nil
	}

	d := &datastore.DrainStatus{
		Session:         s.Session,
		Method:          s.Method,
		RuleSet:         s.RuleSet,
		ReportAgainUpTo: datastore.OrderKey(s.ReportAgainUpTo),
		Skipped:         orderKeys(s.Skipped),
		Stopped:         orderKeys(s.Stopped),
	}

	for _, r := range s.Drains {
		var finished time.Time
		if r.FinishedAt != nil {
			finished = r.FinishedAt.Time
		}

		d.Drains = append(d.Drains, datastore.DrainRecord{
			Scope:      entityOf(r.Scope),
			State:      datastore.RecordState(r.State),
			Faults:     orderKeys(r.Faults),
			StartedAt:  r.StartedAt.Time,
			FinishedAt: finished,
			Request:    r.Request,
			Force:      r.Force,
			DryRun:     r.DryRun,
		})
	}

	return d
}

// remediationOf returns the section of fault-remediation, or nil when the object has none.
func remediationOf(s *v1alpha1.FaultRemediationStatus) *datastore.RemediationStatus {
	if s == nil {
		return nil
	}

	r := &datastore.RemediationStatus{
		Session:         s.Session,
		ReportAgainUpTo: datastore.OrderKey(s.ReportAgainUpTo),
		Stopped:         orderKeys(s.Stopped),
	}

	for _, rec := range s.Remediations {
		r.Remediations = append(r.Remediations, datastore.RemediationRecord{
			Target:            entityOf(rec.Target),
			Action:            rec.Action,
			RuleSet:           rec.RuleSet,
			Fault:             datastore.OrderKey(rec.Fault),
			Started:           datastore.OrderKey(rec.StartedSeq),
			State:             datastore.RecordState(rec.State),
			Request:           rec.Request,
			DryRun:            rec.DryRun,
			Escalated:         rec.Escalated,
			Finished:          datastore.OrderKey(rec.FinishedSeq),
			RequestNotCreated: rec.RequestNotCreated,
		})
	}

	if s.EscalationsSession != s.Session {
		return r // an older writer started a new session and left the escalations of an earlier one
	}

	for _, e := range s.Escalations {
		r.Escalations = append(r.Escalations, datastore.Escalation{
			FaultKey: e.FaultKey, Ladder: slices.Clone(e.Ladder), Tier: int(e.Tier), Request: e.Request, Ended: e.Ended,
			DryRun: e.DryRun,
		})
	}

	return r
}

// entityOf returns a copy of e, or nil for nil.
func entityOf(e *v1alpha1.Entity) *datastore.Entity {
	if e == nil {
		return nil
	}

	return &datastore.Entity{EntityType: e.Type, EntityValue: e.Value}
}

// orderKeys returns the seq numbers as order keys, or nil when there are none.
func orderKeys(seqs []int64) []datastore.OrderKey {
	var keys []datastore.OrderKey

	for _, seq := range seqs {
		keys = append(keys, datastore.OrderKey(seq))
	}

	return keys
}

// Recheck reads the object of v.Node from the API server. It returns ErrViewChanged when the object is gone, or has
// another UID or another metadata.generation than v.
func (s *nodeStore) Recheck(ctx context.Context, v *datastore.NodeView) error {
	if v == nil {
		return errNoView
	}

	obj := &v1alpha1.NodeHealth{}

	err := s.client.Get(ctx, client.ObjectKey{Name: v.Node}, obj)
	if apierrors.IsNotFound(err) {
		return fmt.Errorf("%w: NodeHealth %s is gone", datastore.ErrViewChanged, v.Node)
	}

	if err != nil {
		return fmt.Errorf("read NodeHealth %s from the API server: %w", v.Node, err)
	}

	if string(obj.UID) != v.ID || obj.Generation != v.Generation {
		return fmt.Errorf("%w: NodeHealth %s has UID %s and generation %d, and the view has %s and %d",
			datastore.ErrViewChanged, v.Node, obj.UID, obj.Generation, v.ID, v.Generation)
	}

	return nil
}

// own returns an error when owner is not the consumer of the store. RBAC lets each consumer patch every section, so
// only the store keeps each module in its own section (ADR-067, "Own sections"). A wrong call is a bug, so the error
// is plain.
func (s *nodeStore) own(owner datastore.Consumer) error {
	if s.consumer != owner {
		return fmt.Errorf("the NodeStore of %s cannot write the section of %s", s.consumer, owner)
	}

	return nil
}

// RecordQuarantine writes the next session number and Quarantined, or WouldQuarantine for q.DryRun. It keeps the
// report-again request.
func (s *nodeStore) RecordQuarantine(ctx context.Context, v *datastore.NodeView, q datastore.Quarantine) error {
	if err := s.own(datastore.ConsumerFaultQuarantine); err != nil {
		return err
	}

	if v == nil {
		return errNoView
	}

	next := sectionOf(v.Quarantine)
	next.Session++
	next.State = v1alpha1.QuarantineStateQuarantined

	if q.DryRun {
		next.State = v1alpha1.QuarantineStateWouldQuarantine
	}

	return s.writeQuarantine(ctx, v, next)
}

// RecordRelease writes Released for the session. A cancel writes Cancelled and raises the report-again request to
// v.Latest. A cancel when no session holds the node takes the next session number. So the end state of the earlier
// session stays for the other consumers. Both raise endedUpTo to v.Latest.
func (s *nodeStore) RecordRelease(ctx context.Context, v *datastore.NodeView, r datastore.Release) error {
	if err := s.own(datastore.ConsumerFaultQuarantine); err != nil {
		return err
	}

	if v == nil {
		return errNoView
	}

	next := sectionOf(v.Quarantine)
	next.State = v1alpha1.QuarantineStateReleased
	next.EndedUpTo = max(next.EndedUpTo, int64(v.Latest))

	if r.Cancelled {
		if !v.Quarantine.Holds() {
			next.Session++
		}

		next.State = v1alpha1.QuarantineStateCancelled
		next.ReportAgainUpTo = max(next.ReportAgainUpTo, int64(v.Latest))
	}

	return s.writeQuarantine(ctx, v, next)
}

// RequestReportAgain raises the report-again request to upTo. It refuses upTo above v.Latest, because the CRD
// refuses a request above spec.seq. It writes nothing when the request is already at upTo or above.
func (s *nodeStore) RequestReportAgain(ctx context.Context, v *datastore.NodeView, upTo datastore.OrderKey) error {
	if err := s.own(datastore.ConsumerFaultQuarantine); err != nil {
		return err
	}

	if v == nil {
		return errNoView
	}

	if err := checkReportAgain(v, upTo); err != nil {
		return err
	}

	next := sectionOf(v.Quarantine)
	if int64(upTo) <= next.ReportAgainUpTo {
		return nil
	}

	next.ReportAgainUpTo = int64(upTo)

	return s.writeQuarantine(ctx, v, next)
}

// sectionOf returns the stored form of the section of fault-quarantine, or a zero section for nil.
func sectionOf(q *datastore.QuarantineStatus) v1alpha1.FaultQuarantineStatus {
	if q == nil {
		return v1alpha1.FaultQuarantineStatus{}
	}

	return v1alpha1.FaultQuarantineStatus{
		Session: q.Session, State: v1alpha1.QuarantineState(q.State), ReportAgainUpTo: int64(q.ReportAgainUpTo),
		EndedUpTo: int64(q.EndedUpTo),
	}
}

// writeQuarantine writes the section of fault-quarantine and sets the section of v.
func (s *nodeStore) writeQuarantine(
	ctx context.Context, v *datastore.NodeView, next v1alpha1.FaultQuarantineStatus,
) error {
	obj, err := s.writeSection(ctx, v, &next)
	if err != nil {
		return err
	}

	v.Quarantine = quarantineOf(obj.Status.FaultQuarantine)

	return nil
}

// RecordDrain writes the whole section of node-drainer (ADR-067, "Decisions for each fault"). It keeps in the faults
// of each record, in skipped and in stopped only the order keys of the open faults of v.
func (s *nodeStore) RecordDrain(ctx context.Context, v *datastore.NodeView, d datastore.DrainStatus) error {
	if err := s.own(datastore.ConsumerNodeDrainer); err != nil {
		return err
	}

	if v == nil {
		return errNoView
	}

	if err := checkReportAgain(v, d.ReportAgainUpTo); err != nil {
		return err
	}

	obj, err := s.writeSection(ctx, v, drainSection(d, openOrders(v)))
	if err != nil {
		return err
	}

	v.Drain = drainOf(obj.Status.NodeDrainer)

	return nil
}

// RecordRemediation writes the whole section of fault-remediation. It keeps in stopped only the order keys of the
// open faults of v, and it keeps each record whole.
func (s *nodeStore) RecordRemediation(ctx context.Context, v *datastore.NodeView, r datastore.RemediationStatus) error {
	if err := s.own(datastore.ConsumerFaultRemediation); err != nil {
		return err
	}

	if v == nil {
		return errNoView
	}

	if err := checkReportAgain(v, r.ReportAgainUpTo); err != nil {
		return err
	}

	obj, err := s.writeSection(ctx, v, remediationSection(r, openOrders(v)))
	if err != nil {
		return err
	}

	v.Remediation = remediationOf(obj.Status.FaultRemediation)

	return nil
}

// checkReportAgain refuses a report-again request above v.Latest, because the CRD refuses a request above spec.seq.
func checkReportAgain(v *datastore.NodeView, upTo datastore.OrderKey) error {
	if upTo > v.Latest {
		return fmt.Errorf("the report-again request %d for node %s is above the Latest %d of the view",
			upTo, v.Node, v.Latest)
	}

	return nil
}

// drainSection returns the stored form of d. It keeps in the faults of each record, in skipped and in stopped only
// the order keys that open holds, in their order.
func drainSection(d datastore.DrainStatus, open map[datastore.OrderKey]bool) *v1alpha1.NodeDrainerStatus {
	section := &v1alpha1.NodeDrainerStatus{
		Session: d.Session, Method: d.Method, RuleSet: d.RuleSet, ReportAgainUpTo: int64(d.ReportAgainUpTo),
		Skipped: openSeqs(d.Skipped, open), Stopped: openSeqs(d.Stopped, open),
	}

	for _, r := range d.Drains {
		rec := v1alpha1.DrainRecord{
			Scope: crdEntity(r.Scope), State: v1alpha1.RecordState(r.State), Faults: openSeqs(r.Faults, open),
			StartedAt: metav1.NewMicroTime(r.StartedAt), Request: r.Request, Force: r.Force, DryRun: r.DryRun,
		}

		if !r.FinishedAt.IsZero() {
			finished := metav1.NewMicroTime(r.FinishedAt)
			rec.FinishedAt = &finished
		}

		section.Drains = append(section.Drains, rec)
	}

	return section
}

// remediationSection returns the stored form of r. It keeps in stopped only the order keys that open holds, in their
// order. It keeps the fault of each record, also when the fault is not open. It marks the escalations with the session
// of r.
func remediationSection(
	r datastore.RemediationStatus, open map[datastore.OrderKey]bool,
) *v1alpha1.FaultRemediationStatus {
	section := &v1alpha1.FaultRemediationStatus{
		Session: r.Session, ReportAgainUpTo: int64(r.ReportAgainUpTo), Stopped: openSeqs(r.Stopped, open),
	}

	for _, rec := range r.Remediations {
		section.Remediations = append(section.Remediations, v1alpha1.RemediationRecord{
			Target: crdEntity(rec.Target), Action: rec.Action, RuleSet: rec.RuleSet, Fault: int64(rec.Fault),
			StartedSeq: int64(rec.Started), State: v1alpha1.RecordState(rec.State), Request: rec.Request,
			DryRun: rec.DryRun, Escalated: rec.Escalated, FinishedSeq: int64(rec.Finished),
			RequestNotCreated: rec.RequestNotCreated,
		})
	}

	for _, e := range r.Escalations {
		section.Escalations = append(section.Escalations, v1alpha1.Escalation{
			FaultKey: e.FaultKey, Ladder: slices.Clone(e.Ladder), Tier: int64(e.Tier), Request: e.Request, Ended: e.Ended,
			DryRun: e.DryRun,
		})
	}

	if len(section.Escalations) > 0 {
		section.EscalationsSession = r.Session
	}

	return section
}

// openOrders returns the order keys of the open faults of v.
func openOrders(v *datastore.NodeView) map[datastore.OrderKey]bool {
	open := make(map[datastore.OrderKey]bool, len(v.Faults))

	for _, f := range v.Faults {
		open[f.Order] = true
	}

	return open
}

// openSeqs returns the keys that open holds, in their order, as seq numbers. It returns nil when open holds none of
// them, so the write removes the list.
func openSeqs(keys []datastore.OrderKey, open map[datastore.OrderKey]bool) []int64 {
	var seqs []int64

	for _, key := range keys {
		if open[key] {
			seqs = append(seqs, int64(key))
		}
	}

	return seqs
}

// crdEntity returns e in its stored form, or nil for nil.
func crdEntity(e *datastore.Entity) *v1alpha1.Entity {
	if e == nil {
		return nil
	}

	return &v1alpha1.Entity{Type: e.EntityType, Value: e.EntityValue}
}

// writeSection writes the section of the consumer of s with a JSON merge patch on the status subresource. The patch
// sets metadata.resourceVersion to the version of the view, so it fails when anything wrote the object after the
// view. A successful write sets v.Version and keeps the reply for View.
//
// The patch holds each field of the section that this build knows and that the JSON encoding keeps. For an omitted
// list, map, string or pointer field, it holds null, so the patch removes the emptied value. Any other omitted field,
// such as a number, is not in the patch and keeps its stored value. The other sections and the section fields of a
// newer release stay. The section itself is never null, because the CRD refuses the removal of a section.
//
// Known limit: a list replaces the stored list, so a field of a newer release inside a record does not stay. So a new
// record field must read its zero value as the behaviour of today. To keep such fields, patch each record with its
// own JSON Patch operation. A section field of a newer release also stays when an older writer resets the section
// for a new session. So a new field that holds a value for each session needs its own session number.
func (s *nodeStore) writeSection(
	ctx context.Context, v *datastore.NodeView, section any,
) (*v1alpha1.NodeHealth, error) {
	fields, err := knownFields(section)
	if err != nil {
		return nil, fmt.Errorf("build the %s patch of NodeHealth %s: %w", s.consumer, v.Node, err)
	}

	patch, err := json.Marshal(map[string]any{
		"metadata": map[string]any{"resourceVersion": v.Version},
		"status":   map[string]any{sections[s.consumer]: fields},
	})
	if err != nil {
		return nil, fmt.Errorf("encode the %s patch of NodeHealth %s: %w", s.consumer, v.Node, err)
	}

	obj := &v1alpha1.NodeHealth{ObjectMeta: metav1.ObjectMeta{Name: v.Node}}

	if err := s.client.Status().Patch(ctx, obj, client.RawPatch(types.MergePatchType, patch)); err != nil {
		if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("%w: NodeHealth %s: %w", datastore.ErrViewChanged, v.Node, err)
		}

		return nil, fmt.Errorf("write the %s section of NodeHealth %s: %w", s.consumer, v.Node, err)
	}

	obj.SetManagedFields(nil)
	s.written.Store(v.Node, obj)

	v.Version = obj.ResourceVersion

	return obj, nil
}

// knownFields returns section, a pointer to a section type, as JSON fields. It adds null for each list, map, string
// or pointer field of the type that the JSON omits. Any other omitted field, such as a number, gets no null. So a
// stored endedUpTo of 0 stays, because the CRD refuses its removal. json.RawMessage keeps each seq exact, because a
// decode into the type any makes each number a float64.
func knownFields(section any) (map[string]json.RawMessage, error) {
	data, err := json.Marshal(section)
	if err != nil {
		return nil, fmt.Errorf("encode the section: %w", err)
	}

	fields := map[string]json.RawMessage{}
	if err := json.Unmarshal(data, &fields); err != nil {
		return nil, fmt.Errorf("split the section into fields: %w", err)
	}

	t := derefType(reflect.TypeOf(section))
	for i := range t.NumField() {
		name, kind := jsonName(t.Field(i)), t.Field(i).Type.Kind()
		emptied := kind == reflect.Slice || kind == reflect.Map || kind == reflect.String || kind == reflect.Pointer

		if _, ok := fields[name]; name != "" && emptied && !ok {
			fields[name] = json.RawMessage("null")
		}
	}

	return fields, nil
}
