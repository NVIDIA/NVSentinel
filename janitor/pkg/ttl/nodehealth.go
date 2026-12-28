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

package ttl

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	crmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	annotationutil "github.com/nvidia/nvsentinel/commons/pkg/annotation"
	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	fqcommon "github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	frannotation "github.com/nvidia/nvsentinel/fault-remediation/pkg/annotation"
	nhv1alpha1 "github.com/nvidia/nvsentinel/store-client/api/v1alpha1"
)

// nodeHealthKind is the kind label of janitor_ttl_deletions_total for a NodeHealth object.
const nodeHealthKind = "NodeHealth"

// remediationLabelValues are the state label values that fault-remediation sets, and removes when a session ends.
var remediationLabelValues = []statemanager.NVSentinelStateLabelValue{
	statemanager.RemediatingLabelValue, statemanager.RemediationSucceededLabelValue,
	statemanager.RemediationFailedLabelValue, statemanager.RemediationStoppedLabelValue,
}

// minIdleTime is the shortest idle time that SetupNodeHealth accepts. fault-quarantine updates the Node from the view
// in its cache before it records a quarantine. With a shorter idle time, a normal lag of that view can outlast the idle
// time, and the object can go before the record.
const minIdleTime = time.Minute

// endedStates are the states of the section of fault-quarantine in which no quarantine session holds the node: no
// session yet, a release and a cancel. Any other state holds the object, also a state that a later release adds.
var endedStates = []nhv1alpha1.QuarantineState{
	"", nhv1alpha1.QuarantineStateReleased, nhv1alpha1.QuarantineStateCancelled,
}

var (
	openFaultsDesc = prometheus.NewDesc("nvsentinel_nodehealth_open_faults",
		"Open faults in the NodeHealth objects of Kubernetes mode, for each agent and check.",
		[]string{"agent", "check_name"}, nil)
	oldestOpenFaultDesc = prometheus.NewDesc("nvsentinel_nodehealth_open_fault_oldest_age_seconds",
		"Seconds since the last written health event of the oldest open fault, for each agent and check. "+
			"No monitor reports a stale fault again, so its age grows.",
		[]string{"agent", "check_name"}, nil)
)

// SetupNodeHealth registers the controller that deletes idle NodeHealth objects (ADR-067, "Idle objects") and the
// collector of the open-fault metrics (ADR-067, "Stale faults and objects"). idle must be at least minIdleTime.
func SetupNodeHealth(mgr ctrl.Manager, idle time.Duration, onDeleted func(kind string)) error {
	if idle < minIdleTime {
		return fmt.Errorf("the idle time of NodeHealth objects must be at least %s, got %s", minIdleTime, idle)
	}

	return setupNodeHealth(mgr, idle, onDeleted)
}

// setupNodeHealth is SetupNodeHealth with no lower bound on idle, so that the manager test can use a short idle time.
func setupNodeHealth(mgr ctrl.Manager, idle time.Duration, onDeleted func(kind string)) error {
	r := &nodeHealthReconciler{
		Client: mgr.GetClient(), live: mgr.GetAPIReader(), idle: idle, clock: clock.RealClock{},
		onDeleted: onDeleted, seen: map[string]seenVersion{},
	}

	// One worker, because seen has no lock.
	err := ctrl.NewControllerManagedBy(mgr).Named("nodehealth-ttl").For(&nhv1alpha1.NodeHealth{}).
		WithOptions(controller.Options{MaxConcurrentReconciles: 1}).Complete(r)
	if err != nil {
		return fmt.Errorf("build the nodehealth-ttl controller: %w", err)
	}

	if err := crmetrics.Registry.Register(openFaultCollector{reader: mgr.GetCache()}); err != nil {
		return fmt.Errorf("register the open-fault metrics: %w", err)
	}

	return nil
}

// seenVersion is a version of an object and the time when the controller first saw it.
type seenVersion struct {
	uid   types.UID
	rv    string
	since time.Time
}

// nodeHealthReconciler deletes a NodeHealth object that holds nothing after the object stays unchanged for idle. The
// idle time is in memory, so it costs no write, and a restart only delays a delete. It never creates or writes an
// object.
type nodeHealthReconciler struct {
	client.Client               // cached reads of NodeHealth objects, and the delete
	live          client.Reader // reads of the object and of its Node from the API server
	idle          time.Duration
	clock         Clock
	onDeleted     func(kind string)
	seen          map[string]seenVersion
}

func (r *nodeHealthReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	cached := &nhv1alpha1.NodeHealth{}
	if err := r.Get(ctx, req.NamespacedName, cached); err != nil {
		if apierrors.IsNotFound(err) {
			delete(r.seen, req.Name)
		}

		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	since := r.since(cached)

	// Only a write clears a hold of the object, and the write reconciles the object again.
	if cached.DeletionTimestamp != nil || holds(cached) {
		return ctrl.Result{}, nil
	}

	if wait := since.Add(r.idle).Sub(r.clock.Now()); wait > 0 {
		return ctrl.Result{RequeueAfter: wait}, nil
	}

	return r.deleteIfIdle(ctx, cached)
}

// since returns when the controller first saw the current version of the object. A new UID or resourceVersion starts
// the idle time again.
func (r *nodeHealthReconciler) since(nh *nhv1alpha1.NodeHealth) time.Time {
	s, ok := r.seen[nh.Name]
	if !ok || s.uid != nh.UID || s.rv != nh.ResourceVersion {
		s = seenVersion{uid: nh.UID, rv: nh.ResourceVersion, since: r.clock.Now()}
		r.seen[nh.Name] = s
	}

	return s.since
}

// deleteIfIdle deletes the cached version after a live read of the object and of its Node finds no hold
// (ADR-067, "A conditional delete"). The delete is conditional on the UID and resourceVersion of the version that
// stayed unchanged for the idle time. If a connector or a consumer wrote the object in between, the delete fails.
//
// fault-quarantine reads the object again right before the Node update of a quarantine, and its pass ends within 30
// seconds. The idle time is at least one minute, so the delete cannot come between that update and its record.
//
// Known limit: if etcd stalls, the API server can apply that update after the pass ends. If it applies the update more
// than the idle time after the read, the delete can come first. The node then stays quarantined with no object until
// an operator releases it, which fails closed.
func (r *nodeHealthReconciler) deleteIfIdle(ctx context.Context, cached *nhv1alpha1.NodeHealth) (ctrl.Result, error) {
	idle, err := r.liveIsIdle(ctx, cached)
	if err != nil || !idle {
		return ctrl.Result{}, err
	}

	held, err := r.nodeHolds(ctx, cached.Name, cached.Status.FaultRemediation != nil)
	if err != nil {
		return ctrl.Result{}, err
	}

	if held {
		// Known limit: no Node watch, so a hold that only the Node has is checked again after each idle time.
		return ctrl.Result{RequeueAfter: r.idle}, nil
	}

	uid, rv := cached.UID, cached.ResourceVersion

	err = r.Delete(ctx, cached, client.Preconditions{UID: &uid, ResourceVersion: &rv})
	if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
		return ctrl.Result{}, nil // a writer changed or deleted the object, and its event reconciles it again
	}

	if err != nil {
		return ctrl.Result{}, fmt.Errorf("delete the idle NodeHealth object %s: %w", cached.Name, err)
	}

	delete(r.seen, cached.Name)
	r.onDeleted(nodeHealthKind)
	slog.InfoContext(ctx, "Deleted an idle NodeHealth object", "node", cached.Name, "uid", uid,
		"idleTime", r.idle)

	return ctrl.Result{}, nil
}

// liveIsIdle reads the object from the API server. It reports true when the stored object is the cached version and
// holds nothing. It decodes spec and status strictly. A field that this build does not know, which a newer release
// wrote, keeps the object. Thus an older TTL controller never deletes the records of a newer release.
func (r *nodeHealthReconciler) liveIsIdle(ctx context.Context, cached *nhv1alpha1.NodeHealth) (bool, error) {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(nhv1alpha1.GroupVersion.WithKind("NodeHealth"))

	if err := r.live.Get(ctx, client.ObjectKeyFromObject(cached), u); err != nil {
		if apierrors.IsNotFound(err) {
			delete(r.seen, cached.Name)
		}

		return false, client.IgnoreNotFound(err)
	}

	if u.GetUID() != cached.UID || u.GetResourceVersion() != cached.ResourceVersion {
		return false, nil // a newer version, whose watch event starts its idle time
	}

	live, err := decodeLive(u)
	if err != nil {
		slog.WarnContext(ctx, "The NodeHealth object stays, because this build cannot read all its fields",
			"node", cached.Name, "error", err)

		return false, nil
	}

	return !holds(live), nil
}

// decodeLive decodes spec and status of the object strictly: a field that this build does not know is an error.
// Metadata is not decoded, so a newer API server cannot make every object stay.
func decodeLive(u *unstructured.Unstructured) (*nhv1alpha1.NodeHealth, error) {
	live := &nhv1alpha1.NodeHealth{}
	parts := map[string]any{"spec": u.Object["spec"], "status": u.Object["status"]}

	return live, runtime.DefaultUnstructuredConverter.FromUnstructuredWithValidation(parts, live, true)
}

// holds reports whether the object holds work (ADR-067, "A check before the delete"). Work is an open fault, a
// quarantine session that holds the node, or a record or a decision of node-drainer or fault-remediation. When one of
// these two modules ends a session, it first removes its custom drains, Node labels and Node annotation. Then it leaves
// only its session and its report-again request in its section. fault-remediation also leaves the session of its
// escalations: the write that removes the escalations keeps that number, which counts only with escalations. Any other
// field holds the object, also a field that a later release adds. fault-remediation can set a state label with no
// record, so nodeHolds checks that label.
func holds(nh *nhv1alpha1.NodeHealth) bool {
	fq, nd, fr := nh.Status.FaultQuarantine, nh.Status.NodeDrainer, nh.Status.FaultRemediation

	return len(nh.Spec.Checks) > 0 ||
		(fq != nil && !slices.Contains(endedStates, fq.State)) ||
		(nd != nil && !equality.Semantic.DeepEqual(*nd,
			nhv1alpha1.NodeDrainerStatus{Session: nd.Session, ReportAgainUpTo: nd.ReportAgainUpTo})) ||
		(fr != nil && !equality.Semantic.DeepEqual(*fr,
			nhv1alpha1.FaultRemediationStatus{
				Session: fr.Session, ReportAgainUpTo: fr.ReportAgainUpTo, EscalationsSession: fr.EscalationsSession,
			}))
}

// nodeHolds reads the metadata of the Node from the API server. The Node holds the object while it has the quarantine
// annotation of fault-quarantine, or an equivalence group in the remediation annotation of fault-remediation. A
// remediation annotation that does not parse holds the object. A Node that does not exist holds nothing: the garbage
// collector deletes the object with its Node.
//
// A state label value of fault-remediation also holds an object that has the section of fault-remediation. For
// example, fault-remediation sets remediation-failed with no record for a fault whose action has no configuration. It
// removes the value in a pass that reads the ended session from that section, so the object must stay until then.
// Without the section, no pass removes the value, so the value holds nothing.
func (r *nodeHealthReconciler) nodeHolds(ctx context.Context, name string, remediationSection bool) (bool, error) {
	node := &metav1.PartialObjectMetadata{}
	node.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Node"))

	if err := r.live.Get(ctx, client.ObjectKey{Name: name}, node); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}

		return false, fmt.Errorf("read Node %s: %w", name, err)
	}

	if !annotationutil.IsEmptyValue(node.Annotations[fqcommon.QuarantineHealthEventAnnotationKey]) {
		return true, nil
	}

	if remediationSection && slices.Contains(remediationLabelValues,
		statemanager.NVSentinelStateLabelValue(node.Labels[statemanager.NVSentinelStateLabelKey])) {
		return true, nil
	}

	value := node.Annotations[frannotation.AnnotationKey]
	if annotationutil.IsEmptyValue(value) {
		return false, nil
	}

	var state frannotation.RemediationStateAnnotation
	if err := json.Unmarshal([]byte(value), &state); err != nil {
		slog.WarnContext(ctx, "The remediation annotation of the Node does not parse, so its NodeHealth object stays",
			"node", name, "error", err)

		return true, nil
	}

	return len(state.EquivalenceGroups) > 0, nil
}

// openFaultCollector computes the open-fault metrics at each scrape from the NodeHealth objects in the cache, with no
// API call. Each replica exports them; the chart runs one pod with the Recreate strategy.
type openFaultCollector struct {
	reader client.Reader
}

func (c openFaultCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- openFaultsDesc

	ch <- oldestOpenFaultDesc
}

// Collect emits the two metrics for each agent and check with an open fault. A check with no open fault gets no
// series, so no stale series stays after its last fault clears.
func (c openFaultCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var list nhv1alpha1.NodeHealthList
	if err := c.reader.List(ctx, &list, client.UnsafeDisableDeepCopy); err != nil {
		slog.Warn("Failed to list the NodeHealth objects for the open-fault metrics", "error", err)

		return
	}

	for k, s := range openFaultStats(list.Items, time.Now()) {
		ch <- prometheus.MustNewConstMetric(openFaultsDesc, prometheus.GaugeValue, float64(s.count), k.agent, k.check)

		ch <- prometheus.MustNewConstMetric(oldestOpenFaultDesc, prometheus.GaugeValue, s.oldestAge, k.agent, k.check)
	}
}

type checkKey struct{ agent, check string }

type faultStats struct {
	count     int
	oldest    time.Time
	oldestAge float64
}

// openFaultStats counts the open faults for each agent and check, and the age in seconds of the oldest
// generatedTimestamp at now. A monitor clock that runs ahead gives a negative age, so the age is at least 0.
func openFaultStats(items []nhv1alpha1.NodeHealth, now time.Time) map[checkKey]faultStats {
	stats := map[checkKey]faultStats{}

	for i := range items {
		for _, entry := range items[i].Spec.Checks {
			k := checkKey{entry.Agent, entry.Check}
			s := stats[k]

			for _, device := range entry.Devices {
				for _, fault := range device.Faults {
					if t := fault.GeneratedTimestamp.Time; s.count == 0 || t.Before(s.oldest) {
						s.oldest = t
					}

					s.count++
				}
			}

			s.oldestAge = max(0, now.Sub(s.oldest).Seconds())
			stats[k] = s
		}
	}

	return stats
}
