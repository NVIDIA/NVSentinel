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

// Package kubernetes is the kubernetes datastore provider of ADR-067. It keeps the open faults of each node in
// the spec of one NodeHealth object. The platform connector writes them with Writer.ApplyHealthEvents. The
// consumers keep their records in the status of the object. The provider keeps no history of health events, so
// its HealthEventStore methods return ErrNoEventHistory.
package kubernetes

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"strings"

	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/nvidia/nvsentinel/store-client/api/v1alpha1"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

// CRDName is the name of the NodeHealth CRD.
const CRDName = "nodehealths.healthevents.dgxc.nvidia.com"

// ErrNoEventHistory is the error of each HealthEventStore method: the provider keeps the open faults of
// each node, not the health events.
var ErrNoEventHistory = errors.New("the kubernetes datastore keeps no history of health events")

func init() {
	slog.Info("Registering Kubernetes datastore provider")
	datastore.RegisterProvider(datastore.ProviderKubernetes, NewKubernetesDataStore)
}

// NewKubernetesDataStore returns the kubernetes datastore. It uses cfg.RESTConfig, the Kubernetes client
// configuration of the module. So the module sets the kubeconfig, the QPS, the burst and the audit log in one
// place. It fails when cfg.RESTConfig is nil.
func NewKubernetesDataStore(_ context.Context, cfg datastore.DataStoreConfig) (datastore.DataStore, error) {
	if cfg.RESTConfig == nil {
		return nil, errors.New("the kubernetes datastore needs DataStoreConfig.RESTConfig, " +
			"the Kubernetes client configuration of the module")
	}

	c, err := newClient(cfg.RESTConfig, nodeHealthMapper())
	if err != nil {
		return nil, err
	}

	return &DataStore{client: c, config: cfg.RESTConfig}, nil
}

// NewClient returns a Kubernetes client for NodeHealth objects, Nodes and the NodeHealth CRD. It has no
// cache, so each read goes to the API server.
func NewClient(cfg *rest.Config) (client.Client, error) {
	return newClient(cfg, nil)
}

// nodeHealthMapper maps NodeHealth and its CRD, the only kinds of the datastore and its NodeStore. So their calls
// need no API discovery, which ignores the context of the call.
func nodeHealthMapper() meta.RESTMapper {
	m := meta.NewDefaultRESTMapper(nil)
	m.Add(v1alpha1.GroupVersion.WithKind("NodeHealth"), meta.RESTScopeRoot)
	m.Add(apiextensionsv1.SchemeGroupVersion.WithKind("CustomResourceDefinition"), meta.RESTScopeRoot)

	return m
}

// newClient returns the client of NewClient. A nil mapper finds each kind through API discovery at its first use.
func newClient(cfg *rest.Config, mapper meta.RESTMapper) (client.Client, error) {
	scheme := runtime.NewScheme()

	for _, add := range []func(*runtime.Scheme) error{
		clientgoscheme.AddToScheme, v1alpha1.AddToScheme, apiextensionsv1.AddToScheme,
	} {
		if err := add(scheme); err != nil {
			return nil, fmt.Errorf("build the client scheme: %w", err)
		}
	}

	c, err := client.New(cfg, client.Options{Scheme: scheme, Mapper: mapper})
	if err != nil {
		return nil, fmt.Errorf("create the Kubernetes client: %w", err)
	}

	return c, nil
}

// DataStore is the kubernetes datastore.
type DataStore struct {
	client client.Client
	config *rest.Config
}

var _ datastore.DataStore = (*DataStore)(nil)

// HealthEventStore returns a store whose methods return ErrNoEventHistory. No module calls it in this mode.
// The consumers use NodeStore. The modules that read the event history do not run in this mode.
func (d *DataStore) HealthEventStore() datastore.HealthEventStore {
	return healthEventStore{}
}

// NodeStore returns a new NodeStore of the consumer. For an unknown consumer, it returns a store whose methods return
// ErrNodeStoreUnsupported.
func (d *DataStore) NodeStore(consumer datastore.Consumer) datastore.NodeStore {
	if _, ok := sections[consumer]; !ok {
		return datastore.UnsupportedNodeStore{}
	}

	return &nodeStore{consumer: consumer, client: d.client, config: d.config}
}

// Ping checks that the API server serves NodeHealth objects.
func (d *DataStore) Ping(ctx context.Context) error {
	if err := d.client.List(ctx, &v1alpha1.NodeHealthList{}, client.Limit(1)); err != nil {
		return fmt.Errorf("list NodeHealth objects: %w", err)
	}

	return nil
}

// Close does nothing. The client keeps no connection that needs closing, and the context of Watch stops the cache
// of each NodeStore.
func (d *DataStore) Close(context.Context) error {
	return nil
}

// Provider returns ProviderKubernetes.
func (d *DataStore) Provider() datastore.DataStoreProvider {
	return datastore.ProviderKubernetes
}

type healthEventStore struct{}

var _ datastore.HealthEventStore = healthEventStore{}

func (healthEventStore) UpdateHealthEventStatus(context.Context, string, datastore.HealthEventStatus) error {
	return ErrNoEventHistory
}

func (healthEventStore) FindHealthEventsByQuery(
	context.Context, datastore.QueryBuilder,
) ([]datastore.HealthEventWithStatus, error) {
	return nil, ErrNoEventHistory
}

func (healthEventStore) UpdateSpanID(context.Context, string, string, string) error {
	return ErrNoEventHistory
}

func (healthEventStore) FindLatestHealthEventByQuery(
	context.Context, datastore.QueryBuilder,
) (*datastore.HealthEventWithStatus, error) {
	return nil, ErrNoEventHistory
}

func (healthEventStore) FindHealthEventsByQueryBatched(
	context.Context, datastore.QueryBuilder, int, func([]datastore.HealthEventWithStatus) error,
) error {
	return ErrNoEventHistory
}

func (healthEventStore) CountHealthEvents(context.Context, datastore.HealthEventHistoryQuery) (int64, error) {
	return 0, ErrNoEventHistory
}

func (healthEventStore) CountDistinctHealthEvents(
	context.Context, datastore.HealthEventHistoryQuery, []datastore.HistoryKey,
) (int64, error) {
	return 0, ErrNoEventHistory
}

func (healthEventStore) CountHealthEventBursts(
	context.Context, datastore.HealthEventHistoryQuery, datastore.BurstsQuery,
) (datastore.BurstsResult, error) {
	return datastore.BurstsResult{}, ErrNoEventHistory
}

func (healthEventStore) CountSoloGroups(
	context.Context, datastore.HealthEventHistoryQuery, datastore.SoloQuery,
) (int64, error) {
	return 0, ErrNoEventHistory
}

func (healthEventStore) ScanAnalyzerHealthEvents(
	context.Context, datastore.AnalyzerEventQuery, func(datastore.AnalyzerHealthEvent) error,
) error {
	return ErrNoEventHistory
}

// CheckCRD checks that the installed NodeHealth CRD has each field of the NodeHealth type under path. Each
// element of path names an object field, such as "spec" for the platform connector, or "status" and then
// "faultQuarantine" for fault-quarantine. helm upgrade does not update CRDs, so each component calls it at
// start for the fields that it writes. The fields come from the Go types, so a new field is checked with no
// change here. c must read from the API server, as a client from NewClient does. A cached client starts an
// informer on all CRDs, which needs list and watch on them.
func CheckCRD(ctx context.Context, c client.Reader, path ...string) error {
	if len(path) == 0 {
		return errors.New("the path is empty: name a section of the NodeHealth type, such as spec")
	}

	crd := &apiextensionsv1.CustomResourceDefinition{}
	if err := c.Get(ctx, client.ObjectKey{Name: CRDName}, crd); err != nil {
		return fmt.Errorf("read the NodeHealth CRD %s: %w", CRDName, err)
	}

	return checkCRD(crd, path...)
}

// checkCRD checks that crd has each field of the NodeHealth type under path, which must not be empty.
func checkCRD(crd *apiextensionsv1.CustomResourceDefinition, path ...string) error {
	schema := servedSchema(crd)
	if schema == nil {
		return fmt.Errorf("the NodeHealth CRD %s does not serve version %s", CRDName, v1alpha1.GroupVersion.Version)
	}

	t := reflect.TypeFor[v1alpha1.NodeHealth]()

	for _, name := range path {
		field, ok := jsonField(t, name)
		if !ok || !isNestedStruct(field.Type) {
			return fmt.Errorf("the NodeHealth type has no object field %s", strings.Join(path, "."))
		}

		t = derefType(field.Type)
		schema = property(schema, name)
	}

	if missing := missingFields(schema, t, strings.Join(path, ".")); len(missing) > 0 {
		return fmt.Errorf("the installed NodeHealth CRD has no field %s: apply the CRDs of the chart",
			strings.Join(missing, ", "))
	}

	return nil
}

// servedSchema returns the schema of the served version of crd that this build uses, or nil.
func servedSchema(crd *apiextensionsv1.CustomResourceDefinition) *apiextensionsv1.JSONSchemaProps {
	for _, version := range crd.Spec.Versions {
		if version.Name == v1alpha1.GroupVersion.Version && version.Served && version.Schema != nil {
			return version.Schema.OpenAPIV3Schema
		}
	}

	return nil
}

// missingFields returns the paths of the fields of t, a type of the NodeHealth API, that schema does not
// have. A nil schema has none of them.
func missingFields(schema *apiextensionsv1.JSONSchemaProps, t reflect.Type, at string) []string {
	if schema == nil {
		return []string{at}
	}

	switch t = derefType(t); {
	case t.Kind() == reflect.Slice:
		if schema.Items == nil {
			return []string{at}
		}

		return missingFields(schema.Items.Schema, t.Elem(), at)
	case t.Kind() != reflect.Struct || isScalar(t):
		return nil
	}

	var missing []string

	for i := range t.NumField() {
		name := jsonName(t.Field(i))
		if name == "" {
			continue
		}

		missing = append(missing, missingFields(property(schema, name), t.Field(i).Type, at+"."+name)...)
	}

	return missing
}

// property returns the schema of the property name, or nil.
func property(schema *apiextensionsv1.JSONSchemaProps, name string) *apiextensionsv1.JSONSchemaProps {
	if schema == nil {
		return nil
	}

	prop, ok := schema.Properties[name]
	if !ok {
		return nil
	}

	return &prop
}

// jsonField returns the field of struct type t whose JSON name is name.
func jsonField(t reflect.Type, name string) (reflect.StructField, bool) {
	for i := range t.NumField() {
		if jsonName(t.Field(i)) == name {
			return t.Field(i), true
		}
	}

	return reflect.StructField{}, false
}

// jsonName returns the JSON name of a field, or "" for a field that has none of its own.
func jsonName(field reflect.StructField) string {
	name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
	if name == "-" || !field.IsExported() {
		return ""
	}

	return name
}

func derefType(t reflect.Type) reflect.Type {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}

	return t
}

// isScalar reports whether a struct type is written as one JSON value, such as metav1.MicroTime.
func isScalar(t reflect.Type) bool {
	return t.Implements(jsonMarshaler) || reflect.PointerTo(t).Implements(jsonMarshaler)
}
