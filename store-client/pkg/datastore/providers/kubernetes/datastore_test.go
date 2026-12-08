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
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/reflect/protoreflect"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/client-go/rest"

	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/store-client/api/v1alpha1"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

// Each HealthEvent field, nested fields included, is stored in the NodeHealth object, rebuilt by View from
// other data, or dropped. A new proto field fails this test until someone decides where it goes. A stored
// field also needs a place in the object and in View.
func TestHealthEvent_EachProtoField_HasAPlaceInNodeHealth(t *testing.T) {
	const (
		storedField  = "stored"
		rebuiltField = "rebuilt"
		droppedField = "dropped"
	)

	where := map[string]string{
		"version":        storedField,  // check entry
		"agent":          storedField,  // check entry
		"componentClass": storedField,  // check entry
		"checkName":      storedField,  // check entry
		"isFatal":        storedField,  // fault; a fatal fault stays fatal while it is open
		"isHealthy":      rebuiltField, // always false: View returns open faults only
		// The connector writes only some repeats, so a stored message is often older than the latest event.
		"message":                      droppedField,
		"recommendedAction":            storedField,  // fault
		"errorCode":                    storedField,  // one fault for each error code
		"entitiesImpacted":             storedField,  // device entry; detailEntities types are dropped
		"entitiesImpacted.entityType":  storedField,  // device entry, entity type
		"entitiesImpacted.entityValue": storedField,  // device entry, entity value
		"metadata":                     storedField,  // fault attributes, only the keys that keepMetadata lists
		"generatedTimestamp":           storedField,  // fault, from the last written event
		"nodeName":                     rebuiltField, // the name of the object
		"quarantineOverrides":          storedField,  // fault
		"quarantineOverrides.force":    storedField,  // fault
		"quarantineOverrides.skip":     storedField,  // fault
		"drainOverrides":               storedField,  // fault
		"drainOverrides.force":         storedField,  // fault
		"drainOverrides.skip":          storedField,  // fault
		"processingStrategy":           rebuiltField, // always EXECUTE_REMEDIATION: other events never change the object
		"id":                           rebuiltField, // the UID of the object, a dash and the seq of the fault
		"customRecommendedAction":      storedField,  // fault
	}

	paths := fieldPaths((&protos.HealthEvent{}).ProtoReflect().Descriptor(), "")

	for _, path := range paths {
		assert.Contains(t, where, path, "decide whether the NodeHealth object stores, rebuilds or drops %s", path)
	}

	for path := range where {
		assert.Contains(t, paths, path, "%s is no longer a HealthEvent field", path)
	}
}

// fieldPaths returns the paths of the fields of message and of its nested messages. A map entry and a
// Timestamp have no fields of the data model.
func fieldPaths(message protoreflect.MessageDescriptor, prefix string) []string {
	var paths []string

	fields := message.Fields()
	for i := range fields.Len() {
		field := fields.Get(i)
		path := prefix + string(field.Name())
		paths = append(paths, path)

		if nested := field.Message(); nested != nil && !field.IsMap() && nested.FullName() != "google.protobuf.Timestamp" {
			paths = append(paths, fieldPaths(nested, path+".")...)
		}
	}

	return paths
}

func TestCheckCRD_InstalledCRD_ChecksTheSectionOfPath(t *testing.T) {
	tests := []struct {
		name    string
		path    []string
		wantErr string
	}{
		{name: "spec", path: []string{"spec"}},
		{name: "fault-quarantine section", path: []string{"status", "faultQuarantine"}},
		{name: "node-drainer section", path: []string{"status", "nodeDrainer"}},
		{name: "fault-remediation section", path: []string{"status", "faultRemediation"}},
		{name: "unknown field", path: []string{"status", "unknown"}, wantErr: "no object field status.unknown"},
		{name: "empty path", wantErr: "the path is empty"},
		{name: "path through a list", path: []string{"spec", "checks", "devices"},
			wantErr: "no object field spec.checks.devices"},
		{name: "path to a list", path: []string{"spec", "checks"}, wantErr: "no object field spec.checks"},
		{name: "path to a scalar", path: []string{"status", "faultQuarantine", "session"},
			wantErr: "no object field status.faultQuarantine.session"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := CheckCRD(t.Context(), testClient, tt.path...)
			if tt.wantErr == "" {
				assert.NoError(t, err)
			} else {
				assert.ErrorContains(t, err, tt.wantErr)
			}
		})
	}
}

// helm upgrade does not update CRDs, so checkCRD is the only guard against an installed CRD that lacks a field.
// The API server prunes such a field from each write, with no error.
func TestCheckCRD_CopyOfChartCRD_FailsOnlyForMissingFieldOrUnservedVersion(t *testing.T) {
	tests := []struct {
		name    string
		path    []string // nil checks spec
		edit    func(crd *apiextensionsv1.CustomResourceDefinition)
		wantErr string
	}{
		{name: "chart CRD, with fields of a newer release", edit: func(*apiextensionsv1.CustomResourceDefinition) {}},
		{name: "fault field missing", wantErr: "no field spec.checks.devices.faults.customRecommendedAction",
			edit: func(crd *apiextensionsv1.CustomResourceDefinition) {
				_, fault := itemSchemas(crd)
				delete(fault.Properties, "customRecommendedAction")
			}},
		{name: "version not served", wantErr: "does not serve version v1alpha1",
			edit: func(crd *apiextensionsv1.CustomResourceDefinition) { crd.Spec.Versions[0].Served = false }},
		// The node store of fault-quarantine checks its section when Watch starts.
		{name: "fault-quarantine state missing", path: []string{"status", "faultQuarantine"},
			wantErr: "no field status.faultQuarantine.state", edit: dropQuarantineState},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			crd, err := chartCRDWithFutureFields()
			require.NoError(t, err)
			tt.edit(crd)

			path := tt.path
			if path == nil {
				path = []string{"spec"}
			}

			err = checkCRD(crd, path...)
			if tt.wantErr == "" {
				assert.NoError(t, err)
			} else {
				assert.ErrorContains(t, err, tt.wantErr)
			}
		})
	}
}

// dropQuarantineState removes state from the section of fault-quarantine in crd, as in a CRD that has no field
// for a value that fault-quarantine writes.
func dropQuarantineState(crd *apiextensionsv1.CustomResourceDefinition) {
	status := crd.Spec.Versions[0].Schema.OpenAPIV3Schema.Properties["status"]
	delete(status.Properties["faultQuarantine"].Properties, "state")
}

// itemSchemas returns the schemas of a device entry and of a fault in the first version of crd. A change to them
// changes crd.
func itemSchemas(crd *apiextensionsv1.CustomResourceDefinition) (device, fault *apiextensionsv1.JSONSchemaProps) {
	device = crd.Spec.Versions[0].Schema.OpenAPIV3Schema.Properties["spec"].Properties["checks"].Items.Schema.
		Properties["devices"].Items.Schema

	return device, device.Properties["faults"].Items.Schema
}

func TestMissingFields_SchemaOfSpec_ReturnsPathOfEachMissingField(t *testing.T) {
	tests := []struct {
		name string
		// removeFromDevice and removeFromFault name a property to remove from the schema of a device entry and
		// from the schema of a fault.
		removeFromDevice, removeFromFault string
		// noItems names a list in a device entry. The test removes the items schema of that list. The API
		// server refuses a CRD with such a list.
		noItems string
		want    []string
	}{
		{name: "chart CRD"},
		{name: "two fields missing", removeFromDevice: "entities", removeFromFault: "attributes",
			want: []string{"spec.checks.devices.entities", "spec.checks.devices.faults.attributes"}},
		{name: "list without items", noItems: "faults", want: []string{"spec.checks.devices.faults"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			crd, err := chartCRDWithFutureFields()
			require.NoError(t, err)

			device, fault := itemSchemas(crd)
			delete(device.Properties, tt.removeFromDevice)
			delete(fault.Properties, tt.removeFromFault)

			if list, ok := device.Properties[tt.noItems]; ok {
				list.Items = nil
				device.Properties[tt.noItems] = list
			}

			spec := crd.Spec.Versions[0].Schema.OpenAPIV3Schema.Properties["spec"]
			assert.Equal(t, tt.want, missingFields(&spec, reflect.TypeFor[v1alpha1.NodeHealthSpec](), "spec"))
		})
	}
}

// Ping and Close succeed. The provider keeps no event history, and View of its NodeStore fails until Watch
// returns.
func TestDataStore_EachMethod_ReturnsItsDocumentedError(t *testing.T) {
	ds := &DataStore{client: testClient}
	store := ds.HealthEventStore()

	assert.Equal(t, datastore.ProviderKubernetes, ds.Provider())

	tests := []struct {
		name string
		call func(ctx context.Context) error
		want error
	}{
		{name: "Ping", call: ds.Ping},
		{name: "Close", call: ds.Close},
		{name: "UpdateHealthEventStatus", want: ErrNoEventHistory, call: func(ctx context.Context) error {
			return store.UpdateHealthEventStatus(ctx, "id", datastore.HealthEventStatus{})
		}},
		{name: "UpdateSpanID", want: ErrNoEventHistory, call: func(ctx context.Context) error {
			return store.UpdateSpanID(ctx, "id", "svc", "span")
		}},
		{name: "FindHealthEventsByQuery", want: ErrNoEventHistory, call: func(ctx context.Context) error {
			_, err := store.FindHealthEventsByQuery(ctx, nil)
			return err
		}},
		{name: "FindLatestHealthEventByQuery", want: ErrNoEventHistory, call: func(ctx context.Context) error {
			_, err := store.FindLatestHealthEventByQuery(ctx, nil)
			return err
		}},
		{name: "FindHealthEventsByQueryBatched", want: ErrNoEventHistory, call: func(ctx context.Context) error {
			return store.FindHealthEventsByQueryBatched(ctx, nil, 1, func([]datastore.HealthEventWithStatus) error {
				return nil
			})
		}},
		{name: "NodeStore View", want: datastore.ErrNotSynced, call: func(ctx context.Context) error {
			_, err := ds.NodeStore(datastore.ConsumerFaultQuarantine).View(ctx, "node")
			return err
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.call(t.Context())
			if tt.want == nil {
				assert.NoError(t, err)
			} else {
				assert.ErrorIs(t, err, tt.want)
			}
		})
	}
}

// The module passes its Kubernetes client configuration, with its QPS, burst and audit log. The provider never
// loads another configuration.
func TestNewKubernetesDataStore_NoRESTConfig_ReturnsError(t *testing.T) {
	ds, err := NewKubernetesDataStore(t.Context(), datastore.DataStoreConfig{Provider: datastore.ProviderKubernetes})
	require.ErrorContains(t, err, "needs DataStoreConfig.RESTConfig")
	assert.Nil(t, ds)
}

// API discovery ignores ctx. The datastore maps NodeHealth and its CRD without discovery, so Watch returns when ctx
// ends, also while the API server answers nothing but the CRD.
func TestWatch_APIServerStalls_ReturnsWhenCtxEnds(t *testing.T) {
	crd, err := chartCRDWithFutureFields()
	require.NoError(t, err)

	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/apis/apiextensions.k8s.io/v1/customresourcedefinitions/"+CRDName {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(crd)

			return
		}

		select { // discovery, the list and the watch get no answer
		case <-r.Context().Done():
		case <-release:
		}
	}))
	defer server.Close()
	defer close(release) // runs first, so that Close does not wait for a request that hangs

	ds, err := NewKubernetesDataStore(t.Context(), datastore.DataStoreConfig{RESTConfig: &rest.Config{Host: server.URL}})
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()

	done := make(chan error, 1)

	go func() {
		_, err := ds.NodeStore(datastore.ConsumerFaultQuarantine).Watch(ctx)
		done <- err
	}()

	require.Eventually(t, func() bool { return len(done) > 0 }, 10*time.Second, 10*time.Millisecond,
		"Watch waited for the API server after ctx ended")
	require.ErrorIs(t, <-done, context.DeadlineExceeded)
}

// The provider implements the NodeStore of fault-quarantine only.
func TestNodeStore_OtherConsumer_IsUnsupported(t *testing.T) {
	ds := &DataStore{client: testClient, config: testConfig}

	for _, consumer := range []datastore.Consumer{"node-drainer", "fault-remediation", "unknown"} {
		t.Run(string(consumer), func(t *testing.T) {
			store := ds.NodeStore(consumer)

			_, err := store.Watch(t.Context())
			require.ErrorIs(t, err, datastore.ErrNodeStoreUnsupported)

			_, err = store.View(t.Context(), "node")
			require.ErrorIs(t, err, datastore.ErrNodeStoreUnsupported)
		})
	}
}
