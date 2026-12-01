// Copyright (c) 2025, NVIDIA CORPORATION.  All rights reserved.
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

package datastore_test

import (
	"context"
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore/providers/kubernetes"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore/providers/mongodb"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore/providers/postgresql"
	"github.com/nvidia/nvsentinel/store-client/pkg/watcher"
)

// TestDataStoreInterfaceCompliance verifies that all provider implementations
// properly implement the DataStore interface. This test protects the contract
// between store-client and all consuming modules.
func TestDataStoreInterfaceCompliance(t *testing.T) {
	// Compile-time interface compliance checks
	// These will fail to compile if the interfaces are not properly implemented
	var _ datastore.DataStore = (*mongodb.AdaptedMongoStore)(nil)
	var _ datastore.DataStore = (*postgresql.PostgreSQLDataStore)(nil)
	var _ datastore.DataStore = (*kubernetes.DataStore)(nil)

	t.Run("MongoDB implements DataStore", func(t *testing.T) {
		// Verify MongoDB Store implements all DataStore methods
		storeType := reflect.TypeFor[*mongodb.AdaptedMongoStore]()
		interfaceType := reflect.TypeFor[datastore.DataStore]()

		assertImplementsInterface(t, storeType, interfaceType, "MongoDB AdaptedMongoStore")
	})

	t.Run("PostgreSQL implements DataStore", func(t *testing.T) {
		// Verify PostgreSQL Store implements all DataStore methods
		storeType := reflect.TypeFor[*postgresql.PostgreSQLDataStore]()
		interfaceType := reflect.TypeFor[datastore.DataStore]()

		assertImplementsInterface(t, storeType, interfaceType, "PostgreSQL DataStore")
	})

	t.Run("Kubernetes implements DataStore", func(t *testing.T) {
		storeType := reflect.TypeFor[*kubernetes.DataStore]()
		interfaceType := reflect.TypeFor[datastore.DataStore]()

		assertImplementsInterface(t, storeType, interfaceType, "Kubernetes DataStore")
	})
}

// TestNodeStoreInterfaceCompliance verifies that each NodeStore method takes a
// context first, and that MongoDB and PostgreSQL return ErrNodeStoreUnsupported
// from each method.
func TestNodeStoreInterfaceCompliance(t *testing.T) {
	interfaceType := reflect.TypeFor[datastore.NodeStore]()
	ctxType := reflect.TypeFor[context.Context]()

	for i := range interfaceType.NumMethod() {
		method := interfaceType.Method(i)
		require.GreaterOrEqual(t, method.Type.NumIn(), 1, method.Name)
		assert.Equal(t, ctxType, method.Type.In(0), "%s should take context.Context first", method.Name)
	}

	for name, store := range map[string]datastore.DataStore{
		"MongoDB":    &mongodb.AdaptedMongoStore{},
		"PostgreSQL": &postgresql.PostgreSQLDataStore{},
	} {
		t.Run(name+" returns ErrNodeStoreUnsupported", func(t *testing.T) {
			nodeStore := store.NodeStore()
			require.NotNil(t, nodeStore)

			_, err := nodeStore.Watch(t.Context())
			require.ErrorIs(t, err, datastore.ErrNodeStoreUnsupported)

			_, err = nodeStore.View(t.Context(), "node")
			require.ErrorIs(t, err, datastore.ErrNodeStoreUnsupported)

			view := &datastore.NodeView{}
			require.ErrorIs(t, nodeStore.RecordQuarantine(t.Context(), view, datastore.Quarantine{}),
				datastore.ErrNodeStoreUnsupported)
			require.ErrorIs(t, nodeStore.RecordRelease(t.Context(), view, datastore.Release{}),
				datastore.ErrNodeStoreUnsupported)
			require.ErrorIs(t, nodeStore.RecordDrain(t.Context(), view, datastore.DrainStatus{}),
				datastore.ErrNodeStoreUnsupported)
			require.ErrorIs(t, nodeStore.RecordRemediation(t.Context(), view, datastore.RemediationStatus{}),
				datastore.ErrNodeStoreUnsupported)
			require.ErrorIs(t, nodeStore.RequestReportAgain(t.Context(), view), datastore.ErrNodeStoreUnsupported)
		})
	}
}

// TestHealthEventStoreInterfaceCompliance verifies that all provider
// health event store implementations properly implement the interface.
func TestHealthEventStoreInterfaceCompliance(t *testing.T) {
	// Compile-time interface compliance checks
	var _ datastore.HealthEventStore = (*mongodb.MongoHealthEventStore)(nil)
	var _ datastore.HealthEventStore = (*postgresql.PostgreSQLHealthEventStore)(nil)

	t.Run("MongoDB implements HealthEventStore", func(t *testing.T) {
		storeType := reflect.TypeFor[*mongodb.MongoHealthEventStore]()
		interfaceType := reflect.TypeFor[datastore.HealthEventStore]()

		assertImplementsInterface(t, storeType, interfaceType, "MongoDB HealthEventStore")
	})

	t.Run("PostgreSQL implements HealthEventStore", func(t *testing.T) {
		storeType := reflect.TypeFor[*postgresql.PostgreSQLHealthEventStore]()
		interfaceType := reflect.TypeFor[datastore.HealthEventStore]()

		assertImplementsInterface(t, storeType, interfaceType, "PostgreSQL HealthEventStore")
	})

	t.Run("HealthEventStore methods exist", func(t *testing.T) {
		// Verify all expected methods exist on the interface
		interfaceType := reflect.TypeFor[datastore.HealthEventStore]()

		expectedMethods := []string{
			"UpdateHealthEventStatus",
			"FindHealthEventsByQuery",
			"UpdateSpanID",
			"FindHealthEventsByQueryBatched",
		}

		for _, methodName := range expectedMethods {
			method, found := interfaceType.MethodByName(methodName)
			assert.True(t, found, "HealthEventStore should have method: %s", methodName)
			if found {
				// Verify method has correct signature (takes context.Context as first param)
				numIn := method.Type.NumIn()
				assert.GreaterOrEqual(t, numIn, 1, "Method %s should have at least 1 input parameter", methodName)
				if numIn >= 1 {
					// For interface methods, there's no receiver, so first param is at index 0
					firstParam := method.Type.In(0)
					ctxType := reflect.TypeFor[context.Context]()
					assert.True(t, firstParam.Implements(ctxType) || firstParam == ctxType,
						"Method %s first parameter should be context.Context, got %s",
						methodName, firstParam)
				}
			}
		}
	})
}

// TestChangeStreamWatcherInterfaceCompliance verifies that change stream
// watcher implementations properly implement the interface.
func TestChangeStreamWatcherInterfaceCompliance(t *testing.T) {
	// Compile-time interface compliance checks
	// Note: MongoDB uses an adapted watcher that conforms through the AdaptedChangeStreamWatcher wrapper
	var _ datastore.ChangeStreamWatcher = (*postgresql.PostgreSQLChangeStreamWatcher)(nil)

	// MongoDB watcher is wrapped by AdaptedChangeStreamWatcher in the adapter layer
	t.Run("MongoDB has ChangeStreamWatcher wrapper", func(t *testing.T) {
		// The AdaptedChangeStreamWatcher in the adapter.go wraps the MongoDB watcher
		watcherType := reflect.TypeFor[*mongodb.AdaptedChangeStreamWatcher]()
		interfaceType := reflect.TypeFor[datastore.ChangeStreamWatcher]()

		assertImplementsInterface(t, watcherType, interfaceType, "MongoDB AdaptedChangeStreamWatcher")
	})

	t.Run("PostgreSQL implements ChangeStreamWatcher", func(t *testing.T) {
		watcherType := reflect.TypeFor[*postgresql.PostgreSQLChangeStreamWatcher]()
		interfaceType := reflect.TypeFor[datastore.ChangeStreamWatcher]()

		assertImplementsInterface(t, watcherType, interfaceType, "PostgreSQL ChangeStreamWatcher")
	})

	t.Run("ChangeStreamWatcher methods exist", func(t *testing.T) {
		// Verify all expected methods exist on the interface
		interfaceType := reflect.TypeFor[datastore.ChangeStreamWatcher]()

		expectedMethods := []string{
			"Events",
			"Start",
			"Close",
			"MarkProcessed",
		}

		for _, methodName := range expectedMethods {
			_, found := interfaceType.MethodByName(methodName)
			assert.True(t, found, "ChangeStreamWatcher should have method: %s", methodName)
		}
	})
}

// TestProviderFactoryRegistration verifies that all providers are properly
// registered with the factory and can be instantiated.
func TestProviderFactoryRegistration(t *testing.T) {
	t.Run("MongoDB provider is registered", func(t *testing.T) {
		providers := datastore.SupportedProviders()
		assert.Contains(t, providers, datastore.ProviderMongoDB,
			"MongoDB provider should be registered")

		factory := datastore.GetProvider(datastore.ProviderMongoDB)
		assert.NotNil(t, factory, "MongoDB provider factory should be available")
	})

	t.Run("PostgreSQL provider is registered", func(t *testing.T) {
		providers := datastore.SupportedProviders()
		assert.Contains(t, providers, datastore.ProviderPostgreSQL,
			"PostgreSQL provider should be registered")

		factory := datastore.GetProvider(datastore.ProviderPostgreSQL)
		assert.NotNil(t, factory, "PostgreSQL provider factory should be available")
	})

	t.Run("Kubernetes provider is registered", func(t *testing.T) {
		providers := datastore.SupportedProviders()
		assert.Contains(t, providers, datastore.ProviderKubernetes,
			"Kubernetes provider should be registered")

		factory := datastore.GetProvider(datastore.ProviderKubernetes)
		assert.NotNil(t, factory, "Kubernetes provider factory should be available")
	})
}

// TestCreateChangeStreamWatcher_KubernetesProvider_ReturnsNoFactoryError verifies
// that the kubernetes provider has no change stream watcher, because it keeps no
// event history.
func TestCreateChangeStreamWatcher_KubernetesProvider_ReturnsNoFactoryError(t *testing.T) {
	_, err := watcher.CreateChangeStreamWatcher(t.Context(), &kubernetes.DataStore{},
		watcher.WatcherConfig{ClientName: "test"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no watcher factory registered for provider: kubernetes")
}

// TestDataStoreReturnsCorrectInterfaces verifies that DataStore.HealthEventStore()
// returns an implementation that satisfies its interface.
func TestDataStoreReturnsCorrectInterfaces(t *testing.T) {
	t.Run("MongoDB DataStore method return types", func(t *testing.T) {
		// Use reflection to check return types without calling methods on nil pointers
		storeType := reflect.TypeFor[*mongodb.AdaptedMongoStore]()

		healthMethod, found := storeType.MethodByName("HealthEventStore")
		require.True(t, found, "MongoDB should have HealthEventStore method")
		require.Equal(t, 1, healthMethod.Type.NumOut(), "HealthEventStore should return 1 value")

		// Verify return types implement the interfaces
		healthReturnType := healthMethod.Type.Out(0)

		interfaceHealthType := reflect.TypeFor[datastore.HealthEventStore]()

		assert.True(t, healthReturnType.Implements(interfaceHealthType),
			"MongoDB HealthEventStore return type should implement HealthEventStore interface")
	})

	t.Run("PostgreSQL DataStore method return types", func(t *testing.T) {
		// Use reflection to check return types without calling methods on nil pointers
		storeType := reflect.TypeFor[*postgresql.PostgreSQLDataStore]()

		healthMethod, found := storeType.MethodByName("HealthEventStore")
		require.True(t, found, "PostgreSQL should have HealthEventStore method")
		require.Equal(t, 1, healthMethod.Type.NumOut(), "HealthEventStore should return 1 value")

		// Verify return types implement the interfaces
		healthReturnType := healthMethod.Type.Out(0)

		interfaceHealthType := reflect.TypeFor[datastore.HealthEventStore]()

		assert.True(t, healthReturnType.Implements(interfaceHealthType),
			"PostgreSQL HealthEventStore return type should implement HealthEventStore interface")
	})

	t.Run("Every DataStore returns a NodeStore", func(t *testing.T) {
		nodeStoreType := reflect.TypeFor[datastore.NodeStore]()

		for _, storeType := range []reflect.Type{
			reflect.TypeFor[*mongodb.AdaptedMongoStore](),
			reflect.TypeFor[*postgresql.PostgreSQLDataStore](),
			reflect.TypeFor[*kubernetes.DataStore](),
		} {
			method, found := storeType.MethodByName("NodeStore")
			require.True(t, found, "%s should have NodeStore method", storeType)
			require.Equal(t, 1, method.Type.NumOut())
			assert.True(t, method.Type.Out(0).Implements(nodeStoreType), "%s NodeStore return type", storeType)
		}
	})
}

// TestCommonMethodSignatures verifies that common methods across providers
// have identical signatures to ensure consistent behavior.
func TestCommonMethodSignatures(t *testing.T) {
	t.Run("Ping has consistent signature", func(t *testing.T) {
		mongoType := reflect.TypeFor[*mongodb.AdaptedMongoStore]()
		pgType := reflect.TypeFor[*postgresql.PostgreSQLDataStore]()

		mongoMethod, mongoFound := mongoType.MethodByName("Ping")
		pgMethod, pgFound := pgType.MethodByName("Ping")

		require.True(t, mongoFound, "MongoDB should have Ping method")
		require.True(t, pgFound, "PostgreSQL should have Ping method")

		assert.Equal(t, mongoMethod.Type.NumIn(), pgMethod.Type.NumIn(),
			"Ping should have same number of input parameters")
		assert.Equal(t, mongoMethod.Type.NumOut(), pgMethod.Type.NumOut(),
			"Ping should have same number of output parameters")
	})

	t.Run("Close has consistent signature", func(t *testing.T) {
		mongoType := reflect.TypeFor[*mongodb.AdaptedMongoStore]()
		pgType := reflect.TypeFor[*postgresql.PostgreSQLDataStore]()

		mongoMethod, mongoFound := mongoType.MethodByName("Close")
		pgMethod, pgFound := pgType.MethodByName("Close")

		require.True(t, mongoFound, "MongoDB should have Close method")
		require.True(t, pgFound, "PostgreSQL should have Close method")

		assert.Equal(t, mongoMethod.Type.NumIn(), pgMethod.Type.NumIn(),
			"Close should have same number of input parameters")
		assert.Equal(t, mongoMethod.Type.NumOut(), pgMethod.Type.NumOut(),
			"Close should have same number of output parameters")
	})

	t.Run("Provider has consistent signature", func(t *testing.T) {
		mongoType := reflect.TypeFor[*mongodb.AdaptedMongoStore]()
		pgType := reflect.TypeFor[*postgresql.PostgreSQLDataStore]()

		mongoMethod, mongoFound := mongoType.MethodByName("Provider")
		pgMethod, pgFound := pgType.MethodByName("Provider")

		require.True(t, mongoFound, "MongoDB should have Provider method")
		require.True(t, pgFound, "PostgreSQL should have Provider method")

		assert.Equal(t, mongoMethod.Type.NumIn(), pgMethod.Type.NumIn(),
			"Provider should have same number of input parameters")
		assert.Equal(t, mongoMethod.Type.NumOut(), pgMethod.Type.NumOut(),
			"Provider should have same number of output parameters")
	})
}

// assertImplementsInterface is a helper function that verifies a type
// implements all methods of an interface.
func assertImplementsInterface(t *testing.T, implType, interfaceType reflect.Type, implName string) {
	t.Helper()

	// Get the number of methods in the interface
	numMethods := interfaceType.NumMethod()
	assert.Greater(t, numMethods, 0, "%s: interface should have methods", implName)

	// Check each method in the interface
	for i := range numMethods {
		method := interfaceType.Method(i)

		// Check if the implementation has this method
		implMethod, found := implType.MethodByName(method.Name)
		assert.True(t, found, "%s: should implement method %s", implName, method.Name)

		if found {
			// Verify the method signature matches
			// Note: For concrete types, NumIn() includes the receiver (first param),
			// but for interface methods, it doesn't. So we need to add 1 to the
			// interface method's NumIn() to compare, or subtract 1 from the impl method's NumIn().
			// We'll do the latter to be more explicit.
			implNumIn := implMethod.Type.NumIn() - 1 // Subtract receiver

			assert.Equal(t, method.Type.NumIn(), implNumIn,
				"%s: method %s should have %d input parameters (excluding receiver)",
				implName, method.Name, method.Type.NumIn())
			assert.Equal(t, method.Type.NumOut(), implMethod.Type.NumOut(),
				"%s: method %s should have %d output parameters",
				implName, method.Name, method.Type.NumOut())
		}
	}
}
