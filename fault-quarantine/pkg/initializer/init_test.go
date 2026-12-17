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

package initializer

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/nvidia/nvsentinel/commons/pkg/kubeclient"
)

// testManagedNodeLabelKey and testManagedNodeLabelValue form the managed node label that the
// tests give fault-quarantine. Production code has no default: the chart sets the label.
const (
	testManagedNodeLabelKey   = "nvidia.com/gpu.present"
	testManagedNodeLabelValue = "true"
)

// InitializeAll reads only the settings of the datastore provider. Kubernetes mode runs with no database (ADR-067), so
// it needs no MongoDB setting. The datastore gets the Kubernetes client configuration of the module: its kubeconfig,
// QPS, burst and audit wrapper. A database provider still needs its settings, as today. Only Kubernetes mode sets a
// floor of two nodes on the standing limit of the circuit breaker.
func TestInitializeAll_DatastoreProviders_ReadOnlyTheirSettings(t *testing.T) {
	testEnv := &envtest.Environment{}
	_, err := testEnv.Start()
	require.NoError(t, err)

	t.Cleanup(func() { assert.NoError(t, testEnv.Stop()) })

	user, err := testEnv.AddUser(envtest.User{Name: "fault-quarantine", Groups: []string{"system:masters"}}, nil)
	require.NoError(t, err)

	kubeconfig, err := user.KubeConfig()
	require.NoError(t, err)

	dir := t.TempDir()
	kubeconfigPath := filepath.Join(dir, "kubeconfig")
	require.NoError(t, os.WriteFile(kubeconfigPath, kubeconfig, 0o600))

	tomlPath := filepath.Join(dir, "config.toml")
	require.NoError(t, os.WriteFile(tomlPath, []byte("label-prefix = \"k8s.nvidia.com/\"\n"), 0o600))

	// The MongoDB settings that the chart gives fault-quarantine. The values reach no database, because
	// InitializeAll does not connect.
	chartMongoDB := map[string]string{
		"MONGODB_URI":                   "mongodb://mongodb.example.com:27017/",
		"MONGODB_DATABASE_NAME":         "HealthEventsDatabase",
		"MONGODB_COLLECTION_NAME":       "HealthEvents",
		"MONGODB_TOKEN_COLLECTION_NAME": "ResumeTokens",
	}

	rateLimits := kubeclient.RateLimitConfig{QPS: 7, Burst: 13}

	tests := []struct {
		name     string
		provider string
		mongoDB  map[string]string
		// wantErr is a part of the error of InitializeAll. Empty means success.
		wantErr string
		// wantRESTConfig is true when the datastore gets the Kubernetes client configuration of the module.
		wantRESTConfig bool
		// wantStandingFloor is the floor of the standing limit of the circuit breaker. Only Kubernetes mode sets one.
		wantStandingFloor int
	}{
		{name: "kubernetes with no MongoDB settings", provider: "kubernetes", wantRESTConfig: true, wantStandingFloor: 2},
		{name: "mongodb with no MongoDB settings", provider: "mongodb", wantErr: "MONGODB_DATABASE_NAME"},
		{name: "mongodb with the MongoDB settings of the chart", provider: "mongodb", mongoDB: chartMongoDB},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("DATASTORE_PROVIDER", tt.provider)

			for key := range chartMongoDB {
				t.Setenv(key, tt.mongoDB[key]) // an empty value reads as not set
			}

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			components, err := InitializeAll(ctx, InitializationParams{
				KubeconfigPath:             kubeconfigPath,
				TomlConfigPath:             tomlPath,
				ManagedNodeLabelKey:        testManagedNodeLabelKey,
				ManagedNodeLabelValue:      testManagedNodeLabelValue,
				KubernetesClientRateLimits: rateLimits,
			})
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantStandingFloor, components.TomlConfig.CircuitBreaker.StandingFloor)

			got := components.DatastoreConfig.RESTConfig
			if !tt.wantRESTConfig {
				assert.Nil(t, got, "a database provider gets no Kubernetes client configuration")

				return
			}

			require.NotNil(t, got, "the kubernetes provider gets the Kubernetes client configuration of the module")
			assert.Same(t, components.K8sClient.RESTConfig(), got, "the configuration is the one of the Node client")
			assert.Equal(t, float32(rateLimits.QPS), got.QPS)
			assert.Equal(t, rateLimits.Burst, got.Burst)
			assert.NotNil(t, got.WrapTransport, "the configuration has the audit wrapper of the Node client")

			clientset, err := kubernetes.NewForConfig(got)
			require.NoError(t, err)

			_, err = clientset.CoreV1().Nodes().List(ctx, metav1.ListOptions{Limit: 1})
			assert.NoError(t, err, "the configuration reaches the API server of the kubeconfig")
		})
	}
}
