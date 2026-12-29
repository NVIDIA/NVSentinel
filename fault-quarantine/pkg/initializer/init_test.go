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
	"bytes"
	"context"
	"log/slog"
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

// The nodeGroups key has no effect until fault-quarantine builds the breaker for node groups. A configuration that
// has the key must not start: the operator would read the limits of the node groups as active. InitializeAll returns
// the error before it makes a Kubernetes client.
func TestInitializeAll_NodeGroupsKeySet_ReturnsError(t *testing.T) {
	const group = `
name = "lpu"

  [[nodeGroups.match.all]]
  expression = '"example.com/accelerator" in node.metadata.labels'

  [nodeGroups.circuitBreaker]
  maxNodes = 5
`

	tests := []struct {
		name string
		toml string
		// wantKey is the spelling of the key that the error names.
		wantKey string
	}{
		{name: "one node group", toml: "[[nodeGroups]]" + group, wantKey: "nodeGroups"},
		{name: "an empty list", toml: "nodeGroups = []\n", wantKey: "nodeGroups"},
		{name: "a different spelling of case", toml: "[[NodeGroups]]\nname = \"lpu\"\n", wantKey: "NodeGroups"},
		{
			name:    "two spellings, the first with an empty list",
			toml:    "NODEGROUPS = []\n\n[[nodeGroups]]\nname = \"lpu\"\n",
			wantKey: "NODEGROUPS",
		},
		{
			name:    "with the key of the fallback breaker",
			toml:    "[unplacedCircuitBreaker]\nmaxNodes = 3\n\n[[nodeGroups]]\nname = \"lpu\"\n",
			wantKey: "nodeGroups",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := initializeWithNoCluster(t, tt.toml)
			require.ErrorIs(t, err, errNodeGroupsNotActive)
			require.EqualError(t, err,
				"node groups are not active in this version of fault-quarantine: remove the "+tt.wantKey+
					" key from the configuration")
		})
	}
}

// With no node groups, the key of the fallback breaker has no use, and fault-quarantine does not stop for it
// (ADR-073). InitializeAll goes on to the Kubernetes client.
func TestInitializeAll_FallbackBreakerKeyWithNoNodeGroups_DoesNotStopTheStart(t *testing.T) {
	_, err := initializeWithNoCluster(t, "[unplacedCircuitBreaker]\nmaxNodes = 3\n")
	require.NotErrorIs(t, err, errNodeGroupsNotActive)
	require.ErrorContains(t, err, "error while initializing kubernetes client")
}

func TestLoadTomlConfig_FallbackBreakerKeyWithNoNodeGroups_LogsOneWarning(t *testing.T) {
	logs := captureLogs(t)

	_, err := loadTomlConfig(context.Background(), writeTomlConfig(t, "[unplacedCircuitBreaker]\nmaxNodes = 3\n"))
	require.NoError(t, err)

	assert.Equal(t, 1, bytes.Count(logs.Bytes(), []byte("level=WARN")))
	assert.Contains(t, logs.String(), `msg="Node group configuration"`)
	assert.Contains(t, logs.String(),
		`warning="unplacedCircuitBreaker is ignored: the fallback breaker is used only when nodeGroups are set"`)
}

func TestLoadTomlConfig_NoNodeGroupKeys_LogsNoWarning(t *testing.T) {
	logs := captureLogs(t)

	_, err := loadTomlConfig(context.Background(), writeTomlConfig(t, ""))
	require.NoError(t, err)

	assert.NotContains(t, logs.String(), "level=WARN")
}

// captureLogs sets a default logger that writes to the buffer it returns. It sets the logger of before again at the
// end of the test.
func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()

	logs := &bytes.Buffer{}
	before := slog.Default()

	slog.SetDefault(slog.New(slog.NewTextHandler(logs, nil)))
	t.Cleanup(func() { slog.SetDefault(before) })

	return logs
}

// writeTomlConfig writes a configuration file that has the given keys, and returns its path.
func writeTomlConfig(t *testing.T, keys string) string {
	t.Helper()

	tomlPath := filepath.Join(t.TempDir(), "config.toml")
	require.NoError(t, os.WriteFile(tomlPath, []byte("label-prefix = \"k8s.nvidia.com/\"\n"+keys), 0o600))

	return tomlPath
}

// initializeWithNoCluster calls InitializeAll with a configuration file that has the given keys and with a kubeconfig
// that does not exist. InitializeAll returns the error of the Kubernetes client when it reads the configuration with
// no error.
func initializeWithNoCluster(t *testing.T, keys string) (*Components, error) {
	t.Helper()
	t.Setenv("DATASTORE_PROVIDER", "kubernetes")

	return InitializeAll(context.Background(), InitializationParams{
		KubeconfigPath:        filepath.Join(t.TempDir(), "no-kubeconfig"),
		TomlConfigPath:        writeTomlConfig(t, keys),
		ManagedNodeLabelKey:   testManagedNodeLabelKey,
		ManagedNodeLabelValue: testManagedNodeLabelValue,
	})
}
