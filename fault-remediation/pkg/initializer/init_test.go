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
	"k8s.io/client-go/kubernetes/scheme"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

// Kubernetes mode runs with no database (ADR-067), so InitializeAll reads no MongoDB setting and builds no change
// stream. The NodeStore of fault-remediation uses the client configuration of the manager. A database provider still
// needs its settings, as today.
func TestInitializeAll_KubernetesProvider_SkipsTheTokenAndTheWatcher(t *testing.T) {
	testEnv := &envtest.Environment{
		CRDDirectoryPaths: []string{
			filepath.Join("..", "..", "..", "distros", "kubernetes", "nvsentinel", "charts", "k8s-datastore", "crds"),
		},
		ErrorIfCRDPathMissing: true,
	}

	restConfig, err := testEnv.Start()
	require.NoError(t, err)

	t.Cleanup(func() { assert.NoError(t, testEnv.Stop()) })

	managerClient, err := ctrlclient.New(restConfig, ctrlclient.Options{Scheme: scheme.Scheme})
	require.NoError(t, err)

	tomlPath := filepath.Join(t.TempDir(), "config.toml")
	toml := "[template]\nmountPath = \"" + t.TempDir() + "\"\n\n[partialRemediationEntityTypes]\n"
	require.NoError(t, os.WriteFile(tomlPath, []byte(toml), 0o600))

	tests := []struct {
		name     string
		provider string
		// wantErr is a part of the error of InitializeAll. Empty means success.
		wantErr string
	}{
		{name: "kubernetes with no MongoDB settings", provider: "kubernetes"},
		{name: "mongodb with no MongoDB settings", provider: "mongodb", wantErr: "MONGODB_DATABASE_NAME"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("DATASTORE_PROVIDER", tt.provider)

			for _, key := range []string{"MONGODB_URI", "MONGODB_DATABASE_NAME", "MONGODB_TOKEN_COLLECTION_NAME"} {
				t.Setenv(key, "") // an empty value reads as not set
			}

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			params := InitializationParams{Config: restConfig, TomlConfigPath: tomlPath}

			components, err := InitializeAll(ctx, params, managerClient, managerClient)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			require.NotNil(t, components.NodeStore, "Kubernetes mode runs the NodeStore loop")

			r := components.FaultRemediationReconciler
			assert.Nil(t, r.Watcher, "Kubernetes mode has no change stream")

			// The kubernetes datastore refuses a nil client configuration, and params.Config is the only one.
			_, err = components.NodeStore.Watch(ctx)
			assert.NoError(t, err, "the NodeStore of fault-remediation watches the NodeHealth objects")
			assert.NoError(t, r.CloseAll(ctx), "CloseAll skips the change stream that Kubernetes mode does not have")
		})
	}
}
