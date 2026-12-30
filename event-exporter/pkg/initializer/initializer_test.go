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

package initializer

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/nvidia/nvsentinel/store-client/pkg/client"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

type fakeTokenSingleResult struct {
	data []byte
	err  error
}

func (r *fakeTokenSingleResult) Decode(v any) error {
	if r.err != nil {
		return r.err
	}

	return json.Unmarshal(r.data, v)
}

func (r *fakeTokenSingleResult) Err() error {
	return r.err
}

type fakeTokenDatabaseClient struct {
	client.DatabaseClient
	result client.SingleResult
	err    error
}

func (c *fakeTokenDatabaseClient) FindOne(
	_ context.Context, _ any, _ *client.FindOneOptions,
) (client.SingleResult, error) {
	return c.result, c.err
}

func TestTokenDatabaseCertMountPath_NoTLSReturnsEmptyPath(t *testing.T) {
	dsConfig := &datastore.DataStoreConfig{
		Provider: datastore.ProviderMongoDB,
	}

	if got := tokenDatabaseCertMountPath(dsConfig); got != "" {
		t.Fatalf("expected empty cert mount path when TLS is disabled, got %q", got)
	}
}

func TestTokenDatabaseCertMountPath_TLSConfigReturnsCADirectory(t *testing.T) {
	dsConfig := &datastore.DataStoreConfig{
		Provider: datastore.ProviderMongoDB,
		Connection: datastore.ConnectionConfig{
			TLSConfig: &datastore.TLSConfig{
				CAPath: "/tmp/mongo-certs/ca.crt",
			},
		},
	}

	if got := tokenDatabaseCertMountPath(dsConfig); got != "/tmp/mongo-certs" {
		t.Fatalf("expected CA cert directory, got %q", got)
	}
}

func TestCheckResumeTokenExistsWithClient(t *testing.T) {
	tests := []struct {
		name   string
		result client.SingleResult
		want   bool
	}{
		{
			name:   "no documents returns false",
			result: &fakeTokenSingleResult{err: client.ErrNoDocuments},
			want:   false,
		},
		{
			name: "mongodb resume token returns true",
			result: &fakeTokenSingleResult{
				data: []byte(`{"clientName":"event-exporter","resumeToken":{"_data":"8265A1B2C3"}}`),
			},
			want: true,
		},
		{
			name: "nil resume token returns false",
			result: &fakeTokenSingleResult{
				data: []byte(`{"clientName":"event-exporter","resumeToken":null}`),
			},
			want: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fakeClient := &fakeTokenDatabaseClient{result: tc.result}

			got, err := checkResumeTokenExistsWithClient(context.Background(), fakeClient, "event-exporter")
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if got != tc.want {
				t.Fatalf("checkResumeTokenExistsWithClient() = %v, want %v", got, tc.want)
			}
		})
	}
}

type fakeChangeStreamWatcher struct{}

func (f *fakeChangeStreamWatcher) Start(context.Context) {}

func (f *fakeChangeStreamWatcher) Events() <-chan client.Event { return nil }

func (f *fakeChangeStreamWatcher) MarkProcessed(context.Context, []byte) error { return nil }

func (f *fakeChangeStreamWatcher) Close(context.Context) error { return nil }

type fakeReporterWatcher struct {
	fakeChangeStreamWatcher
	confirmed bool
	known     bool
}

func (f *fakeReporterWatcher) HasConfirmedResumeToken() (bool, bool) {
	return f.confirmed, f.known
}

func TestResolveHasResumeToken(t *testing.T) {
	t.Run("uses confirmed=true from watcher without calling fallback", func(t *testing.T) {
		fallbackCalled := false
		got, err := resolveHasResumeToken(
			context.Background(),
			&fakeReporterWatcher{confirmed: true, known: true},
			func(context.Context) (bool, error) {
				fallbackCalled = true
				return false, nil
			},
		)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		if !got {
			t.Fatalf("got false, want true")
		}

		if fallbackCalled {
			t.Fatalf("expected fallback not to be called when watcher reports known=true")
		}
	})

	t.Run("uses confirmed=false from watcher without calling fallback", func(t *testing.T) {
		fallbackCalled := false
		got, err := resolveHasResumeToken(
			context.Background(),
			&fakeReporterWatcher{confirmed: false, known: true},
			func(context.Context) (bool, error) {
				fallbackCalled = true
				return true, nil
			},
		)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		if got {
			t.Fatalf("got true, want false")
		}

		if fallbackCalled {
			t.Fatalf("expected fallback not to be called when watcher reports known=true")
		}
	})

	t.Run("falls back to token lookup when watcher reports known=false", func(t *testing.T) {
		fallbackCalled := false
		got, err := resolveHasResumeToken(
			context.Background(),
			&fakeReporterWatcher{confirmed: false, known: false},
			func(context.Context) (bool, error) {
				fallbackCalled = true
				return true, nil
			},
		)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		if !got {
			t.Fatalf("got false, want true")
		}

		if !fallbackCalled {
			t.Fatalf("expected fallback to be called when watcher reports known=false")
		}
	})

	t.Run("falls back to token lookup when watcher does not implement ResumePositionReporter", func(t *testing.T) {
		fallbackCalled := false
		got, err := resolveHasResumeToken(
			context.Background(),
			&fakeChangeStreamWatcher{},
			func(context.Context) (bool, error) {
				fallbackCalled = true
				return true, nil
			},
		)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		if !got {
			t.Fatalf("got false, want true")
		}

		if !fallbackCalled {
			t.Fatalf("expected fallback to be called when watcher does not implement ResumePositionReporter")
		}
	})
}
