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

package sink

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/nvidia/nvsentinel/event-exporter/pkg/auth"
	"github.com/nvidia/nvsentinel/event-exporter/pkg/transformer"
)

func TestPublish(t *testing.T) {
	tests := []struct {
		name         string
		serverStatus int
		tokenStatus  int
		wantErr      bool
		validateFunc func(t *testing.T, r *http.Request)
	}{
		{
			name:         "successful publish with correct headers",
			serverStatus: http.StatusOK,
			tokenStatus:  http.StatusOK,
			wantErr:      false,
			validateFunc: func(t *testing.T, r *http.Request) {
				if r.Method != http.MethodPost {
					t.Errorf("Method = %v, want POST", r.Method)
				}

				contentType := r.Header.Get("Content-Type")
				if contentType != "application/cloudevents+json" {
					t.Errorf("Content-Type = %v, want application/cloudevents+json", contentType)
				}

				auth := r.Header.Get("Authorization")
				if auth != "Bearer test-token-123" {
					t.Errorf("Authorization = %v, want Bearer test-token-123", auth)
				}

				var event transformer.CloudEvent
				if err := json.NewDecoder(r.Body).Decode(&event); err != nil {
					t.Fatalf("Failed to decode body: %v", err)
				}

				if event.ID != "test-event-id" {
					t.Errorf("Event ID = %v, want test-event-id", event.ID)
				}
			},
		},
		{
			name:         "server error",
			serverStatus: http.StatusInternalServerError,
			tokenStatus:  http.StatusOK,
			wantErr:      true,
		},
		{
			name:         "token fetch failure",
			serverStatus: http.StatusOK,
			tokenStatus:  http.StatusUnauthorized,
			wantErr:      true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tt.validateFunc != nil {
					tt.validateFunc(t, r)
				}
				w.WriteHeader(tt.serverStatus)
			}))
			defer server.Close()

			tokenServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tt.tokenStatus)
				if tt.tokenStatus == http.StatusOK {
					json.NewEncoder(w).Encode(map[string]any{
						"access_token": "test-token-123",
						"expires_in":   3600,
					})
				}
			}))
			defer tokenServer.Close()

			tokenProvider := auth.NewTokenProvider(tokenServer.URL, "client-id", "client-secret", "scope", false)
			sink := NewHTTPSink(server.URL, 10*time.Second, tokenProvider, false, 1)

			event := &transformer.CloudEvent{
				SpecVersion: "1.0",
				Type:        "com.nvidia.nvsentinel.health.v1",
				Source:      "nvsentinel://test-cluster/healthevents",
				ID:          "test-event-id",
				Time:        "2025-01-15T10:30:00Z",
				Data:        map[string]any{},
			}

			ctx := context.Background()
			err := sink.Publish(ctx, event)

			if (err != nil) != tt.wantErr {
				t.Errorf("Publish() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestPublish_TokenAfterFailure(t *testing.T) {
	tests := []struct {
		name          string
		failureStatus int
		wantToken     string
	}{
		{name: "rejected token is replaced", failureStatus: http.StatusUnauthorized, wantToken: "Bearer token-2"},
		{name: "forbidden keeps the token", failureStatus: http.StatusForbidden, wantToken: "Bearer token-1"},
		{name: "server error keeps the token", failureStatus: http.StatusInternalServerError, wantToken: "Bearer token-1"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tokenRequests := 0
			tokenServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				tokenRequests++
				fmt.Fprintf(w, `{"access_token": "token-%d", "expires_in": 3600}`, tokenRequests)
			}))
			defer tokenServer.Close()

			var gotTokens []string

			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotTokens = append(gotTokens, r.Header.Get("Authorization"))
				if len(gotTokens) == 1 {
					w.WriteHeader(tt.failureStatus)
				}
			}))
			defer server.Close()

			tokenProvider := auth.NewTokenProvider(tokenServer.URL, "client-id", "client-secret", "scope", false)
			sink := NewHTTPSink(server.URL, 10*time.Second, tokenProvider, false, 1)

			if err := sink.Publish(context.Background(), &transformer.CloudEvent{}); err == nil {
				t.Fatal("first Publish() error = nil, want an error")
			}

			if err := sink.Publish(context.Background(), &transformer.CloudEvent{}); err != nil {
				t.Fatalf("second Publish() error = %v", err)
			}

			if gotTokens[1] != tt.wantToken {
				t.Errorf("second Publish() sent %q, want %q", gotTokens[1], tt.wantToken)
			}
		})
	}
}

func TestPublish_StatusAfterRedirect(t *testing.T) {
	tests := []struct {
		name           string
		redirectStatus int
		wantMethod     string
		wantEvent      bool
		wantStatusErr  bool
	}{
		{
			name:           "302 changes the POST to a GET without the event",
			redirectStatus: http.StatusFound,
			wantMethod:     http.MethodGet,
		},
		{
			name:           "307 repeats the POST with the event",
			redirectStatus: http.StatusTemporaryRedirect,
			wantMethod:     http.MethodPost,
			wantEvent:      true,
			wantStatusErr:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tokenServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				fmt.Fprint(w, `{"access_token": "token", "expires_in": 3600}`)
			}))
			defer tokenServer.Close()

			var (
				gotMethod string
				gotBody   []byte
			)

			mux := http.NewServeMux()
			mux.HandleFunc("/events", func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, "/moved", tt.redirectStatus)
			})
			mux.HandleFunc("/moved", func(w http.ResponseWriter, r *http.Request) {
				gotMethod = r.Method

				var err error
				if gotBody, err = io.ReadAll(r.Body); err != nil {
					t.Errorf("Failed to read the redirected request: %v", err)
				}

				w.WriteHeader(http.StatusBadRequest)
			})

			server := httptest.NewServer(mux)
			defer server.Close()

			event := &transformer.CloudEvent{ID: "test-event-id"}

			wantBody := ""
			if tt.wantEvent {
				sent, err := json.Marshal(event)
				if err != nil {
					t.Fatalf("Failed to marshal event: %v", err)
				}

				wantBody = string(sent)
			}

			tokenProvider := auth.NewTokenProvider(tokenServer.URL, "client-id", "client-secret", "scope", false)
			sink := NewHTTPSink(server.URL+"/events", 10*time.Second, tokenProvider, false, 1)

			err := sink.Publish(context.Background(), event)
			if err == nil {
				t.Fatal("Publish() error = nil, want an error")
			}

			if gotMethod != tt.wantMethod {
				t.Errorf("redirected request method = %q, want %q", gotMethod, tt.wantMethod)
			}

			if string(gotBody) != wantBody {
				t.Errorf("redirected request body = %q, want %q", gotBody, wantBody)
			}

			var statusErr *StatusError
			if got := errors.As(err, &statusErr); got != tt.wantStatusErr {
				t.Fatalf("Publish() error = %v, is a StatusError = %v, want %v", err, got, tt.wantStatusErr)
			}

			if tt.wantStatusErr && statusErr.Code != http.StatusBadRequest {
				t.Errorf("status = %d, want %d", statusErr.Code, http.StatusBadRequest)
			}
		})
	}
}

func TestPublish_ErrorStatus_IsStatusError(t *testing.T) {
	tokenServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `{"access_token": "token", "expires_in": 3600}`)
	}))
	defer tokenServer.Close()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusRequestEntityTooLarge)
	}))
	defer server.Close()

	tokenProvider := auth.NewTokenProvider(tokenServer.URL, "client-id", "client-secret", "scope", false)
	sink := NewHTTPSink(server.URL, 10*time.Second, tokenProvider, false, 1)

	err := sink.Publish(context.Background(), &transformer.CloudEvent{})

	var statusErr *StatusError
	if !errors.As(err, &statusErr) {
		t.Fatalf("Publish() error = %v, want a StatusError", err)
	}

	if statusErr.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("status = %d, want %d", statusErr.Code, http.StatusRequestEntityTooLarge)
	}
}
