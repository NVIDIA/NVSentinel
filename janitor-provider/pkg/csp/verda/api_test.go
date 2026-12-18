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

package verda

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
)

type fakeServer struct {
	t *testing.T

	apiTransport   *pathRecorder
	tokenTransport *pathRecorder
	released       chan struct{}

	mu             sync.Mutex
	tokens         int
	tokenStatus    int
	onRefresh      func()
	rejectToken    string
	expiresIn      int64
	clusterStatus  int
	actionStatus   int
	tokenRequests  []map[string]string
	authorizations []string
	actions        []string
}

type pathRecorder struct {
	next http.RoundTripper

	mu    sync.Mutex
	paths []string
}

func (r *pathRecorder) RoundTrip(req *http.Request) (*http.Response, error) {
	r.mu.Lock()
	r.paths = append(r.paths, req.URL.Path)
	r.mu.Unlock()

	return r.next.RoundTrip(req)
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func newFakeServer(t *testing.T) (*fakeServer, *APIClient) {
	t.Helper()

	f := &fakeServer{
		t: t, expiresIn: 600, clusterStatus: http.StatusOK, actionStatus: http.StatusAccepted,
		released: make(chan struct{}),
	}
	server := httptest.NewTLSServer(http.HandlerFunc(f.serve))
	t.Cleanup(server.Close)
	t.Cleanup(func() { close(f.released) })

	f.apiTransport = &pathRecorder{next: server.Client().Transport}
	f.tokenTransport = &pathRecorder{next: server.Client().Transport}

	return f, NewAPIClient(server.URL, "client-id", "client-secret",
		&http.Client{Transport: f.apiTransport}, &http.Client{Transport: f.tokenTransport})
}

func (f *fakeServer) serve(w http.ResponseWriter, r *http.Request) {
	if onRefresh := f.heldRefresh(r); onRefresh != nil {
		_, _ = io.Copy(io.Discard, r.Body)
		onRefresh()

		select {
		case <-r.Context().Done():
		case <-f.released:
		case <-time.After(10 * time.Second):
			f.t.Error("the token refresh did not end with the caller's context")
		}

		return
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")

	if r.Method == http.MethodPost && r.URL.Path == "/v1/oauth2/token" {
		var body map[string]string
		assert.NoError(f.t, json.NewDecoder(r.Body).Decode(&body))
		f.tokenRequests = append(f.tokenRequests, body)

		if f.tokenStatus != 0 {
			w.WriteHeader(f.tokenStatus)
			fmt.Fprint(w, `{"code":"invalid_client","message":"Invalid client credentials"}`)

			return
		}

		f.tokens++
		fmt.Fprintf(w, `{"access_token":"token-%d","token_type":"Bearer","expires_in":%d}`, f.tokens, f.expiresIn)

		return
	}

	authorization := r.Header.Get("Authorization")
	f.authorizations = append(f.authorizations, authorization)

	if authorization == "Bearer "+f.rejectToken {
		w.WriteHeader(http.StatusUnauthorized)
		fmt.Fprint(w, `{"code":"unauthorized_request","message":"Invalid token"}`)

		return
	}

	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/v1/clusters/"+testClusterID:
		w.WriteHeader(f.clusterStatus)

		if f.clusterStatus == http.StatusOK {
			fmt.Fprintf(w, `{"id":%q,"worker_nodes":[{"id":%q,"hostname":"gpu-cluster-1","status":"offline"}]}`,
				testClusterID, testVMID)
		} else {
			fmt.Fprint(w, `{"code":"not_found","message":"Cluster not found"}`)
		}
	case r.Method == http.MethodPost && r.URL.Path == "/v1/clusters/"+testClusterID+"/nodes/"+testVMID+"/actions":
		var body map[string]string
		assert.NoError(f.t, json.NewDecoder(r.Body).Decode(&body))
		f.actions = append(f.actions, body["action"])
		w.WriteHeader(f.actionStatus)
	default:
		w.WriteHeader(http.StatusNotFound)
		fmt.Fprint(w, `{"code":"not_found","message":"no route"}`)
	}
}

func (f *fakeServer) heldRefresh(r *http.Request) func() {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.onRefresh == nil || f.tokens == 0 || r.Method != http.MethodPost || r.URL.Path != "/v1/oauth2/token" {
		return nil
	}

	return f.onRefresh
}

func TestAPIClient_NodeStatus_ReadsTheClusterWithAToken(t *testing.T) {
	server, client := newFakeServer(t)

	status, found, err := client.NodeStatus(context.Background(), testClusterID, testVMID)

	require.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, statusOffline, status)
	assert.Equal(t, []map[string]string{{
		"grant_type": "client_credentials", "client_id": "client-id", "client_secret": "client-secret",
	}}, server.tokenRequests)
	assert.Equal(t, []string{"Bearer token-1"}, server.authorizations)
}

func TestAPIClient_NodeStatus_OtherNode_NotFound(t *testing.T) {
	_, client := newFakeServer(t)

	_, found, err := client.NodeStatus(context.Background(), testClusterID, "11111111-2222-4333-8444-555555555555")

	require.NoError(t, err)
	assert.False(t, found)
}

func TestAPIClient_NodeAction_PostsTheAction(t *testing.T) {
	server, client := newFakeServer(t)

	require.NoError(t, client.NodeAction(context.Background(), testClusterID, testVMID, actionForceShutdown))
	require.NoError(t, client.NodeAction(context.Background(), testClusterID, testVMID, actionBoot))

	assert.Equal(t, []string{actionForceShutdown, actionBoot}, server.actions)
	assert.Equal(t, 1, server.tokens)
}

func TestAPIClient_TokenNearExpiry_FetchesANewToken(t *testing.T) {
	server, client := newFakeServer(t)
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	client.now = func() time.Time { return now }

	_, _, err := client.NodeStatus(context.Background(), testClusterID, testVMID)
	require.NoError(t, err)

	now = now.Add(9*time.Minute - time.Second)
	_, _, err = client.NodeStatus(context.Background(), testClusterID, testVMID)
	require.NoError(t, err)
	assert.Equal(t, 1, server.tokens)

	now = now.Add(time.Second)
	_, _, err = client.NodeStatus(context.Background(), testClusterID, testVMID)
	require.NoError(t, err)
	assert.Equal(t, 2, server.tokens)
}

func TestAPIClient_TokenRejected_RetriesOnceWithANewToken(t *testing.T) {
	server, client := newFakeServer(t)
	server.rejectToken = "token-1"

	_, found, err := client.NodeStatus(context.Background(), testClusterID, testVMID)

	require.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, []string{"Bearer token-1", "Bearer token-2"}, server.authorizations)
}

func TestAPIClient_ErrorAnswer_ReturnsStatusError(t *testing.T) {
	server, client := newFakeServer(t)
	server.clusterStatus = http.StatusNotFound

	_, _, err := client.NodeStatus(context.Background(), testClusterID, testVMID)

	var statusErr *StatusError
	require.ErrorAs(t, err, &statusErr)
	assert.Equal(t, http.StatusNotFound, statusErr.StatusCode)
	assert.Equal(t, "not_found", statusErr.Code)
	assert.Equal(t, codes.FailedPrecondition, errorCode(err))
}

func TestAPIClient_TokenRequest_UsesOnlyTheTokenClient(t *testing.T) {
	server, client := newFakeServer(t)

	_, _, err := client.NodeStatus(context.Background(), testClusterID, testVMID)

	require.NoError(t, err)
	assert.Equal(t, []string{"/v1/oauth2/token"}, server.tokenTransport.paths)
	assert.Equal(t, []string{"/v1/clusters/" + testClusterID}, server.apiTransport.paths)
}

func TestAPIClient_CredentialsRejected_ReturnsUnauthenticated(t *testing.T) {
	for _, code := range []int{http.StatusBadRequest, http.StatusUnauthorized} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			server, client := newFakeServer(t)
			server.tokenStatus = code

			_, _, err := client.NodeStatus(context.Background(), testClusterID, testVMID)

			require.ErrorIs(t, err, errCredentialsRejected)
			assert.Equal(t, codes.Unauthenticated, errorCode(err))
			assert.Empty(t, server.authorizations)
		})
	}
}

func TestAPIClient_ContextEndsDuringTokenRefresh_SendsNoSecondAction(t *testing.T) {
	server, client := newFakeServer(t)

	_, _, err := client.NodeStatus(context.Background(), testClusterID, testVMID)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	server.mu.Lock()
	server.rejectToken = "token-1"
	server.onRefresh = cancel
	server.mu.Unlock()

	err = client.NodeAction(ctx, testClusterID, testVMID, actionForceShutdown)

	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, codes.Unavailable, errorCode(err))

	server.mu.Lock()
	defer server.mu.Unlock()

	assert.Empty(t, server.actions)
	assert.Equal(t, []string{"Bearer token-1", "Bearer token-1"}, server.authorizations)
}

func TestAPIClient_Unreachable_ReturnsUnavailable(t *testing.T) {
	failing := &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, errors.New("connection refused")
	})}
	client := NewAPIClient(APIEndpoint, "client-id", "client-secret", failing, failing)

	_, _, err := client.NodeStatus(context.Background(), testClusterID, testVMID)

	require.ErrorIs(t, err, errAPIUnreachable)
	assert.Equal(t, codes.Unavailable, errorCode(err))
}

func TestAPIClient_ActionRefused_ReturnsStatusError(t *testing.T) {
	server, client := newFakeServer(t)
	server.actionStatus = http.StatusServiceUnavailable

	err := client.NodeAction(context.Background(), testClusterID, testVMID, actionBoot)

	var statusErr *StatusError
	require.ErrorAs(t, err, &statusErr)
	assert.Equal(t, http.StatusServiceUnavailable, statusErr.StatusCode)
	assert.Equal(t, codes.Unavailable, errorCode(err))
}

func TestAPIClient_TokenWithoutExpiry_ReturnsError(t *testing.T) {
	server, client := newFakeServer(t)
	server.expiresIn = 0

	_, _, err := client.NodeStatus(context.Background(), testClusterID, testVMID)

	require.Error(t, err)
	assert.Empty(t, server.authorizations)
}
