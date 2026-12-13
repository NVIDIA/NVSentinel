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
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/nvidia/nvsentinel/commons/pkg/auditlogger"
)

const (
	testClusterID = "0d4f3c2b-1a2b-4c3d-8e9f-0a1b2c3d4e5f"
	testVMID      = "6a7b8c9d-0e1f-4a2b-9c3d-4e5f6a7b8c9d"
	testBootID    = "boot-before"
	testNewBootID = "boot-after"
)

type fakeAPI struct {
	status    string
	found     bool
	statusErr error
	actionErr error

	actions         []string
	actionDeadlines []time.Time
}

func (f *fakeAPI) NodeStatus(_ context.Context, clusterID, nodeID string) (string, bool, error) {
	if clusterID != testClusterID || nodeID != testVMID {
		return "", false, nil
	}

	return f.status, f.found, f.statusErr
}

func (f *fakeAPI) NodeAction(ctx context.Context, _, _, action string) error {
	deadline, _ := ctx.Deadline()
	f.actionDeadlines = append(f.actionDeadlines, deadline)

	if err := ctx.Err(); err != nil {
		return err
	}

	if f.actionErr != nil {
		return f.actionErr
	}

	f.actions = append(f.actions, action)

	return nil
}

type fakeClock struct{ now time.Time }

func (f *fakeClock) Now() time.Time { return f.now }

func newTestClient(api *fakeAPI) (*Client, *fakeClock) {
	clock := &fakeClock{now: time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)}
	client := NewClient(api, testClusterID)
	client.now = clock.Now

	return client, clock
}

func testNode(systemUUID, bootID string) corev1.Node {
	return corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-cluster-1"},
		Status: corev1.NodeStatus{NodeInfo: corev1.NodeSystemInfo{
			SystemUUID: systemUUID,
			BootID:     bootID,
		}},
	}
}

func sendReboot(t *testing.T, client *Client) string {
	t.Helper()

	ref, err := client.SendRebootSignal(context.Background(), testNode(testVMID, testBootID), "maintenance-gpu-cluster-1")
	require.NoError(t, err)

	return string(ref)
}

func TestSendRebootSignal_RunningVM_ForceStopsVM(t *testing.T) {
	api := &fakeAPI{status: "running", found: true}
	client, _ := newTestClient(api)

	ref := sendReboot(t, client)

	assert.Equal(t, []string{actionForceShutdown}, api.actions)
	assert.Equal(t, testVMID+"|"+testBootID+"|2026-12-01T12:00:00Z", ref)
}

func TestSendRebootSignal_UppercaseSystemUUID_UsesLowercaseVMID(t *testing.T) {
	api := &fakeAPI{status: "running", found: true}
	client, _ := newTestClient(api)

	_, err := client.SendRebootSignal(context.Background(), testNode(strings.ToUpper(testVMID), testBootID), "cr")

	require.NoError(t, err)
	assert.Equal(t, []string{actionForceShutdown}, api.actions)
}

func TestSendRebootSignal_UnusableNode_ReturnsErrorWithoutAction(t *testing.T) {
	tests := []struct {
		name string
		node corev1.Node
		api  *fakeAPI
	}{
		{"no systemUUID", testNode("", testBootID), &fakeAPI{status: "running", found: true}},
		{"systemUUID not a UUID", testNode("ec2abcd", testBootID), &fakeAPI{status: "running", found: true}},
		{"no bootID", testNode(testVMID, ""), &fakeAPI{status: "running", found: true}},
		{"VM not in the cluster", testNode(testVMID, testBootID), &fakeAPI{}},
		{"VM deleting", testNode(testVMID, testBootID), &fakeAPI{status: "deleting", found: true}},
		{"VM discontinued", testNode(testVMID, testBootID), &fakeAPI{status: "discontinued", found: true}},
		{"VM in error", testNode(testVMID, testBootID), &fakeAPI{status: "error", found: true}},
		{"status read fails", testNode(testVMID, testBootID), &fakeAPI{statusErr: &StatusError{StatusCode: 503}}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, _ := newTestClient(tt.api)

			_, err := client.SendRebootSignal(context.Background(), tt.node, "cr")

			require.Error(t, err)
			assert.Empty(t, tt.api.actions)
		})
	}
}

func TestSendRebootSignal_APIErrors_SetTheRetryCode(t *testing.T) {
	tests := []struct {
		name      string
		statusErr error
		actionErr error
		want      codes.Code
	}{
		{"API unreachable", fmt.Errorf("%w: connection reset", errAPIUnreachable), nil, codes.Unavailable},
		{"rate limited", &StatusError{StatusCode: http.StatusTooManyRequests}, nil, codes.Unavailable},
		{"server error", &StatusError{StatusCode: http.StatusBadGateway}, nil, codes.Unavailable},
		{"credentials rejected", fmt.Errorf("%w: HTTP 401", errCredentialsRejected), nil, codes.Unauthenticated},
		{"VM state conflict", nil, &StatusError{StatusCode: http.StatusConflict}, codes.Unavailable},
		{"node deleted", nil, &StatusError{StatusCode: http.StatusForbidden}, codes.PermissionDenied},
		{"action not supported", nil, &StatusError{StatusCode: http.StatusUnprocessableEntity}, codes.FailedPrecondition},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			api := &fakeAPI{status: "running", found: true, statusErr: tt.statusErr, actionErr: tt.actionErr}
			client, _ := newTestClient(api)

			_, err := client.SendRebootSignal(context.Background(), testNode(testVMID, testBootID), "cr")

			assert.Equal(t, tt.want, status.Code(err))
			assert.Empty(t, api.actions)
		})
	}
}

func TestSendRebootSignalWithDeadline_DeadlinePassed_DoesNotStopVM(t *testing.T) {
	api := &fakeAPI{status: "running", found: true}
	client, clock := newTestClient(api)

	_, err := client.SendRebootSignalWithDeadline(
		context.Background(), testNode(testVMID, testBootID), "cr", clock.now)

	assert.Equal(t, codes.FailedPrecondition, status.Code(err))
	assert.Empty(t, api.actions)
}

func TestSendRebootSignalWithDeadline_BeforeDeadline_StopsVMWithinDeadline(t *testing.T) {
	api := &fakeAPI{status: "running", found: true}
	client, clock := newTestClient(api)
	clock.now = time.Now()
	deadline := clock.now.Add(time.Minute)

	ref, err := client.SendRebootSignalWithDeadline(
		context.Background(), testNode(testVMID, testBootID), "cr", deadline)

	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(string(ref), testVMID+"|"+testBootID+"|"))
	assert.Equal(t, []string{actionForceShutdown}, api.actions)
	assert.Equal(t, []time.Time{deadline}, api.actionDeadlines)
}

func TestSendRebootSignal_NoDeadline_StopsVMWithCallerContext(t *testing.T) {
	api := &fakeAPI{status: "running", found: true}
	client, _ := newTestClient(api)

	sendReboot(t, client)

	assert.Equal(t, []time.Time{{}}, api.actionDeadlines)
}

func TestSendRebootSignalWithDeadline_DeadlinePassedVMOffline_NamesTheOfflineVM(t *testing.T) {
	api := &fakeAPI{status: statusOffline, found: true}
	client, clock := newTestClient(api)

	_, err := client.SendRebootSignalWithDeadline(
		context.Background(), testNode(testVMID, testBootID), "cr", clock.now)

	assert.Equal(t, codes.FailedPrecondition, status.Code(err))
	assert.ErrorContains(t, err, "VM "+testVMID+" is offline")
	assert.Empty(t, api.actions)
}

func TestIsNodeReady_RunningVMOnSameBoot_NotReadyAndSendsNothing(t *testing.T) {
	api := &fakeAPI{status: "running", found: true}
	client, clock := newTestClient(api)
	ref := sendReboot(t, client)
	api.actions = nil

	for range 3 {
		clock.now = clock.now.Add(bootRetryInterval)

		ready, err := client.IsNodeReady(context.Background(), testNode(testVMID, testBootID), ref)

		require.NoError(t, err)
		assert.False(t, ready)
	}

	assert.Empty(t, api.actions)
}

func TestIsNodeReady_NewBootIDOnRunningVM_Ready(t *testing.T) {
	api := &fakeAPI{status: "running", found: true}
	client, _ := newTestClient(api)
	ref := sendReboot(t, client)

	ready, err := client.IsNodeReady(context.Background(), testNode(testVMID, testNewBootID), ref)

	require.NoError(t, err)
	assert.True(t, ready)
}

func TestIsNodeReady_NewBootIDButVMNotRunning_NotReady(t *testing.T) {
	tests := []struct {
		name        string
		status      string
		wantActions []string
	}{
		{"VM still provisioning", "provisioning", nil},
		{"VM went offline again", statusOffline, []string{actionForceShutdown, actionBoot}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			api := &fakeAPI{status: "running", found: true}
			client, _ := newTestClient(api)
			ref := sendReboot(t, client)
			api.status = tt.status
			api.actions = nil

			ready, err := client.IsNodeReady(context.Background(), testNode(testVMID, testNewBootID), ref)

			require.NoError(t, err)
			assert.False(t, ready)
			assert.Equal(t, tt.wantActions, api.actions)
		})
	}
}

func TestSendRebootSignal_OfflineVM_ReturnsRefWithoutStop(t *testing.T) {
	api := &fakeAPI{status: statusOffline, found: true}
	client, _ := newTestClient(api)

	ref := sendReboot(t, client)

	assert.Empty(t, api.actions)
	assert.Equal(t, testVMID+"|"+testBootID+"|2026-12-01T12:00:00Z", ref)
}

func TestIsNodeReady_OfflineVM_StopsAndBootsOncePerRetryInterval(t *testing.T) {
	api := &fakeAPI{status: "running", found: true}
	client, clock := newTestClient(api)
	ref := sendReboot(t, client)
	api.status = statusOffline
	api.actions = nil
	node := testNode(testVMID, testBootID)

	poll := func() {
		t.Helper()

		ready, err := client.IsNodeReady(context.Background(), node, ref)
		require.NoError(t, err)
		assert.False(t, ready)
	}

	poll()
	assert.Equal(t, []string{actionForceShutdown, actionBoot}, api.actions)

	clock.now = clock.now.Add(bootRetryInterval - time.Second)
	poll()
	assert.Equal(t, []string{actionForceShutdown, actionBoot}, api.actions)

	clock.now = clock.now.Add(time.Second)
	poll()
	assert.Equal(t, []string{actionForceShutdown, actionBoot, actionForceShutdown, actionBoot}, api.actions)
}

func TestIsNodeReady_BootFailsTransiently_BootsAgainOnNextPoll(t *testing.T) {
	api := &fakeAPI{status: "running", found: true}
	client, _ := newTestClient(api)
	ref := sendReboot(t, client)
	api.status = statusOffline
	api.actionErr = &StatusError{StatusCode: http.StatusServiceUnavailable}
	node := testNode(testVMID, testBootID)

	ready, err := client.IsNodeReady(context.Background(), node, ref)
	require.NoError(t, err)
	assert.False(t, ready)

	api.actionErr = nil

	ready, err = client.IsNodeReady(context.Background(), node, ref)
	require.NoError(t, err)
	assert.False(t, ready)
	assert.Equal(t, []string{actionForceShutdown, actionForceShutdown, actionBoot}, api.actions)
}

func TestIsNodeReady_APIErrors_FailOnlyWhenWaitingCannotHelp(t *testing.T) {
	tests := []struct {
		name      string
		statusErr error
		wantErr   bool
	}{
		{"unauthorized", &StatusError{StatusCode: http.StatusUnauthorized}, true},
		{"credentials rejected", fmt.Errorf("%w: HTTP 400", errCredentialsRejected), true},
		{"forbidden", &StatusError{StatusCode: http.StatusForbidden}, true},
		{"not found", &StatusError{StatusCode: http.StatusNotFound}, true},
		{"rate limited", &StatusError{StatusCode: http.StatusTooManyRequests}, false},
		{"VM state conflict", &StatusError{StatusCode: http.StatusConflict}, false},
		{"server error", &StatusError{StatusCode: http.StatusBadGateway}, false},
		{"API unreachable", fmt.Errorf("%w: connection reset by peer", errAPIUnreachable), false},
		{"unexpected error", errors.New("decode response"), false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			api := &fakeAPI{status: "running", found: true}
			client, _ := newTestClient(api)
			ref := sendReboot(t, client)
			api.statusErr = tt.statusErr

			ready, err := client.IsNodeReady(context.Background(), testNode(testVMID, testBootID), ref)

			assert.False(t, ready)

			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestIsNodeReady_VMGoneOrFinal_ReturnsError(t *testing.T) {
	tests := []struct {
		name   string
		status string
		found  bool
	}{
		{"VM left the cluster", "", false},
		{"VM deleting", "deleting", true},
		{"VM installation failed", "installation_failed", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			api := &fakeAPI{status: "running", found: true}
			client, _ := newTestClient(api)
			ref := sendReboot(t, client)
			api.status, api.found = tt.status, tt.found

			ready, err := client.IsNodeReady(context.Background(), testNode(testVMID, testBootID), ref)

			assert.Equal(t, codes.FailedPrecondition, status.Code(err))
			assert.ErrorContains(t, err, errNotRestartable.Error())
			assert.False(t, ready)
			assert.Equal(t, []string{actionForceShutdown}, api.actions)
		})
	}
}

func TestIsNodeReady_NodeOnAnotherVM_ReturnsError(t *testing.T) {
	api := &fakeAPI{status: "running", found: true}
	client, _ := newTestClient(api)
	ref := sendReboot(t, client)

	ready, err := client.IsNodeReady(context.Background(), testNode(testClusterID, testNewBootID), ref)

	require.Error(t, err)
	assert.False(t, ready)
}

func TestIsNodeReady_MalformedRef_ReturnsError(t *testing.T) {
	tests := []string{
		"",
		testVMID,
		testVMID + "||2026-12-01T12:00:00Z",
		"not-a-uuid|" + testBootID + "|2026-12-01T12:00:00Z",
		testVMID + "|" + testBootID + "|yesterday",
		testVMID + "|" + testBootID + "|2026-12-01T12:00:00Z|extra",
	}

	for _, requestID := range tests {
		t.Run(requestID, func(t *testing.T) {
			api := &fakeAPI{status: statusOffline, found: true}
			client, _ := newTestClient(api)

			ready, err := client.IsNodeReady(context.Background(), testNode(testVMID, testBootID), requestID)

			require.Error(t, err)
			assert.False(t, ready)
			assert.Empty(t, api.actions)
		})
	}
}

func TestSendTerminateSignal_AnyNode_Unimplemented(t *testing.T) {
	api := &fakeAPI{status: "running", found: true}
	client, _ := newTestClient(api)

	_, err := client.SendTerminateSignal(context.Background(), testNode(testVMID, testBootID))

	assert.Equal(t, codes.Unimplemented, status.Code(err))
	assert.Empty(t, api.actions)
}

func TestNewClientFromEnv_Configuration_ValidatesSettings(t *testing.T) {
	tests := []struct {
		name    string
		env     map[string]string
		wantErr bool
	}{
		{
			name: "valid settings",
			env:  map[string]string{ClusterIDEnvVar: testClusterID, ClientIDEnvVar: "id", ClientSecretEnvVar: "secret"},
		},
		{
			name: "uppercase cluster ID",
			env: map[string]string{
				ClusterIDEnvVar: strings.ToUpper(testClusterID), ClientIDEnvVar: "id", ClientSecretEnvVar: "secret",
			},
		},
		{
			name:    "missing cluster ID",
			env:     map[string]string{ClientIDEnvVar: "id", ClientSecretEnvVar: "secret"},
			wantErr: true,
		},
		{
			name:    "cluster ID not a UUID",
			env:     map[string]string{ClusterIDEnvVar: "my-cluster", ClientIDEnvVar: "id", ClientSecretEnvVar: "secret"},
			wantErr: true,
		},
		{
			name:    "missing client secret",
			env:     map[string]string{ClusterIDEnvVar: testClusterID, ClientIDEnvVar: "id"},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, name := range []string{ClusterIDEnvVar, ClientIDEnvVar, ClientSecretEnvVar} {
				t.Setenv(name, tt.env[name])
			}

			client, err := NewClientFromEnv(context.Background())

			if tt.wantErr {
				require.Error(t, err)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, testClusterID, client.clusterID)

			apiClient, ok := client.api.(*APIClient)
			require.True(t, ok)
			assert.Equal(t, APIEndpoint, apiClient.endpoint)
			assert.IsType(t, &auditlogger.AuditingRoundTripper{}, apiClient.httpClient.Transport)
			assert.Equal(t, http.DefaultTransport, apiClient.tokenClient.Transport)
			assert.NotNil(t, apiClient.httpClient.CheckRedirect)
			assert.NotNil(t, apiClient.tokenClient.CheckRedirect)
		})
	}
}
