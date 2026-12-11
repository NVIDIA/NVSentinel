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
	"log/slog"
	"net/http"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"

	"github.com/nvidia/nvsentinel/commons/pkg/auditlogger"
	"github.com/nvidia/nvsentinel/janitor-provider/pkg/model"
)

const (
	ClusterIDEnvVar    = "VERDA_CLUSTER_ID"
	ClientIDEnvVar     = "VERDA_CLIENT_ID"
	ClientSecretEnvVar = "VERDA_CLIENT_SECRET" //nolint:gosec // env var name, not the credential itself

	actionForceShutdown = "force_shutdown"
	actionBoot          = "boot"
	statusOffline       = "offline"
	statusRunning       = "running"

	bootRetryInterval = 5 * time.Minute

	apiTimeout = 30 * time.Second

	requestRefSeparator = "|"
	requestRefFields    = 3
)

var uuidPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

var finalStatuses = map[string]bool{
	"deleting":            true,
	"discontinued":        true,
	"error":               true,
	"installation_failed": true,
	"no_capacity":         true,
	"notfound":            true,
}

var errNotRestartable = errors.New("VM cannot be restarted")

var (
	_ model.CSPClient            = (*Client)(nil)
	_ model.DeadlineRebootClient = (*Client)(nil)
)

type ClusterAPI interface {
	NodeStatus(ctx context.Context, clusterID, nodeID string) (string, bool, error)
	NodeAction(ctx context.Context, clusterID, nodeID, action string) error
}

type Client struct {
	api       ClusterAPI
	clusterID string
	now       func() time.Time

	mu       sync.Mutex
	lastBoot map[string]time.Time
}

func NewClient(api ClusterAPI, clusterID string) *Client {
	return &Client{
		api:       api,
		clusterID: clusterID,
		now:       time.Now,
		lastBoot:  map[string]time.Time{},
	}
}

func NewClientFromEnv(_ context.Context) (*Client, error) {
	clusterID := strings.ToLower(strings.TrimSpace(os.Getenv(ClusterIDEnvVar)))
	if !uuidPattern.MatchString(clusterID) {
		return nil, fmt.Errorf("%s must be the UUID of the Verda cluster, got %q", ClusterIDEnvVar, clusterID)
	}

	clientID := os.Getenv(ClientIDEnvVar)
	clientSecret := os.Getenv(ClientSecretEnvVar)

	if clientID == "" || clientSecret == "" {
		return nil, fmt.Errorf("no Verda API credentials: set %s and %s", ClientIDEnvVar, ClientSecretEnvVar)
	}

	newHTTPClient := func(transport http.RoundTripper) *http.Client {
		return &http.Client{
			Timeout:   apiTimeout,
			Transport: transport,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}

	slog.Info("Using Verda Cloud API", "endpoint", APIEndpoint, "clusterID", clusterID)

	// The token request carries the client secret in its body, so it skips the audit log.
	api := NewAPIClient(APIEndpoint, clientID, clientSecret,
		newHTTPClient(auditlogger.NewAuditingRoundTripper(http.DefaultTransport)),
		newHTTPClient(http.DefaultTransport))

	return NewClient(api, clusterID), nil
}

func (c *Client) SendRebootSignal(
	ctx context.Context, node corev1.Node, _ string,
) (model.ResetSignalRequestRef, error) {
	return c.sendRebootSignal(ctx, node, time.Time{})
}

func (c *Client) SendRebootSignalWithDeadline(
	ctx context.Context, node corev1.Node, _ string, deadline time.Time,
) (model.ResetSignalRequestRef, error) {
	return c.sendRebootSignal(ctx, node, deadline)
}

func (c *Client) sendRebootSignal(
	ctx context.Context, node corev1.Node, deadline time.Time,
) (model.ResetSignalRequestRef, error) {
	vmID, err := nodeVMID(node)
	if err != nil {
		return "", err
	}

	bootID := node.Status.NodeInfo.BootID
	if bootID == "" {
		return "", fmt.Errorf("node %s has no bootID", node.Name)
	}

	vmStatus, err := c.restartableStatus(ctx, node.Name, vmID)
	if err != nil {
		return "", grpcError(fmt.Errorf("reboot node %s: %w", node.Name, err))
	}

	if !deadline.IsZero() && !c.now().Before(deadline) {
		return "", deadlineError(node.Name, vmID, vmStatus, deadline)
	}

	ref := model.ResetSignalRequestRef(strings.Join([]string{
		vmID,
		bootID,
		c.now().UTC().Format(time.RFC3339),
	}, requestRefSeparator))

	c.forgetBoot(vmID)

	if vmStatus == statusOffline {
		slog.InfoContext(ctx, "Verda VM is already offline, IsNodeReady will boot it",
			"node", node.Name, "vmID", vmID, "bootID", bootID)

		return ref, nil
	}

	slog.InfoContext(ctx, "Stopping Verda VM",
		"node", node.Name, "vmID", vmID, "status", vmStatus, "bootID", bootID)

	actionCtx, cancel := withDeadline(ctx, deadline)
	defer cancel()

	if err := c.api.NodeAction(actionCtx, c.clusterID, vmID, actionForceShutdown); err != nil {
		return "", grpcError(fmt.Errorf("reboot node %s: %w", node.Name, err))
	}

	return ref, nil
}

// A token refresh and its retry must not stop the VM after the attempt deadline.
func withDeadline(ctx context.Context, deadline time.Time) (context.Context, context.CancelFunc) {
	if deadline.IsZero() {
		return ctx, func() {}
	}

	return context.WithDeadline(ctx, deadline)
}

func deadlineError(nodeName, vmID, vmStatus string, deadline time.Time) error {
	passed := fmt.Sprintf("reboot node %s: the reboot deadline %s has passed",
		nodeName, deadline.UTC().Format(time.RFC3339))
	if vmStatus != statusRunning {
		return status.Errorf(codes.FailedPrecondition, "%s and VM %s is %s; start the VM if it stays offline",
			passed, vmID, vmStatus)
	}

	return status.Error(codes.FailedPrecondition, passed)
}

func (c *Client) IsNodeReady(ctx context.Context, node corev1.Node, requestID string) (bool, error) {
	ref, err := parseRequestRef(requestID)
	if err != nil {
		return false, fmt.Errorf("node %s: %w", node.Name, err)
	}

	if vmID, err := nodeVMID(node); err != nil || vmID != ref.vmID {
		return false, fmt.Errorf("node %s no longer runs on VM %s", node.Name, ref.vmID)
	}

	vmStatus, err := c.restartableStatus(ctx, node.Name, ref.vmID)
	if err != nil {
		return false, c.pollError(ctx, node.Name, ref.vmID, err)
	}

	if vmStatus == statusRunning && ref.bootedAgain(node) {
		c.forgetBoot(ref.vmID)
		slog.InfoContext(ctx, "Node restarted",
			"node", node.Name, "vmID", ref.vmID, "oldBootID", ref.preRebootBootID,
			"newBootID", node.Status.NodeInfo.BootID, "elapsed", c.now().Sub(ref.startedAt).String())

		return true, nil
	}

	if vmStatus != statusOffline || !c.bootDue(ref.vmID) {
		return false, nil
	}

	slog.InfoContext(ctx, "Booting Verda VM", "node", node.Name, "vmID", ref.vmID)

	if err := c.boot(ctx, ref.vmID); err != nil {
		// Allow the next poll to boot again instead of waiting a full interval.
		c.forgetBoot(ref.vmID)

		return false, c.pollError(ctx, node.Name, ref.vmID, err)
	}

	return false, nil
}

// An Instant Cluster node is removed through the cluster, not by deleting its VM.
func (c *Client) SendTerminateSignal(_ context.Context, node corev1.Node) (model.TerminateNodeRequestRef, error) {
	return "", status.Errorf(codes.Unimplemented, "node %s: the verda provider does not terminate nodes", node.Name)
}

func (c *Client) restartableStatus(ctx context.Context, nodeName, vmID string) (string, error) {
	vmStatus, found, err := c.api.NodeStatus(ctx, c.clusterID, vmID)
	if err != nil {
		return "", err
	}

	if !found {
		return "", fmt.Errorf("%w: node %s (VM %s) is not a node of Verda cluster %s",
			errNotRestartable, nodeName, vmID, c.clusterID)
	}

	if finalStatuses[vmStatus] {
		return "", fmt.Errorf("%w: node %s (VM %s) is %s", errNotRestartable, nodeName, vmID, vmStatus)
	}

	return vmStatus, nil
}

// A boot does nothing for a VM whose last start failed, so stop it first.
func (c *Client) boot(ctx context.Context, vmID string) error {
	for _, action := range []string{actionForceShutdown, actionBoot} {
		if err := c.api.NodeAction(ctx, c.clusterID, vmID, action); err != nil {
			return err
		}
	}

	return nil
}

func (c *Client) pollError(ctx context.Context, nodeName, vmID string, err error) error {
	code := errorCode(err)
	if code == codes.Unavailable || code == codes.Internal {
		slog.WarnContext(ctx, "Verda API call failed, treating node as not ready yet",
			"node", nodeName, "vmID", vmID, "error", err)

		return nil
	}

	c.forgetBoot(vmID)

	return status.Errorf(code, "node %s: %v", nodeName, err)
}

func grpcError(err error) error {
	return status.Error(errorCode(err), err.Error())
}

func errorCode(err error) codes.Code {
	var statusErr *StatusError

	switch {
	case errors.Is(err, errCredentialsRejected):
		return codes.Unauthenticated
	case errors.Is(err, errNotRestartable):
		return codes.FailedPrecondition
	case errors.Is(err, errAPIUnreachable):
		return codes.Unavailable
	case !errors.As(err, &statusErr):
		return codes.Internal
	}

	switch code := statusErr.StatusCode; {
	case code == http.StatusUnauthorized:
		return codes.Unauthenticated
	case code == http.StatusForbidden:
		return codes.PermissionDenied
	case code == http.StatusConflict, code == http.StatusTooManyRequests, code >= http.StatusInternalServerError:
		return codes.Unavailable
	default:
		return codes.FailedPrecondition
	}
}

func (c *Client) bootDue(vmID string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := c.now()
	if last, ok := c.lastBoot[vmID]; ok && now.Sub(last) < bootRetryInterval {
		return false
	}

	c.lastBoot[vmID] = now

	return true
}

func (c *Client) forgetBoot(vmID string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	delete(c.lastBoot, vmID)
}

// Verda sets the SMBIOS system UUID of a VM to its VM ID.
func nodeVMID(node corev1.Node) (string, error) {
	vmID := strings.ToLower(strings.TrimSpace(node.Status.NodeInfo.SystemUUID))
	if !uuidPattern.MatchString(vmID) {
		return "", fmt.Errorf("node %s: systemUUID %q is not a Verda VM ID", node.Name, vmID)
	}

	return vmID, nil
}

type requestRef struct {
	vmID            string
	preRebootBootID string
	startedAt       time.Time
}

func (r requestRef) bootedAgain(node corev1.Node) bool {
	bootID := node.Status.NodeInfo.BootID

	return bootID != "" && bootID != r.preRebootBootID
}

func parseRequestRef(requestID string) (requestRef, error) {
	malformed := fmt.Errorf(
		"malformed request ref %q, want <vmID>%s<bootID>%s<RFC3339 time>",
		requestID, requestRefSeparator, requestRefSeparator,
	)

	parts := strings.Split(requestID, requestRefSeparator)
	if len(parts) != requestRefFields || !uuidPattern.MatchString(parts[0]) || parts[1] == "" {
		return requestRef{}, malformed
	}

	startedAt, err := time.Parse(time.RFC3339, parts[2])
	if err != nil {
		return requestRef{}, malformed
	}

	return requestRef{vmID: parts[0], preRebootBootID: parts[1], startedAt: startedAt}, nil
}
