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

package gcp

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"regexp"

	compute "cloud.google.com/go/compute/apiv1"
	computepb "cloud.google.com/go/compute/apiv1/computepb"
	"golang.org/x/oauth2/google"
	"google.golang.org/api/option"
	corev1 "k8s.io/api/core/v1"

	"github.com/nvidia/nvsentinel/commons/pkg/auditlogger"
	"github.com/nvidia/nvsentinel/janitor-provider/pkg/model"
)

var (
	_ model.CSPClient = (*Client)(nil)
)

// Client is the GCP implementation of the CSP Client interface.
type Client struct{}

type gcpNodeFields struct {
	project  string
	zone     string
	instance string
}

// NewClient creates a new GCP client.
func NewClient(ctx context.Context) (*Client, error) {
	// GCP client initialization is deferred until first API call
	// This allows validation to happen at construction time in the future
	return &Client{}, nil
}

// getAuthenticatedHTTPClient creates an authenticated HTTP client using ADC
// and wraps it with audit logging for CSP API calls.
func getAuthenticatedHTTPClient(ctx context.Context) (*http.Client, error) {
	// Get an authenticated client using Application Default Credentials
	client, err := google.DefaultClient(ctx, compute.DefaultAuthScopes()...)
	if err != nil {
		return nil, fmt.Errorf("failed to create authenticated client: %w", err)
	}

	// Wrap the transport with audit logging
	client.Transport = auditlogger.NewAuditingRoundTripper(client.Transport)

	return client, nil
}

func getNodeFields(node corev1.Node) (*gcpNodeFields, error) {
	// probably a better way to find these fields but this is what we did
	// in the shoreline script
	reqInfo := &gcpNodeFields{}
	providerID := node.Spec.ProviderID
	re := regexp.MustCompile(`^gce://(?P<project>[^/]+)/(?P<zone>[^/]+)/(?P<instance>[^/]+)`)

	match := re.FindStringSubmatch(providerID)
	result := make(map[string]string)

	if len(match) > 0 {
		// Get the names of the capture groups
		groupNames := re.SubexpNames()
		// Map the names to their matched values
		for i, name := range groupNames {
			// groupNames[0] is always an empty string
			if i == 0 {
				continue
			}

			if name != "" {
				result[name] = match[i]
			} else {
				return nil, fmt.Errorf("failed to extract required field %s from node.Spec.ProviderID", name)
			}
		}
	} else {
		return nil, errors.New("failed to extract required fields from node.Spec.ProviderID")
	}

	reqInfo.project = result["project"]
	reqInfo.zone = result["zone"]
	reqInfo.instance = result["instance"]

	return reqInfo, nil
}

// SendRebootSignal resets a GCE node by stopping and starting the instance.
func (c *Client) SendRebootSignal(ctx context.Context, node corev1.Node, _ string) (model.ResetSignalRequestRef, error) {
	instancesClient, nodeFields, err := prepareInstanceOp(ctx, node)
	if err != nil {
		return "", err
	}

	defer func() {
		if cerr := instancesClient.Close(); cerr != nil {
			slog.ErrorContext(ctx, "failed to close instances client", "error", cerr)
		}
	}()

	resetReq := &computepb.ResetInstanceRequest{
		Instance: nodeFields.instance,
		Project:  nodeFields.project,
		Zone:     nodeFields.zone,
	}

	slog.InfoContext(ctx, "Sending reset signal to", "node", nodeFields.instance)

	op, err := instancesClient.Reset(ctx, resetReq)
	if err != nil {
		return "", fmt.Errorf("reset instance %s: %w", nodeFields.instance, err)
	}

	return model.ResetSignalRequestRef(op.Proto().GetName()), nil
}

// IsNodeReady checks if the node is ready after a reboot operation.
func (c *Client) IsNodeReady(ctx context.Context, node corev1.Node, requestID string) (bool, error) {
	httpClient, err := getAuthenticatedHTTPClient(ctx)
	if err != nil {
		return false, err
	}

	zoneOperationsClient, err := compute.NewZoneOperationsRESTClient(ctx, option.WithHTTPClient(httpClient))
	if err != nil {
		return false, err
	}

	defer func() {
		if cerr := zoneOperationsClient.Close(); cerr != nil {
			slog.ErrorContext(ctx, "failed to close zone operations client", "error", cerr)
		}
	}()

	nodeFields, err := getNodeFields(node)
	if err != nil {
		return false, err
	}

	req := &computepb.GetZoneOperationRequest{
		Operation: requestID,
		Project:   nodeFields.project,
		Zone:      nodeFields.zone,
	}

	op, err := zoneOperationsClient.Get(ctx, req)
	if err != nil {
		return false, err
	}

	return operationSucceeded(op)
}

// operationSucceeded reports whether op is finished. GCP also marks a failed
// operation as DONE, so a finished operation that carries errors is an error.
func operationSucceeded(op *computepb.Operation) (bool, error) {
	if op.GetStatus() != computepb.Operation_DONE {
		return false, nil
	}

	if opErrors := op.GetError().GetErrors(); len(opErrors) > 0 {
		return false, fmt.Errorf("operation %s failed: %s: %s",
			op.GetName(), opErrors[0].GetCode(), opErrors[0].GetMessage())
	}

	return true, nil
}

// SendTerminateSignal deletes a GCE node.
func (c *Client) SendTerminateSignal(ctx context.Context, node corev1.Node) (model.TerminateNodeRequestRef, error) {
	instancesClient, nodeFields, err := prepareInstanceOp(ctx, node)
	if err != nil {
		return "", err
	}

	defer func() {
		if cerr := instancesClient.Close(); cerr != nil {
			slog.ErrorContext(ctx, "failed to close instances client", "error", cerr)
		}
	}()

	deleteReq := &computepb.DeleteInstanceRequest{
		Instance: nodeFields.instance,
		Project:  nodeFields.project,
		Zone:     nodeFields.zone,
	}

	slog.InfoContext(ctx, "Sending delete signal to", "node", nodeFields.instance)

	op, err := instancesClient.Delete(ctx, deleteReq)
	if err != nil {
		return "", fmt.Errorf("delete instance %s: %w", nodeFields.instance, err)
	}

	return model.TerminateNodeRequestRef(op.Proto().GetName()), nil
}

func prepareInstanceOp(
	ctx context.Context, node corev1.Node,
) (*compute.InstancesClient, *gcpNodeFields, error) {
	httpClient, err := getAuthenticatedHTTPClient(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create authenticated HTTP client: %w", err)
	}

	instancesClient, err := compute.NewInstancesRESTClient(ctx, option.WithHTTPClient(httpClient))
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create instances client: %w", err)
	}

	nodeFields, err := getNodeFields(node)
	if err != nil {
		if cerr := instancesClient.Close(); cerr != nil {
			slog.ErrorContext(ctx, "failed to close instances client", "error", cerr)
		}

		return nil, nil, fmt.Errorf("failed to get node fields for node %q: %w", node.Name, err)
	}

	return instancesClient, nodeFields, nil
}
