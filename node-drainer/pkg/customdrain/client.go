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

package customdrain

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"text/template"

	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/restmapper"
	"sigs.k8s.io/yaml"

	"github.com/nvidia/nvsentinel/node-drainer/pkg/config"
)

type Client struct {
	dynamicClient dynamic.Interface
	restMapper    *restmapper.DeferredDiscoveryRESTMapper
	// resource is the DrainRequest resource resolved when the client was built. Deletion falls
	// back to it when discovery does not find the kind.
	resource   schema.GroupVersionResource
	template   *template.Template
	config     config.CustomDrainConfig
	dryRunMode []string
}

// NewClient returns a client that renders drain CRs from the configured template. With dryRun
// set, CRs are created and deleted with DryRunAll and are never stored.
func NewClient(
	cfg config.CustomDrainConfig,
	dynamicClient dynamic.Interface,
	restMapper *restmapper.DeferredDiscoveryRESTMapper,
	dryRun bool,
) (*Client, error) {
	templatePath := filepath.Join(cfg.TemplateMountPath, cfg.TemplateFileName)

	templateContent, err := os.ReadFile(templatePath)
	if err != nil {
		return nil, fmt.Errorf("failed to read template file %s: %w", templatePath, err)
	}

	tmpl, err := template.New("drain-template").Parse(string(templateContent))
	if err != nil {
		return nil, fmt.Errorf("failed to parse template: %w", err)
	}

	gvk := schema.GroupVersionKind{
		Group:   cfg.ApiGroup,
		Version: cfg.Version,
		Kind:    cfg.Kind,
	}

	mapping, err := restMapper.RESTMapping(gvk.GroupKind(), gvk.Version)
	if err != nil {
		slog.Error("Failed to validate custom drain CRD",
			"apiGroup", cfg.ApiGroup,
			"version", cfg.Version,
			"kind", cfg.Kind,
			"error", err)

		return nil, fmt.Errorf("failed to find rest mapping for custom drain CRD: %w", err)
	} else {
		slog.Info("Successfully validated custom drain CRD exists",
			"apiGroup", cfg.ApiGroup,
			"version", cfg.Version,
			"kind", cfg.Kind)
	}

	// In dry run the API server validates the CR but does not persist or delete it,
	// the same way evictions are sent with DryRunAll.
	dryRunMode := []string{}
	if dryRun {
		dryRunMode = []string{metav1.DryRunAll}
	}

	return &Client{
		dynamicClient: dynamicClient,
		restMapper:    restMapper,
		resource:      mapping.Resource,
		template:      tmpl,
		config:        cfg,
		dryRunMode:    dryRunMode,
	}, nil
}

// CreateDrainCR renders the drain CR for the event and creates it, returning its name. The CR gets owners as its owner
// references; database mode passes none.
func (c *Client) CreateDrainCR(ctx context.Context, data TemplateData,
	owners ...metav1.OwnerReference) (string, error) {
	var buf bytes.Buffer
	if err := c.template.Execute(&buf, data); err != nil {
		return "", fmt.Errorf("failed to execute template: %w", err)
	}

	var obj map[string]any
	if err := yaml.Unmarshal(buf.Bytes(), &obj); err != nil {
		return "", fmt.Errorf("failed to unmarshal rendered template: %w", err)
	}

	cr := &unstructured.Unstructured{Object: obj}

	crName := GenerateCRName(data.HealthEvent.NodeName, data.EventID)
	cr.SetName(crName)

	if cr.GetNamespace() == "" {
		cr.SetNamespace(c.config.Namespace)
	}

	labels := cr.GetLabels()
	if labels == nil {
		labels = make(map[string]string)
	}

	labels[NodeNameLabelKey] = data.HealthEvent.NodeName
	cr.SetLabels(labels)

	if len(owners) > 0 {
		cr.SetOwnerReferences(owners)
	}

	gvk := schema.GroupVersionKind{
		Group:   c.config.ApiGroup,
		Version: c.config.Version,
		Kind:    c.config.Kind,
	}
	cr.SetGroupVersionKind(gvk)

	mapping, err := c.restMapper.RESTMapping(gvk.GroupKind(), gvk.Version)
	if err != nil {
		return "", fmt.Errorf("failed to get REST mapping for %s: %w", gvk, err)
	}

	_, err = c.dynamicClient.
		Resource(mapping.Resource).
		Namespace(c.config.Namespace).
		Create(ctx, cr, metav1.CreateOptions{DryRun: c.dryRunMode})
	if err != nil {
		return "", fmt.Errorf("failed to create CR: %w", err)
	}

	return crName, nil
}

// ExistsForNode checks if any drain CR exists for the given node.
// Returns (exists, drainComplete, error). A CR that is deleted before it completes does not count: node-drainer
// deletes it when it cancels the event, and it stays for as long as the plugin keeps a finalizer on it. A complete CR
// beside such a CR does not count either: it can be from an earlier quarantine, and the list does not show that.
func (c *Client) ExistsForNode(ctx context.Context, nodeName string) (bool, bool, error) {
	gvk := schema.GroupVersionKind{
		Group:   c.config.ApiGroup,
		Version: c.config.Version,
		Kind:    c.config.Kind,
	}

	mapping, err := c.restMapper.RESTMapping(gvk.GroupKind(), gvk.Version)
	if err != nil {
		return false, false, fmt.Errorf("failed to get REST mapping for %s: %w", gvk, err)
	}

	selector := fmt.Sprintf("%s=%s", NodeNameLabelKey, nodeName)

	list, err := c.dynamicClient.
		Resource(mapping.Resource).
		Namespace(c.config.Namespace).
		List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return false, false, fmt.Errorf("failed to list drain CRs for node %s: %w", nodeName, err)
	}

	complete, cancelled := false, false

	for _, item := range list.Items {
		switch {
		case c.isCRComplete(item):
			complete = true
		case item.GetDeletionTimestamp() != nil:
			cancelled = true
		default:
			return true, false, nil
		}
	}

	drained := complete && !cancelled

	return drained, drained, nil
}

func (c *Client) isCRComplete(cr unstructured.Unstructured) bool {
	conditions, found, err := unstructured.NestedSlice(cr.Object, "status", "conditions")
	if err != nil || !found {
		return false
	}

	for _, cond := range conditions {
		condMap, ok := cond.(map[string]any)
		if ok && c.matchesCondition(condMap) {
			return true
		}
	}

	return false
}

func (c *Client) matchesCondition(condMap map[string]any) bool {
	condType, typeFound, _ := unstructured.NestedString(condMap, "type")
	condStatus, statusFound, _ := unstructured.NestedString(condMap, "status")

	return typeFound && statusFound &&
		condType == c.config.StatusConditionType &&
		strings.EqualFold(condStatus, c.config.StatusConditionStatus)
}

// GetCRStatus checks if a CR exists and whether its status condition is met.
// Returns (found, complete, error). found=false means the CR does not exist.
func (c *Client) GetCRStatus(ctx context.Context, crName string) (bool, bool, error) {
	gvk := schema.GroupVersionKind{
		Group:   c.config.ApiGroup,
		Version: c.config.Version,
		Kind:    c.config.Kind,
	}

	mapping, err := c.restMapper.RESTMapping(gvk.GroupKind(), gvk.Version)
	if err != nil {
		return false, false, fmt.Errorf("failed to get REST mapping for %s: %w", gvk, err)
	}

	cr, err := c.dynamicClient.
		Resource(mapping.Resource).
		Namespace(c.config.Namespace).
		Get(ctx, crName, metav1.GetOptions{})
	if err != nil {
		if errors.IsNotFound(err) {
			return false, false, nil
		}

		return false, false, fmt.Errorf("failed to get CR: %w", err)
	}

	return true, c.isCRComplete(*cr), nil
}

// DeleteDrainCR deletes the named drain CR. A CR that is already gone is not an error. It uses
// the resource resolved at startup: the configured group, version and kind always map to it, and
// a discovery lookup can miss a kind it still serves when part of discovery fails. The API server
// answers NotFound if the kind is no longer served.
func (c *Client) DeleteDrainCR(ctx context.Context, crName string) error {
	err := c.dynamicClient.
		Resource(c.resource).
		Namespace(c.config.Namespace).
		Delete(ctx, crName, metav1.DeleteOptions{DryRun: c.dryRunMode})

	if err != nil && !errors.IsNotFound(err) {
		return fmt.Errorf("failed to delete CR: %w", err)
	}

	return nil
}
