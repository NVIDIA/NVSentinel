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

package metrics

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/metadata"
	"k8s.io/client-go/metadata/metadatainformer"
	"k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
)

// RemediationStoppedNodesGauge returns a runnable that keeps CurrentRemediationStoppedNodes equal to
// the live state label. fault-remediation has no Node cache, so the runnable watches only the
// metadata of the nodes whose label is remediation-stopped. The API server sends a node that
// leaves the selector as a delete, and a restart lists the stopped nodes again. The runnable
// needs leader election, so only the active replica reports the gauge.
func RemediationStoppedNodesGauge(client metadata.Interface) manager.Runnable {
	return manager.RunnableFunc(func(ctx context.Context) error {
		return runRemediationStoppedNodesGauge(ctx, client)
	})
}

func runRemediationStoppedNodesGauge(ctx context.Context, client metadata.Interface) error {
	selector := labels.SelectorFromSet(labels.Set{
		statemanager.NVSentinelStateLabelKey: string(statemanager.RemediationStoppedLabelValue),
	}).String()

	factory := metadatainformer.NewFilteredSharedInformerFactory(client, 0, metav1.NamespaceAll,
		func(options *metav1.ListOptions) {
			options.LabelSelector = selector
		})
	informer := factory.ForResource(corev1.SchemeGroupVersion.WithResource("nodes")).Informer()

	if err := informer.SetTransform(remediationStoppedNodeTransform); err != nil {
		return fmt.Errorf("set remediation-stopped node transform: %w", err)
	}

	if _, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    setRemediationStoppedNode,
		DeleteFunc: deleteRemediationStoppedNode,
	}); err != nil {
		return fmt.Errorf("add remediation-stopped node handler: %w", err)
	}

	factory.Start(ctx.Done())
	<-ctx.Done()
	factory.Shutdown()

	// Another replica reports the gauge after this one stops.
	CurrentRemediationStoppedNodes.Reset()

	return nil
}

// remediationStoppedNodeTransform keeps only the name and resource version of a node in the cache.
// The handlers read only the name, and the labels, annotations and managed fields of a Node are
// most of its metadata. A delete tombstone is not node metadata, so it passes through unchanged.
func remediationStoppedNodeTransform(obj any) (any, error) {
	node, ok := obj.(*metav1.PartialObjectMetadata)
	if !ok {
		return obj, nil
	}

	return &metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{
		Name:            node.Name,
		ResourceVersion: node.ResourceVersion,
	}}, nil
}

func setRemediationStoppedNode(obj any) {
	if name, ok := nodeNameFromCacheObject(obj); ok {
		CurrentRemediationStoppedNodes.WithLabelValues(name).Set(1)
	}
}

func deleteRemediationStoppedNode(obj any) {
	if name, ok := nodeNameFromCacheObject(obj); ok {
		CurrentRemediationStoppedNodes.DeleteLabelValues(name)
	}
}

// nodeNameFromCacheObject returns the node name of an informer event. A delete can arrive as
// DeletedFinalStateUnknown when the last object is only in the tombstone.
func nodeNameFromCacheObject(obj any) (string, bool) {
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}

	node, ok := obj.(*metav1.PartialObjectMetadata)
	if !ok || node.Name == "" {
		return "", false
	}

	return node.Name, true
}
