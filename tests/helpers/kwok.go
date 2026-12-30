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

package helpers

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/e2e-framework/klient"
)

const (
	kwokStageWaitTimeout      = 2 * time.Minute
	kwokProbePollInterval     = 1 * time.Second
	kwokProbeCleanupTimeout   = 30 * time.Second
	kwokProbePodNamePrefix    = "kwok-stage-probe-"
	kwokProbePodContainerName = "probe"
)

// WaitForKwokPodFailureStage waits until KWOK uses a Stage that moves Pending pods with podLabels to Failed.
//
// KWOK loads Stages from a watch, and a Stage has no status that shows when KWOK uses it. This function creates probe
// pods with podLabels on nodeName until KWOK moves one of them to Failed. nodeName must be a KWOK node. The probe pods
// are in the default namespace, have no owner, and are deleted before the function returns.
//
// The caller must delete the Stage if this function returns an error.
func WaitForKwokPodFailureStage(
	ctx context.Context, t *testing.T, c klient.Client, nodeName string, podLabels map[string]string,
) error {
	t.Helper()

	clientset, err := kubernetes.NewForConfig(c.RESTConfig())
	if err != nil {
		return fmt.Errorf("failed to create clientset: %w", err)
	}

	return waitForFailedKwokProbePod(ctx, t, clientset, nodeName, podLabels)
}

func waitForFailedKwokProbePod(
	ctx context.Context, t *testing.T, clientset kubernetes.Interface, nodeName string, podLabels map[string]string,
) error {
	t.Helper()

	ctx, cancel := context.WithTimeout(ctx, kwokStageWaitTimeout)
	defer cancel()

	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("KWOK probe pod %d on node %s not created: %w", attempt, nodeName, err)
		}

		phase, err := runKwokProbePod(ctx, t, clientset, newKwokProbePod(nodeName, podLabels))
		if err != nil {
			return fmt.Errorf("KWOK probe pod %d on node %s: %w", attempt, nodeName, err)
		}

		if phase == v1.PodFailed {
			t.Logf("KWOK uses the failure stage: probe pod %d on node %s is Failed", attempt, nodeName)

			return nil
		}

		// The failure stage selects only Pending pods, so this pod can never become Failed. Try a new one.
		t.Logf("KWOK does not use the failure stage yet: probe pod %d on node %s is %s", attempt, nodeName, phase)
	}
}

// runKwokProbePod creates the pod, waits until KWOK moves it out of Pending, and returns the new phase.
// It always deletes the pod, also after an error or when ctx is done.
func runKwokProbePod(
	ctx context.Context, t *testing.T, clientset kubernetes.Interface, pod *v1.Pod,
) (phase v1.PodPhase, err error) {
	t.Helper()

	// The API server can create the pod even if Create returns an error, for example a timeout.
	defer func() {
		err = errors.Join(err, deleteKwokProbePod(ctx, clientset, pod))
	}()

	pods := clientset.CoreV1().Pods(pod.Namespace)

	if _, err := pods.Create(ctx, pod, metav1.CreateOptions{}); err != nil {
		return "", fmt.Errorf("failed to create pod %s: %w", pod.Name, err)
	}

	err = wait.PollUntilContextCancel(ctx, kwokProbePollInterval, false, func(ctx context.Context) (bool, error) {
		current, err := pods.Get(ctx, pod.Name, metav1.GetOptions{})
		if err != nil {
			t.Logf("failed to get KWOK probe pod %s: %v", pod.Name, err)

			return false, nil
		}

		phase = current.Status.Phase

		return phase != "" && phase != v1.PodPending, nil
	})
	if err != nil {
		return phase, fmt.Errorf("failed to wait for pod %s to leave Pending: %w", pod.Name, err)
	}

	return phase, nil
}

// deleteKwokProbePod deletes the pod with its own timeout, because ctx can be done already.
func deleteKwokProbePod(ctx context.Context, clientset kubernetes.Interface, pod *v1.Pod) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), kwokProbeCleanupTimeout)
	defer cancel()

	var lastErr error

	err := wait.PollUntilContextCancel(ctx, kwokProbePollInterval, true, func(ctx context.Context) (bool, error) {
		// With no grace period, the API server removes the pod at once and does not wait for KWOK.
		lastErr = clientset.CoreV1().Pods(pod.Namespace).Delete(ctx, pod.Name, *metav1.NewDeleteOptions(0))

		return lastErr == nil || apierrors.IsNotFound(lastErr), nil
	})
	if err != nil {
		return fmt.Errorf("failed to delete pod %s: %w", pod.Name, errors.Join(err, lastErr))
	}

	return nil
}

func newKwokProbePod(nodeName string, podLabels map[string]string) *v1.Pod {
	return &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			// The name is set here and not by the API server, so that the pod can be deleted if Create fails.
			Name:      kwokProbePodNamePrefix + uuid.NewString(),
			Namespace: metav1.NamespaceDefault,
			Labels:    podLabels,
		},
		Spec: v1.PodSpec{
			NodeName:      nodeName,
			RestartPolicy: v1.RestartPolicyNever,
			Containers:    []v1.Container{{Name: kwokProbePodContainerName, Image: busyboxImage}},
			Tolerations:   []v1.Toleration{{Operator: v1.TolerationOpExists}},
		},
	}
}
