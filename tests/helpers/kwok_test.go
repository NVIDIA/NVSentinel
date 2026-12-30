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
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	k8stesting "k8s.io/client-go/testing"
)

const kwokTestNode = "kwok-node-0"

var kwokTestLabels = map[string]string{"app": "log-collector"}

// newKwokFakeClient returns a fake clientset that sets the phase of the nth created pod to phases[n], as KWOK does.
// The last phase applies to all later pods. The returned slice pointer holds a copy of each created pod.
func newKwokFakeClient(phases ...v1.PodPhase) (*fake.Clientset, *[]*v1.Pod) {
	clientset := fake.NewClientset()
	created := &[]*v1.Pod{}

	clientset.PrependReactor("create", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		pod := action.(k8stesting.CreateAction).GetObject().(*v1.Pod)
		*created = append(*created, pod.DeepCopy())
		pod.Status.Phase = phases[min(len(*created), len(phases))-1]

		return false, nil, nil
	})

	return clientset, created
}

func requireNoPods(t *testing.T, clientset *fake.Clientset) {
	t.Helper()

	pods, err := clientset.CoreV1().Pods(metav1.NamespaceAll).List(context.Background(), metav1.ListOptions{})
	require.NoError(t, err)
	require.Empty(t, pods.Items, "probe pods must be deleted")
}

func TestWaitForFailedKwokProbePod_StageBecomesActive_ReturnsAfterFailedPod(t *testing.T) {
	tests := []struct {
		name     string
		phases   []v1.PodPhase
		wantPods int
	}{
		{name: "first pod is Failed", phases: []v1.PodPhase{v1.PodFailed}, wantPods: 1},
		{name: "retry after Succeeded", phases: []v1.PodPhase{v1.PodSucceeded, v1.PodFailed}, wantPods: 2},
		// The default pod-complete stage selects only the pods of a Job, so a probe pod stays Running.
		{name: "retry after Running", phases: []v1.PodPhase{v1.PodRunning, v1.PodFailed}, wantPods: 2},
		{
			name:     "retry more than once",
			phases:   []v1.PodPhase{v1.PodRunning, v1.PodSucceeded, v1.PodRunning, v1.PodFailed},
			wantPods: 4,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clientset, created := newKwokFakeClient(tt.phases...)

				err := waitForFailedKwokProbePod(t.Context(), t, clientset, kwokTestNode, kwokTestLabels)
				require.NoError(t, err)
				require.Len(t, *created, tt.wantPods)
				requireNoPods(t, clientset)

				names := map[string]bool{}

				for _, pod := range *created {
					names[pod.Name] = true

					assert.Equal(t, kwokTestNode, pod.Spec.NodeName)
					assert.Equal(t, kwokTestLabels, pod.Labels)
					assert.Equal(t, metav1.NamespaceDefault, pod.Namespace)
					assert.Empty(t, pod.OwnerReferences)
				}

				assert.Len(t, names, tt.wantPods, "each probe pod must have its own name")
			})
		})
	}
}

func TestWaitForFailedKwokProbePod_PodLeavesPendingLater_WaitsForSamePod(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clientset, created := newKwokFakeClient(v1.PodPending)
		gets := 0

		clientset.PrependReactor("get", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
			gets++

			switch gets {
			case 1:
				return false, nil, nil
			case 2:
				return true, nil, apierrors.NewServiceUnavailable("test")
			default:
				return true, &v1.Pod{Status: v1.PodStatus{Phase: v1.PodFailed}}, nil
			}
		})

		err := waitForFailedKwokProbePod(t.Context(), t, clientset, kwokTestNode, kwokTestLabels)
		require.NoError(t, err)
		require.Equal(t, 3, gets)
		require.Len(t, *created, 1)
		requireNoPods(t, clientset)
	})
}

func TestWaitForFailedKwokProbePod_StageNeverActive_TimesOutAndDeletesPods(t *testing.T) {
	for _, phase := range []v1.PodPhase{v1.PodPending, v1.PodRunning, v1.PodSucceeded} {
		t.Run(string(phase), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clientset, created := newKwokFakeClient(phase)
				start := time.Now()

				err := waitForFailedKwokProbePod(t.Context(), t, clientset, kwokTestNode, kwokTestLabels)
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.Equal(t, kwokStageWaitTimeout, time.Since(start))
				require.NotEmpty(t, *created)
				requireNoPods(t, clientset)
			})
		})
	}
}

// kwokContextCheckingClient makes Delete fail if its context is done, as a real client does. The fake clientset
// ignores the context.
type kwokContextCheckingClient struct {
	*fake.Clientset
}

func (c kwokContextCheckingClient) CoreV1() typedcorev1.CoreV1Interface {
	return kwokContextCheckingCoreV1{c.Clientset.CoreV1()}
}

type kwokContextCheckingCoreV1 struct {
	typedcorev1.CoreV1Interface
}

func (c kwokContextCheckingCoreV1) Pods(namespace string) typedcorev1.PodInterface {
	return kwokContextCheckingPods{c.CoreV1Interface.Pods(namespace)}
}

type kwokContextCheckingPods struct {
	typedcorev1.PodInterface
}

func (p kwokContextCheckingPods) Delete(ctx context.Context, name string, opts metav1.DeleteOptions) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	return p.PodInterface.Delete(ctx, name, opts)
}

func TestWaitForFailedKwokProbePod_ContextCanceled_DeletesPod(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clientset, created := newKwokFakeClient(v1.PodPending)

		ctx, cancel := context.WithCancel(t.Context())
		time.AfterFunc(3*time.Second, cancel)

		err := waitForFailedKwokProbePod(ctx, t, kwokContextCheckingClient{clientset}, kwokTestNode, kwokTestLabels)
		require.ErrorIs(t, err, context.Canceled)
		require.Len(t, *created, 1)
		requireNoPods(t, clientset)
	})
}

func TestWaitForFailedKwokProbePod_ContextAlreadyDone_CreatesNoPod(t *testing.T) {
	clientset, _ := newKwokFakeClient(v1.PodFailed)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	err := waitForFailedKwokProbePod(ctx, t, clientset, kwokTestNode, kwokTestLabels)
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, clientset.Actions(), "no API call is necessary")
}

func TestWaitForFailedKwokProbePod_CreateFails_ReturnsOnlyCreateError(t *testing.T) {
	tests := []struct {
		name       string
		podCreated bool
	}{
		{name: "pod is created but the response is lost", podCreated: true},
		{name: "pod is not created", podCreated: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clientset := fake.NewClientset()
				errCreate := errors.New("create failed")

				clientset.PrependReactor("create", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
					if tt.podCreated {
						require.NoError(t, clientset.Tracker().Add(action.(k8stesting.CreateAction).GetObject()))
					}

					return true, nil, errCreate
				})

				err := waitForFailedKwokProbePod(t.Context(), t, clientset, kwokTestNode, kwokTestLabels)
				require.ErrorIs(t, err, errCreate)
				require.NotContains(t, err.Error(), "failed to delete pod")
				require.False(t, apierrors.IsNotFound(err))

				actions := clientset.Actions()
				require.Len(t, actions, 2)
				require.Equal(t, "delete", actions[1].GetVerb())
				requireNoPods(t, clientset)
			})
		})
	}
}

func TestWaitForFailedKwokProbePod_DeleteFails(t *testing.T) {
	errDelete := errors.New("delete failed")

	tests := []struct {
		name     string
		failures int
		wantErr  bool
	}{
		{name: "temporary error is retried", failures: 2},
		{name: "permanent error is returned", failures: 1000, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clientset, _ := newKwokFakeClient(v1.PodFailed)
				deletes := 0

				clientset.PrependReactor("delete", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
					deletes++

					return deletes <= tt.failures, nil, errDelete
				})

				err := waitForFailedKwokProbePod(t.Context(), t, clientset, kwokTestNode, kwokTestLabels)
				if tt.wantErr {
					require.ErrorIs(t, err, errDelete)

					return
				}

				require.NoError(t, err)
				requireNoPods(t, clientset)
			})
		})
	}
}
