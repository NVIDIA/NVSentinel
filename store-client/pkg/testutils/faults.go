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

package testutils

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// Faults injects faults into the requests of a test client to the API server, and counts the requests by method.
// Put Wrap in rest.Config.Wrap. Count counts every request to Path, so a test can prove that a module polled.
//
// A request matches when its method is Method and its URL path starts with Path. Before the first matching request,
// Before runs once. Then, while Fail is above zero, a matching request fails with 500, as when etcd is full, and the
// API server never sees it. Then, while Drop is above zero, a matching request reaches the API server and Wrap
// discards its reply, as when a connection breaks. Calls gives the start and the end of each matching request.
type Faults struct {
	Method string
	Path   string
	Before func()

	Fail, Drop atomic.Int32

	once     sync.Once
	mu       sync.Mutex
	requests map[string]int
	calls    []Call
}

// Call is the time of one matching request: when Wrap got it, and when Wrap returned its reply or its error.
type Call struct {
	Start, End time.Time
}

// Wrap returns next with the faults of f.
func (f *Faults) Wrap(next http.RoundTripper) http.RoundTripper {
	return roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		if !strings.HasPrefix(req.URL.Path, f.Path) {
			return next.RoundTrip(req)
		}

		f.mu.Lock()

		if f.requests == nil {
			f.requests = map[string]int{}
		}

		f.requests[req.Method]++
		f.mu.Unlock()

		if req.Method != f.Method {
			return next.RoundTrip(req)
		}

		start := time.Now()

		defer func() {
			f.mu.Lock()
			f.calls = append(f.calls, Call{Start: start, End: time.Now()})
			f.mu.Unlock()
		}()

		if f.Before != nil {
			f.once.Do(f.Before)
		}

		if take(&f.Fail) {
			if req.Body != nil {
				_ = req.Body.Close()
			}

			return errorResponse(req, http.StatusInternalServerError)
		}

		// Only a request that the API server applied can lose its reply, so a refused request keeps its answer.
		resp, err := next.RoundTrip(req)
		if err != nil || resp.StatusCode/100 != 2 || !take(&f.Drop) {
			return resp, err
		}

		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()

		return nil, io.ErrUnexpectedEOF
	})
}

// Calls returns the start and the end of each matching request so far, in the order in which they ended.
func (f *Faults) Calls() []Call {
	f.mu.Lock()
	defer f.mu.Unlock()

	return slices.Clone(f.calls)
}

// Count returns the number of requests with method to Path so far.
func (f *Faults) Count(method string) int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.requests[method]
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

// take takes one from n when n is above zero, and reports whether it did.
func take(n *atomic.Int32) bool {
	for {
		v := n.Load()
		if v <= 0 {
			return false
		}

		if n.CompareAndSwap(v, v-1) {
			return true
		}
	}
}

// errorResponse returns the reply of an API server that refuses req with code.
func errorResponse(req *http.Request, code int) (*http.Response, error) {
	status := apierrors.NewGenericServerResponse(code, req.Method, schema.GroupResource{}, "",
		"injected by the test", 0, false).ErrStatus
	status.TypeMeta = metav1.TypeMeta{Kind: "Status", APIVersion: "v1"}

	body, err := json.Marshal(status)
	if err != nil {
		return nil, fmt.Errorf("encode the injected status: %w", err)
	}

	return &http.Response{
		Status: fmt.Sprintf("%d %s", code, http.StatusText(code)), StatusCode: code,
		Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
		Header:        http.Header{"Content-Type": []string{"application/json"}},
		Body:          io.NopCloser(bytes.NewReader(body)),
		ContentLength: int64(len(body)),
		Request:       req,
	}, nil
}
