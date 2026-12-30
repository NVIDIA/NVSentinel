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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

const (
	APIEndpoint = "https://api.verda.com"

	maxResponseBytes   = 1 << 20
	tokenRefreshMargin = time.Minute
)

var (
	errAPIUnreachable      = errors.New("cannot reach the Verda API")
	errCredentialsRejected = errors.New("the Verda API rejected the credentials")
)

type StatusError struct {
	StatusCode int
	Code       string
	Message    string
}

func (e *StatusError) Error() string {
	if e.Code == "" && e.Message == "" {
		return fmt.Sprintf("Verda API answered HTTP %d", e.StatusCode)
	}

	return fmt.Sprintf("Verda API answered HTTP %d (%s): %s", e.StatusCode, e.Code, e.Message)
}

type APIClient struct {
	endpoint     string
	clientID     string
	clientSecret string
	httpClient   *http.Client
	tokenClient  *http.Client
	now          func() time.Time

	mu     sync.Mutex
	token  string
	expiry time.Time
}

func NewAPIClient(endpoint, clientID, clientSecret string, httpClient, tokenClient *http.Client) *APIClient {
	return &APIClient{
		endpoint:     endpoint,
		clientID:     clientID,
		clientSecret: clientSecret,
		httpClient:   httpClient,
		tokenClient:  tokenClient,
		now:          time.Now,
	}
}

type clusterResponse struct {
	WorkerNodes []struct {
		ID     string `json:"id"`
		Status string `json:"status"`
	} `json:"worker_nodes"`
}

func (a *APIClient) NodeStatus(ctx context.Context, clusterID, nodeID string) (string, bool, error) {
	var cluster clusterResponse
	if err := a.do(ctx, http.MethodGet, "/v1/clusters/"+url.PathEscape(clusterID), nil, &cluster); err != nil {
		return "", false, err
	}

	for _, node := range cluster.WorkerNodes {
		if strings.EqualFold(node.ID, nodeID) {
			return node.Status, true, nil
		}
	}

	return "", false, nil
}

func (a *APIClient) NodeAction(ctx context.Context, clusterID, nodeID, action string) error {
	path := fmt.Sprintf("/v1/clusters/%s/nodes/%s/actions", url.PathEscape(clusterID), url.PathEscape(nodeID))

	return a.do(ctx, http.MethodPost, path, map[string]string{"action": action}, nil)
}

func (a *APIClient) do(ctx context.Context, method, path string, body, out any) error {
	token, err := a.accessToken(ctx)
	if err != nil {
		return err
	}

	err = a.send(ctx, a.httpClient, method, path, token, body, out)

	var statusErr *StatusError
	if !errors.As(err, &statusErr) || statusErr.StatusCode != http.StatusUnauthorized {
		return err
	}

	// The API can reject a token before its expiry, so fetch a new one once.
	a.dropToken(token)

	if token, err = a.accessToken(ctx); err != nil {
		return err
	}

	return a.send(ctx, a.httpClient, method, path, token, body, out)
}

func (a *APIClient) accessToken(ctx context.Context) (string, error) {
	a.mu.Lock()
	defer a.mu.Unlock()

	if a.token != "" && a.now().Before(a.expiry) {
		return a.token, nil
	}

	var token struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int64  `json:"expires_in"`
	}

	err := a.send(ctx, a.tokenClient, http.MethodPost, "/v1/oauth2/token", "", map[string]string{
		"grant_type":    "client_credentials",
		"client_id":     a.clientID,
		"client_secret": a.clientSecret,
	}, &token)

	var statusErr *StatusError
	if errors.As(err, &statusErr) &&
		(statusErr.StatusCode == http.StatusBadRequest || statusErr.StatusCode == http.StatusUnauthorized) {
		return "", fmt.Errorf("%w: %w", errCredentialsRejected, err)
	}

	if err != nil {
		return "", fmt.Errorf("get Verda API token: %w", err)
	}

	if token.AccessToken == "" || token.ExpiresIn <= 0 {
		return "", errors.New("get Verda API token: the response has no access_token or expires_in")
	}

	lifetime := time.Duration(token.ExpiresIn) * time.Second
	a.token = token.AccessToken
	a.expiry = a.now().Add(lifetime - min(tokenRefreshMargin, lifetime/2))

	return a.token, nil
}

func (a *APIClient) dropToken(token string) {
	a.mu.Lock()
	defer a.mu.Unlock()

	if a.token == token {
		a.token = ""
	}
}

func (a *APIClient) send(
	ctx context.Context, client *http.Client, method, path, token string, body, out any,
) error {
	req, err := a.newRequest(ctx, method, path, token, body)
	if err != nil {
		return err
	}

	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("%w: %s %s: %w", errAPIUnreachable, method, path, err)
	}
	defer resp.Body.Close()

	payload, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return fmt.Errorf("%w: read %s %s response: %w", errAPIUnreachable, method, path, err)
	}

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return newStatusError(resp.StatusCode, payload)
	}

	if out == nil {
		return nil
	}

	if err := json.Unmarshal(payload, out); err != nil {
		return fmt.Errorf("decode %s %s response: %w", method, path, err)
	}

	return nil
}

func (a *APIClient) newRequest(ctx context.Context, method, path, token string, body any) (*http.Request, error) {
	var reader io.Reader

	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("encode %s %s request: %w", method, path, err)
		}

		reader = bytes.NewReader(data)
	}

	req, err := http.NewRequestWithContext(ctx, method, a.endpoint+path, reader)
	if err != nil {
		return nil, fmt.Errorf("create %s %s request: %w", method, path, err)
	}

	req.Header.Set("Accept", "application/json")

	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}

	return req, nil
}

func newStatusError(statusCode int, payload []byte) *StatusError {
	statusErr := &StatusError{StatusCode: statusCode}

	var body struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}

	if json.Unmarshal(payload, &body) == nil {
		statusErr.Code = body.Code
		statusErr.Message = body.Message
	}

	return statusErr
}
