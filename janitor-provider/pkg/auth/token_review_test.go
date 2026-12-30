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

package auth

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/nvidia/nvsentinel/commons/pkg/grpcauth"
)

const (
	allowedUser = "system:serviceaccount:nvsentinel:janitor"
	otherUser   = "system:serviceaccount:tenant:default"
)

// stubValidator answers Authenticate with a fixed identity or error and records
// the tokens it was asked about. The interceptor owns the allow and deny
// decision; authenticating a token against the API server is grpcauth's job
// and is tested there.
type stubValidator struct {
	identity *grpcauth.Identity
	err      error
	tokens   []string
}

func (s *stubValidator) Authenticate(_ context.Context, token string) (*grpcauth.Identity, error) {
	s.tokens = append(s.tokens, token)

	return s.identity, s.err
}

// authenticatedAs returns a validator that accepts any token as username.
func authenticatedAs(username string) *stubValidator {
	return &stubValidator{identity: &grpcauth.Identity{Username: username, PodName: "caller-pod"}}
}

func bearerContext(token string) context.Context {
	return metadata.NewIncomingContext(context.Background(),
		metadata.Pairs("authorization", "Bearer "+token))
}

// callInterceptor runs one request through the interceptor and reports whether
// the handler ran.
func callInterceptor(
	t *testing.T, interceptor grpc.UnaryServerInterceptor, ctx context.Context,
) (handlerCalled bool, err error) {
	t.Helper()

	_, err = interceptor(ctx, nil, &grpc.UnaryServerInfo{FullMethod: "/test"},
		func(context.Context, any) (any, error) {
			handlerCalled = true

			return "ok", nil
		})

	return handlerCalled, err
}

func newTestInterceptor(t *testing.T, validator TokenValidator, allowed ...string) grpc.UnaryServerInterceptor {
	t.Helper()

	interceptor, err := NewInterceptor(Config{Validator: validator, AllowedServiceAccounts: allowed})
	require.NoError(t, err)

	return interceptor
}

func TestInterceptor_AllowedServiceAccount_CallsHandler(t *testing.T) {
	validator := authenticatedAs(allowedUser)
	interceptor := newTestInterceptor(t, validator, allowedUser)

	called, err := callInterceptor(t, interceptor, bearerContext("valid-token"))
	require.NoError(t, err)
	assert.True(t, called)
	assert.Equal(t, []string{"valid-token"}, validator.tokens)
}

func TestInterceptor_UnlistedServiceAccount_PermissionDenied(t *testing.T) {
	// The token is genuine and carries the right audience: any pod can obtain
	// one. Only the identity decides.
	interceptor := newTestInterceptor(t,
		authenticatedAs(otherUser), allowedUser)

	called, err := callInterceptor(t, interceptor, bearerContext("valid-token"))
	require.Error(t, err)
	assert.Equal(t, codes.PermissionDenied, status.Code(err))
	assert.False(t, called)
}

func TestInterceptor_UsernameMatchIsExact(t *testing.T) {
	for _, username := range []string{
		"system:serviceaccount:nvsentinel:janitor-extra",
		"system:serviceaccount:other:janitor",
		"janitor",
	} {
		t.Run(username, func(t *testing.T) {
			interceptor := newTestInterceptor(t,
				authenticatedAs(username), allowedUser)

			called, err := callInterceptor(t, interceptor, bearerContext("valid-token"))
			assert.Equal(t, codes.PermissionDenied, status.Code(err))
			assert.False(t, called)
		})
	}
}

func TestInterceptor_AnyAllowedEntryMatches(t *testing.T) {
	interceptor := newTestInterceptor(t,
		authenticatedAs(otherUser), allowedUser, otherUser)

	called, err := callInterceptor(t, interceptor, bearerContext("valid-token"))
	require.NoError(t, err)
	assert.True(t, called)
}

func TestInterceptor_MissingCredential_Unauthenticated(t *testing.T) {
	validator := authenticatedAs(allowedUser)
	interceptor := newTestInterceptor(t, validator, allowedUser)

	withHeaders := func(pairs ...string) context.Context {
		return metadata.NewIncomingContext(context.Background(), metadata.Pairs(pairs...))
	}

	for name, ctx := range map[string]context.Context{
		"no metadata":     context.Background(),
		"no header":       withHeaders(),
		"non-bearer":      withHeaders("authorization", "Basic abc"),
		"empty bearer":    withHeaders("authorization", "Bearer "),
		"duplicate token": withHeaders("authorization", "Bearer a", "authorization", "Bearer b"),
	} {
		t.Run(name, func(t *testing.T) {
			called, err := callInterceptor(t, interceptor, ctx)
			assert.Equal(t, codes.Unauthenticated, status.Code(err))
			assert.False(t, called)
			assert.Empty(t, validator.tokens, "a request with no usable credential must not reach the validator")
		})
	}
}

func TestInterceptor_ValidatorError_ReturnedAndHandlerNotCalled(t *testing.T) {
	// Authentication failures, including an unauthenticated token, an audience
	// the API server did not confirm and an unreachable API server, are decided
	// by the validator. The interceptor passes the error through and never
	// reaches the handler, even for an allowed username.
	for name, code := range map[string]codes.Code{
		"unauthenticated": codes.Unauthenticated,
		"unavailable":     codes.Unavailable,
		"internal":        codes.Internal,
	} {
		t.Run(name, func(t *testing.T) {
			validator := &stubValidator{
				identity: &grpcauth.Identity{Username: allowedUser},
				err:      status.Error(code, "validator said no"),
			}
			interceptor := newTestInterceptor(t, validator, allowedUser)

			called, err := callInterceptor(t, interceptor, bearerContext("forged"))
			assert.Equal(t, code, status.Code(err))
			assert.False(t, called)
		})
	}
}

func TestNewInterceptor_InvalidConfig(t *testing.T) {
	validator := authenticatedAs(allowedUser)

	tests := []struct {
		name string
		cfg  Config
	}{
		{"no validator", Config{AllowedServiceAccounts: []string{allowedUser}}},
		{"no allowed service accounts", Config{Validator: validator}},
		{"empty entry", Config{Validator: validator, AllowedServiceAccounts: []string{""}}},
		{"not a service account", Config{Validator: validator, AllowedServiceAccounts: []string{"admin"}}},
		{"uppercase", Config{Validator: validator, AllowedServiceAccounts: []string{"system:serviceaccount:NS:janitor"}}},
		{"padded with whitespace", Config{Validator: validator, AllowedServiceAccounts: []string{" " + allowedUser}}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			interceptor, err := NewInterceptor(tt.cfg)
			require.Error(t, err)
			assert.Nil(t, interceptor)
		})
	}
}
