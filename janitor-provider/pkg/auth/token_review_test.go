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
	authv1 "k8s.io/api/authentication/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/nvidia/nvsentinel/commons/pkg/grpcauth"
)

const (
	testAudience = "nvsentinel-csp-provider"
	allowedUser  = "system:serviceaccount:nvsentinel:janitor"
	otherUser    = "system:serviceaccount:tenant:default"
)

// validatorFor returns a real grpcauth.Validator whose TokenReview answers
// with username and audiences, so the tests exercise the shared authentication
// path and not a stub of it.
func validatorFor(t *testing.T, username string, audiences []string) *grpcauth.Validator {
	t.Helper()

	client := fake.NewSimpleClientset()
	client.PrependReactor("create", "tokenreviews",
		func(action k8stesting.Action) (bool, runtime.Object, error) {
			tr := action.(k8stesting.CreateAction).GetObject().(*authv1.TokenReview)
			tr.Status = authv1.TokenReviewStatus{
				Authenticated: true,
				User:          authv1.UserInfo{Username: username},
				Audiences:     audiences,
			}

			return true, tr, nil
		})

	validator, err := grpcauth.NewValidator(client, testAudience)
	require.NoError(t, err)

	return validator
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
	interceptor := newTestInterceptor(t,
		validatorFor(t, allowedUser, []string{testAudience}), allowedUser)

	called, err := callInterceptor(t, interceptor, bearerContext("valid-token"))
	require.NoError(t, err)
	assert.True(t, called)
}

func TestInterceptor_UnlistedServiceAccount_PermissionDenied(t *testing.T) {
	// The token is genuine and carries the right audience: any pod can obtain
	// one. Only the identity decides.
	interceptor := newTestInterceptor(t,
		validatorFor(t, otherUser, []string{testAudience}), allowedUser)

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
				validatorFor(t, username, []string{testAudience}), allowedUser)

			called, err := callInterceptor(t, interceptor, bearerContext("valid-token"))
			assert.Equal(t, codes.PermissionDenied, status.Code(err))
			assert.False(t, called)
		})
	}
}

func TestInterceptor_AnyAllowedEntryMatches(t *testing.T) {
	interceptor := newTestInterceptor(t,
		validatorFor(t, otherUser, []string{testAudience}), allowedUser, otherUser)

	called, err := callInterceptor(t, interceptor, bearerContext("valid-token"))
	require.NoError(t, err)
	assert.True(t, called)
}

func TestInterceptor_MissingCredential_Unauthenticated(t *testing.T) {
	interceptor := newTestInterceptor(t,
		validatorFor(t, allowedUser, []string{testAudience}), allowedUser)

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
		})
	}
}

func TestInterceptor_AudienceNotEchoed_Unauthenticated(t *testing.T) {
	// An authenticator that ignores spec.audiences can report a token as
	// authenticated and return no audiences. The allowed caller is refused
	// anyway.
	for name, audiences := range map[string][]string{
		"none":  nil,
		"other": {"https://kubernetes.default.svc"},
	} {
		t.Run(name, func(t *testing.T) {
			interceptor := newTestInterceptor(t, validatorFor(t, allowedUser, audiences), allowedUser)

			called, err := callInterceptor(t, interceptor, bearerContext("valid-token"))
			assert.Equal(t, codes.Unauthenticated, status.Code(err))
			assert.False(t, called)
		})
	}
}

func TestInterceptor_UnauthenticatedToken_Unauthenticated(t *testing.T) {
	client := fake.NewSimpleClientset()
	client.PrependReactor("create", "tokenreviews",
		func(action k8stesting.Action) (bool, runtime.Object, error) {
			tr := action.(k8stesting.CreateAction).GetObject().(*authv1.TokenReview)
			tr.Status = authv1.TokenReviewStatus{Authenticated: false, Error: "invalid"}

			return true, tr, nil
		})

	validator, err := grpcauth.NewValidator(client, testAudience)
	require.NoError(t, err)

	called, err := callInterceptor(t, newTestInterceptor(t, validator, allowedUser), bearerContext("forged"))
	assert.Equal(t, codes.Unauthenticated, status.Code(err))
	assert.False(t, called)
}

func TestNewInterceptor_InvalidConfig(t *testing.T) {
	validator := validatorFor(t, allowedUser, []string{testAudience})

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
