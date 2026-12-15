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

// Package auth authenticates and authorizes callers of the janitor-provider
// gRPC service.
//
// Authentication (who is calling) is delegated to commons/pkg/grpcauth, which
// verifies the caller's projected ServiceAccount token with TokenReview.
// Authorization (who may call) is decided here: only ServiceAccounts on an
// explicit allowlist may use the reboot and terminate RPCs.
//
// The token audience alone is not an authorization decision. Any pod may
// project a token for an arbitrary audience through its own pod spec, so a
// valid token for the configured audience says which service the token is for,
// not which workload holds it.
package auth

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nvidia/nvsentinel/commons/pkg/grpcauth"
)

// TokenValidator authenticates a bearer token and reports who presented it.
// Satisfied by commons/pkg/grpcauth.Validator.
type TokenValidator interface {
	Authenticate(ctx context.Context, token string) (*grpcauth.Identity, error)
}

// Config configures the interceptor built by NewInterceptor.
type Config struct {
	// Validator authenticates the caller's token. Required.
	Validator TokenValidator

	// AllowedServiceAccounts holds the canonical usernames
	// ("system:serviceaccount:<namespace>:<name>") permitted to call the
	// service. Required and non-empty: an interceptor that allows nobody, or
	// anybody, is a configuration error, so the process refuses to start.
	AllowedServiceAccounts []string
}

// NewInterceptor returns a gRPC unary server interceptor that authenticates the
// caller with cfg.Validator and then requires its username to be in
// cfg.AllowedServiceAccounts. A request with no credential is rejected as
// Unauthenticated, and an authenticated caller that is not allowed is rejected
// as PermissionDenied.
func NewInterceptor(cfg Config) (grpc.UnaryServerInterceptor, error) {
	if cfg.Validator == nil {
		return nil, errors.New("token validator is required")
	}

	allowed, err := allowedSet(cfg.AllowedServiceAccounts)
	if err != nil {
		return nil, err
	}

	return func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		token, present, err := grpcauth.BearerTokenFromContext(ctx)
		if err != nil {
			return nil, err
		}

		if !present {
			return nil, status.Error(codes.Unauthenticated, "missing authorization header")
		}

		identity, err := cfg.Validator.Authenticate(ctx, token)
		if err != nil {
			return nil, err
		}

		if _, ok := allowed[identity.Username]; !ok {
			slog.WarnContext(ctx, "Caller is not an allowed service account",
				"user", identity.Username, "pod", identity.PodName, "method", info.FullMethod)

			return nil, status.Error(codes.PermissionDenied, "caller is not authorized to use this service")
		}

		return handler(ctx, req)
	}, nil
}

// allowedSet validates usernames and returns them as a set. It requires at
// least one entry and refuses a malformed one, since an entry that does not
// match exactly can never equal the username TokenReview reports.
func allowedSet(usernames []string) (map[string]struct{}, error) {
	if len(usernames) == 0 {
		return nil, errors.New("at least one allowed service account is required")
	}

	allowed := make(map[string]struct{}, len(usernames))

	for _, sa := range usernames {
		if err := grpcauth.ValidateServiceAccountUsername(sa); err != nil {
			return nil, fmt.Errorf("allowed service account %w", err)
		}

		allowed[sa] = struct{}{}
	}

	return allowed, nil
}
