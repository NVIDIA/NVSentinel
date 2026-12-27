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

package client

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestIsNoDocumentsError(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "nil error",
			err:  nil,
			want: false,
		},
		{
			name: "ErrNoDocuments sentinel",
			err:  ErrNoDocuments,
			want: true,
		},
		{
			name: "wrapped ErrNoDocuments",
			err:  fmt.Errorf("query failed: %w", ErrNoDocuments),
			want: true,
		},
		{
			name: "mongo no documents message",
			err:  errors.New("mongo: no documents in result"),
			want: true,
		},
		{
			name: "generic no documents message",
			err:  errors.New("no documents in result"),
			want: true,
		},
		{
			name: "unrelated error",
			err:  errors.New("connection refused"),
			want: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsNoDocumentsError(tc.err); got != tc.want {
				t.Fatalf("IsNoDocumentsError(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

type stubDatabaseClient struct {
	DatabaseClient
	updateFunc func(ctx context.Context, filter, update any) (*UpdateResult, error)
	upsertFunc func(ctx context.Context, filter, document any) (*UpdateResult, error)
}

func (s *stubDatabaseClient) UpdateDocument(ctx context.Context, filter, update any) (*UpdateResult, error) {
	return s.updateFunc(ctx, filter, update)
}

func (s *stubDatabaseClient) UpsertDocument(ctx context.Context, filter, document any) (*UpdateResult, error) {
	return s.upsertFunc(ctx, filter, document)
}

func TestRetryableUpdateWithResult_ContextCancelledDuringBackoff(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	calls := 0
	db := &stubDatabaseClient{
		updateFunc: func(_ context.Context, _, _ any) (*UpdateResult, error) {
			calls++
			cancel()

			return nil, errors.New("transient error")
		},
	}

	start := time.Now()
	_, _, err := RetryableUpdateWithResult(ctx, db, map[string]any{}, map[string]any{}, 3, 500*time.Millisecond)
	elapsed := time.Since(start)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got: %v", err)
	}

	if calls != 1 {
		t.Fatalf("expected 1 attempt, got %d", calls)
	}

	if elapsed >= 200*time.Millisecond {
		t.Fatalf("expected prompt return on context cancel, took %v", elapsed)
	}
}

func TestRetryableUpdateWithResult_RetriesThenSucceeds(t *testing.T) {
	calls := 0
	db := &stubDatabaseClient{
		updateFunc: func(_ context.Context, _, _ any) (*UpdateResult, error) {
			calls++
			if calls == 1 {
				return nil, errors.New("transient error")
			}

			return &UpdateResult{MatchedCount: 2, ModifiedCount: 1}, nil
		},
	}

	matched, modified, err := RetryableUpdateWithResult(
		context.Background(), db, map[string]any{}, map[string]any{}, 3, time.Millisecond,
	)
	if err != nil {
		t.Fatalf("expected nil error, got: %v", err)
	}

	if matched != 2 || modified != 1 {
		t.Fatalf("expected (2, 1), got (%d, %d)", matched, modified)
	}

	if calls != 2 {
		t.Fatalf("expected 2 attempts, got %d", calls)
	}
}

func TestRetryableUpdateWithResult_CancelledBeforeNextAttempt(t *testing.T) {
	// Zero retryDelay makes <-timer.C and <-ctx.Done() both ready in select;
	// a ctx.Err() check before the next attempt ensures no extra call is made.
	for range 50 {
		ctx, cancel := context.WithCancel(context.Background())

		calls := 0
		db := &stubDatabaseClient{
			updateFunc: func(_ context.Context, _, _ any) (*UpdateResult, error) {
				calls++
				cancel()

				return nil, errors.New("transient error")
			},
		}

		_, _, err := RetryableUpdateWithResult(ctx, db, map[string]any{}, map[string]any{}, 3, 0)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got: %v", err)
		}

		if calls != 1 {
			t.Fatalf("expected 1 attempt, got %d", calls)
		}
	}
}

func TestRetryableDocumentUpsertWithResult_ContextCancelledDuringBackoff(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	calls := 0
	db := &stubDatabaseClient{
		upsertFunc: func(_ context.Context, _, _ any) (*UpdateResult, error) {
			calls++
			cancel()

			return nil, errors.New("transient error")
		},
	}

	start := time.Now()
	_, _, err := RetryableDocumentUpsertWithResult(ctx, db, map[string]any{}, map[string]any{}, 3, 500*time.Millisecond)
	elapsed := time.Since(start)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got: %v", err)
	}

	if calls != 1 {
		t.Fatalf("expected 1 attempt, got %d", calls)
	}

	if elapsed >= 200*time.Millisecond {
		t.Fatalf("expected prompt return on context cancel, took %v", elapsed)
	}
}

func TestRetryableDocumentUpsertWithResult_RetriesThenSucceeds(t *testing.T) {
	calls := 0
	db := &stubDatabaseClient{
		upsertFunc: func(_ context.Context, _, _ any) (*UpdateResult, error) {
			calls++
			if calls == 1 {
				return nil, errors.New("transient error")
			}

			return &UpdateResult{UpsertedCount: 1}, nil
		},
	}

	inserted, updated, err := RetryableDocumentUpsertWithResult(
		context.Background(), db, map[string]any{}, map[string]any{}, 3, time.Millisecond,
	)
	if err != nil {
		t.Fatalf("expected nil error, got: %v", err)
	}

	if inserted != 1 || updated != 0 {
		t.Fatalf("expected (1, 0), got (%d, %d)", inserted, updated)
	}

	if calls != 2 {
		t.Fatalf("expected 2 attempts, got %d", calls)
	}
}

func TestRetryableDocumentUpsertWithResult_CancelledBeforeNextAttempt(t *testing.T) {
	// Zero retryDelay makes <-timer.C and <-ctx.Done() both ready in select;
	// a ctx.Err() check before the next attempt ensures no extra call is made.
	for range 50 {
		ctx, cancel := context.WithCancel(context.Background())

		calls := 0
		db := &stubDatabaseClient{
			upsertFunc: func(_ context.Context, _, _ any) (*UpdateResult, error) {
				calls++
				cancel()

				return nil, errors.New("transient error")
			},
		}

		_, _, err := RetryableDocumentUpsertWithResult(ctx, db, map[string]any{}, map[string]any{}, 3, 0)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got: %v", err)
		}

		if calls != 1 {
			t.Fatalf("expected 1 attempt, got %d", calls)
		}
	}
}
