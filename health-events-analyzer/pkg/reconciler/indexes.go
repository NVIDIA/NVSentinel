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

package reconciler

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

// analyzerIndexBuilder is implemented by a datastore whose history-query indexes the analyzer builds itself. Only
// PostgreSQL implements it; the MongoDB index comes from the chart's init script.
type analyzerIndexBuilder interface {
	EnsureAnalyzerHistoryIndexes(ctx context.Context) error
}

// analyzerIndexRetryDelay is how long the analyzer waits before it tries a failed index build again.
var analyzerIndexRetryDelay = time.Minute

// startAnalyzerIndexBuild builds the indexes of the history queries in the background, when the datastore builds
// them. The analyzer is their only reader, so it builds them, and no other component waits for the build. The
// queries work without the indexes, so events are processed during the build. A failed build is logged and
// tried again, and so is a build that another session runs, until every index is valid.
func (r *Reconciler) startAnalyzerIndexBuild(ctx context.Context, ds datastore.DataStore) {
	builder, ok := ds.(analyzerIndexBuilder)
	if !ok {
		return
	}

	go func() {
		for {
			start := time.Now()

			err := builder.EnsureAnalyzerHistoryIndexes(ctx)
			if err == nil {
				slog.InfoContext(ctx, "Analyzer history indexes are ready", "duration", time.Since(start))

				return
			}

			if ctx.Err() != nil {
				return
			}

			if errors.Is(err, datastore.ErrIndexBuildInProgress) {
				slog.InfoContext(ctx, "Another session is building an analyzer history index; checking again",
					"error", err, "retry_in", analyzerIndexRetryDelay)
			} else {
				slog.ErrorContext(ctx, "Building the analyzer history indexes failed; trying again",
					"error", err, "retry_in", analyzerIndexRetryDelay)
			}

			select {
			case <-ctx.Done():
				return
			case <-time.After(analyzerIndexRetryDelay):
			}
		}
	}()
}
