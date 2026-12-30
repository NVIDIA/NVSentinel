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

package exporter

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"

	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/event-exporter/pkg/metrics"
	"github.com/nvidia/nvsentinel/event-exporter/pkg/sink"
	"github.com/nvidia/nvsentinel/store-client/pkg/client"
)

// maxSkipsInARow limits the loss when the sink rejects every event, for example because the
// endpoint is wrong. Above the limit, a rejection is handled like an outage: retry, then exit.
const maxSkipsInARow = 10

// rejectedError says that the sink rejected one event with a status listed in SkipStatusCodes.
type rejectedError struct {
	status int
}

func (r *rejectedError) Error() string {
	return fmt.Sprintf("sink rejected the event with status %d", r.status)
}

// asRejection returns nil if the publish error must be retried.
func (e *HealthEventsExporter) asRejection(ctx context.Context, publishErr error) *rejectedError {
	var statusErr *sink.StatusError
	if !errors.As(publishErr, &statusErr) {
		return nil
	}

	if !slices.Contains(e.cfg.Exporter.FailureHandling.SkipStatusCodes, statusErr.Code) {
		return nil
	}

	if skips := e.skipsInARow.Add(1); skips > maxSkipsInARow {
		// Each retry of the event comes here again, so log only the first time.
		if skips == maxSkipsInARow+1 {
			slog.WarnContext(ctx, "Skip limit reached, retrying the rejected event",
				"status", statusErr.Code,
				"maxSkipsInARow", maxSkipsInARow)
		}

		return nil
	}

	return &rejectedError{status: statusErr.Code}
}

// publishBackfillEvent returns the number of processed events. This is 0 without an error for
// an event that the sink rejected.
func (e *HealthEventsExporter) publishBackfillEvent(ctx context.Context, event *pb.HealthEvent) (int, error) {
	err := e.publishWithRetry(ctx, event)

	var rejected *rejectedError
	if errors.As(err, &rejected) {
		slog.ErrorContext(ctx, "Sink rejected backfill event, skipping it",
			"status", rejected.status,
			"node", event.GetNodeName(),
			"checkName", event.GetCheckName())

		return 0, nil
	}

	if err != nil {
		return 0, err
	}

	metrics.BackfillEventsProcessed.Inc()

	return 1, nil
}

// logSkippedStreamEvent writes the only trace of which event did not reach the sink.
func logSkippedStreamEvent(
	ctx context.Context, rejected *rejectedError, rawEvent client.Event, event *pb.HealthEvent,
) {
	recordID, err := rawEvent.GetRecordUUID()
	if err != nil {
		slog.WarnContext(ctx, "Failed to get the record ID of a rejected event", "error", err)
	}

	slog.ErrorContext(ctx, "Sink rejected event, skipping it",
		"status", rejected.status,
		"recordID", recordID,
		"node", event.GetNodeName(),
		"checkName", event.GetCheckName())
}
