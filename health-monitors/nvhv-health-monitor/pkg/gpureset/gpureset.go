// Copyright (c) 2026, NVIDIA CORPORATION.  All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package gpureset reads GPU reset lines from the host journal; builds without the systemd tag fail every read.
package gpureset

import (
	"context"
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strings"
	"syscall"
	"time"
)

// Identifier is the GPU reset job's syslog identifier (logger -t in gpu_reset.sh).
const Identifier = "nvsentinel-gpu-reset"

var resetLine = regexp.MustCompile(`GPU reset executed: (GPU-[0-9a-fA-F-]+), success: (true|false)`)

// Reset is one GPU reset the job reported.
type Reset struct {
	// Time is the line's journal time, to the microsecond.
	Time    time.Time
	UUID    string
	Success bool
}

// Journal is the part of the journal reader that Reader uses.
type Journal interface {
	AddMatch(match string) error
	SeekRealtimeUsec(usec uint64) error
	Next() (uint64, error)
	GetRealtimeUsec() (uint64, error)
	GetDataValue(field string) (string, error)
	Close() error
}

// Reader reads GPU resets from the host journal mounted in the container.
type Reader struct {
	// BootID is the current boot's ID; only its lines are read.
	BootID string
	// open opens the journal; tests replace it.
	open func() (Journal, error)
}

// Resets returns the current boot's resets in (from, to], oldest first.
func (r *Reader) Resets(ctx context.Context, from, to time.Time) ([]Reset, error) {
	open := r.open
	if open == nil {
		open = openJournal
	}

	j, err := open()
	if err != nil {
		return nil, fmt.Errorf("failed to open the host journal: %w", err)
	}
	defer j.Close()

	// Different fields are ANDed. The journal stores _BOOT_ID without dashes.
	bootID := strings.ReplaceAll(r.BootID, "-", "")
	for _, m := range []string{"SYSLOG_IDENTIFIER=" + Identifier, "_BOOT_ID=" + bootID} {
		if err := j.AddMatch(m); err != nil {
			return nil, fmt.Errorf("failed to filter the host journal on %s: %w", m, err)
		}
	}

	var seek uint64
	if us := from.UnixMicro(); us > 0 {
		seek = uint64(us)
	}

	if err := j.SeekRealtimeUsec(seek); err != nil {
		return nil, fmt.Errorf("failed to seek the host journal to %s: %w", from, err)
	}

	return read(ctx, j, from, to)
}

// read scans to the end, not just to `to`: the lines are few, and a clock set
// back can log an in-window line after a later one.
func read(ctx context.Context, j Journal, from, to time.Time) ([]Reset, error) {
	var resets []Reset

	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		n, err := j.Next()
		if err != nil {
			return nil, fmt.Errorf("failed to read the host journal: %w", err)
		}

		if n == 0 {
			break
		}

		us, err := j.GetRealtimeUsec()
		if err != nil {
			return nil, fmt.Errorf("failed to read the time of a GPU reset line: %w", err)
		}

		t, ok := inWindow(us, from, to)
		if !ok {
			continue
		}

		msg, err := j.GetDataValue("MESSAGE")
		if errors.Is(err, syscall.ENOENT) {
			continue // no message, so not a reset line
		}

		if err != nil {
			return nil, fmt.Errorf("failed to read the message of a GPU reset line: %w", err)
		}

		if m := resetLine.FindStringSubmatch(msg); m != nil {
			resets = append(resets, Reset{Time: t, UUID: m[1], Success: m[2] == "true"})
		}
	}

	slices.SortStableFunc(resets, func(a, b Reset) int { return a.Time.Compare(b.Time) })

	return resets, nil
}

// inWindow returns the time of a journal entry and whether it is in (from, to].
func inWindow(us uint64, from, to time.Time) (time.Time, bool) {
	if us > math.MaxInt64 {
		return time.Time{}, false // not a time the journal writes
	}

	t := time.UnixMicro(int64(us))

	return t, t.After(from) && !t.After(to)
}
