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

package gpureset

import (
	"context"
	"errors"
	"fmt"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type entry struct {
	us  uint64
	msg string // "" means no MESSAGE field
}

// fakeJournal serves entries from the seek point; it records matches but does not apply them.
type fakeJournal struct {
	entries []entry
	matches []string
	seek    uint64
	pos     int
	closed  bool
	nextErr error
	msgErr  error
}

func (f *fakeJournal) AddMatch(m string) error {
	f.matches = append(f.matches, m)

	return nil
}

func (f *fakeJournal) SeekRealtimeUsec(us uint64) error {
	f.seek, f.pos = us, -1

	for f.pos+1 < len(f.entries) && f.entries[f.pos+1].us < us {
		f.pos++
	}

	return nil
}

func (f *fakeJournal) Next() (uint64, error) {
	if f.nextErr != nil {
		return 0, f.nextErr
	}

	if f.pos+1 >= len(f.entries) {
		return 0, nil
	}

	f.pos++

	return 1, nil
}

func (f *fakeJournal) GetRealtimeUsec() (uint64, error) { return f.entries[f.pos].us, nil }

// GetDataValue fails as go-systemd does: the errno, wrapped.
func (f *fakeJournal) GetDataValue(string) (string, error) {
	if f.msgErr != nil {
		return "", fmt.Errorf("failed to read message: %w", f.msgErr)
	}

	if f.entries[f.pos].msg == "" {
		return "", fmt.Errorf("failed to read message: %w", syscall.ENOENT)
	}

	return f.entries[f.pos].msg, nil
}

func (f *fakeJournal) Close() error {
	f.closed = true

	return nil
}

func reader(j *fakeJournal) *Reader {
	return &Reader{BootID: "1a2b-3c4d", open: func() (Journal, error) { return j, nil }}
}

func TestResets(t *testing.T) {
	j := &fakeJournal{entries: []entry{
		{1_000_000_000, "GPU reset executed: GPU-cc-3, success: true"},
		{1_000_000_001, "GPU reset executed: GPU-aa-1, success: true"},
		{1_000_000_002, "something else"},
		{1_000_000_003, ""},
		{1_005_000_000, "GPU reset executed: GPU-bb-2, success: false"},
		{1_006_000_000, "GPU reset executed: GPU-dd-4, success: true"},
	}}

	from, to := time.UnixMicro(1_000_000_000), time.UnixMicro(1_005_000_000)

	got, err := reader(j).Resets(context.Background(), from, to)
	require.NoError(t, err)

	assert.Equal(t, []Reset{
		{Time: time.UnixMicro(1_000_000_001), UUID: "GPU-aa-1", Success: true},
		{Time: time.UnixMicro(1_005_000_000), UUID: "GPU-bb-2", Success: false},
	}, got, "(from, to]: a line at from is in the last window, one at to in this one")

	assert.Equal(t, []string{"SYSLOG_IDENTIFIER=nvsentinel-gpu-reset", "_BOOT_ID=1a2b3c4d"}, j.matches,
		"the journal writes the boot ID without the dashes of the kernel's file")
	assert.Equal(t, uint64(1_000_000_000), j.seek)
	assert.True(t, j.closed)
}

func TestResetsReadsPastALineAfterTheWindow(t *testing.T) {
	// The clock was set back: a line in the window comes after a later one.
	j := &fakeJournal{entries: []entry{
		{2_000_000_000, "GPU reset executed: GPU-aa-1, success: true"},
		{1_500_000_000, "GPU reset executed: GPU-bb-2, success: true"},
	}}

	got, err := reader(j).Resets(context.Background(), time.UnixMicro(1_000_000_000), time.UnixMicro(1_600_000_000))
	require.NoError(t, err)

	assert.Equal(t, []Reset{{Time: time.UnixMicro(1_500_000_000), UUID: "GPU-bb-2", Success: true}}, got)
}

func TestResetsFailsWhenTheJournalDoesNotOpen(t *testing.T) {
	r := &Reader{open: func() (Journal, error) { return nil, errors.New("no journal files were found") }}

	_, err := r.Resets(context.Background(), time.Unix(0, 0), time.Unix(1, 0))
	assert.ErrorContains(t, err, "no journal files were found")
}

func TestResetsFailsWhenTheJournalCannotBeRead(t *testing.T) {
	j := &fakeJournal{nextErr: errors.New("bad message")}

	_, err := reader(j).Resets(context.Background(), time.Unix(0, 0), time.Unix(1, 0))
	assert.ErrorContains(t, err, "bad message")
	assert.True(t, j.closed)
}

// Only a missing MESSAGE skips an entry; another read error fails the read, so
// its reset line is not dropped silently.
func TestResetsFailsWhenAMessageCannotBeRead(t *testing.T) {
	j := &fakeJournal{
		entries: []entry{{1_000_000_001, "GPU reset executed: GPU-aa-1, success: true"}},
		msgErr:  syscall.EIO,
	}

	_, err := reader(j).Resets(context.Background(), time.UnixMicro(1_000_000_000), time.UnixMicro(1_000_000_002))
	require.ErrorIs(t, err, syscall.EIO)
	assert.True(t, j.closed)
}
