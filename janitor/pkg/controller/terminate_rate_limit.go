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

package controller

import (
	"sync"
	"time"
)

// conditionReasonRateLimited marks a TerminateNode whose terminate signal waits for the rate limit.
const conditionReasonRateLimited = "RateLimited"

// minimumRateLimitWait keeps a waiting request from being reconciled in a tight loop when the
// oldest signal in the window is about to leave it.
const minimumRateLimitWait = time.Second

// terminateRateLimit allows at most limit terminate signals in any window. It keeps the signals in
// the window in memory. Before its first reserve it is seeded with the signals the TerminateNode
// statuses record, so the limit holds across restarts. After that this process is the only one
// that sends signals: leader election keeps one Janitor active. A request over the limit waits; it
// does not fail, so fault-remediation does not spend a remediation attempt on it.
type terminateRateLimit struct {
	limit  int
	window time.Duration

	mu sync.Mutex
	// holds keeps the signals by TerminateNode UID until they leave the window. A name can be
	// reused by a new object, which must take its own signal. A signal stays held when its
	// TerminateNode is deleted.
	holds map[string]terminateHold
	// seeded marks a limit that holds the signals the statuses recorded when it started.
	seeded bool
}

// terminateHold is a signal this process is about to send, or sent, for one TerminateNode.
type terminateHold struct {
	at time.Time
	// sent marks a signal the provider accepted. Its hold is never released.
	sent bool
}

func newTerminateRateLimit(limit int, window time.Duration) *terminateRateLimit {
	return &terminateRateLimit{limit: limit, window: window, holds: make(map[string]terminateHold)}
}

// needsSeed reports whether the limit has not been seeded yet.
func (l *terminateRateLimit) needsSeed() bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	return !l.seeded
}

// seed adds the signals the TerminateNode statuses record, by UID, as sent signals. Only the
// first seed counts: a signal this process holds already keeps its hold.
func (l *terminateRateLimit) seed(recorded map[string]time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.seeded {
		return
	}

	for uid, sentAt := range recorded {
		if _, ok := l.holds[uid]; !ok {
			l.holds[uid] = terminateHold{at: sentAt, sent: true}
		}
	}

	l.seeded = true
}

// reserve claims a signal for the TerminateNode with the given UID at now. When the window is
// full, reserve claims nothing and returns how long to wait for a signal to leave the window.
func (l *terminateRateLimit) reserve(uid string, now time.Time) (time.Duration, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()

	start := now.Add(-l.window)

	for other, hold := range l.holds {
		if !hold.at.After(start) {
			delete(l.holds, other)
		}
	}

	// A request that already holds a signal, such as a resend after a lost status update, does
	// not take a second one, and its hold keeps its time.
	if _, ok := l.holds[uid]; ok {
		return 0, true
	}

	if len(l.holds) < l.limit {
		l.holds[uid] = terminateHold{at: now}
		return 0, true
	}

	oldest := now
	for _, hold := range l.holds {
		if hold.at.Before(oldest) {
			oldest = hold.at
		}
	}

	return max(oldest.Add(l.window).Sub(now), minimumRateLimitWait), false
}

// recordSent marks the request's signal as accepted at sentAt, the time its status records. Its
// hold then lasts until that signal leaves the window, and a later failed resend keeps it.
func (l *terminateRateLimit) recordSent(uid string, sentAt time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.holds[uid] = terminateHold{at: sentAt, sent: true}
}

// release returns the hold of a request whose terminate failed: no instance went away. The hold of
// a signal the provider accepted stays.
func (l *terminateRateLimit) release(uid string) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if hold, ok := l.holds[uid]; ok && !hold.sent {
		delete(l.holds, uid)
	}
}
