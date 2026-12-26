# Copyright (c) 2026, NVIDIA CORPORATION.  All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Per-check freshness and coverage metrics.

A healthy node publishes few health events, and the polling loop marks itself
alive even when DCGM cannot be reached, so a monitor that keeps failing looks
the same as a healthy one. These metrics show, for each check, whether it is
enabled, when it last ran, and when it last evaluated usable data for every GPU.
"""

import time
from collections.abc import Callable, Mapping

from gpu_health_monitor.dcgm_watcher import metrics

DCGM_HEALTH_WATCH = "DcgmHealthWatch"
GPU_THERMAL_MARGIN_WATCH = "GpuThermalMarginWatch"
GPU_POWER_BRAKE_WATCH = "GpuPowerBrakeWatch"
GPU_UPTIME_LIMIT_WATCH = "GpuUptimeLimitWatch"

STATE_ENABLED = "enabled"
STATE_DISABLED = "disabled"
STATE_UNSUPPORTED = "unsupported"

# Bounded values of the failure counter's reason label.
REASON_DEPENDENCY_ERROR = "dependency_error"
REASON_NO_GPUS = "no_gpus"
REASON_MISSING_METADATA = "missing_metadata"
REASON_INVALID_SAMPLE = "invalid_sample"
REASON_STALE_SAMPLE = "stale_sample"
REASON_INCOMPLETE = "incomplete"

# When one attempt finds several problems, the first reason in this order is
# reported, so the reason does not depend on the order of the GPUs.
_REASON_PRIORITY = (
    REASON_DEPENDENCY_ERROR,
    REASON_NO_GPUS,
    REASON_MISSING_METADATA,
    REASON_INVALID_SAMPLE,
    REASON_STALE_SAMPLE,
    REASON_INCOMPLETE,
)


def worse_reason(current: str | None, candidate: str) -> str:
    """Return the reason to report for an attempt that found both reasons.

    ``current`` is None while the attempt has found no problem yet.
    """
    if current is None:
        return candidate
    return min(current, candidate, key=_REASON_PRIORITY.index)


class CheckFreshness:
    """Records the outcome of every attempt of every enabled check.

    ``last_completed`` starts at startup time and advances on every attempt,
    including attempts that fail because DCGM is unreachable. ``last_success``
    starts at 0, so a check that has not yet succeeded is distinct from one
    that has, and advances only when the check evaluated usable data for every
    GPU. A disabled or unsupported check has no timestamp series, only its
    ``check_enabled`` value.
    """

    def __init__(self, states: Mapping[str, str], clock: Callable[[], float] = time.time) -> None:
        self._clock = clock
        self._enabled = frozenset(check for check, state in states.items() if state == STATE_ENABLED)
        now = clock()
        for check, state in states.items():
            metrics.check_enabled.labels(check, state).set(1 if state == STATE_ENABLED else 0)
        for check in self._enabled:
            metrics.check_last_completed.labels(check).set(now)
            metrics.check_last_success.labels(check).set(0)

    def record(self, check: str, failure_reason: str | None) -> None:
        """Record one attempt of ``check``; ``failure_reason`` is None on success."""
        if check not in self._enabled:
            return
        now = self._clock()
        metrics.check_last_completed.labels(check).set(now)
        if failure_reason is None:
            metrics.check_last_success.labels(check).set(now)
        else:
            metrics.check_failures.labels(check, failure_reason).inc()

    def record_all_failed(self, failure_reason: str) -> None:
        """Record a failed attempt of every enabled check, for example when DCGM is unreachable."""
        for check in self._enabled:
            self.record(check, failure_reason)
