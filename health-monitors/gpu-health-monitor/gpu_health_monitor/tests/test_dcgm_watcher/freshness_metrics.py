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

"""A fake clock and readers for the per-check freshness metrics."""

from prometheus_client import REGISTRY

NOW = 1_800_000_000.0


class FakeClock:
    def __init__(self, now: float = NOW) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


def last_completed(check: str) -> float | None:
    return REGISTRY.get_sample_value("gpu_health_monitor_check_last_completed_timestamp_seconds", {"check": check})


def last_success(check: str) -> float | None:
    return REGISTRY.get_sample_value("gpu_health_monitor_check_last_success_timestamp_seconds", {"check": check})


def failures(check: str, reason: str) -> float:
    value = REGISTRY.get_sample_value("gpu_health_monitor_check_failures_total", {"check": check, "reason": reason})
    return value or 0.0
