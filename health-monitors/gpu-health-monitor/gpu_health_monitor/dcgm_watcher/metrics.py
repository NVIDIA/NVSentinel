# Copyright (c) 2025, NVIDIA CORPORATION.  All rights reserved.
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

from prometheus_client import Histogram, Gauge, Counter

dcgm_api_latency = Histogram(
    "dcgm_api_latency", "Amount of time spent calling dcgm APIs", labelnames=["operation_name"]
)
overall_reconcile_loop_time = Histogram("dcgm_reconcile_time", "Amount of time spent running a single reconcile loop")
num_health_watches = Gauge("number_of_health_watches", "Number of health watches available")
num_fields = Gauge("number_of_fields", "Number of available fields to monitor")
callback_failures = Counter(
    "callback_failures",
    "Number of times a callback function has thrown an exception",
    labelnames=["class_name", "func_name"],
)
callback_success = Counter(
    "callback_success",
    "Number of times a callback function has successfully completed",
    labelnames=["class_name", "func_name"],
)
dcgm_api_failures = Counter(
    "dcgm_api_failures",
    "Number of times an error has occurred",
    labelnames=["error_name"],
)
dcgm_health_check_unknown_system_skipped = Counter(
    "dcgm_health_check_unknown_system_skipped",
    "Number of DCGM health check incidents skipped due to unrecognized system value",
)
dcgm_health_check_suppressed_incidents = Counter(
    "dcgm_health_check_suppressed_incidents",
    "Number of DCGM health check incidents suppressed due to a non-actionable error code",
    labelnames=["error_code"],
)
dcgm_health_check_debounced_incidents = Counter(
    "dcgm_health_check_debounced_incidents",
    "Number of DCGM health check polls where an error code was withheld for a GPU because it "
    "had not yet persisted for its configured minimum consecutive polls",
    labelnames=["error_code", "gpu_id"],
)
dcgm_probe_hangs = Counter(
    "dcgm_probe_hangs",
    "Number of DCGM probes that exceeded the watchdog deadline without returning",
    labelnames=["operation_name"],
)
gpu_temp_limit_margin_blank = Counter(
    "gpu_temp_limit_margin_blank",
    "Number of poll cycles where DCGM field 153 (T.Limit) returned a blank value",
)
gpu_temp_limit_slowdown_threshold_missing = Counter(
    "gpu_temp_limit_slowdown_threshold_missing",
    "Number of poll cycles where slowdown T.Limit metadata from NVML field 194 is missing",
)
gpu_power_brake_reasons_blank = Counter(
    "gpu_power_brake_reasons_blank",
    "Number of GPU polls where DCGM clocks-event-reasons was missing or blank, so "
    "GpuPowerBrakeWatch could not be evaluated",
)
check_enabled = Gauge(
    "gpu_health_monitor_check_enabled",
    "Whether a check is enabled (1) or not (0), set at startup; reason is enabled, disabled or unsupported",
    labelnames=["check", "reason"],
)
check_last_completed = Gauge(
    "gpu_health_monitor_check_last_completed_timestamp_seconds",
    "Unix timestamp of monitor startup or the last attempt of an enabled check, successful or not",
    labelnames=["check"],
)
check_last_success = Gauge(
    "gpu_health_monitor_check_last_success_timestamp_seconds",
    "Unix timestamp of the last successful attempt of an enabled check, 0 until then; DcgmHealthWatch succeeds on "
    "a complete DCGM health check response, which does not confirm samples for every watch and GPU, and the field "
    "checks succeed on usable data for every GPU",
    labelnames=["check"],
)
check_failures = Counter(
    "gpu_health_monitor_check_failures",
    "Number of attempts of an enabled check that did not succeed",
    labelnames=["check", "reason"],
)
dcgm_watch_enabled = Gauge(
    "gpu_health_monitor_dcgm_watch_enabled",
    "Whether a DCGM health watch is in the mask that the monitor requests (1) or not (0); 0 for every watch "
    "when HealthWatchesEnabled is false; not a confirmation from DCGM",
    labelnames=["watch"],
)
gpus_discovered = Gauge(
    "gpu_health_monitor_gpus_discovered",
    "Number of GPUs that DCGM reported at the last successful connection",
)
