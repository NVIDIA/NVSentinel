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

import dcgm_agent, dcgm_structs, dcgm_errors, dcgm_fields, dcgmvalue, pydcgm, bisect
import logging as log
from . import types, metrics
from . import check_freshness
from gpu_health_monitor.metadata import MetadataReader, NVLinkDownExpectation
from threading import Event, Lock, Thread
from functools import partial
from dataclasses import dataclass, replace
from concurrent.futures import ThreadPoolExecutor
from gpu_health_monitor.healthz import mark_alive as _mark_alive
from collections.abc import Callable, Iterator
import contextlib
import ctypes
import hashlib
from contextlib import AbstractContextManager
import os
import re
import time

DELAY, MULTIPLIER, MAX_DELAY = 2, 1.5, 120
DCGM_4_PYTHON_PATH = "/usr/share/datacenter-gpu-manager-4/bindings/python3"
DCGM_CONNECTION_TYPE_TCP = 1
# Wire identifiers also needed with older bindings talking to a 4.7 hostengine.
DCGM_IMEX_HEALTH_WATCH_BIT = 0x2000
DCGM_IMEX_UNHEALTHY_ERROR_CODE = 122
# Exclude ConnectX until GHM supports NIC discovery and NIC health events.
# GHM currently groups only GPUs and NVSwitches and cannot publish NIC incidents.
# Including this watch would emit healthy GPU events without checking any NIC.
# Integration needs stable NIC identities, valid telemetry, and NIC-specific
# severity and recovery handling before this watch can be enabled safely.
DCGM_CONNECTX_HEALTH_WATCH_BIT = 0x1000

NVLINK_ABSENCE_SUPPRESSIBLE_ERROR_CODES = frozenset(
    {
        "DCGM_FR_NVLINK_DOWN",
        "DCGM_FR_FABRIC_PROBE_STATE",
    }
)
# Names of the groups that the monitor creates on the hostengine. Only one monitor
# connects to each hostengine, so a group with one of these names that is already
# there belongs to an earlier connection of the monitor.
ENTITY_GROUP_NAME = "dcgm_health"
FIELD_GROUP_NAME = "nvsentinel_field_monitors"
# Name of the field group of releases v1.10.0 to v1.20.0. After an upgrade, no monitor
# uses a group with this name, so a group that one of these releases left stays until
# the monitor deletes it.
LEGACY_FIELD_GROUP_NAME = "gpu_temp_limit"

# How often the watchdog thread checks for an overdue probe.
PROBE_WATCHDOG_INTERVAL_SECONDS = 1.0

# GetValuesSince_v2 can truncate ascending history without flagging it. Both
# DCGM 4.5.2 and 4.6.1 cap int64 reads at 130816 samples per entity/field.
# Stay well below that limit so a retained prefix is never treated as latest.
THERMAL_HISTORY_SAMPLE_LIMIT = 1024

# DCGM samples each monitored field once per poll interval, so a current sample
# is at most about one interval old when the monitor reads it. Coverage accepts
# a sample up to this many poll intervals old.
FIELD_SAMPLE_FRESHNESS_POLL_INTERVALS = 2

# Error code of the uptime limit check. dcgmerrorsmapping.csv maps it to a reboot.
UPTIME_LIMIT_ERROR_CODE = "GPU_UPTIME_LIMIT_EXCEEDED"
# DCGM reports each incident of DCGM_FI_DEV_FABRIC_HEALTH_MASK as its own DCGM_FR_FIELD_VIOLATION on the NVLink
# watch: "Detected <mask> Fabric Health: <incident> for GPU <id>", followed by remediation text. NVML documents Route
# Recovery and Access Timeout Recovery as recoveries in progress, not faults, so they get this code, which
# dcgmerrorsmapping.csv maps to NONE. Route Unhealthy, Bandwidth Degraded and Incorrect Configuration keep
# DCGM_FR_FIELD_VIOLATION and its action.
FABRIC_RECOVERY_ERROR_CODE = "GPU_FABRIC_RECOVERY_IN_PROGRESS"
_FABRIC_HEALTH_INCIDENT = re.compile(r"Detected -?\d+ Fabric Health: (?P<incident>[A-Za-z ]+?) for GPU \d+")
_FABRIC_RECOVERY_INCIDENTS = frozenset({"Route Recovery", "Access Timeout Recovery"})
# How long GpuUptimeLimitWatch waits before it reads the vBIOS version of a GPU
# again when DCGM did not return it.
GPU_VERSIONS_RETRY_SECONDS = 600.0
# Older 4.x DCGM servers cannot handle newer GPU attribute requests.
GPU_ATTRIBUTES_UNSUPPORTED_MESSAGE = (
    "DCGM server does not support GPU attribute requests; continuing without GPU serials"
)


def _incident_severity(health: int) -> types.HealthStatus | None:
    """Map the DCGM health result of an incident to a HealthStatus.

    Returns None for a value that HealthStatus does not define. A result that is
    neither WARN nor FAIL, including None and HealthStatus.UNKNOWN, matches only
    plain SuppressedErrorCodes entries.
    """
    try:
        return types.HealthStatus(int(health))
    except (TypeError, ValueError):
        return None


def _is_fabric_recovery_in_progress(watch_name: str, error_code: str, message: str) -> bool:
    """True when an incident is a fabric health recovery in progress (see FABRIC_RECOVERY_ERROR_CODE)."""
    if watch_name != "DCGM_HEALTH_WATCH_NVLINK" or error_code != "DCGM_FR_FIELD_VIOLATION":
        return False
    match = _FABRIC_HEALTH_INCIDENT.match(message)
    return match is not None and match.group("incident") in _FABRIC_RECOVERY_INCIDENTS


def _normalize_pci_address(pci: str) -> str:
    """Return a PCI address in the format of the GPU metadata file.

    DCGM reports the bus ID with an 8-digit domain, such as 00000000:1A:00.0.
    metadata-collector writes a 4-digit domain in lowercase, such as 0000:1a:00.0,
    and the health events have always used that form, so a GPU keeps the same PCI
    entity. This is the rule of normalizePCIAddress in metadata-collector.
    """
    parts = pci.split(":")
    if len(parts) != 3:
        return pci.lower()
    domain, bus, device_function = parts
    return f"{domain[-4:].lower()}:{bus.lower()}:{device_function.lower()}"


def _identifier_text(value: object) -> str:
    """Return a DCGM identifier as text, or an empty string when DCGM has no value.

    The DCGM bindings decode the identifier char arrays to str. Bytes are accepted as
    well, in case a binding returns the raw array. DCGM reports a value that is blank,
    not found, not supported or not permitted as a marker such as "<<<NOT_SUPPORTED>>>".
    The rule is the one of DCGM_STR_IS_BLANK in dcgmvalue.
    """
    if isinstance(value, bytes):
        value = value.decode("utf-8", errors="replace")
    text = str(value or "").strip().strip("\x00").strip()
    if text.startswith("<<<") and ">>>" in text:
        return ""
    return text


def _gpu_identity_field_ids() -> tuple[int, int] | None:
    """The DCGM field IDs of the GPU UUID and PCI bus ID, or None when the bindings lack them.

    DCGM 4.7 renamed both fields and kept the old names only as deprecated aliases,
    while DCGM 4.5 and older have only the old names, so the new name is looked up first.
    """
    uuid_field = _first_defined(dcgm_fields, "DCGM_FI_DEV_GPU_UUID", "DCGM_FI_DEV_UUID")
    pci_field = _first_defined(dcgm_fields, "DCGM_FI_DEV_PCI_BUS_ID", "DCGM_FI_DEV_PCI_BUSID")
    if uuid_field is None or pci_field is None:
        return None
    return uuid_field, pci_field


def _normalize_version(version: str) -> str:
    """Compare versions without regard to case or surrounding space."""
    return version.strip().casefold()


def _uptime_limit_offset_hours(node_name: str, stagger_hours: float) -> float:
    """Return the share of staggerHours by which this node reboots early.

    The first 8 bytes of the SHA-256 of the node name give a fraction in [0, 1], so
    the offset is in [0, stagger_hours]. The same node name always gives the same
    offset, so the limit of a node does not move when the monitor restarts, while
    nodes that booted at the same time reach their limits at different times.
    """
    digest = hashlib.sha256(node_name.encode()).digest()
    return stagger_hours * (int.from_bytes(digest[:8], "big") / 2**64)


def _read_node_uptime_seconds() -> float:
    """Return the time since the node booted, in seconds.

    CLOCK_BOOTTIME is the clock behind /proc/uptime. It is read from the kernel, so a
    per-container view of /proc/uptime, for example from LXCFS, does not change it.
    The monitor runs on the node that it checks, and Kubernetes does not put pods in
    a time namespace.
    """
    return time.clock_gettime(time.CLOCK_BOOTTIME)


def _run_dcgm_server(port: int, bind_address: str) -> None:
    """Expose the embedded hostengine over TCP for local DCGM clients.

    DCGM 4.x ships dcgmServerRun in its Python bindings.
    """
    dcgm_agent.dcgmServerRun(port, bind_address, DCGM_CONNECTION_TYPE_TCP)


# Registry of DCGM field monitors, keyed by config key.
# To add a new field monitor:
# 1. Add a new entry here (key = config key from [dcgmfieldsmonitoring])
# 2. Add the key to configmap.yaml under [dcgmfieldsmonitoring]
# 3. Add evaluation logic in _evaluate_* method if needed
def _first_defined(module: object, *names: str) -> int | None:
    """Return the first attribute that exists on ``module``, or None.

    DCGM renamed the clocks-throttle family to "clocks event" in 4.x. Looking up
    both spellings keeps a field monitor working across that rename in either
    direction. ``getattr`` chaining with ``or`` is avoided deliberately: a
    legitimate value of 0 would be skipped.
    """
    for name in names:
        value = getattr(module, name, None)
        if value is not None:
            return value
    return None


def _field_monitor_state(requested: bool, supported: bool) -> str:
    """Return the check_enabled reason of an optional field monitor."""
    if not requested:
        return check_freshness.STATE_DISABLED
    if not supported:
        return check_freshness.STATE_UNSUPPORTED
    return check_freshness.STATE_ENABLED


DCGM_FIELDS_MONITORING: dict[str, types.DCGMFieldMonitor] = {}
_gpu_temp_limit_field_id = _first_defined(
    dcgm_fields,
    "DCGM_FI_DEV_GPU_TEMP_MARGIN_CELSIUS",
    "DCGM_FI_DEV_GPU_TEMP_TLIMIT",
)
if _gpu_temp_limit_field_id is not None:
    DCGM_FIELDS_MONITORING["gputemplimitmonitoringenabled"] = types.DCGMFieldMonitor(
        field_id=_gpu_temp_limit_field_id,
        watch_name="DCGM_HEALTH_WATCH_THERMAL_MARGIN",
        violation_code="GPU_TEMP_HW_SLOWDOWN_VIOLATION",
    )

_clocks_event_reasons_field_id = _first_defined(
    dcgm_fields,
    "DCGM_FI_DEV_CLOCKS_EVENT_REASONS",
    "DCGM_FI_DEV_CLOCK_THROTTLE_REASONS",
)
if _clocks_event_reasons_field_id is not None:
    DCGM_FIELDS_MONITORING["gpupowerbrakemonitoringenabled"] = types.DCGMFieldMonitor(
        field_id=_clocks_event_reasons_field_id,
        watch_name="DCGM_HEALTH_WATCH_POWER_BRAKE",
        violation_code="GPU_HW_POWER_BRAKE_VIOLATION",
    )

# An asserted external hardware power brake, i.e. the power delivery path telling
# the GPU to drop clocks. Deliberately not bit 0x04 (SW power cap), which is normal
# capping under load and carries no fault information, nor bit 0x40 (HW thermal
# slowdown), which the thermal margin monitor already covers.
HW_POWER_BRAKE_REASON_BIT = (
    _first_defined(
        dcgm_fields,
        "DCGM_CLOCKS_EVENT_REASON_HW_POWER_BRAKE",
        "DCGM_CLOCKS_THROTTLE_REASON_HW_POWER_BRAKE",
    )
    or 0x0000000000000080
)


@dataclass(frozen=True)
class ThermalMarginSample:
    timestamp: int
    status: int
    field_type: int
    value: int
    history_size: int = 1


class ProbeWatchdog:
    """Reports DCGM probes that stop returning instead of failing.

    A wedged NVIDIA driver parks its callers in uninterruptible sleep, so a
    blocked DCGM call never raises and never times out — it simply never comes
    back. The poll loop therefore cannot report its own hang: it is stuck
    before the point where it would publish anything, and the liveness probe
    only sees a frozen loop and restarts the container, which discards the
    evidence and hangs again.

    This watchdog closes that gap by treating "the probe did not return" as a
    positive finding. It runs on its own thread so the driver cannot block it.
    Delivery is retried until ``on_hang`` succeeds: a hung poll loop has no
    "next cycle" to fall back on, so a single failed publish would otherwise
    lose the event for the life of the process.

    ``on_hang`` must complete within a bounded time. ``poll_once`` holds the
    watchdog lock across the callback so a concurrent probe return cannot emit
    recovery before the unhealthy event is committed. The platform connector
    bounds critical delivery with ``CRITICAL_EVENT_DELIVERY_TIMEOUT_SECONDS``.
    """

    def __init__(self, deadline_seconds: float, on_hang: Callable[[str, float], bool | None]) -> None:
        self._deadline_seconds = deadline_seconds
        self._on_hang = on_hang
        self._lock = Lock()
        self._operation: str | None = None
        self._started_at = 0.0
        self._detected = False
        self._reported = False
        self._retry_logged = False

    @contextlib.contextmanager
    def probe(self, operation: str) -> Iterator[None]:
        """Mark a blocking DCGM call as in flight for the duration of the block."""
        with self._lock:
            self._operation = operation
            self._started_at = time.monotonic()
            self._detected = False
            self._reported = False
            self._retry_logged = False
        try:
            yield
        finally:
            with self._lock:
                self._operation = None

    def poll_once(self) -> bool:
        """Attempt to report an overdue probe. Returns True once delivery succeeds."""
        with self._lock:
            if self._operation is None or self._reported:
                return False
            elapsed = time.monotonic() - self._started_at
            if elapsed < self._deadline_seconds:
                return False
            operation = self._operation
            if not self._detected:
                self._detected = True
                log.error(
                    f"DCGM probe {operation} has not returned after {elapsed:.1f}s "
                    f"(deadline {self._deadline_seconds:.1f}s); treating the DCGM probe as unresponsive"
                )
                # This metric records detection, not successful event delivery.
                metrics.dcgm_probe_hangs.labels(operation).inc()

            # False means "try again later". True/None means the hang was handled
            # (published, or already cached as active). Keep the lock while the
            # bounded callback runs: if the probe returns concurrently, its
            # finally block waits here, then emits recovery only after the
            # unhealthy event is committed.
            delivered = self._on_hang(operation, elapsed)
            if delivered is False:
                # Once per probe: a deferred or failing publish is retried every interval.
                if not self._retry_logged:
                    self._retry_logged = True
                    log.warning(
                        f"DCGM probe {operation} unresponsive for {elapsed:.1f}s but "
                        "the health event was not published yet; will retry"
                    )
                return False

            self._reported = True
            return True

    def run(self, exit: Event, interval_seconds: float = PROBE_WATCHDOG_INTERVAL_SECONDS) -> None:
        """Poll for overdue probes until exit is set."""
        while not exit.wait(interval_seconds):
            try:
                self.poll_once()
            except Exception as e:
                log.exception(f"Probe watchdog iteration failed: {e}")


def _decode_group_name(name: bytes | str) -> str:
    """Return the group name as text. DCGM returns group names as bytes."""
    return name.decode("utf-8", errors="replace") if isinstance(name, bytes) else name


def _entity_group_ids(handle: ctypes.c_void_p, name: str) -> list[int | None]:
    """Return the IDs of the entity groups with this name. Entity-group names can repeat."""
    group_ids = []
    for group_id in dcgm_agent.dcgmGroupGetAllIds(handle):
        info = dcgm_agent.dcgmGroupGetInfo(handle, ctypes.c_void_p(group_id))
        if _decode_group_name(info.groupName) == name:
            group_ids.append(group_id)
    return group_ids


def _field_group_ids(handle: ctypes.c_void_p, name: str) -> list[int | None]:
    """Return the IDs of the field groups with this name."""
    all_groups = dcgm_agent.dcgmFieldGroupGetAll(handle)
    return [
        info.fieldGroupId
        for info in all_groups.fieldGroups[: all_groups.numFieldGroups]
        if _decode_group_name(info.fieldGroupName) == name
    ]


def _delete_groups(
    handle: ctypes.c_void_p,
    name: str,
    list_group_ids: Callable[[ctypes.c_void_p, str], list[int | None]],
    destroy_group: Callable[[ctypes.c_void_p, ctypes.c_void_p], object],
) -> None:
    """Delete every group with this name. A failure is logged and counted."""
    try:
        group_ids = list_group_ids(handle, name)
    except Exception as e:
        log.warning("Failed to list DCGM groups named %s; stale groups stay until the next setup: %s", name, e)
        metrics.dcgm_api_failures.labels("stale_group_cleanup").inc()
        return
    for group_id in group_ids:
        try:
            destroy_group(handle, ctypes.c_void_p(group_id))
        except Exception as e:
            log.warning("Failed to delete stale DCGM group %s (ID %s): %s", name, group_id, e)
            metrics.dcgm_api_failures.labels("stale_group_cleanup").inc()
            continue
        log.info("Deleted stale DCGM group %s (ID %s)", name, group_id)


def _delete_stale_groups(dcgm_handle: pydcgm.DcgmHandle) -> None:
    """Delete the groups that earlier connections of the monitor left on the hostengine.

    The hostengine keeps the groups of a connection that closed uncleanly. They count
    against its limit of 64 groups of each kind, and the stale field group blocks a new
    field group with the same name. The field group of an older release is also deleted.
    A failure is logged and counted, and setup continues.
    """
    with metrics.dcgm_api_latency.labels("stale_group_cleanup").time():
        _delete_groups(dcgm_handle.handle, ENTITY_GROUP_NAME, _entity_group_ids, dcgm_agent.dcgmGroupDestroy)
        for name in (FIELD_GROUP_NAME, LEGACY_FIELD_GROUP_NAME):
            _delete_groups(dcgm_handle.handle, name, _field_group_ids, dcgm_agent.dcgmFieldGroupDestroy)


class DCGMWatcher:
    def __init__(
        self,
        config: types.DCGMWatcherConfig,
        callbacks: list[types.CallbackInterface],
        metadata_reader: MetadataReader | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        # Wall clock in seconds, for the check freshness timestamps and the age of field samples.
        self._clock = clock
        self._addr = config.addr
        self._addrs = types.split_dcgm_addrs(config.addr)
        if not self._addrs:
            raise ValueError("DCGM address is required")
        self._poll_interval_seconds = config.poll_interval_seconds
        self._callbacks = callbacks
        self._imex_monitoring_enabled = config.imex_monitoring_enabled
        log.info("DCGM IMEX monitoring enabled: %s", config.imex_monitoring_enabled)
        self._suppressed_error_codes = frozenset(config.suppressed_error_codes or ())
        if self._suppressed_error_codes:
            log.info(f"Suppressing DCGM incidents for error codes: {sorted(self._suppressed_error_codes)}")
        self._suppressed_error_code_severities = frozenset(config.suppressed_error_code_severities or ())
        if self._suppressed_error_code_severities:
            log.info(
                "Suppressing DCGM health check incidents for error codes at one severity: "
                f"{sorted(f'{code}:{severity.name}' for code, severity in self._suppressed_error_code_severities)}"
            )
        thermal_margin_state = _field_monitor_state(
            config.thermal_margin_enabled, "gputemplimitmonitoringenabled" in DCGM_FIELDS_MONITORING
        )
        self._thermal_margin_enabled = thermal_margin_state == check_freshness.STATE_ENABLED
        if thermal_margin_state == check_freshness.STATE_UNSUPPORTED:
            log.warning(
                "GpuThermalMarginWatch requested but the thermal margin field (153) is unavailable; "
                "disabling the optional monitor"
            )
        # The margin is one sample per poll and swings by tens of degrees within
        # seconds under load, so a single sample past the threshold is usually a
        # transient the hardware's own slowdown already handled.
        self._thermal_margin_min_consecutive_polls = max(1, config.thermal_margin_min_consecutive_polls)
        self._thermal_margin_streaks: dict[int, int] = {}
        if self._thermal_margin_enabled:
            log.info(
                "GpuThermalMarginWatch enabled: %d consecutive poll(s) to fail",
                self._thermal_margin_min_consecutive_polls,
            )
        power_brake_state = _field_monitor_state(
            config.power_brake_enabled, "gpupowerbrakemonitoringenabled" in DCGM_FIELDS_MONITORING
        )
        self._power_brake_enabled = power_brake_state == check_freshness.STATE_ENABLED
        if power_brake_state == check_freshness.STATE_UNSUPPORTED:
            log.warning(
                "GpuPowerBrakeWatch requested but neither DCGM_FI_DEV_CLOCKS_EVENT_REASONS nor "
                "DCGM_FI_DEV_CLOCK_THROTTLE_REASONS is available; disabling the optional monitor"
            )
        # A brake asserted for a single poll can be a load transient. Requiring N
        # consecutive observations before failing keeps that out of the event stream
        # without hiding a sustained assertion, which is the actionable case.
        self._power_brake_min_consecutive_polls = max(1, config.power_brake_min_consecutive_polls)
        self._power_brake_streaks: dict[int, int] = {}
        if self._power_brake_enabled:
            log.info(
                "GpuPowerBrakeWatch enabled: field %s, bit 0x%x, %d consecutive poll(s) to fail",
                DCGM_FIELDS_MONITORING["gpupowerbrakemonitoringenabled"].field_id,
                HW_POWER_BRAKE_REASON_BIT,
                self._power_brake_min_consecutive_polls,
            )
        # An incident published from a single poll can be a transient: SXM NVLink
        # links are briefly down after every boot while they train. Codes listed
        # here must persist for N consecutive polls per GPU; anything unlisted
        # keeps today's behaviour of publishing on the first observation.
        # A threshold of 1 or less is today's behaviour, so those are dropped here
        # and no streak is ever tracked for them.
        self._health_check_min_consecutive_polls = {
            code: polls for code, polls in (config.health_check_min_consecutive_polls or {}).items() if polls > 1
        }
        self._incident_streaks: dict[tuple[str, types.EntityKey], int] = {}
        if self._health_check_min_consecutive_polls:
            log.info(
                "DCGM health check incident debounce: %s",
                ", ".join(
                    f"{code}={polls} consecutive poll(s)"
                    for code, polls in sorted(self._health_check_min_consecutive_polls.items())
                ),
            )
        # Some vBIOS defects fail at a fixed node uptime. A node whose GPUs run a
        # listed vBIOS version must reboot before it reaches the limit.
        self._uptime_limit_enabled = config.uptime_limit_enabled
        self._uptime_limit_vbios_versions = frozenset(
            _normalize_version(v) for v in config.uptime_limit_affected_vbios_versions if v.strip()
        )
        # The limit of this node is maxUptimeHours less a fixed offset of up to
        # staggerHours. It is never later than maxUptimeHours.
        limit_hours = config.uptime_limit_max_uptime_hours - _uptime_limit_offset_hours(
            config.node_name, config.uptime_limit_stagger_hours
        )
        self._uptime_limit_max_uptime_seconds = limit_hours * 3600
        # The vBIOS version of each GPU, or "" when DCGM did not return it.
        self._gpu_vbios: dict[int, str] = {}
        # The UUID and PCI bus ID of each GPU from the DCGM fields, kept for the connection.
        # None until DCGM reports both for every GPU.
        self._gpu_identities: dict[int, types.GpuIdentity] | None = None
        self._gpu_vbios_retry_at = 0.0
        self._uptime_limit_unevaluated: tuple[int, ...] = ()
        if self._uptime_limit_enabled:
            log.info(
                "GpuUptimeLimitWatch enabled: limit %g hour(s) for node %s (maxUptimeHours %g, staggerHours %g), "
                "affected vBIOS versions %s",
                limit_hours,
                config.node_name,
                config.uptime_limit_max_uptime_hours,
                config.uptime_limit_stagger_hours,
                sorted(self._uptime_limit_vbios_versions),
            )
        self._metadata_reader = metadata_reader
        self._suppress_unbridged_pcie_nvlink_down = config.suppress_unbridged_pcie_nvlink_down
        if config.suppress_unbridged_pcie_nvlink_down:
            log.info(
                "Operator opted in to suppressing DCGM_FR_NVLINK_DOWN on unbridged "
                "bridge-capable PCIe GPUs (zero active NVLink links by design)"
            )
        self._field_group = None
        self._thermal_since_timestamp = 0
        self._power_brake_since_timestamp = 0
        # Coverage uses only samples that DCGM took after the previous read of the
        # same field. A (re)connect resets the read cursors above to 0, and DCGM
        # then returns the sample that it retained, which can be old. So for each
        # GPU, keep the timestamp of the newest sample already seen, across
        # reconnects, and reject a sample that is not newer. A sample outside the
        # freshness window of the current time is rejected too, for example old
        # history at startup or a sample dated ahead of the clock.
        self._thermal_query_cutoff = 0
        self._power_brake_query_cutoff = 0
        self._thermal_coverage_boundary: dict[int, int] = {}
        self._power_brake_coverage_boundary: dict[int, int] = {}
        self._field_sample_max_age_usec = int(
            FIELD_SAMPLE_FRESHNESS_POLL_INTERVALS * config.poll_interval_seconds * 1_000_000
        )
        self._dcgm_mode = config.dcgm_mode
        self._health_watches_enabled = config.health_watches_enabled

        self._health_watches = self._get_available_health_watches()
        log.debug(f"Got available health watches {self._health_watches}")
        if not self._health_watches_enabled:
            log.info("DCGM passive health watches disabled via config")
        metrics.num_health_watches.set(len(self._health_watches))
        metrics.num_fields.set(len(self._get_available_fields()))
        self._report_dcgm_watch_mask()
        self._check_freshness = check_freshness.CheckFreshness(
            {
                check_freshness.DCGM_HEALTH_WATCH: (
                    check_freshness.STATE_ENABLED if self._health_watches_enabled else check_freshness.STATE_DISABLED
                ),
                check_freshness.GPU_THERMAL_MARGIN_WATCH: thermal_margin_state,
                check_freshness.GPU_POWER_BRAKE_WATCH: power_brake_state,
                check_freshness.GPU_UPTIME_LIMIT_WATCH: (
                    check_freshness.STATE_ENABLED if self._uptime_limit_enabled else check_freshness.STATE_DISABLED
                ),
            },
            clock=self._clock,
        )

        self._error_codes = self._get_available_error_codes()
        log.debug(f"Got available error codes {self._error_codes}")
        self._warn_on_severity_entries_outside_health_checks()

        # Health snapshots change state and must reach callbacks in poll order.
        # Critical connectivity and watchdog callbacks bypass this executor.
        self._callback_thread_pool = ThreadPoolExecutor(max_workers=1)
        self._dcgm_k8s_service_enabled = config.dcgm_k8s_service_enabled

        self._probe_watchdog: ProbeWatchdog | None = None
        if config.probe_deadline_seconds > 0:
            self._probe_watchdog = ProbeWatchdog(config.probe_deadline_seconds, self._report_probe_unresponsive)
            log.info(f"DCGM probe watchdog enabled with a {config.probe_deadline_seconds:.1f}s deadline")
        else:
            log.warning("DCGM probe watchdog disabled; a driver that hangs instead of erroring will not be reported")

    def _get_available_health_watches(self) -> dict[int, str]:
        health_watches = {}
        for var in dir(dcgm_structs):
            if (
                var.startswith("DCGM_HEALTH_WATCH")
                and not "_COUNT_" in var
                and not "DCGM_GROUP_MAX_ENTITIES" in var
                and not "DCGM_HEALTH_WATCH_MAX_INCIDENTS" in var
                and var != "DCGM_HEALTH_WATCH_CONNECTX"
            ):
                health_watches[getattr(dcgm_structs, var)] = var
        log.info(f"dcgm_health_watches {health_watches}")
        return health_watches

    def _health_watch_mask(self) -> int:
        """Return the DCGM health watch mask that the monitor sets on its group.

        The mask is 0 when passive health watches are disabled, because the
        monitor then registers no health watch on the group.
        """
        if not self._health_watches_enabled:
            return 0
        health_mask = dcgm_structs.DCGM_HEALTH_WATCH_ALL & ~DCGM_CONNECTX_HEALTH_WATCH_BIT
        if not self._imex_monitoring_enabled:
            health_mask &= ~DCGM_IMEX_HEALTH_WATCH_BIT
        return health_mask

    def _report_dcgm_watch_mask(self) -> None:
        """Expose which single-bit DCGM health watches the mask enables.

        ConnectX is never in the mask, and IMEX follows its setting, so both
        are reported even when the installed bindings do not name them.
        """
        watches = {name: bit for bit, name in self._health_watches.items() if bit > 0 and bit & (bit - 1) == 0}
        watches.setdefault("DCGM_HEALTH_WATCH_CONNECTX", DCGM_CONNECTX_HEALTH_WATCH_BIT)
        watches.setdefault("DCGM_HEALTH_WATCH_IMEX", DCGM_IMEX_HEALTH_WATCH_BIT)
        health_mask = self._health_watch_mask()
        for name, bit in watches.items():
            metrics.dcgm_watch_enabled.labels(name).set(1 if health_mask & bit else 0)

    def _warn_on_severity_entries_outside_health_checks(self) -> None:
        """Warn about CODE:SEVERITY entries that can never match a health check incident.

        Only health check incidents carry a DCGM severity, so an entry for a code that
        this DCGM build does not define (for example a field watch code such as
        GPU_TEMP_HW_SLOWDOWN_VIOLATION) suppresses nothing. This is a warning and not a
        startup failure, because the set of codes differs between DCGM versions.
        """
        # The fabric recovery code is assigned to health check incidents before suppression.
        known_codes = set(self._error_codes.values()) | {FABRIC_RECOVERY_ERROR_CODE}
        for code, severity in sorted(self._suppressed_error_code_severities, key=lambda pair: pair[0]):
            if code not in known_codes:
                log.warning(
                    f"SuppressedErrorCodes entry {code}:{severity.name} suppresses nothing: {code} is not a "
                    "DCGM health check error code in this DCGM build, and only health check incidents carry a "
                    f"severity. Use the plain entry {code} to suppress a field watch code."
                )

    def _get_available_error_codes(self) -> dict[int, str]:
        error_codes = {}
        for var in dir(dcgm_errors):
            if (
                var.startswith("DCGM_FR")
                and not var.startswith("DCGM_FR_EC_")
                and not var.endswith("MSG")
                and not var.endswith("NEXT")
            ):

                val = getattr(dcgm_errors, var)
                """
                TODO : Fix it https://nvbugspro.nvidia.com/bug/4803080
                This is to handle a special case of error code DCGM_FR_PCIE_H_REPLAY_VIOLATION. What is happening here
                is error code DCGM_FR_PCIE_H_REPLAY_VIOLATION is present twice in dcgm_errors.py as seen below.
                DCGM_FR_PCIE_H_REPLAY_VIOLATION             = 98 # Host PCIe replay count violation
                DCGM_FR_PCIE_H_REPLAY_VIOLATION       = "GPU %u host-side correctable PCIe replay count violation, see dmesg for more information."
                Ideally, the second occurance should have MSG suffix appended to it. Due to this, the first occurance of
                this will be written by the second occurance. Since this comes from dcgm, hence  they should correct it.
                For the time being ignore this DCGM error  as only second occurance is getting considered which we don't
                want.This is due to the behaviour of how dictionary works in python.
                Will fix this code later.
                """
                if str(val).startswith("GPU"):
                    continue
                if str(val).startswith("(") and str(val).endswith(")"):
                    val = str(val)[1:-2]
                error_codes[int(val)] = var
        log.info(f"error_codes {error_codes}")
        return error_codes

    def _get_available_fields(self) -> dict[str, int]:
        fields = {}
        for var in dir(dcgm_fields):
            if var.startswith("DCGM_FI_DEV"):
                fields[var] = getattr(dcgm_fields, var)
        return fields

    def _get_health_status_dict(self) -> dict[str, types.HealthDetails]:
        if not self._health_watches_enabled:
            return {}
        health_status = {}
        for system_name in self._health_watches.values():
            if not self._imex_monitoring_enabled and system_name == "DCGM_HEALTH_WATCH_IMEX":
                continue
            health_status[system_name] = types.HealthDetails(status=types.HealthStatus.PASS, entity_failures={})
        return health_status

    def _is_suppressed_error_code(
        self,
        watch_name: str,
        gpu_id: int,
        error_code: str,
        severity: types.HealthStatus | None = None,
    ) -> bool:
        """Report whether an incident matches SuppressedErrorCodes.

        A plain entry matches every severity. A CODE:SEVERITY entry matches only an
        incident reported at that severity, so callers without a DCGM severity (the
        field watches) pass None and match plain entries only.
        """
        if error_code not in self._suppressed_error_codes and (
            severity is None or (error_code, severity) not in self._suppressed_error_code_severities
        ):
            return False

        log.debug(
            f"Suppressing incident for watch={watch_name} entity={gpu_id} "
            f"error_code={error_code} severity={severity.name if severity is not None else 'any'}: "
            "high-frequency non-actionable event"
        )
        metrics.dcgm_health_check_suppressed_incidents.labels(error_code).inc()
        return True

    def _suppress_configured_error_codes(self, health_status: dict[str, types.HealthDetails]) -> None:
        if not self._suppressed_error_codes:
            return

        for watch_name, details in health_status.items():
            had_failures = bool(details.entity_failures)
            for gpu_id, failures in list(details.entity_failures.items()):
                remaining = [
                    failure
                    for failure in failures
                    if not self._is_suppressed_error_code(watch_name, gpu_id, failure.code)
                ]
                if remaining:
                    details.entity_failures[gpu_id] = remaining
                else:
                    del details.entity_failures[gpu_id]

            # A watch with no remaining failures is healthy again.
            if had_failures and not details.entity_failures:
                details.status = types.HealthStatus.PASS

    def _is_nvlink_absence_false_positive(self, watch_name: str, gpu_id: int, error_code: str) -> bool:
        """Return True when an NVLink-watch incident is a false positive because
        this GPU has no NVLink hardware.

        DCGM_FR_NVLINK_DOWN has two expected-down cases (see
        MetadataReader.classify_nvlink_down):
          - NO_NVLINK_HARDWARE (L40, A40): unambiguous, always suppressed.
          - UNBRIDGED_PCIE (A100/H100 PCIe and supported GeForce RTX models
            with zero active links): from
            metadata alone this is indistinguishable from a card whose NVLink
            bridge was already dead at collection time, so it is suppressed
            ONLY when the operator has explicitly asserted the fleet runs
            unbridged PCIe cards (--suppress-nvlink-down-unbridged-pcie).

        DCGM_FR_FABRIC_PROBE_STATE is also meaningless on GPUs with no NVLink
        silicon (for example, DCGM cannot query fabric state on an L40). It
        is suppressed only for the unambiguous NO_NVLINK_HARDWARE case.

        The check runs per incident (not on the aggregated entity failure) so
        a genuine incident under another error code on the same GPU and watch
        is never dropped alongside the false positive.

        Fails closed: when the expectation cannot be established (no metadata
        reader, metadata unavailable, GPU not found, malformed counts, or an
        SXM system whose links may simply not have trained yet) the incident
        is never suppressed.
        """
        if watch_name != "DCGM_HEALTH_WATCH_NVLINK" or error_code not in NVLINK_ABSENCE_SUPPRESSIBLE_ERROR_CODES:
            return False

        if self._metadata_reader is None:
            return False

        expectation = self._metadata_reader.classify_nvlink_down(gpu_id)

        if error_code == "DCGM_FR_FABRIC_PROBE_STATE":
            if (
                expectation is NVLinkDownExpectation.NO_NVLINK_HARDWARE
                and self._metadata_reader.has_verified_no_nvlink_hardware(gpu_id)
            ):
                log.info(f"Suppressing DCGM_FR_FABRIC_PROBE_STATE for GPU {gpu_id}: {expectation.value}")
                metrics.dcgm_health_check_suppressed_incidents.labels(
                    f"DCGM_FR_FABRIC_PROBE_STATE_{expectation.value.upper()}"
                ).inc()
                return True
            return False

        if expectation is NVLinkDownExpectation.NVLINK_IN_USE:
            return False

        if expectation is NVLinkDownExpectation.UNKNOWN:
            log.warning(
                f"Cannot determine whether NVLink-down is expected for GPU {gpu_id}; "
                f"not suppressing DCGM_FR_NVLINK_DOWN"
            )
            return False

        if expectation is NVLinkDownExpectation.UNBRIDGED_PCIE and not self._suppress_unbridged_pcie_nvlink_down:
            log.warning(
                f"GPU {gpu_id} looks like an unbridged bridge-capable PCIe card (zero active NVLink "
                f"links), but suppressing DCGM_FR_NVLINK_DOWN for this case requires operator opt-in "
                f"(--suppress-nvlink-down-unbridged-pcie); not suppressing"
            )
            return False

        log.info(f"Suppressing DCGM_FR_NVLINK_DOWN for GPU {gpu_id}: {expectation.value}")
        metrics.dcgm_health_check_suppressed_incidents.labels(f"DCGM_FR_NVLINK_DOWN_{expectation.value.upper()}").inc()

        return True

    def _is_incident_debounced(self, error_code: str, entity_key: types.EntityKey) -> bool:
        """Return True when this incident has not yet persisted for the configured
        number of consecutive polls, so it must be withheld this cycle.

        Non-GPU keys include the entity group because DCGM entity IDs are group-local.
        """
        threshold = self._health_check_min_consecutive_polls.get(error_code)
        if threshold is None:
            return False

        key = (error_code, entity_key)
        streak = self._incident_streaks.get(key, 0) + 1
        self._incident_streaks[key] = streak

        if streak >= threshold:
            log.debug(
                "Incident %s on entity %s has persisted %d consecutive poll(s); publishing",
                error_code,
                entity_key,
                streak,
            )
            return False

        log.debug(
            "Incident %s on entity %s seen %d/%d consecutive polls; withholding",
            error_code,
            entity_key,
            streak,
            threshold,
        )
        metrics.dcgm_health_check_debounced_incidents.labels(error_code, str(entity_key)).inc()

        return True

    def _reset_absent_incident_streaks(self, seen_this_poll: set[tuple[str, types.EntityKey]]) -> None:
        """Drop the streak for every tracked incident absent from this poll.

        A code that appears for a GPU on alternate polls therefore restarts from zero
        each time and never reaches its threshold. The key is the code and GPU, not the
        individual link, so a GPU reporting one link on one poll and another link on the
        next keeps its streak: that GPU has had a link down continuously.

        Only called after a successful health check, since a failed poll observed
        nothing and must not clear a streak.
        """
        for key in [key for key in self._incident_streaks if key not in seen_this_poll]:
            del self._incident_streaks[key]

    def _fire_callback_funcs(self, func_name: str, args: list[any]):
        def done_callback(class_name: str, func_name: str, future):
            e = future.exception()
            if e is not None:
                log.exception(e)
                metrics.callback_failures.labels(class_name, func_name).inc()
            else:
                metrics.callback_success.labels(class_name, func_name).inc()

        for callback in self._callbacks:
            log.debug(f"Invoking callback {func_name} on {callback.__class__.__name__}")
            self._callback_thread_pool.submit(getattr(callback, func_name), *args).add_done_callback(
                partial(done_callback, callback.__class__.__name__, func_name)
            )

    def _invoke_callback_funcs_sync(self, func_name: str, args: list[object]) -> bool:
        """Invoke critical callbacks directly, outside the shared executor.

        DCGM cleanup can block forever. Queueing a callback before cleanup is
        insufficient because slow callbacks can saturate the executor and leave
        the critical event queued until liveness kills the process.
        """
        delivered = True
        for callback in self._callbacks:
            try:
                result = getattr(callback, func_name)(*args)
                if result is False:
                    delivered = False
                    metrics.callback_failures.labels(callback.__class__.__name__, func_name).inc()
                else:
                    metrics.callback_success.labels(callback.__class__.__name__, func_name).inc()
            except Exception as e:
                delivered = False
                log.exception(e)
                metrics.callback_failures.labels(callback.__class__.__name__, func_name).inc()
        return delivered

    def _report_connectivity_failed(self) -> bool:
        """Deliver connectivity failure before entering potentially hung cleanup.

        Every enabled check records a failed attempt first, so a slow callback
        does not delay the recorded completion time.
        """
        self._check_freshness.record_all_failed(check_freshness.REASON_DEPENDENCY_ERROR)
        delivered = self._invoke_callback_funcs_sync(types.CallbackInterface.dcgm_connectivity_failed.__name__, [])
        if not delivered:
            log.warning("Failed to publish DCGM connectivity failure before cleanup; will retry on next cycle")
        return delivered

    def _report_probe_unresponsive(self, operation: str, elapsed_seconds: float) -> bool:
        """Publish the hang synchronously so the watchdog can retry on failure."""
        return self._invoke_callback_funcs_sync(
            types.CallbackInterface.dcgm_probe_unresponsive.__name__,
            [operation, elapsed_seconds, self._dcgm_mode],
        )

    def _probe(self, operation: str) -> AbstractContextManager[None]:
        """Track a blocking DCGM call, when the watchdog is enabled."""
        if self._probe_watchdog is None:
            return contextlib.nullcontext()
        return self._probe_watchdog.probe(operation)

    def _create_dcgm_group_with_all_entities(
        self,
        dcgm_handle: pydcgm.DcgmHandle,
    ) -> tuple[pydcgm.DcgmGroup, list[int]]:
        dcgm_system = dcgm_handle.GetSystem()

        with metrics.dcgm_api_latency.labels("discovery_get_entity_group_entities").time():
            supported_gpus = dcgm_system.discovery.GetEntityGroupEntities(dcgm_fields.DCGM_FE_GPU, True)

        log.info(f"supported gpus are {supported_gpus}")
        with metrics.dcgm_api_latency.labels("discovery_get_entity_group_entities").time():
            supported_switches = dcgm_system.discovery.GetEntityGroupEntities(dcgm_fields.DCGM_FE_SWITCH, True)
        log.info(f"supported switches are {supported_switches}")

        dcgm_group = pydcgm.DcgmGroup(dcgm_handle, groupName=ENTITY_GROUP_NAME, groupType=dcgm_structs.DCGM_GROUP_EMPTY)
        for gpu in supported_gpus:
            with metrics.dcgm_api_latency.labels("discovery_group_add_entity").time():
                dcgm_group.AddEntity(dcgm_fields.DCGM_FE_GPU, gpu)
        for switch in supported_switches:
            with metrics.dcgm_api_latency.labels("discovery_group_add_entity").time():
                dcgm_group.AddEntity(dcgm_fields.DCGM_FE_SWITCH, switch)

        return dcgm_group, supported_switches

    def _get_gpu_identifiers(
        self, dcgm_handle: pydcgm.DcgmHandle, read_serials: bool = True
    ) -> tuple[dict[int, str], dict[int, str]]:
        """List the GPUs and read the identifiers of each GPU once.

        Returns the serial of each GPU and, when GpuUptimeLimitWatch is enabled, its
        vBIOS version. With read_serials False, only the vBIOS versions are read. The
        two results handle a failure in different ways:

        - Serials: a DCGM server that does not support GPU attribute requests raises
          DCGMError_FunctionNotFound, and the result is empty. Any other failure
          propagates, so the caller sets up the connection again.
        - vBIOS versions: a failure is logged and counted, and the GPUs it affects are
          left out of the result. A failure for one GPU does not affect the others,
          and a failure does not stop other checks. _refresh_gpu_vbios reads missing
          versions again.
        """
        read_versions = self._uptime_limit_enabled
        try:
            dcgm_system = dcgm_handle.GetSystem()
            with metrics.dcgm_api_latency.labels("discovery_get_entity_group_entities").time():
                supported_gpus = dcgm_system.discovery.GetEntityGroupEntities(dcgm_fields.DCGM_FE_GPU, True)
        except Exception as e:
            if read_serials and not isinstance(e, dcgm_structs.DCGMError_FunctionNotFound):
                raise
            if read_serials:
                log.warning(GPU_ATTRIBUTES_UNSUPPORTED_MESSAGE)
            if read_versions:
                log.warning("Cannot list GPUs to read their vBIOS versions; GpuUptimeLimitWatch skips all GPUs: %s", e)
                metrics.dcgm_api_failures.labels("get_gpu_versions").inc()
            return {}, {}

        gpu_serials: dict[int, str] = {}
        gpu_vbios: dict[int, str] = {}
        serials_unsupported = False
        for gpu in supported_gpus:
            try:
                with metrics.dcgm_api_latency.labels("get_latest_values").time():
                    identifiers = dcgm_system.discovery.GetGpuAttributes(gpu).identifiers
            except Exception as e:
                if read_serials and not serials_unsupported:
                    if not isinstance(e, dcgm_structs.DCGMError_FunctionNotFound):
                        raise
                    serials_unsupported = True
                if not read_versions:
                    break
                log.warning("Cannot read the vBIOS version of GPU %s; GpuUptimeLimitWatch skips it: %s", gpu, e)
                metrics.dcgm_api_failures.labels("get_gpu_versions").inc()
                continue
            if read_serials and not serials_unsupported:
                gpu_serials[gpu] = identifiers.serial
            if not read_versions:
                continue
            try:
                gpu_vbios[gpu] = _identifier_text(identifiers.vbios)
            except Exception as e:
                log.warning("Cannot read the vBIOS version of GPU %s; GpuUptimeLimitWatch skips it: %s", gpu, e)
                metrics.dcgm_api_failures.labels("get_gpu_versions").inc()

        if serials_unsupported:
            log.warning(GPU_ATTRIBUTES_UNSUPPORTED_MESSAGE)
            gpu_serials = {}
        if read_versions:
            log.info("GPU vBIOS versions for GpuUptimeLimitWatch: %s", dict(sorted(gpu_vbios.items())))
        return gpu_serials, gpu_vbios

    def _refresh_gpu_vbios(self, dcgm_handle: pydcgm.DcgmHandle, gpu_ids: list[int]) -> None:
        """Read the vBIOS version again for GPUs whose vBIOS version is not known.

        DCGM can fail to return the vBIOS version at connect time. Without this, the check
        would skip those GPUs for the whole connection, which can last longer than the
        limit. The read is repeated at most every GPU_VERSIONS_RETRY_SECONDS.
        """
        if not self._uptime_limit_enabled:
            return
        incomplete = [gpu for gpu in gpu_ids if not self._gpu_vbios.get(gpu)]
        if not incomplete:
            return
        now = time.monotonic()
        if now < self._gpu_vbios_retry_at:
            return
        self._gpu_vbios_retry_at = now + GPU_VERSIONS_RETRY_SECONDS
        _, fresh = self._get_gpu_identifiers(dcgm_handle, read_serials=False)
        for gpu in incomplete:
            if gpu in fresh:
                self._gpu_vbios[gpu] = fresh[gpu]

    def _perform_health_check(self, dcgm_group: pydcgm.DcgmGroup) -> tuple[dict[str, types.HealthDetails], bool]:
        """
        Perform DCGM health check.

        Returns:
            A tuple of (health_status, connectivity_success)
            - health_status: dict of health details for each watch
            - connectivity_success: True if DCGM connection is successful, False otherwise
        """
        try:
            with metrics.dcgm_api_latency.labels("health_check").time():
                health_details = dcgm_group.health.Check()
            log.debug(f"initial health status is {health_details}")

            if not self._health_watches_enabled:
                return {}, True

            health_status = self._get_health_status_dict()
            incident_capacity = getattr(dcgm_structs, "DCGM_HEALTH_WATCH_MAX_INCIDENTS_V2", None)
            if incident_capacity is None:
                incident_capacity = dcgm_structs.DCGM_HEALTH_WATCH_MAX_INCIDENTS
            response_is_complete = health_details.incidentCount < incident_capacity
            if not response_is_complete:
                for details in health_status.values():
                    details.is_complete = False
                log.warning(
                    "DCGM health response reached incident capacity (%s); absent incidents cannot be treated as recovered",
                    incident_capacity,
                )
            # Group repeated incidents by watch, entity and error code.
            entity_failures_accumulator: dict[tuple[str, int, int, str], list[str]] = {}
            # One debounce decision per (error code, GPU) per poll. DCGM reports an
            # incident per down link, so a GPU with several down links produces several
            # records for the same code; advancing the streak once per record would
            # reach the threshold inside a single poll. Keys also record presence,
            # which is what keeps a streak alive.
            debounce_decisions: dict[tuple[str, types.EntityKey], bool] = {}

            log.debug(
                f"Health check returned: overallHealth={health_details.overallHealth}, "
                f"incidentCount={health_details.incidentCount}"
            )

            for i in range(health_details.incidentCount):
                incident = health_details.incidents[i]
                # Older servers report global IMEX failures under NVLink. Filter
                # before aggregation so a real GPU 0 NVLink fault is preserved.
                if not self._imex_monitoring_enabled and (
                    incident.system == DCGM_IMEX_HEALTH_WATCH_BIT
                    or incident.error.code == DCGM_IMEX_UNHEALTHY_ERROR_CODE
                ):
                    metrics.dcgm_health_check_suppressed_incidents.labels("DCGM_FR_IMEX_UNHEALTHY").inc()
                    continue
                log.debug(
                    f"Incident[{i}]: system={incident.system} (known={incident.system in self._health_watches}), "
                    f"health={incident.health}, error.code={incident.error.code}, "
                    f"entityGroupId={incident.entityInfo.entityGroupId}, "
                    f"entityId={incident.entityInfo.entityId}, "
                    f"error.msg={incident.error.msg}"
                )

                watch_name = self._health_watches.get(incident.system)
                if watch_name is None:
                    log.warning(
                        f"Unknown health watch system value {incident.system} "
                        f"for entity {incident.entityInfo.entityId}, skipping incident"
                    )
                    metrics.dcgm_health_check_unknown_system_skipped.inc()
                    continue

                entity_group_id = incident.entityInfo.entityGroupId
                entity_id = incident.entityInfo.entityId
                if (
                    entity_group_id == dcgm_fields.DCGM_FE_NONE
                    and incident.error.code == DCGM_IMEX_UNHEALTHY_ERROR_CODE
                ):
                    # Preserve the existing event identity for global IMEX failures.
                    entity_group_id = dcgm_fields.DCGM_FE_GPU
                entity_key = entity_id if entity_group_id == dcgm_fields.DCGM_FE_GPU else (entity_group_id, entity_id)
                fallback_error_code = self._error_codes.get(dcgm_errors.DCGM_FR_UNKNOWN, "DCGM_FR_UNKNOWN")
                error_code = self._error_codes.get(incident.error.code, fallback_error_code)
                if error_code == fallback_error_code:
                    log.warning(f"Unknown DCGM error code {incident.error.code} for entity {entity_id}")
                error_msg = incident.error.msg

                log.debug(f"incident.error.code is {incident.error.code} and error msg is {error_msg}")

                # Before suppression, debounce and grouping, so each of them sees the recovery under its own code
                # and a fault on the same GPU keeps DCGM_FR_FIELD_VIOLATION. Only on a complete response: at
                # incident capacity DCGM may have dropped a concurrent fault on the same GPU. Capacity counts
                # incidents from every watch, so a flood on another watch also keeps the recovery's code.
                if (
                    response_is_complete
                    and entity_group_id == dcgm_fields.DCGM_FE_GPU
                    and _is_fabric_recovery_in_progress(watch_name, error_code, error_msg)
                ):
                    error_code = FABRIC_RECOVERY_ERROR_CODE

                # Per-incident suppression: a suppressed incident must neither
                # degrade the watch status nor land in the accumulator, while
                # other incidents on the same GPU and watch are kept.
                if entity_group_id == dcgm_fields.DCGM_FE_GPU and self._is_nvlink_absence_false_positive(
                    watch_name, entity_id, error_code
                ):
                    continue

                if self._is_suppressed_error_code(
                    watch_name, entity_id, error_code, _incident_severity(incident.health)
                ):
                    continue

                # Evaluated after suppression: a suppressed incident is not an
                # observation, so it must not build a streak.
                debounce_key = (error_code, entity_key)
                if debounce_key not in debounce_decisions:
                    debounce_decisions[debounce_key] = self._is_incident_debounced(error_code, entity_key)

                # A debounced incident must neither degrade the watch status nor
                # land in the accumulator, exactly like a suppressed one.
                if debounce_decisions[debounce_key]:
                    continue

                health_status[watch_name].status = types.HealthStatus(
                    max(health_status[watch_name].status.value, int(incident.health))
                )

                # DCGM entity IDs are group-local. Keep the entity group and
                # error code so overlapping IDs and distinct remediation remain separate.
                accumulator_key = (watch_name, entity_group_id, entity_id, error_code)
                entity_failures_accumulator.setdefault(accumulator_key, []).append(error_msg)

            for (watch_name, entity_group_id, entity_id, error_code), messages in sorted(
                entity_failures_accumulator.items()
            ):
                entity_key = entity_id if entity_group_id == dcgm_fields.DCGM_FE_GPU else (entity_group_id, entity_id)
                health_status[watch_name].entity_failures.setdefault(entity_key, []).append(
                    types.ErrorDetails(message="; ".join(messages), code=error_code)
                )

            if response_is_complete:
                self._reset_absent_incident_streaks(set(debounce_decisions))

            log.debug(f"filled in health details is {health_status}")
            return health_status, True
        except dcgm_structs.DCGMError_Timeout as e:
            log.error(f"DCGM health check timed out: {e}. Indicating connectivity failure.")
            metrics.dcgm_api_failures.labels("health_check_timeout").inc()
            # Return empty health status with connectivity failure flag
            return self._get_health_status_dict(), False
        except Exception as e:
            log.error(f"Unexpected error during DCGM health check: {e}. Indicating connectivity failure.")
            metrics.dcgm_api_failures.labels("health_check_error").inc()
            # Return empty health status with connectivity failure flag
            return self._get_health_status_dict(), False

    def _record_dcgm_health_watch(self, health_status: dict[str, types.HealthDetails], gpu_ids: list[int]) -> None:
        """Record a health check that returned.

        One ``health.Check()`` call covers every native DCGM watch, so it is one
        check. A response that reached the incident capacity is truncated and
        does not count as a success.
        """
        if not gpu_ids:
            failure_reason = check_freshness.REASON_NO_GPUS
        elif any(not details.is_complete for details in health_status.values()):
            failure_reason = check_freshness.REASON_INCOMPLETE
        else:
            failure_reason = None
        self._check_freshness.record(check_freshness.DCGM_HEALTH_WATCH, failure_reason)

    def _read_field_samples(
        self,
        dcgm_handle: pydcgm.DcgmHandle,
        dcgm_group: pydcgm.DcgmGroup,
        field_id: int,
        since_timestamp: int,
    ) -> tuple[dict[int, ThermalMarginSample], int]:
        """Read new field samples through the public API shared by DCGM 4.5 and 4.6.

        GetLatest uses a newer wire request in 4.6 that a 4.5 hostengine cannot
        handle. Call GetValuesSince_v2 directly: the group convenience wrapper
        still calls GetLatest on its first read. Keep only the newest sample
        per GPU. The caller advances its own server timestamp cursor only on
        success, so independently evaluated fields cannot consume each other's
        samples.
        """
        samples: dict[int, ThermalMarginSample] = {}
        sample_counts: dict[int, int] = {}

        # Match DCGM's field-value enumeration callback signature.
        def collect(
            entity_group: int,
            entity_id: int,
            values: "ctypes._Pointer[dcgm_structs.c_dcgmFieldValue_v1]",
            count: int,
            _: int | None,
        ) -> int:
            if entity_group != dcgm_fields.DCGM_FE_GPU:
                return 0
            for index in range(count):
                raw = values[index]
                if raw.fieldId != field_id:
                    continue
                sample_counts[entity_id] = sample_counts.get(entity_id, 0) + 1
                # The callback buffer is reused by DCGM; retain scalar copies.
                sample = ThermalMarginSample(raw.ts, raw.status, raw.fieldType, raw.value.i64)
                previous = samples.get(entity_id)
                if previous is None or sample.timestamp >= previous.timestamp:
                    samples[entity_id] = sample
            return 0

        callback = dcgm_agent.dcgmFieldValueEntityEnumeration_f(collect)
        next_timestamp = dcgm_agent.dcgmGetValuesSince_v2(
            dcgm_handle.handle,
            dcgm_group.GetId(),
            self._field_group.fieldGroupId,
            since_timestamp,
            callback,
            None,
        )
        return (
            {gpu_id: replace(sample, history_size=sample_counts[gpu_id]) for gpu_id, sample in samples.items()},
            next_timestamp,
        )

    def _read_gpu_identities(
        self,
        dcgm_handle: pydcgm.DcgmHandle,
        dcgm_group: pydcgm.DcgmGroup,
        gpu_ids: list[int],
    ) -> None:
        """Read the UUID and PCI bus ID of each GPU from the watched DCGM fields.

        The identities are set once every GPU has both values, and kept for the
        connection; until then they stay None, so the processor uses the GPU
        metadata file for its events and compares the inventory later.
        """
        identity_fields = _gpu_identity_field_ids()
        if not identity_fields or self._field_group is None or not gpu_ids:
            return
        if self._gpu_identities is not None and all(gpu in self._gpu_identities for gpu in gpu_ids):
            return
        uuid_field, pci_field = identity_fields
        values: dict[int, dict[int, str]] = {}

        # Match DCGM's field-value enumeration callback signature.
        def collect(
            entity_group: int,
            entity_id: int,
            raw_values: "ctypes._Pointer[dcgm_structs.c_dcgmFieldValue_v1]",
            count: int,
            _: int | None,
        ) -> int:
            if entity_group != dcgm_fields.DCGM_FE_GPU:
                return 0
            for index in range(count):
                raw = raw_values[index]
                if raw.fieldId in identity_fields and raw.status == 0:
                    text = _identifier_text(raw.value.str)
                    if text:
                        values.setdefault(entity_id, {})[raw.fieldId] = text
            return 0

        try:
            with metrics.dcgm_api_latency.labels("get_gpu_identities").time():
                dcgm_agent.dcgmGetValuesSince_v2(
                    dcgm_handle.handle,
                    dcgm_group.GetId(),
                    self._field_group.fieldGroupId,
                    0,
                    dcgm_agent.dcgmFieldValueEntityEnumeration_f(collect),
                    None,
                )
        except Exception as e:
            log.warning("Cannot read the GPU identities from DCGM; trying again on the next poll: %s", e)
            metrics.dcgm_api_failures.labels("get_gpu_identities").inc()
            return

        identities = {
            gpu: types.GpuIdentity(
                uuid=values.get(gpu, {}).get(uuid_field, ""),
                pci=_normalize_pci_address(values.get(gpu, {}).get(pci_field, "")),
            )
            for gpu in gpu_ids
        }
        if all(identity.uuid and identity.pci for identity in identities.values()):
            self._gpu_identities = identities
            log.info("GPU identities from DCGM: %s", identities)

    def _read_thermal_margin_samples(
        self, dcgm_handle: pydcgm.DcgmHandle, dcgm_group: pydcgm.DcgmGroup
    ) -> dict[int, ThermalMarginSample]:
        field_id = DCGM_FIELDS_MONITORING["gputemplimitmonitoringenabled"].field_id
        samples, next_timestamp = self._read_field_samples(
            dcgm_handle, dcgm_group, field_id, self._thermal_since_timestamp
        )
        self._thermal_query_cutoff = self._thermal_since_timestamp
        self._thermal_since_timestamp = next_timestamp
        return samples

    def _read_power_brake_samples(
        self, dcgm_handle: pydcgm.DcgmHandle, dcgm_group: pydcgm.DcgmGroup
    ) -> dict[int, ThermalMarginSample]:
        field_id = DCGM_FIELDS_MONITORING["gpupowerbrakemonitoringenabled"].field_id
        samples, next_timestamp = self._read_field_samples(
            dcgm_handle, dcgm_group, field_id, self._power_brake_since_timestamp
        )
        self._power_brake_query_cutoff = self._power_brake_since_timestamp
        self._power_brake_since_timestamp = next_timestamp
        return samples

    def _fresh_coverage_gpus(
        self, boundary: dict[int, int], query_cutoff: int, samples: dict[int, ThermalMarginSample]
    ) -> set[int]:
        """Return the GPUs whose sample can count toward coverage.

        A sample counts if it is at or after the cutoff of the DCGM query, newer
        than the newest sample already seen for its GPU, and within the freshness
        window of the current time, in either direction. ``boundary`` keeps the
        newest sample timestamp per GPU. Every returned sample in the window
        advances it, also a sample that the evaluator cannot use, so that DCGM
        cannot return that sample again as a new one after a reconnect. A sample
        outside the window does not move the boundary, so a sample dated far
        ahead of the clock does not block later samples. The health evaluation
        of the samples does not depend on the result.
        """
        now_usec = int(self._clock() * 1_000_000)
        fresh: set[int] = set()
        for gpu_id, sample in samples.items():
            if abs(now_usec - sample.timestamp) > self._field_sample_max_age_usec:
                continue
            previous = boundary.get(gpu_id)
            if previous is not None and sample.timestamp <= previous:
                continue
            boundary[gpu_id] = sample.timestamp
            if sample.timestamp >= query_cutoff:
                fresh.add(gpu_id)
        return fresh

    def _evaluate_gpu_thermal_margin(
        self,
        dcgm_handle: pydcgm.DcgmHandle,
        dcgm_group: pydcgm.DcgmGroup,
        gpu_ids: list[int],
    ) -> types.HealthDetails | None:
        """Evaluate the GPU thermal margin (DCGM field 153) against the per-GPU
        HW slowdown T.Limit threshold from metadata.

        For each GPU it reads the live margin and fails ``GpuThermalMarginWatch``
        when ``margin < slowdown_threshold`` on at least
        ``thermal_margin_min_consecutive_polls`` consecutive polls; a sample at or
        above the threshold resets the count. GPUs missing the threshold or a
        usable margin sample are skipped and keep their count, so a gap in DCGM
        data neither raises nor clears a finding. A GPU still counting toward the
        threshold is not evaluated either, so it cannot be reported healthy, for
        example on the first poll after a restart. Returns ``HealthDetails`` for the
        evaluated GPUs, or ``None`` when the watch is disabled, the field group
        is unset, no metadata reader is configured, or no GPU was evaluated.
        """
        if not self._thermal_margin_enabled:
            return None
        if self._field_group is None:
            self._check_freshness.record(
                check_freshness.GPU_THERMAL_MARGIN_WATCH, check_freshness.REASON_DEPENDENCY_ERROR
            )
            return None
        if self._metadata_reader is None:
            self._check_freshness.record(
                check_freshness.GPU_THERMAL_MARGIN_WATCH, check_freshness.REASON_MISSING_METADATA
            )
            return None

        monitor = DCGM_FIELDS_MONITORING["gputemplimitmonitoringenabled"]
        margin_details = types.HealthDetails(
            status=types.HealthStatus.PASS, entity_failures={}, evaluated_gpu_ids=set()
        )

        try:
            with metrics.dcgm_api_latency.labels("dcgm_field_153_get_since").time():
                samples = self._read_thermal_margin_samples(dcgm_handle, dcgm_group)
        except Exception as e:
            log.error("Error reading DCGM field 153 values for GpuThermalMarginWatch: %s", e)
            metrics.dcgm_api_failures.labels("dcgm_field_153_get_since").inc()
            self._check_freshness.record(
                check_freshness.GPU_THERMAL_MARGIN_WATCH, check_freshness.REASON_DEPENDENCY_ERROR
            )
            return None

        fresh_gpus = self._fresh_coverage_gpus(self._thermal_coverage_boundary, self._thermal_query_cutoff, samples)
        # Coverage is decided before the streak checks: a GPU still counting
        # toward the threshold had usable inputs even though it is not evaluated.
        coverage_failure = None if gpu_ids else check_freshness.REASON_NO_GPUS
        for gpu_id in gpu_ids:
            slowdown_threshold = self._metadata_reader.get_slowdown_tlimit_c(gpu_id)
            if slowdown_threshold is None:
                log.warning(
                    "GPU %s missing slowdown TLIMIT threshold metadata; GpuThermalMarginWatch not active",
                    gpu_id,
                )
                metrics.gpu_temp_limit_slowdown_threshold_missing.inc()
                coverage_failure = check_freshness.worse_reason(
                    coverage_failure, check_freshness.REASON_MISSING_METADATA
                )
                continue

            sample = samples.get(gpu_id)
            reason = None
            if sample is None:
                reason = "no_sample"
            elif sample.history_size > THERMAL_HISTORY_SAMPLE_LIMIT:
                reason = "history_overflow"
            elif sample.status != dcgm_structs.DCGM_ST_OK:
                reason = "field_status"
            elif sample.field_type != ord(dcgm_fields.DCGM_FT_INT64):
                reason = "field_type"
            elif dcgmvalue.DCGM_INT64_IS_BLANK(sample.value):
                reason = "blank"
            if reason is not None:
                log.warning("GPU %s field 153 unavailable (%s, sample=%s); skipping evaluation", gpu_id, reason, sample)
                if reason in ("no_sample", "blank"):
                    metrics.gpu_temp_limit_margin_blank.inc()
                coverage_failure = check_freshness.worse_reason(coverage_failure, check_freshness.REASON_INVALID_SAMPLE)
                continue
            if gpu_id not in fresh_gpus:
                coverage_failure = check_freshness.worse_reason(coverage_failure, check_freshness.REASON_STALE_SAMPLE)

            margin_c = sample.value

            if margin_c < slowdown_threshold:
                streak = self._thermal_margin_streaks.get(gpu_id, 0) + 1
                self._thermal_margin_streaks[gpu_id] = streak
                if streak < self._thermal_margin_min_consecutive_polls:
                    log.debug(
                        "GPU %s thermal margin %s°C below HW slowdown T.Limit (slowdown=%s°C), "
                        "%d/%d consecutive polls; not failing yet",
                        gpu_id,
                        margin_c,
                        slowdown_threshold,
                        streak,
                        self._thermal_margin_min_consecutive_polls,
                    )
                    continue
                log.debug(
                    "GPU %s thermal margin %s°C below HW slowdown T.Limit (slowdown=%s°C) for %d consecutive polls",
                    gpu_id,
                    margin_c,
                    slowdown_threshold,
                    streak,
                )
                margin_details.evaluated_gpu_ids.add(gpu_id)
                margin_details.status = types.HealthStatus.FAIL
                margin_details.entity_failures[gpu_id] = [
                    types.ErrorDetails(
                        message=f"GPU {gpu_id} thermal margin {margin_c}°C below HW slowdown T.Limit (slowdown={slowdown_threshold}°C)",
                        code=monitor.violation_code,
                    )
                ]
            else:
                self._thermal_margin_streaks.pop(gpu_id, None)
                margin_details.evaluated_gpu_ids.add(gpu_id)
                log.debug(
                    "GPU %s thermal margin %s°C at or above HW slowdown T.Limit (slowdown=%s°C) for GpuThermalMarginWatch",
                    gpu_id,
                    margin_c,
                    slowdown_threshold,
                )

        self._check_freshness.record(check_freshness.GPU_THERMAL_MARGIN_WATCH, coverage_failure)

        if not margin_details.evaluated_gpu_ids:
            return None

        return margin_details

    def _evaluate_gpu_power_brake(
        self,
        dcgm_handle: pydcgm.DcgmHandle,
        dcgm_group: pydcgm.DcgmGroup,
        gpu_ids: list[int],
    ) -> types.HealthDetails | None:
        """Evaluate the clocks-event-reasons mask for an asserted HW power brake.

        Fails ``GpuPowerBrakeWatch`` for a GPU whose mask has
        ``HW_POWER_BRAKE_REASON_BIT`` set on at least
        ``power_brake_min_consecutive_polls`` consecutive polls. GPUs without a
        usable sample are skipped and leave their streak untouched, so a gap in
        DCGM data neither raises nor clears a finding. A GPU still counting toward
        the threshold is not evaluated either, so it cannot be reported healthy,
        for example on the first poll after a restart.

        This exists because DCGM's POWER health watch does not report the brake:
        its dominant code, ``DCGM_FR_CLOCK_THROTTLE_POWER``, tracks power-capped
        clock throttling, maps to ``NONE``, and is documented as a non-actionable
        flap. A sustained brake is a power delivery fault, so it needs its own
        signal rather than sharing that one.

        Returns ``None`` when the watch is disabled, the field group is unset, or
        no GPU produced a usable sample.
        """
        if not self._power_brake_enabled:
            return None
        if self._field_group is None:
            self._check_freshness.record(check_freshness.GPU_POWER_BRAKE_WATCH, check_freshness.REASON_DEPENDENCY_ERROR)
            return None

        monitor = DCGM_FIELDS_MONITORING["gpupowerbrakemonitoringenabled"]
        brake_details = types.HealthDetails(status=types.HealthStatus.PASS, entity_failures={}, evaluated_gpu_ids=set())

        try:
            with metrics.dcgm_api_latency.labels("dcgm_clocks_event_reasons_get_latest").time():
                samples = self._read_power_brake_samples(dcgm_handle, dcgm_group)
        except Exception as e:
            log.error("Error reading DCGM clocks-event-reasons values for GpuPowerBrakeWatch: %s", e)
            metrics.dcgm_api_failures.labels("dcgm_clocks_event_reasons_get_latest").inc()
            self._check_freshness.record(check_freshness.GPU_POWER_BRAKE_WATCH, check_freshness.REASON_DEPENDENCY_ERROR)
            return None

        fresh_gpus = self._fresh_coverage_gpus(
            self._power_brake_coverage_boundary, self._power_brake_query_cutoff, samples
        )
        # Coverage is decided before the streak checks, as for the thermal margin.
        coverage_failure = None if gpu_ids else check_freshness.REASON_NO_GPUS
        for gpu_id in gpu_ids:
            sample = samples.get(gpu_id)
            reason = None
            if sample is None:
                reason = "no_sample"
            elif sample.history_size > THERMAL_HISTORY_SAMPLE_LIMIT:
                reason = "history_overflow"
            elif sample.status != dcgm_structs.DCGM_ST_OK:
                reason = "field_status"
            elif sample.field_type != ord(dcgm_fields.DCGM_FT_INT64):
                reason = "field_type"
            elif dcgmvalue.DCGM_INT64_IS_BLANK(sample.value):
                reason = "blank"
            if reason is not None:
                # Debug, not warning: a GPU that never reports this field would log
                # on every poll. The counter below keeps it observable.
                log.debug(
                    "GPU %s clocks-event-reasons unavailable (%s); skipping power brake evaluation", gpu_id, reason
                )
                if reason in ("no_sample", "blank"):
                    metrics.gpu_power_brake_reasons_blank.inc()
                coverage_failure = check_freshness.worse_reason(coverage_failure, check_freshness.REASON_INVALID_SAMPLE)
                continue
            if gpu_id not in fresh_gpus:
                coverage_failure = check_freshness.worse_reason(coverage_failure, check_freshness.REASON_STALE_SAMPLE)

            reasons_mask = sample.value

            if reasons_mask & HW_POWER_BRAKE_REASON_BIT:
                streak = self._power_brake_streaks.get(gpu_id, 0) + 1
                self._power_brake_streaks[gpu_id] = streak
                if streak < self._power_brake_min_consecutive_polls:
                    log.debug(
                        "GPU %s HW power brake asserted (mask=0x%x), %d/%d consecutive polls; not failing yet",
                        gpu_id,
                        reasons_mask,
                        streak,
                        self._power_brake_min_consecutive_polls,
                    )
                    continue
                log.debug(
                    "GPU %s HW power brake asserted (mask=0x%x) for %d consecutive polls",
                    gpu_id,
                    reasons_mask,
                    streak,
                )
                brake_details.evaluated_gpu_ids.add(gpu_id)
                brake_details.status = types.HealthStatus.FAIL
                brake_details.entity_failures[gpu_id] = [
                    types.ErrorDetails(
                        message=(
                            f"GPU {gpu_id} hardware power brake asserted for {streak} consecutive "
                            f"poll(s) (clocks event reasons mask 0x{reasons_mask:x})"
                        ),
                        code=monitor.violation_code,
                    )
                ]
            else:
                self._power_brake_streaks.pop(gpu_id, None)
                brake_details.evaluated_gpu_ids.add(gpu_id)

        self._check_freshness.record(check_freshness.GPU_POWER_BRAKE_WATCH, coverage_failure)

        if not brake_details.evaluated_gpu_ids:
            return None

        return brake_details

    def _evaluate_uptime_limit(self, gpu_ids: list[int]) -> types.HealthDetails | None:
        """Fail each GPU that runs a listed vBIOS version on a node past the uptime limit.

        Some firmware defects are deterministic in uptime. For example, a vBIOS defect
        makes NVLink stop working after more than 60 days of uptime.
        Until a fixed vBIOS is installed, the mitigation is to reboot each affected
        node before the limit. A failure recommends a reboot through
        dcgmerrorsmapping.csv, so NVSentinel quarantines, drains and reboots the node in
        the same way as for other faults.

        The node uptime is used for every GPU. A driver reload or GPU reset does not
        change it, so the check does not fire later than the limit.

        Within the limit, every GPU is healthy whatever its vBIOS version, so a GPU
        whose vBIOS version is not known is also cleared, for example after a reboot.
        Past the limit, a GPU whose vBIOS version is not known is not evaluated. Such a
        GPU is neither failed nor reported healthy, and a warning names it. Returns ``None`` when the check is
        disabled, the uptime cannot be read, or no GPU can be evaluated.
        """
        if not self._uptime_limit_enabled:
            return None

        try:
            uptime_seconds = _read_node_uptime_seconds()
        except (OSError, AttributeError) as e:
            log.error("Cannot read the node uptime; skipping GpuUptimeLimitWatch: %s", e)
            self._check_freshness.record(
                check_freshness.GPU_UPTIME_LIMIT_WATCH, check_freshness.REASON_DEPENDENCY_ERROR
            )
            return None

        past_limit = uptime_seconds > self._uptime_limit_max_uptime_seconds
        details = types.HealthDetails(status=types.HealthStatus.PASS, entity_failures={}, evaluated_gpu_ids=set())
        unevaluated: list[int] = []
        for gpu_id in gpu_ids:
            if not past_limit:
                details.evaluated_gpu_ids.add(gpu_id)
                continue
            vbios = self._gpu_vbios.get(gpu_id, "")
            if not vbios:
                unevaluated.append(gpu_id)
                continue
            details.evaluated_gpu_ids.add(gpu_id)
            if _normalize_version(vbios) not in self._uptime_limit_vbios_versions:
                continue
            details.status = types.HealthStatus.FAIL
            details.entity_failures[gpu_id] = [
                types.ErrorDetails(
                    code=UPTIME_LIMIT_ERROR_CODE,
                    message=(
                        f"GPU {gpu_id} runs vBIOS {vbios}, which is listed as affected by an uptime-limited defect, "
                        f"and the node uptime is {uptime_seconds / 3600:.1f} hours, which is more than the limit "
                        f"of {self._uptime_limit_max_uptime_seconds / 3600:g} hours. Reboot the node."
                    ),
                )
            ]

        if tuple(unevaluated) != self._uptime_limit_unevaluated:
            self._uptime_limit_unevaluated = tuple(unevaluated)
            if unevaluated:
                log.warning(
                    "The node uptime is past the GpuUptimeLimitWatch limit, but the vBIOS versions of GPU(s) %s are "
                    "not known; these GPUs are not evaluated",
                    unevaluated,
                )

        if not gpu_ids:
            coverage_failure = check_freshness.REASON_NO_GPUS
        elif unevaluated:
            coverage_failure = check_freshness.REASON_MISSING_METADATA
        else:
            coverage_failure = None
        self._check_freshness.record(check_freshness.GPU_UPTIME_LIMIT_WATCH, coverage_failure)

        if not details.evaluated_gpu_ids:
            return None

        return details

    def _create_dcgm_handle(self) -> pydcgm.DcgmHandle:
        if self._dcgm_mode == "local-managed":
            host, port = self._parse_local_dcgm_addr()
            log.info("Starting in-process embedded DCGM hostengine (local-managed mode)")
            dcgm_handle = pydcgm.DcgmHandle(opMode=dcgm_structs.DCGM_OPERATION_MODE_AUTO)
            try:
                _run_dcgm_server(port, host)
            except Exception as e:
                metrics.dcgm_api_failures.labels("dcgm_engine_run").inc()
                log.error("Error starting embedded DCGM hostengine: %s", e)
                dcgm_handle.Shutdown()
                raise
            log.info(f"Successfully started embedded DCGM hostengine listening on {host}:{port}")
            return dcgm_handle

        log.info(
            f"DCGM k8s service {'enabled' if self._dcgm_k8s_service_enabled else 'disabled'}. Trying {self._addrs}"
        )
        # Only one DCGM Service exists per cluster (nvidia-dcgm-dra in GPU Operator
        # GPUCluster mode, nvidia-dcgm otherwise), so the wrong name simply fails to
        # connect. Try each address in order on every connect.
        errors: list[str] = []
        for addr in self._addrs:
            try:
                dcgm_handle = pydcgm.DcgmHandle(ipAddress=addr, opMode=dcgm_structs.DCGM_OPERATION_MODE_AUTO)
            except Exception as e:
                errors.append(f"{addr}: {e}")
                continue
            log.info(f"Successfully created DCGM handle to {addr}")
            return dcgm_handle
        raise RuntimeError(f"Unable to connect to any DCGM address: {'; '.join(errors)}")

    def _parse_local_dcgm_addr(self) -> tuple[str, int]:
        if len(self._addrs) != 1:
            raise ValueError(f"local-managed mode requires exactly one DCGM address, got {self._addr}")

        addr = self._addrs[0]
        if ":" not in addr:
            raise ValueError(f"DCGM address must be host:port, got {addr}")

        host, port_text = addr.rsplit(":", 1)
        host = host.strip("[]")
        if host == "localhost":
            host = "127.0.0.1"
        if host not in ("127.0.0.1", "::1"):
            raise ValueError(f"local-managed mode requires a loopback DCGM address, got {self._addr}")

        port = int(port_text)
        if not 1 <= port <= 65535:
            raise ValueError(f"DCGM port must be between 1 and 65535, got {port}")
        return host, port

    def _get_dcgm_handle(self) -> pydcgm.DcgmHandle | None:
        try:
            return self._create_dcgm_handle()
        except Exception as e:
            log.error(f"Error creating DCGM handle: {e}")
            metrics.dcgm_api_failures.labels("ErrorInitDCGMHandle").inc()
            return None

    def _initialize_dcgm_monitoring(
        self,
        dcgm_handle: pydcgm.DcgmHandle,
    ) -> tuple[pydcgm.DcgmGroup, list[int], list[int], dict[int, str]]:
        """Initialize DCGM monitoring components.

        Returns:
            A tuple of (dcgm_group, gpu_ids, switch_ids, gpu_serials)

        If any step after group creation fails the group is deleted before the
        exception propagates so that it does not leak on the DCGM server.
        """
        _delete_stale_groups(dcgm_handle)
        dcgm_group, switch_ids = self._create_dcgm_group_with_all_entities(dcgm_handle)
        self._field_group = None
        self._thermal_since_timestamp = 0
        self._power_brake_since_timestamp = 0
        self._gpu_identities = None
        try:
            if self._health_watches_enabled:
                with metrics.dcgm_api_latency.labels("group_health_set").time():
                    dcgm_group.health.Set(self._health_watch_mask())
            else:
                log.info("DCGM passive health watches disabled; skipping group health watch registration")

            gpu_ids = dcgm_group.GetGpuIds()
            gpu_serials, self._gpu_vbios = self._get_gpu_identifiers(dcgm_handle)
            log.info(f"dcgm gpu_id are {gpu_ids}")
            self._gpu_vbios_retry_at = time.monotonic() + GPU_VERSIONS_RETRY_SECONDS

            # One field group covers every enabled field monitor; each evaluator
            # reads back only its own field id from the samples.
            watched_fields: list[int] = []
            watched_descriptions: list[str] = []
            if self._thermal_margin_enabled and self._metadata_reader is not None:
                thermal_monitor = DCGM_FIELDS_MONITORING["gputemplimitmonitoringenabled"]
                watched_fields.append(thermal_monitor.field_id)
                watched_descriptions.append(
                    f"{thermal_monitor.field_id} (GPU T.Limit) for {thermal_monitor.watch_name}"
                )
            elif self._thermal_margin_enabled:
                log.warning("GpuThermalMarginWatch enabled but no metadata reader configured; skipping field watch")

            if self._power_brake_enabled:
                brake_monitor = DCGM_FIELDS_MONITORING["gpupowerbrakemonitoringenabled"]
                watched_fields.append(brake_monitor.field_id)
                watched_descriptions.append(
                    f"{brake_monitor.field_id} (clocks event reasons) for {brake_monitor.watch_name}"
                )

            # The UUID and PCI bus ID of each GPU, read as fields: the device attribute
            # request fails when the hostengine is older than the DCGM client.
            identity_fields = _gpu_identity_field_ids()
            if identity_fields:
                watched_fields.extend(identity_fields)
                watched_descriptions.append(f"{', '.join(map(str, identity_fields))} (GPU UUID, PCI bus ID)")
            else:
                log.warning(
                    "The DCGM bindings define no GPU UUID or PCI bus ID field; "
                    "health events use the identities in the GPU metadata file"
                )

            if watched_fields:
                # Field-group names must be unique across all clients of the hostengine.
                # _delete_stale_groups deleted the field group of a stale connection.
                self._field_group = pydcgm.DcgmFieldGroup(dcgm_handle, FIELD_GROUP_NAME, watched_fields)
                update_freq_usec = self._poll_interval_seconds * 1_000_000
                # Field monitors need only the newest sample. Other clients may
                # retain more history; the thermal reader discards older samples.
                max_keep_age_seconds = 0.0
                max_keep_samples = 1
                with metrics.dcgm_api_latency.labels("field_watch_fields").time():
                    dcgm_group.samples.WatchFields(
                        self._field_group,
                        update_freq_usec,
                        max_keep_age_seconds,
                        max_keep_samples,
                    )
                log.info(
                    "Watching DCGM field(s) %s at %ss interval",
                    "; ".join(watched_descriptions),
                    self._poll_interval_seconds,
                )
                if identity_fields:
                    # Sample the fields now, so the first poll has the GPU identities.
                    try:
                        dcgm_agent.dcgmUpdateAllFields(dcgm_handle.handle, 1)
                    except Exception as e:
                        log.warning("Cannot update the DCGM fields now; GPU identities follow on a later poll: %s", e)

            # Publish the count only when the setup succeeded, so a setup that is
            # rolled back keeps the count of the last usable connection.
            metrics.gpus_discovered.set(len(gpu_ids))
            return dcgm_group, gpu_ids, switch_ids, gpu_serials
        except Exception as e:
            log.warning(f"DCGM monitoring initialization failed, rolling back group: {e}")
            if self._field_group is not None:
                try:
                    dcgm_group.samples.UnwatchFields(self._field_group)
                except Exception as unwatch_err:
                    log.warning(f"Error unwatching GPU temp limit field watch during rollback: {unwatch_err}")
                try:
                    self._field_group.Delete()
                except Exception as delete_err:
                    log.warning(f"Error deleting GPU temp limit field group during rollback: {delete_err}")
                self._field_group = None
            try:
                dcgm_group.Delete()
            except Exception as del_err:
                log.warning(f"Failed to delete DCGM group during init rollback: {del_err}")
                metrics.dcgm_api_failures.labels("init_group_rollback").inc()
            raise

    def _cleanup_dcgm_resources(
        self,
        dcgm_group: pydcgm.DcgmGroup,
        dcgm_handle: pydcgm.DcgmHandle,
        *,
        track_probe: bool = True,
    ):
        """Clean up DCGM resources safely.

        Group deletion and handle shutdown are in separate try blocks so that
        a failure in Delete() does not prevent Shutdown() from running. When
        ``track_probe`` is true the sequence is watchdog-tracked because every
        call reaches the driver and Shutdown() in particular can block. Intentional
        loop teardown passes ``track_probe=False`` so a slow cleanup during
        rolling upgrades cannot publish a false GpuDcgmUnresponsive.
        """
        probe = self._probe("dcgm_cleanup") if track_probe else contextlib.nullcontext()
        with probe:
            if dcgm_group and self._field_group is not None:
                try:
                    with metrics.dcgm_api_latency.labels("field_unwatch_fields").time():
                        dcgm_group.samples.UnwatchFields(self._field_group)
                except Exception as e:
                    log.warning(f"Error unwatching GPU temp limit field watch: {e}")
                    metrics.dcgm_api_failures.labels("field_unwatch_fields").inc()
                try:
                    self._field_group.Delete()
                except Exception as e:
                    log.warning(f"Error deleting GPU temp limit field group: {e}")
                    metrics.dcgm_api_failures.labels("field_group_delete_error").inc()
                self._field_group = None

            if dcgm_group:
                try:
                    dcgm_group.Delete()
                except Exception as e:
                    log.warning(f"Error deleting DCGM group (will still shut down handle): {e}")
                    metrics.dcgm_api_failures.labels("group_delete_error").inc()

            if dcgm_handle:
                dcgm_handle.Shutdown()

    def start(self, fields_to_monitor: list[str], exit: Event) -> None:
        dcgm_handle = None
        dcgm_group = None
        gpu_ids = []
        switch_ids = []

        # Tied to loop teardown rather than to the process exit event: on SIGTERM
        # during a hang the loop cannot return, and the stuck probe still needs
        # reporting.
        watchdog_exit = Event()
        watchdog_thread = None
        if self._probe_watchdog is not None:
            watchdog_thread = Thread(
                target=self._probe_watchdog.run, args=(watchdog_exit,), name="dcgm-probe-watchdog", daemon=True
            )
            watchdog_thread.start()

        # Initial DCGM handle and monitoring setup
        try:
            while not exit.is_set():
                # Wait for poll interval to allow DCGM initialization
                log.debug("Waiting till next cycle")
                if exit.wait(self._poll_interval_seconds):
                    break

                with metrics.overall_reconcile_loop_time.time():
                    # Mark the loop as alive on every iteration, regardless of
                    # DCGM connectivity. The liveness probe detects a frozen
                    # loop, not a failed dependency.
                    _mark_alive()

                    if dcgm_handle is None:
                        try:
                            with self._probe("dcgm_connect"):
                                dcgm_handle = self._get_dcgm_handle()
                            if dcgm_handle is None:
                                self._report_connectivity_failed()
                                self._cleanup_dcgm_resources(dcgm_group, dcgm_handle)
                                continue
                            with self._probe("dcgm_initialize_monitoring"):
                                dcgm_group, gpu_ids, switch_ids, _gpu_serials = self._initialize_dcgm_monitoring(
                                    dcgm_handle
                                )
                        except Exception as e:
                            log.error(f"Error getting DCGM handle: {e}")
                            metrics.dcgm_api_failures.labels("dcgm_initialize_monitoring").inc()
                            self._report_connectivity_failed()
                            self._cleanup_dcgm_resources(dcgm_group, dcgm_handle)
                            dcgm_handle = None
                            dcgm_group = None
                            gpu_ids = []
                            switch_ids = []
                    else:
                        log.debug("Running health check")
                        with self._probe("dcgm_health_check"):
                            health_status, connectivity_success = self._perform_health_check(dcgm_group)

                        if not connectivity_success:
                            log.warning("DCGM connectivity failure detected")
                            # Publish before cleaning up: Shutdown() calls into
                            # DCGM as well, so an unresponsive driver would block
                            # here and the event would never be sent.
                            self._report_connectivity_failed()
                            self._cleanup_dcgm_resources(dcgm_group, dcgm_handle)
                            dcgm_handle = None
                            dcgm_group = None
                            gpu_ids = []
                            switch_ids = []
                        else:
                            self._record_dcgm_health_watch(health_status, gpu_ids)
                            with self._probe("dcgm_thermal_margin"):
                                margin_details = self._evaluate_gpu_thermal_margin(dcgm_handle, dcgm_group, gpu_ids)
                            if margin_details is not None:
                                health_status[DCGM_FIELDS_MONITORING["gputemplimitmonitoringenabled"].watch_name] = (
                                    margin_details
                                )
                            with self._probe("dcgm_power_brake"):
                                brake_details = self._evaluate_gpu_power_brake(dcgm_handle, dcgm_group, gpu_ids)
                            if brake_details is not None:
                                health_status[DCGM_FIELDS_MONITORING["gpupowerbrakemonitoringenabled"].watch_name] = (
                                    brake_details
                                )
                            with self._probe("dcgm_gpu_versions"):
                                self._refresh_gpu_vbios(dcgm_handle, gpu_ids)
                            uptime_details = self._evaluate_uptime_limit(gpu_ids)
                            if uptime_details is not None:
                                health_status[types.UPTIME_LIMIT_WATCH_NAME] = uptime_details
                            self._suppress_configured_error_codes(health_status)
                            with self._probe("dcgm_gpu_identities"):
                                self._read_gpu_identities(dcgm_handle, dcgm_group, gpu_ids)
                            log.debug("Publish DCGM health checks")
                            self._fire_callback_funcs(
                                types.CallbackInterface.health_event_occurred.__name__,
                                [
                                    health_status,
                                    gpu_ids,
                                    switch_ids,
                                    None if self._gpu_identities is None else dict(self._gpu_identities),
                                ],
                            )
        finally:
            # Stop the watchdog before teardown cleanup. A slow Shutdown() during
            # rolling upgrades / DCGM restarts must not publish GpuDcgmUnresponsive.
            # Mid-loop cleanups after connectivity failure remain probe-tracked.
            watchdog_exit.set()
            if watchdog_thread is not None:
                watchdog_thread.join(timeout=PROBE_WATCHDOG_INTERVAL_SECONDS * 2)
            try:
                self._cleanup_dcgm_resources(dcgm_group, dcgm_handle, track_probe=False)
            finally:
                self._callback_thread_pool.shutdown(cancel_futures=True)
