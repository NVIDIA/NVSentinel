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

import abc, dataclasses, enum, dcgm_structs


class HealthStatus(enum.Enum):
    PASS = dcgm_structs.DCGM_HEALTH_RESULT_PASS
    WARN = dcgm_structs.DCGM_HEALTH_RESULT_WARN
    FAIL = dcgm_structs.DCGM_HEALTH_RESULT_FAIL
    UNKNOWN = -1


@dataclasses.dataclass
class ErrorDetails:
    code: str
    message: str


# Watch name of the uptime limit check. The platform connector derives the check
# name GpuUptimeLimitWatch from it.
UPTIME_LIMIT_WATCH_NAME = "DCGM_HEALTH_WATCH_UPTIME_LIMIT"


# GPU keys remain integer IDs for compatibility. NVSwitch keys are
# (entityGroupId, entityId) tuples because DCGM IDs are group-local.
EntityKey = int | tuple[int, int]


@dataclasses.dataclass
class DCGMWatcherConfig:
    addr: str
    poll_interval_seconds: int
    dcgm_k8s_service_enabled: bool
    thermal_margin_enabled: bool = False
    dcgm_mode: str = "remote"
    suppressed_error_codes: frozenset[str] | None = None
    # (error code, severity) pairs from SuppressedErrorCodes entries with a
    # severity suffix, for example DCGM_FR_NVLINK_ERROR_CRITICAL:WARN. Only
    # health check incidents carry a severity, so field watches ignore these.
    suppressed_error_code_severities: frozenset[tuple[str, HealthStatus]] | None = None
    suppress_unbridged_pcie_nvlink_down: bool = False
    probe_deadline_seconds: float = 0.0
    thermal_margin_min_consecutive_polls: int = 1
    power_brake_enabled: bool = False
    power_brake_min_consecutive_polls: int = 1
    health_check_min_consecutive_polls: dict[str, int] | None = None
    imex_monitoring_enabled: bool = False
    uptime_limit_enabled: bool = False
    uptime_limit_affected_vbios_versions: frozenset[str] = frozenset()
    uptime_limit_max_uptime_hours: float = 0.0
    uptime_limit_stagger_hours: float = 0.0
    # Name of the node that the monitor runs on. GpuUptimeLimitWatch derives the
    # stagger offset of the node from it.
    node_name: str = ""
    # Enable passive DCGM health watches (PCIe, NVLink, Memory, InfoROM,
    # Thermal, Power, Driver, NVSwitch, IMEX). When False, only DCGM field
    # watches and connectivity/watchdog monitoring run.
    health_watches_enabled: bool = True


@dataclasses.dataclass
class HealthDetails:
    status: HealthStatus
    entity_failures: dict[EntityKey, list[ErrorDetails]]
    # None retains the native DCGM-watch behavior: every monitored GPU has
    # been evaluated. Field-based watches can instead identify only GPUs with
    # a valid sample so an unavailable sample cannot clear an active
    # error for that GPU.
    evaluated_gpu_ids: set[int] | None = None
    # Native DCGM health responses have a fixed incident array. A response at
    # capacity can omit additional incidents, so it is not safe to infer that
    # an absent error code has recovered.
    is_complete: bool = True


@dataclasses.dataclass(frozen=True)
class DCGMFieldMonitor:
    """Configuration for a DCGM field-based health monitor."""

    field_id: int
    watch_name: str
    violation_code: str


@dataclasses.dataclass(order=True)
class FieldDetails:
    field_id: str
    value: str


@dataclasses.dataclass(frozen=True)
class GpuIdentity:
    """The identity and slot of a GPU in the current boot, as DCGM reports them.

    An empty value means DCGM did not report it.
    """

    uuid: str
    # PCI address in the format of the GPU metadata file: a 4-digit domain, lowercase.
    pci: str


class CallbackInterface(abc.ABC):
    def close(self) -> None:
        """Releases what the processor holds; called once at shutdown. A no-op by default."""

    @abc.abstractmethod
    def health_event_occurred(
        self,
        health_details: dict[str, HealthDetails],
        gpu_ids: list[int],
        switch_ids: list[int] | None = None,
        gpu_identities: dict[int, GpuIdentity] | None = None,
    ) -> None:
        """Called after each DCGM health poll.

        gpu_identities maps each GPU id to its identity from DCGM. None means
        DCGM cannot report GPU identities, for example an older hostengine.
        """
        pass

    @abc.abstractmethod
    def dcgm_connectivity_failed(self) -> bool | None:
        """Called when DCGM connectivity fails during health check.

        Return False when delivery failed. True/None means the event was
        delivered or is already active.
        """
        pass

    @abc.abstractmethod
    def dcgm_probe_unresponsive(
        self,
        operation: str,
        elapsed_seconds: float,
        dcgm_mode: str,
    ) -> bool | None:
        """Called when a DCGM probe exceeds its deadline without returning.

        Invoked from the watchdog thread, not the poll loop, because the poll
        loop is by definition blocked when this fires. dcgm_mode distinguishes
        an in-process driver call from a remote service/network call.

        Return False to ask the watchdog to retry delivery on the next poll.
        Return True (or None) once the hang has been recorded.
        """
        pass


def split_dcgm_addrs(addr: str) -> list[str]:
    """Split a comma-separated list of DCGM host:port addresses, dropping blanks."""
    return [a.strip() for a in addr.split(",") if a.strip()]
