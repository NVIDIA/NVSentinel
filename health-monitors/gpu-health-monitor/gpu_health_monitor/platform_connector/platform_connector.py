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

import dataclasses
from collections.abc import Callable
from functools import wraps
import json
import logging as log
import os
from typing import Any
from gpu_health_monitor.dcgm_watcher import types as dcgmtypes
from gpu_health_monitor.metadata import MetadataReader
from threading import Event, RLock

from gpu_health_monitor.protos import (
    health_event_pb2 as platformconnector_pb2,
    health_event_pb2_grpc as platformconnector_pb2_grpc,
)
from google.protobuf.timestamp_pb2 import Timestamp
import grpc
from . import device_inventory
from . import direct_publisher as direct_publisher_mod
from . import metrics
import time
from time import monotonic, sleep

import dcgm_fields

MAX_RETRIES = 10
INITIAL_DELAY = 5
GRPC_CALL_TIMEOUT_SECONDS = 5.0
GPU_ONLY_FIELD_HEALTH_WATCHES = frozenset(
    {
        "DCGM_HEALTH_WATCH_POWER_BRAKE",
        "DCGM_HEALTH_WATCH_THERMAL_MARGIN",
        dcgmtypes.UPTIME_LIMIT_WATCH_NAME,
    }
)
# Critical events are emitted while the DCGM loop is about to enter cleanup or
# is already hung. Keep delivery bounded well inside the liveness restart budget.
CRITICAL_EVENT_DELIVERY_TIMEOUT_SECONDS = 15.0
# A connectivity failure further than this from the previous one starts a new
# unreachability window. It must exceed the gap a liveness restart leaves between
# two hang reports: the kubelet's restart backoff, capped at 300s, plus startup.
DCGM_CONNECTIVITY_WINDOW_MAX_GAP_SECONDS = 600.0
DCGM_CONNECTIVITY_WINDOW_PERSIST_INTERVAL_SECONDS = 10.0
# Remote probe hangs and connectivity failures share this check, so its state
# record also carries the unreachability window.
DCGM_CONNECTIVITY_CHECK_NAME = "GpuDcgmConnectivityFailure"
# Socket path only: transport-level failures are worth another attempt. Every
# other status is a deterministic verdict from platform-connector
# (PERMISSION_DENIED, UNAUTHENTICATED, INVALID_ARGUMENT, ...) that will come
# back identical on the next attempt, so retrying it just spends the whole
# backoff budget - roughly six minutes at MAX_RETRIES=10 - before reporting
# the same failure. The direct publisher has its own set and retries
# UNAUTHENTICATED, since the projected token rotates.
RETRYABLE_STATUS_CODES = frozenset(
    {
        grpc.StatusCode.UNAVAILABLE,
        grpc.StatusCode.DEADLINE_EXCEEDED,
    }
)
# In Kubernetes mode, the platform connector writes a repeat of an open fault only when a consumer asks for it or the
# event sets this key. The cache sends each fault one time until it clears. So each unhealthy event is the first report
# of its fault since the fault last cleared or since the monitor started.
FORCE_PUBLISH_METADATA: dict[str, str] = {"forcePublish": "true"}


def _serialized_event_state(method: Callable[..., Any]) -> Callable[..., Any]:
    """Serialize cache/counter transitions across callback and watchdog threads."""

    @wraps(method)
    def wrapper(self: Any, *args: Any, **kwargs: Any) -> Any:
        with self._event_lock:
            return method(self, *args, **kwargs)

    return wrapper


def _serialized_critical_event(method: Callable[..., bool]) -> Callable[..., bool]:
    """Serialize a critical event like _serialized_event_state, but wait for the
    lock no longer than the event's own delivery budget.

    A periodic poll holds the lock while its publish is blocked, up to the
    direct publisher's retry window. A critical event is published from the
    DCGM watcher thread right before a cleanup that may hang, with a 15 s
    budget; waiting longer than that would stall the watcher (and its
    liveness), so a lock not obtained in time counts as not delivered, and
    the watcher retries on its next cycle, as it does when the publish itself
    runs out of time.
    """

    @wraps(method)
    def wrapper(self: Any, *args: Any, **kwargs: Any) -> bool:
        if not self._event_lock.acquire(timeout=CRITICAL_EVENT_DELIVERY_TIMEOUT_SECONDS):
            log.warning(
                "%s: a health event publish is still in progress after %.0f s; the critical event is not "
                "delivered now and is retried on the next cycle",
                method.__name__,
                CRITICAL_EVENT_DELIVERY_TIMEOUT_SECONDS,
            )
            return False
        try:
            return method(self, *args, **kwargs)
        finally:
            self._event_lock.release()

    return wrapper


# The (entity type, entity value) pairs that one GPU health event named, in order.
EntityIdentity = tuple[tuple[str, str], ...]


def _entity_identity(entities: list[platformconnector_pb2.Entity]) -> EntityIdentity:
    return tuple((entity.entityType, entity.entityValue) for entity in entities)


def _entities(identity: EntityIdentity) -> list[platformconnector_pb2.Entity]:
    return [platformconnector_pb2.Entity(entityType=entity_type, entityValue=value) for entity_type, value in identity]


def _names_same_gpu(identity: EntityIdentity, published: EntityIdentity) -> bool:
    """True when no entity type has one value in identity and another in published.

    A PCI address or UUID that the metadata lookup did not find, now or when
    the fault was published, does not count as another GPU.
    """
    published_values = dict(published)
    return all(published_values.get(entity_type, value) == value for entity_type, value in identity)


def _names_every_entity(published: EntityIdentity, identity: EntityIdentity) -> bool:
    """True when published names every entity of identity."""
    return set(identity) <= set(published)


def _named_gpu_index(identity: EntityIdentity) -> int | None:
    """The GPU index that identity names, or None when it names none."""
    index = dict(identity).get("GPU")
    return int(index) if index is not None and index.isdigit() else None


def _names_pci_and_uuid(identity: EntityIdentity) -> bool:
    """True when identity names the PCI address and the UUID of its GPU, as COMPONENT_RESET requires."""
    entity_types = {entity_type for entity_type, _ in identity}
    return "PCI" in entity_types and "GPU_UUID" in entity_types


@dataclasses.dataclass
class _InventoryUpdate:
    inventory: dict[str, device_inventory.GpuRecord]
    held: list[device_inventory.HeldRecovery]
    # True when this poll compared the stored inventory with the GPUs seen now.
    compared: bool


@dataclasses.dataclass
class EntityCacheEntry:
    active_errors: set[str] = dataclasses.field(default_factory=set)
    error_strategies: dict[str, platformconnector_pb2.ProcessingStrategy] = dataclasses.field(default_factory=dict)
    # For each active error code of a GPU, the entities of every unhealthy event
    # published for it. Its recoveries name the same entities, so they clear the
    # fault downstream even after the GPU metadata file changed.
    error_entities: dict[str, list[EntityIdentity]] = dataclasses.field(default_factory=dict)

    @property
    def is_healthy(self) -> bool:
        return not self.active_errors

    def published_identities(self) -> list[EntityIdentity]:
        """Every distinct entity list the active faults were published with, in a fixed order."""
        identities: list[EntityIdentity] = []
        for code in sorted(self.error_entities):
            for identity in self.error_entities[code]:
                if identity not in identities:
                    identities.append(identity)
        return identities


@dataclasses.dataclass
class PlatformConnectorConfig:
    socket_path: str
    node_name: str
    dcgm_errors_info_dict: dict[str, str]
    state_file_path: str
    metadata_path: str
    processing_strategy: platformconnector_pb2.ProcessingStrategy
    store_only_checks: frozenset[str] = frozenset()
    connectivity_failure_escalation_threshold: int = 0
    token_path: str | None = None
    connectivity_failure_threshold: int = 1
    connectivity_success_threshold: int = 1
    # How long DCGM must stay unreachable before a remote probe hang is
    # published, measured across liveness restarts. 0 publishes at once.
    connectivity_failure_window_seconds: float = 0.0
    # Connection mode and address of the monitored DCGM. A persisted failure
    # streak only continues for the source that produced it.
    dcgm_source: str = ""
    # NVSwitch events are STORE_ONLY unless a fleet opts in. When false they
    # follow the same per-check strategy as GPU events.
    nvswitch_store_only: bool = True
    # File that keeps the GPUs the monitor saw across restarts and reboots, so
    # that the faults of a GPU that moved or was replaced clear. Empty disables it.
    inventory_file_path: str = ""
    # The field-based watches that are enabled. The monitor holds a recovery only for a
    # watch that can report, because a disabled watch never releases it.
    enabled_field_watches: frozenset[str] = GPU_ONLY_FIELD_HEALTH_WATCHES
    # Whether passive DCGM health watches are enabled. When False, held
    # recoveries for passive watches are dropped on startup.
    health_watches_enabled: bool = True


class PlatformConnectorEventProcessor(dcgmtypes.CallbackInterface):
    def __init__(
        self,
        config: PlatformConnectorConfig,
        exit: Event,
    ) -> None:
        self._exit = exit
        self._socket_path = config.socket_path
        # Projected ServiceAccount token presented as a bearer credential on
        # every publish, used exactly as given. The CLI layer already resolves
        # PLATFORM_CONNECTOR_TOKEN_PATH; resolving it again here would let
        # ambient process state override an explicitly empty argument.
        self._token_path = config.token_path
        self._node_name = config.node_name
        self._version = 1
        self._agent = "gpu-health-monitor"
        self._component_class = "GPU"
        self.dcgm_errors_info_dict = config.dcgm_errors_info_dict
        self.state_file_path = config.state_file_path
        self._dcgm_state_path = f"{config.state_file_path}.dcgm-state"
        self._legacy_dcgm_state_paths = (
            f"{config.state_file_path}.dcgm-unresponsive",
            f"{config.state_file_path}.dcgm-connectivity-failure",
        )
        self.node_bootid_path = "/proc/sys/kernel/random/boot_id"
        self.old_bootid = self.read_old_system_bootid_from_state_file()
        self.entity_cache: dict[str, EntityCacheEntry] = {}
        self._event_lock = RLock()
        self._metadata_reader = MetadataReader(config.metadata_path)
        self._processing_strategy = config.processing_strategy
        self._store_only_checks = config.store_only_checks
        self._nvswitch_store_only = config.nvswitch_store_only
        self._connectivity_failure_escalation_threshold = config.connectivity_failure_escalation_threshold
        self._connectivity_failure_threshold = config.connectivity_failure_threshold
        self._connectivity_success_threshold = config.connectivity_success_threshold
        self._consecutive_connectivity_failures = 0
        self._consecutive_connectivity_successes = 0
        # Strategy of the delivered RESTART_BM escalation of the active fault, if any.
        self._connectivity_escalation_strategy: platformconnector_pb2.ProcessingStrategy | None = None
        self._dcgm_source = config.dcgm_source
        self._connectivity_failure_window_seconds = config.connectivity_failure_window_seconds
        # The failure streak and the hang debounce both span liveness restarts, so
        # the window is persisted when either has a threshold to reach.
        self._persist_connectivity_window = (
            config.connectivity_failure_window_seconds > 0
            or config.connectivity_failure_threshold > 1
            or config.connectivity_failure_escalation_threshold > 0
        )
        # Wall-clock bounds of the current unreachability window, persisted with the
        # failure streak so a liveness restart does not restart the debounce.
        self._connectivity_failing_since: float | None = None
        self._connectivity_last_failure: float | None = None
        self._connectivity_window_persisted_at: float | None = None
        # The part of the streak that a previous process counted, until this
        # process observes its first failure.
        self._restored_connectivity_failures = 0
        metrics.dcgm_connectivity_consecutive_observations.labels(result="failure").set(0)
        metrics.dcgm_connectivity_consecutive_observations.labels(result="success").set(0)
        # Persisted strategies are keyed by check because embedded probe hangs
        # and connectivity failures can be active at the same time. Both live
        # in one state file so recovery can match each event after a restart.
        self._dcgm_state_records: dict[str, dict[str, str | list[str] | dict[str, str] | dict[str, float]]] = {}
        self._dcgm_state_strategies: dict[str, platformconnector_pb2.ProcessingStrategy] = {}
        self._restore_dcgm_unresponsive_state()
        self._inventory_path = config.inventory_file_path
        # The stored inventory is compared once, on the first poll that has the
        # UUID and PCI address of every GPU, and written after its events are sent.
        stored = device_inventory.load(self._inventory_path) if self._inventory_path else None
        if stored is not None and stored.unreadable:
            # The file can still hold recoveries that wait for a GPU. Writing a new inventory
            # would lose them, so the monitor neither compares nor writes it until a restart.
            log.error("The GPU inventory cannot be read; GPUs that moved or were replaced are not detected")
            self._inventory_path = ""
        self._stored_inventory = stored.gpus if stored else None
        self._inventory_pending = bool(self._inventory_path)
        # Recoveries that wait until their check reports the GPU that is now in the slot.
        # A recovery held for a watch that is now disabled is dropped, because that watch never reports.
        self._enabled_field_watches = config.enabled_field_watches
        disabled_field_watches = GPU_ONLY_FIELD_HEALTH_WATCHES - self._enabled_field_watches
        self._held_recoveries = [
            h
            for h in (stored.held if stored else [])
            if h.watch not in disabled_field_watches
            and (config.health_watches_enabled or h.watch in self._enabled_field_watches)
        ]
        # The identity of each GPU from DCGM for the poll in progress; None when DCGM cannot report it.
        self._gpu_identities: dict[int, dcgmtypes.GpuIdentity] | None = None
        # Direct mode: when HEALTH_PUBLISH_TARGET is set, publishes go over
        # the network to the deployment platform connector, one batch at a
        # time, instead of the node-local socket. When the variable is unset
        # this is None and socket behavior is unchanged.
        self._direct_publisher = direct_publisher_mod.maybe_create_from_env()

    def close(self) -> None:
        """Stops the direct-mode publisher, if one is running; a publish in progress ends at once."""
        if self._direct_publisher is not None:
            self._direct_publisher.close()

    def read_old_system_bootid_from_state_file(self) -> str:
        bootid = ""
        try:
            with open(self.state_file_path, "r") as f:
                bootid = f.read().strip()
        except IOError:
            log.fatal(f"failed to read the data from file {self.state_file_path}")
        return bootid

    def _get_dcgm_watch(self, watch_name: str) -> str:
        watch_names = watch_name.split("_")[3:]
        watch_name = ""
        for name in watch_names:
            watch_name += f"{name[0]}{name[1:].lower()}"
        return watch_name

    def _convert_dcgm_watch_name_to_check_name(self, watch_name: str) -> str:
        ## DCGM_HEALTH_WATCH_PCIE ==> GpuPcieWatch; DCGM_HEALTH_WATCH_SM ==> GpuSmWatch
        return f"Gpu{self._get_dcgm_watch(watch_name)}Watch"

    def _build_cache_key(self, check_name: str, entity_type: str, entity_value: str) -> str:
        return f"{check_name}|{entity_type}|{entity_value}"

    def _is_fatal_label(self, error_code: str) -> str:
        """is_fatal label value for a DCGM health-watch error code.

        Uses the same rule as the unhealthy event's isFatal. The value comes from
        the code, not the event, so the series a failure sets and the series its
        recovery zeroes always carry identical labels.
        """
        is_fatal = self.get_recommended_action_from_dcgm_error_map(error_code) != platformconnector_pb2.NONE
        return str(is_fatal).lower()

    def _clear_active_event_metric(
        self, check_name: str, key: str, strategy: platformconnector_pb2.ProcessingStrategy
    ) -> None:
        """Zero every error_code series the cache says this check latched.

        A check can be latched by more than one code, so zeroing a single
        assumed code would leave the others reading 1 for the process lifetime.
        Call this before the cache entry is reset.

        Only the connectivity and unresponsive checks call this. Both always
        send isFatal=True, so their series always carry is_fatal="true".
        Use the strategy recorded for each error code; older cache entries use the
        check-level strategy passed by the caller.
        """
        entry = self.entity_cache.get(key)
        for code in sorted(entry.active_errors) if entry else []:
            code_strategy = entry.error_strategies.get(code, strategy)
            metrics.dcgm_health_active_events.labels(
                event_type=check_name,
                gpu_id="",
                error_code=code,
                is_fatal="true",
                processing_strategy=platformconnector_pb2.ProcessingStrategy.Name(code_strategy),
            ).set(0)

    def _persist_dcgm_unresponsive_state(
        self,
        processing_strategy: platformconnector_pb2.ProcessingStrategy,
        check_name: str = "GpuDcgmUnresponsive",
        error_code: str = "DCGM_PROBE_HANG",
    ) -> None:
        """Remember a delivered DCGM fault across liveness restarts."""
        # The check strategy is the one recovery is published with. While an actionable
        # event is outstanding, a STORE_ONLY one must not take its place.
        check_strategy = processing_strategy
        if processing_strategy == platformconnector_pb2.STORE_ONLY:
            check_strategy = self._dcgm_state_strategies.get(check_name, processing_strategy)
        self._dcgm_state_strategies[check_name] = check_strategy
        records = self._dcgm_state_records.setdefault(check_name, {})
        error_codes = records.get("error_codes", [])
        if not isinstance(error_codes, list):
            error_codes = []
        records["error_codes"] = sorted(set(error_codes) | {error_code})
        error_strategies = records.get("error_strategies", {})
        if not isinstance(error_strategies, dict):
            error_strategies = {}
        previous_strategy = records.get("strategy")
        if len(records["error_codes"]) > 1 and isinstance(previous_strategy, str):
            for previous_code in error_codes:
                error_strategies.setdefault(previous_code, previous_strategy)
        if len(records["error_codes"]) > 1 or error_strategies:
            error_strategies[error_code] = platformconnector_pb2.ProcessingStrategy.Name(processing_strategy)
            records["error_strategies"] = error_strategies
        records["strategy"] = platformconnector_pb2.ProcessingStrategy.Name(check_strategy)
        self._write_dcgm_state()

    def _write_dcgm_state(self) -> bool:
        tmp_path = f"{self._dcgm_state_path}.tmp"
        try:
            with open(tmp_path, "w") as state_file:
                json.dump(self._dcgm_state_records, state_file, sort_keys=True)
                state_file.write("\n")
            os.replace(tmp_path, self._dcgm_state_path)
        except OSError as e:
            log.error("Failed to persist DCGM state at %s: %s", self._dcgm_state_path, e)
            try:
                os.remove(tmp_path)
            except FileNotFoundError:
                pass
            except OSError:
                pass
            return False
        return True

    def _read_legacy_dcgm_state(self, state_path: str) -> tuple[str, str, str | None] | None:
        try:
            with open(state_path, "r") as state_file:
                lines = [line.strip() for line in state_file.read().splitlines() if line.strip()]
        except OSError as e:
            log.error("Failed to read DCGM state at %s: %s", state_path, e)
            return None
        if not lines:
            return None
        check_name = lines[2] if len(lines) >= 3 else "GpuDcgmUnresponsive"
        if len(lines) < 3 and state_path == self._legacy_dcgm_state_paths[1]:
            check_name = "GpuDcgmConnectivityFailure"
        strategy_name = lines[1] if len(lines) >= 2 else None
        return check_name, lines[0], strategy_name

    def _restore_dcgm_unresponsive_state(self) -> None:
        """Restore active DCGM checks and migrate earlier per-check markers."""
        if os.path.exists(self._dcgm_state_path):
            try:
                with open(self._dcgm_state_path, "r") as state_file:
                    loaded = json.load(state_file)
                if isinstance(loaded, dict):
                    for check_name, records in loaded.items():
                        if isinstance(check_name, str) and isinstance(records, dict):
                            self._dcgm_state_records[check_name] = {
                                key: value
                                for key, value in records.items()
                                if key == "strategy"
                                and isinstance(value, str)
                                or key == "error_codes"
                                and isinstance(value, list)
                                and all(isinstance(code, str) for code in value)
                                or key == "error_strategies"
                                and isinstance(value, dict)
                                and all(isinstance(code, str) and isinstance(name, str) for code, name in value.items())
                                or key == "connectivity_window"
                                and isinstance(value, dict)
                                and all(
                                    isinstance(value.get(bound), (int, float))
                                    and not isinstance(value.get(bound), bool)
                                    for bound in ("since", "last")
                                )
                                or key == "escalation_strategy"
                                and isinstance(value, str)
                            }
            except (OSError, json.JSONDecodeError) as e:
                log.error("Failed to read DCGM state at %s: %s", self._dcgm_state_path, e)

        found_legacy_state = False
        for legacy_path in self._legacy_dcgm_state_paths:
            if not os.path.exists(legacy_path):
                continue
            record = self._read_legacy_dcgm_state(legacy_path)
            if record is None:
                continue
            check_name, error_code, strategy_name = record
            migrated = self._dcgm_state_records.setdefault(check_name, {})
            error_codes = migrated.get("error_codes", [])
            if not isinstance(error_codes, list):
                error_codes = []
            migrated["error_codes"] = sorted(set(error_codes) | {error_code})
            if strategy_name is not None:
                migrated.setdefault("strategy", strategy_name)
            found_legacy_state = True

        for check_name, record in self._dcgm_state_records.items():
            strategy_name = record.get("strategy")
            strategy = self._effective_strategy(check_name)
            if isinstance(strategy_name, str):
                try:
                    strategy = platformconnector_pb2.ProcessingStrategy.Value(strategy_name)
                except ValueError:
                    log.warning(
                        "Unknown processing strategy %r in %s; falling back to current config",
                        strategy_name,
                        self._dcgm_state_path,
                    )
            error_codes = record.get("error_codes", [])
            if not isinstance(error_codes, list):
                error_codes = []
            if not error_codes:
                # Only a connectivity window: nothing was published.
                continue
            error_strategies = record.get("error_strategies", {})
            if not isinstance(error_strategies, dict):
                error_strategies = {}
            for error_code in error_codes:
                key = self._build_cache_key(check_name, "DCGM", "ALL")
                entry = self.entity_cache.get(key)
                active_errors = entry.active_errors if entry is not None else set()
                active_strategies = dict(entry.error_strategies) if entry is not None else {}
                strategy_name_for_code = error_strategies.get(error_code, strategy_name)
                strategy_for_code = strategy
                if isinstance(strategy_name_for_code, str):
                    try:
                        strategy_for_code = platformconnector_pb2.ProcessingStrategy.Value(strategy_name_for_code)
                    except ValueError:
                        log.warning(
                            "Unknown processing strategy %r for %s in %s; using check strategy",
                            strategy_name_for_code,
                            error_code,
                            self._dcgm_state_path,
                        )
                active_strategies[error_code] = strategy_for_code
                self.entity_cache[key] = EntityCacheEntry(
                    active_errors=active_errors | {error_code},
                    error_strategies=active_strategies,
                )
                metrics.dcgm_health_active_events.labels(
                    event_type=check_name,
                    gpu_id="",
                    error_code=error_code,
                    is_fatal="true",
                    processing_strategy=platformconnector_pb2.ProcessingStrategy.Name(strategy_for_code),
                ).set(1)
            self._dcgm_state_strategies[check_name] = strategy

        escalation_strategy = self._dcgm_state_records.get(DCGM_CONNECTIVITY_CHECK_NAME, {}).get("escalation_strategy")
        if escalation_strategy is not None:
            try:
                self._connectivity_escalation_strategy = platformconnector_pb2.ProcessingStrategy.Value(
                    escalation_strategy
                )
            except ValueError:
                log.warning(
                    "Unknown escalation strategy %r in %s; the escalation can be published again",
                    escalation_strategy,
                    self._dcgm_state_path,
                )
        self._restore_connectivity_window()

        if found_legacy_state and self._write_dcgm_state():
            for legacy_path in self._legacy_dcgm_state_paths:
                try:
                    os.remove(legacy_path)
                except FileNotFoundError:
                    pass
                except OSError as e:
                    log.error("Failed to remove legacy DCGM state at %s: %s", legacy_path, e)

    def _clear_dcgm_unresponsive_state(self, check_name: str = "GpuDcgmUnresponsive") -> None:
        self._dcgm_state_strategies.pop(check_name, None)
        self._dcgm_state_records.pop(check_name, None)
        self._flush_dcgm_state()

    def _flush_dcgm_state(self) -> None:
        """Write the remaining records, or remove the file once none are left."""
        if self._dcgm_state_records:
            self._write_dcgm_state()
            return
        try:
            os.remove(self._dcgm_state_path)
        except FileNotFoundError:
            pass
        except OSError as e:
            log.error("Failed to remove DCGM state at %s: %s", self._dcgm_state_path, e)

    def _note_connectivity_failure(self, failed_at: float) -> None:
        """Extend the unreachability window with a failure observed at failed_at."""
        if not self._persist_connectivity_window:
            return
        now = time.time()
        if self._connectivity_failing_since is None or (
            self._connectivity_last_failure is not None
            and failed_at - self._connectivity_last_failure > DCGM_CONNECTIVITY_WINDOW_MAX_GAP_SECONDS
        ):
            self._connectivity_failing_since = failed_at
            self._connectivity_window_persisted_at = None
            # Nobody watched DCGM while the process was down, so a restored count does
            # not carry over the gap. Failures of one process are consecutive however
            # far apart they are, for example with a long poll interval.
            self._consecutive_connectivity_failures -= self._restored_connectivity_failures
            metrics.dcgm_connectivity_consecutive_observations.labels(result="failure").set(
                self._consecutive_connectivity_failures
            )
        self._restored_connectivity_failures = 0
        self._connectivity_last_failure = now

        # The watchdog retries every second during a hang; the record only needs
        # to be fresh enough for the restore gap check. A newly counted failure is
        # written at once: liveness can end the process during the cleanup that follows.
        recorded = self._dcgm_state_records.get(DCGM_CONNECTIVITY_CHECK_NAME, {}).get("connectivity_window")
        if (
            self._connectivity_window_persisted_at is not None
            and now - self._connectivity_window_persisted_at < DCGM_CONNECTIVITY_WINDOW_PERSIST_INTERVAL_SECONDS
            and isinstance(recorded, dict)
            and recorded.get("failures") == self._consecutive_connectivity_failures
        ):
            return
        record = self._dcgm_state_records.setdefault(DCGM_CONNECTIVITY_CHECK_NAME, {})
        record["connectivity_window"] = {
            "since": self._connectivity_failing_since,
            "last": self._connectivity_last_failure,
            "failures": self._consecutive_connectivity_failures,
            "source": self._dcgm_source,
        }
        # Throttle only after a successful write, so a failed one is retried at once.
        self._connectivity_window_persisted_at = now if self._write_dcgm_state() else None

    def _restore_connectivity_window(self) -> None:
        """Resume the window and failure streak left by a previous process, unless they went stale."""
        record = self._dcgm_state_records.get(DCGM_CONNECTIVITY_CHECK_NAME, {})
        window = record.get("connectivity_window")
        if not isinstance(window, dict):
            return
        if (
            not self._persist_connectivity_window
            or time.time() - window["last"] > DCGM_CONNECTIVITY_WINDOW_MAX_GAP_SECONDS
        ):
            self._clear_connectivity_window()
            return
        # Records written before the streak was persisted have no source and no count.
        if window.get("source", self._dcgm_source) != self._dcgm_source:
            log.info("DCGM source changed; dropping the connectivity window of the previous source")
            self._clear_connectivity_window()
            return
        self._connectivity_failing_since = float(window["since"])
        self._connectivity_last_failure = float(window["last"])
        failures = window.get("failures")
        if isinstance(failures, int) and not isinstance(failures, bool) and failures > 0:
            self._consecutive_connectivity_failures = failures
            self._restored_connectivity_failures = failures
        metrics.dcgm_connectivity_consecutive_observations.labels(result="failure").set(
            self._consecutive_connectivity_failures
        )
        log.info(
            "Resumed DCGM connectivity window: unreachable since %.0f, %d consecutive failed cycle(s)",
            self._connectivity_failing_since,
            self._consecutive_connectivity_failures,
        )

    def _clear_connectivity_window(self) -> None:
        self._connectivity_failing_since = None
        self._connectivity_last_failure = None
        self._connectivity_window_persisted_at = None
        self._restored_connectivity_failures = 0
        record = self._dcgm_state_records.get(DCGM_CONNECTIVITY_CHECK_NAME)
        if record is None or "connectivity_window" not in record:
            return
        del record["connectivity_window"]
        if not record:
            del self._dcgm_state_records[DCGM_CONNECTIVITY_CHECK_NAME]
        self._flush_dcgm_state()

    @_serialized_event_state
    def clear_dcgm_connectivity_failure(self, timestamp: Timestamp) -> None:
        """Clear DCGM connectivity failure events if connectivity has been restored."""
        health_events = []
        check_name = "GpuDcgmConnectivityFailure"

        if self._connectivity_failing_since is not None:
            self._clear_connectivity_window()

        self._consecutive_connectivity_failures = 0
        metrics.dcgm_connectivity_consecutive_observations.labels(result="failure").set(0)

        key = self._build_cache_key(check_name, "DCGM", "ALL")
        entry = self.entity_cache.get(key)
        if entry is not None and entry.is_healthy:
            self._consecutive_connectivity_successes = 0
            metrics.dcgm_connectivity_consecutive_observations.labels(result="success").set(0)
            return

        # Preserve the existing first-poll healthy baseline. The success
        # threshold only confirms recovery after an unhealthy event has been
        # published; it must not delay initial Condition creation.
        if entry is not None:
            self._consecutive_connectivity_successes += 1
            metrics.dcgm_connectivity_consecutive_observations.labels(result="success").set(
                self._consecutive_connectivity_successes
            )
            if self._consecutive_connectivity_successes < self._connectivity_success_threshold:
                log.info(
                    "DCGM connectivity recovery observed %d/%d consecutive successful cycles",
                    self._consecutive_connectivity_successes,
                    self._connectivity_success_threshold,
                )
                return

        if entry is None or not entry.is_healthy:
            event_metadata = {}
            chassis_serial = self._metadata_reader.get_chassis_serial()
            if chassis_serial:
                event_metadata["chassis_serial"] = chassis_serial

            health_event = platformconnector_pb2.HealthEvent(
                version=self._version,
                agent=self._agent,
                componentClass=self._component_class,
                checkName=check_name,
                generatedTimestamp=timestamp,
                isFatal=False,
                isHealthy=True,
                errorCode=[],
                entitiesImpacted=[],
                message="DCGM connectivity reported no errors",
                recommendedAction=platformconnector_pb2.NONE,
                nodeName=self._node_name,
                metadata=event_metadata,
                processingStrategy=self._dcgm_state_strategies.get(check_name, self._processing_strategy),
            )
            health_events.append(health_event)

        if len(health_events):
            try:
                if self.send_health_event_with_retries(
                    health_events,
                    delivery_timeout_seconds=CRITICAL_EVENT_DELIVERY_TIMEOUT_SECONDS,
                ):
                    self._clear_active_event_metric(check_name, key, self._processing_strategy)
                    self.entity_cache[key] = EntityCacheEntry()
                    self._clear_dcgm_unresponsive_state(check_name)
                    self._consecutive_connectivity_successes = 0
                    self._connectivity_escalation_strategy = None
                    metrics.dcgm_connectivity_consecutive_observations.labels(result="success").set(0)
                    log.info(f"Updated cache for key {key} with value {self.entity_cache[key]} after successful send")
            except Exception as e:
                log.error(f"Exception while sending DCGM connectivity restored events: {e}")
                raise

    def _effective_strategy(self, check_name: str) -> platformconnector_pb2.ProcessingStrategy:
        """Force observe-only checks to STORE_ONLY, others use the global strategy.

        Applied to both the unhealthy and the clearing event of a check so that
        fault-quarantine sees a consistent strategy for the pair.
        """
        if check_name in self._store_only_checks:
            return platformconnector_pb2.STORE_ONLY
        return self._processing_strategy

    def _nvswitch_strategy(self, check_name: str) -> platformconnector_pb2.ProcessingStrategy:
        """Keep NVSwitch events STORE_ONLY unless the fleet opted in."""
        if self._nvswitch_store_only:
            return platformconnector_pb2.STORE_ONLY
        return self._effective_strategy(check_name)

    @_serialized_event_state
    def clear_dcgm_unresponsive(self, timestamp: Timestamp) -> None:
        """Clear a GpuDcgmUnresponsive event once a probe returns again."""
        health_events = []
        check_name = "GpuDcgmUnresponsive"

        key = self._build_cache_key(check_name, "DCGM", "ALL")
        entry = self.entity_cache.get(key)
        # A persisted marker restores an active entry during __init__, allowing
        # recovery to clear an event emitted before a liveness restart.
        if entry is not None and not entry.is_healthy:
            event_metadata = {}
            chassis_serial = self._metadata_reader.get_chassis_serial()
            if chassis_serial:
                event_metadata["chassis_serial"] = chassis_serial

            # Prefer the strategy captured with the unhealthy event so a Helm
            # change between liveness restarts cannot break the clear pair.
            clear_strategy = self._dcgm_state_strategies.get(check_name, self._effective_strategy(check_name))
            health_event = platformconnector_pb2.HealthEvent(
                version=self._version,
                agent=self._agent,
                componentClass=self._component_class,
                checkName=check_name,
                generatedTimestamp=timestamp,
                isFatal=False,
                isHealthy=True,
                errorCode=[],
                entitiesImpacted=[],
                message="DCGM answered a probe again",
                recommendedAction=platformconnector_pb2.NONE,
                nodeName=self._node_name,
                metadata=event_metadata,
                processingStrategy=clear_strategy,
            )
            health_events.append(health_event)

        if len(health_events):
            try:
                if self.send_health_event_with_retries(
                    health_events,
                    delivery_timeout_seconds=CRITICAL_EVENT_DELIVERY_TIMEOUT_SECONDS,
                ):
                    self._clear_active_event_metric(check_name, key, clear_strategy)
                    self.entity_cache[key] = EntityCacheEntry()
                    self._clear_dcgm_unresponsive_state(check_name)
                    log.info(f"Updated cache for key {key} with value {self.entity_cache[key]} after successful send")
            except Exception as e:
                log.error(f"Exception while sending DCGM responsive events: {e}")
                raise

    def health_event_occurred(
        self,
        health_details: dict[str, dcgmtypes.HealthDetails],
        gpu_ids: list[int],
        switch_ids: list[int] | None = None,
        gpu_identities: dict[int, dcgmtypes.GpuIdentity] | None = None,
    ) -> None:
        """Publish the transitions one DCGM poll shows against the last published state.

        The watcher delivers health snapshots one at a time, in poll order, and
        a publish can block for up to the retry window during a platform
        connector outage in direct mode. Deciding, publishing and committing the
        cache happen under the processor's event lock, shared with the critical
        events, so a critical event waits for a publish in progress instead of
        racing its cache update, and a fault seen by several polls during an
        outage is published once while a recovery seen afterwards is not lost
        to a stale cache. The GPU UUID and PCI address come from DCGM, so they
        describe the GPUs of the current boot. Only when DCGM cannot report
        GPU identities do they come from the GPU metadata file. The metadata
        file is checked once per poll, so every lookup of the poll reads the
        same copy. A recovery names the entities that its fault was published
        with, also when the identities changed since.
        """
        with self._event_lock, self._metadata_reader.pinned():
            self._gpu_identities = gpu_identities
            self._publish_health_snapshot(health_details, gpu_ids, switch_ids)

    def _publish_health_snapshot(
        self,
        health_details: dict[str, dcgmtypes.HealthDetails],
        gpu_ids: list[int],
        switch_ids: list[int] | None = None,
    ) -> None:
        with metrics.dcgm_health_events_publish_time_to_grpc_channel.labels(
            "dcgm_health_events_to_grpc_channel"
        ).time():
            log.debug("received callback for health event")
            timestamp = Timestamp()
            timestamp.GetCurrentTime()

            # First, check if we need to clear any previous connectivity failure events
            self.clear_dcgm_connectivity_failure(timestamp)
            # A completed health check proves DCGM answered, so retire any
            # unresponsive event a previous watchdog firing left active.
            self.clear_dcgm_unresponsive(timestamp)

            health_events = []
            # Collect pending cache and metric updates to apply only after successful send
            pending_cache_updates: dict[str, EntityCacheEntry] = {}
            pending_metric_updates: list[tuple[str, int, str, int]] = []  # (event_type, gpu_id, code, value)
            # (event_type, switch_id, code, value)
            pending_switch_metric_updates: list[tuple[str, int, str, int]] = []

            inventory, held_recoveries = self._inventory_recoveries(health_details, gpu_ids)
            # The watch and GPU index of each held recovery that goes out in this poll.
            recovered_slots = {(held.watch, _named_gpu_index(held.entities)) for held in held_recoveries}

            for watch_name, details in health_details.items():
                check_name = self._convert_dcgm_watch_name_to_check_name(watch_name)
                # Observe-only checks are forced to STORE_ONLY; all others use the
                # process-wide strategy. Applied to both the unhealthy and the
                # clearing event so fault-quarantine sees a consistent strategy.
                effective_strategy = self._effective_strategy(check_name)
                message = (
                    f"GPU {self._get_dcgm_watch(watch_name)} watch reported no errors"
                    if details.status == dcgmtypes.HealthStatus.PASS
                    else ""
                )

                error_code = ""
                log.debug(f"length of entity_failures are {len(details.entity_failures)}")
                for gpu_id in gpu_ids:
                    if details.evaluated_gpu_ids is not None and gpu_id not in details.evaluated_gpu_ids:
                        continue
                    if details.entity_failures.get(gpu_id):
                        for failure_details in details.entity_failures[gpu_id]:
                            message = failure_details.message
                            error_code = [f"{failure_details.code}"]
                            entities_impacted = []
                            entity = platformconnector_pb2.Entity(
                                entityType=self._component_class, entityValue=str(gpu_id)
                            )
                            entities_impacted.append(entity)

                            pci_address = self._gpu_pci_address(gpu_id)
                            if pci_address:
                                entities_impacted.append(
                                    platformconnector_pb2.Entity(entityType="PCI", entityValue=pci_address)
                                )

                            gpu_uuid = self._gpu_uuid(gpu_id)
                            if gpu_uuid:
                                entities_impacted.append(
                                    platformconnector_pb2.Entity(entityType="GPU_UUID", entityValue=gpu_uuid)
                                )

                            entities_impacted_supports_component_reset = pci_address and gpu_uuid

                            recommended_action = self.get_recommended_action_from_dcgm_error_map(failure_details.code)
                            isHealthy = False
                            isFatal = recommended_action != platformconnector_pb2.NONE
                            key = self._build_cache_key(check_name, entity.entityType, entity.entityValue)
                            identity = _entity_identity(entities_impacted)

                            entry = pending_cache_updates.get(key, self.entity_cache.get(key))
                            active = entry is not None and failure_details.code in entry.active_errors
                            published = entry.error_entities.get(failure_details.code, []) if active else []
                            # An active fault is published again when another GPU is now at this index, so
                            # remediation acts on the GPU that is there. It is also published again before a
                            # held recovery for this index goes out, when no event published for it names
                            # every entity known now: the recovery names every entity of a fault published
                            # before the GPU's PCI address or UUID was known, so it would clear that fault.
                            # The events published before stay active until the fault clears, and then all
                            # of them recover.
                            same_gpu = any(_names_same_gpu(identity, before) for before in published)
                            if not active or (
                                published
                                and (
                                    not same_gpu
                                    or (
                                        (watch_name, gpu_id) in recovered_slots
                                        and not any(_names_every_entity(before, identity) for before in published)
                                    )
                                )
                            ):
                                existing_errors = set(entry.active_errors) if entry else set()
                                existing_errors.add(failure_details.code)
                                error_entities = dict(entry.error_entities) if entry else {}
                                error_entities[failure_details.code] = [*published, identity]
                                pending_cache_updates[key] = EntityCacheEntry(
                                    active_errors=existing_errors, error_entities=error_entities
                                )

                                # The COMPONENT_RESET recommended action requires that the GPU_UUID is present on the
                                # unhealthy HealthEvent. Sending an event with COMPONENT_RESET that is missing the GPU_UUID
                                # impacted entity will result in a failed partial drain in node-drainer (as well as a
                                # failed remediation in fault-remediation). As a result, we are checking that the GPU_UUID
                                # is known, from DCGM or the GPU metadata file, and are falling back to the RESTART_VM
                                # action if it is not present on the event.

                                # A healthy event clears a fault in fault-quarantine when it names every entity of
                                # the fault. To keep the entities of healthy and unhealthy events the
                                # same, we only send unhealthy HealthEvents for COMPONENT_RESET which include the GPU
                                # index, PCI, and GPU_UUID, and the healthy event names the same entities.
                                # A fault of the same GPU published again keeps RESTART_VM when it was published
                                # without them.
                                if recommended_action == platformconnector_pb2.COMPONENT_RESET and (
                                    not entities_impacted_supports_component_reset
                                    or (same_gpu and not all(_names_pci_and_uuid(before) for before in published))
                                ):
                                    log.info(
                                        f"Overriding action from COMPONENT_RESET to RESTART_VM for {self._node_name}"
                                    )
                                    recommended_action = platformconnector_pb2.RESTART_VM

                                event_metadata = dict(FORCE_PUBLISH_METADATA)
                                chassis_serial = self._metadata_reader.get_chassis_serial()
                                if chassis_serial:
                                    event_metadata["chassis_serial"] = chassis_serial

                                health_events.append(
                                    platformconnector_pb2.HealthEvent(
                                        version=self._version,
                                        agent=self._agent,
                                        componentClass=self._component_class,
                                        checkName=check_name,
                                        generatedTimestamp=timestamp,
                                        isFatal=isFatal,
                                        isHealthy=isHealthy,
                                        errorCode=error_code,
                                        entitiesImpacted=entities_impacted,
                                        message=message,
                                        recommendedAction=recommended_action,
                                        nodeName=self._node_name,
                                        metadata=event_metadata,
                                        processingStrategy=effective_strategy,
                                    )
                                )
                                pending_metric_updates.append((check_name, gpu_id, failure_details.code, 1))

                        entry = self.entity_cache.get(key)
                        if details.is_complete and entry is not None:
                            current_errors = {failure.code for failure in details.entity_failures[gpu_id]}
                            recovered_errors = entry.active_errors - current_errors
                            if recovered_errors:
                                still_published = pending_cache_updates.get(key, entry).error_entities
                                pending_cache_updates[key] = EntityCacheEntry(
                                    active_errors=current_errors,
                                    error_entities={
                                        code: identities
                                        for code, identities in still_published.items()
                                        if code in current_errors
                                    },
                                )
                                event_metadata = {}
                                chassis_serial = self._metadata_reader.get_chassis_serial()
                                if chassis_serial:
                                    event_metadata["chassis_serial"] = chassis_serial

                                for recovered_code in sorted(recovered_errors):
                                    for recovered_identity in entry.error_entities.get(recovered_code) or [identity]:
                                        health_events.append(
                                            platformconnector_pb2.HealthEvent(
                                                version=self._version,
                                                agent=self._agent,
                                                componentClass=self._component_class,
                                                checkName=check_name,
                                                generatedTimestamp=timestamp,
                                                isHealthy=True,
                                                errorCode=[recovered_code],
                                                entitiesImpacted=_entities(recovered_identity),
                                                message=(
                                                    f"GPU {self._get_dcgm_watch(watch_name)} watch no longer reports "
                                                    f"{recovered_code}"
                                                ),
                                                recommendedAction=platformconnector_pb2.NONE,
                                                nodeName=self._node_name,
                                                metadata=event_metadata,
                                                processingStrategy=effective_strategy,
                                            )
                                        )
                                    pending_metric_updates.append((check_name, gpu_id, recovered_code, 0))
                    elif details.is_complete:

                        entity = platformconnector_pb2.Entity(entityType=self._component_class, entityValue=str(gpu_id))
                        entities_impacted = []
                        entities_impacted.append(entity)

                        pci_address = self._gpu_pci_address(gpu_id)
                        if pci_address:
                            entities_impacted.append(
                                platformconnector_pb2.Entity(entityType="PCI", entityValue=pci_address)
                            )

                        gpu_uuid = self._gpu_uuid(gpu_id)
                        if gpu_uuid:
                            entities_impacted.append(
                                platformconnector_pb2.Entity(entityType="GPU_UUID", entityValue=gpu_uuid)
                            )

                        key = self._build_cache_key(check_name, entity.entityType, entity.entityValue)
                        entry = self.entity_cache.get(key)

                        if entry is None or not entry.is_healthy:
                            had_errors = entry is not None and not entry.is_healthy
                            pending_cache_updates[key] = EntityCacheEntry()

                            event_metadata = {}
                            chassis_serial = self._metadata_reader.get_chassis_serial()
                            if chassis_serial:
                                event_metadata["chassis_serial"] = chassis_serial

                            # One recovery for each GPU the active faults were published for.
                            recovered_identities = (entry.published_identities() if entry else []) or [
                                _entity_identity(entities_impacted)
                            ]
                            for recovered_identity in recovered_identities:
                                health_events.append(
                                    platformconnector_pb2.HealthEvent(
                                        version=self._version,
                                        agent=self._agent,
                                        componentClass=self._component_class,
                                        checkName=check_name,
                                        generatedTimestamp=timestamp,
                                        isFatal=False,
                                        isHealthy=True,
                                        errorCode=[],
                                        entitiesImpacted=_entities(recovered_identity),
                                        message=f"GPU {self._get_dcgm_watch(watch_name)} watch reported no errors",
                                        recommendedAction=platformconnector_pb2.NONE,
                                        nodeName=self._node_name,
                                        metadata=event_metadata,
                                        processingStrategy=effective_strategy,
                                    )
                                )
                            if had_errors:
                                # entry is the pre-reset state, so active_errors still
                                # names every code that needs clearing.
                                for code in sorted(entry.active_errors):
                                    pending_metric_updates.append((check_name, gpu_id, code, 0))

                if watch_name in GPU_ONLY_FIELD_HEALTH_WATCHES:
                    continue

                switch_failures = {
                    entity_key[1]: failure
                    for entity_key, failure in details.entity_failures.items()
                    if isinstance(entity_key, tuple) and entity_key[0] == dcgm_fields.DCGM_FE_SWITCH
                }
                switch_cache_prefix = f"{check_name}|NVSWITCH|"
                switch_strategy = self._nvswitch_strategy(check_name)
                active_switches = {
                    int(key.removeprefix(switch_cache_prefix))
                    for key, entry in self.entity_cache.items()
                    if key.startswith(switch_cache_prefix) and not entry.is_healthy
                }
                for switch_id in sorted(set(switch_ids or []) | set(switch_failures) | active_switches):
                    entity = platformconnector_pb2.Entity(entityType="NVSWITCH", entityValue=str(switch_id))
                    key = self._build_cache_key(check_name, entity.entityType, entity.entityValue)

                    if switch_id in switch_failures:
                        for failure_details in switch_failures[switch_id]:
                            entry = pending_cache_updates.get(key, self.entity_cache.get(key))
                            if entry is not None and failure_details.code in entry.active_errors:
                                continue

                            existing_errors = set(entry.active_errors) if entry else set()
                            existing_errors.add(failure_details.code)
                            pending_cache_updates[key] = EntityCacheEntry(active_errors=existing_errors)
                            recommended_action = self.get_recommended_action_from_dcgm_error_map(failure_details.code)
                            health_events.append(
                                platformconnector_pb2.HealthEvent(
                                    version=self._version,
                                    agent=self._agent,
                                    componentClass="NVSWITCH",
                                    checkName=check_name,
                                    generatedTimestamp=timestamp,
                                    isFatal=recommended_action != platformconnector_pb2.NONE,
                                    errorCode=[failure_details.code],
                                    entitiesImpacted=[entity],
                                    message=failure_details.message,
                                    recommendedAction=recommended_action,
                                    nodeName=self._node_name,
                                    metadata=dict(FORCE_PUBLISH_METADATA),
                                    processingStrategy=switch_strategy,
                                )
                            )
                            pending_switch_metric_updates.append((check_name, switch_id, failure_details.code, 1))

                        entry = self.entity_cache.get(key)
                        if details.is_complete and entry is not None:
                            current_errors = {failure.code for failure in switch_failures[switch_id]}
                            recovered_errors = entry.active_errors - current_errors
                            if recovered_errors:
                                pending_cache_updates[key] = EntityCacheEntry(active_errors=current_errors)
                                for recovered_code in sorted(recovered_errors):
                                    health_events.append(
                                        platformconnector_pb2.HealthEvent(
                                            version=self._version,
                                            agent=self._agent,
                                            componentClass="NVSWITCH",
                                            checkName=check_name,
                                            generatedTimestamp=timestamp,
                                            isHealthy=True,
                                            errorCode=[recovered_code],
                                            entitiesImpacted=[entity],
                                            message=(
                                                f"NVSWITCH {self._get_dcgm_watch(watch_name)} watch no longer reports "
                                                f"{recovered_code}"
                                            ),
                                            nodeName=self._node_name,
                                            processingStrategy=switch_strategy,
                                        )
                                    )
                                    pending_switch_metric_updates.append((check_name, switch_id, recovered_code, 0))

                        continue

                    if not details.is_complete:
                        continue

                    entry = self.entity_cache.get(key)
                    if entry is not None and entry.is_healthy:
                        continue

                    if entry is not None:
                        # entry is the pre-reset state, so active_errors still names every
                        # code that needs clearing. Zeroing one assumed code would leave
                        # the others reading 1 for the process lifetime.
                        for code in sorted(entry.active_errors):
                            pending_switch_metric_updates.append((check_name, switch_id, code, 0))

                    pending_cache_updates[key] = EntityCacheEntry()
                    health_events.append(
                        platformconnector_pb2.HealthEvent(
                            version=self._version,
                            agent=self._agent,
                            componentClass="NVSWITCH",
                            checkName=check_name,
                            generatedTimestamp=timestamp,
                            isHealthy=True,
                            entitiesImpacted=[entity],
                            message=f"NVSWITCH {self._get_dcgm_watch(watch_name)} watch reported no errors",
                            nodeName=self._node_name,
                            processingStrategy=switch_strategy,
                        )
                    )
            health_events.extend(self._held_recovery_events(held_recoveries, timestamp))

            # Consumers process events individually. Publish replacement faults before
            # recoveries, including when they belong to different entities or watches.
            health_events.sort(key=lambda event: event.isHealthy)
            log.debug(f"dcgm health event is {health_events}")
            if len(health_events):
                try:
                    if self.send_health_event_with_retries(health_events):
                        self._store_inventory(inventory)
                        # Only update cache and metrics after successful send
                        for key, state in pending_cache_updates.items():
                            self.entity_cache[key] = state
                            log.info(
                                f"Updated cache for key {key} with value {self.entity_cache[key]} after successful send"
                            )
                        for event_type, gpu_id, error_code, value in pending_metric_updates:
                            metrics.dcgm_health_active_events.labels(
                                event_type=event_type,
                                gpu_id=gpu_id,
                                error_code=error_code,
                                is_fatal=self._is_fatal_label(error_code),
                                processing_strategy=platformconnector_pb2.ProcessingStrategy.Name(
                                    self._effective_strategy(event_type)
                                ),
                            ).set(value)
                        for event_type, switch_id, error_code, value in pending_switch_metric_updates:
                            metrics.dcgm_health_active_switch_events.labels(
                                event_type=event_type, switch_id=switch_id, error_code=error_code
                            ).set(value)
                except Exception as e:
                    log.error(f"Exception while sending health events: {e}")
            else:
                self._store_inventory(inventory)

    def _gpu_uuid(self, gpu_id: int) -> str | None:
        """The UUID of the GPU from DCGM, or from the GPU metadata file when DCGM cannot report GPU identities."""
        if self._gpu_identities is None:
            return self._metadata_reader.get_gpu_uuid(gpu_id)
        identity = self._gpu_identities.get(gpu_id)
        return identity.uuid if identity and identity.uuid else None

    def _gpu_pci_address(self, gpu_id: int) -> str | None:
        """The PCI address of the GPU from DCGM, or from the GPU metadata file when DCGM cannot report it."""
        if self._gpu_identities is None:
            return self._metadata_reader.get_pci_address(gpu_id)
        identity = self._gpu_identities.get(gpu_id)
        return identity.pci if identity and identity.pci else None

    def _current_gpus(self, gpu_ids: list[int]) -> dict[str, device_inventory.GpuRecord] | None:
        """The GPUs of the current boot from DCGM, keyed by UUID.

        None when DCGM cannot report GPU identities, or lacks the UUID or PCI
        address of a GPU. The GPU metadata file is not used here: after a reboot
        it can still name the GPUs of the previous boot until metadata-collector
        writes it again.
        """
        if self._gpu_identities is None:
            return None
        current: dict[str, device_inventory.GpuRecord] = {}
        for gpu_id in gpu_ids:
            uuid = self._gpu_uuid(gpu_id)
            pci = self._gpu_pci_address(gpu_id)
            if not uuid or not pci:
                return None
            current[uuid] = device_inventory.GpuRecord(uuid=uuid, index=str(gpu_id), pci=pci)
        return current

    def _inventory_recoveries(
        self,
        health_details: dict[str, dcgmtypes.HealthDetails],
        gpu_ids: list[int],
    ) -> tuple[_InventoryUpdate | None, list[device_inventory.HeldRecovery]]:
        """The held recoveries for GPUs that moved or were replaced since the stored inventory, to send in this poll.

        Also returns the inventory and held recoveries to store after the events are
        sent, or None when there is nothing to store on this poll. The events
        name the entities that the monitor reported for the old GPU, for every
        check, because the monitor does not know which checks have a stored
        fault. A recovery for a check goes out only in a poll where that check
        reports the GPU that is now there, after the current state of every
        GPU, so a GPU that is still faulty keeps the node quarantined while its
        old fault clears. It also waits while it could clear a fault of a GPU now
        at the index it names that the poll skips. Until then the recovery is
        held, and it is stored with the inventory so that a restart does not lose it.
        """
        new_held: list[device_inventory.HeldRecovery] = []
        inventory = self._stored_inventory
        compared = False
        if self._inventory_pending and gpu_ids:
            compared_inventory = self._compare_inventory(health_details, gpu_ids, new_held)
            if compared_inventory is not None:
                inventory, compared = compared_inventory, True

        candidates = list(dict.fromkeys(self._held_recoveries + new_held))
        if not candidates and not compared:
            return None, []

        still_held: list[device_inventory.HeldRecovery] = []
        released: list[device_inventory.HeldRecovery] = []
        # A held recovery waits for the GPU by UUID, because its index can change across a reboot.
        current = self._current_gpus(gpu_ids) or {}
        for held in candidates:
            details = health_details.get(held.watch)
            # A GPU that now has exactly the held entities, such as the old GPU put back in its
            # slot, decides instead of the waited-for GPU: the recovery would name its current fault.
            holder = next((r for r in current.values() if r.entities() == held.entities), None)
            record = holder or current.get(held.gpu_uuid)
            gpu = int(record.index) if record else None
            reported = (
                details is not None
                and gpu is not None
                and details.is_complete
                and (details.evaluated_gpu_ids is None or gpu in details.evaluated_gpu_ids)
            )
            if not reported:
                still_held.append(held)
                continue
            if holder is not None and details.entity_failures.get(gpu):
                # The fault of these entities is the current one, which this poll reports. The
                # GPU's own recovery clears it later.
                log.info(
                    "GPU %s has the entities %s and still fails %s; dropping the held recovery",
                    gpu,
                    held.entities,
                    held.watch,
                )
                continue
            if self._clears_unprotected_fault(held, details, current):
                still_held.append(held)
                continue
            released.append(held)
        if not compared and len(still_held) == len(self._held_recoveries):
            return None, released
        return _InventoryUpdate(inventory=inventory or {}, held=still_held, compared=compared), released

    def _clears_unprotected_fault(
        self,
        held: device_inventory.HeldRecovery,
        details: dcgmtypes.HealthDetails,
        current: dict[str, device_inventory.GpuRecord],
    ) -> bool:
        """True when the held recovery could clear a fault of the GPU now at the index it names.

        The recovery clears any fault published with only entities it names, such as a fault published by
        GPU index before the GPU's PCI address and UUID were known. When this poll reports the GPU at that
        index, the same send publishes its fault with every entity of the GPU before the recovery, or sends
        its own recovery. When the poll skips that GPU, the recovery waits until this monitor has published
        the GPU's state for the check: healthy, or a fault that names every entity of the GPU. The fault
        cache starts empty on restart, so after a restart the recovery waits for a poll that reports the GPU.
        Nothing is held for an index that no GPU has now.
        """
        index = _named_gpu_index(held.entities)
        record = next((r for r in current.values() if r.index == str(index)), None)
        if record is None or details.evaluated_gpu_ids is None or index in details.evaluated_gpu_ids:
            return False
        check_name = self._convert_dcgm_watch_name_to_check_name(held.watch)
        entry = self.entity_cache.get(self._build_cache_key(check_name, self._component_class, record.index))
        unprotected = entry is None or any(
            any(set(identity) <= set(held.entities) for identity in published)
            and not any(_names_every_entity(identity, record.entities()) for identity in published)
            for published in (entry.error_entities.get(code, []) for code in entry.active_errors)
        )
        if unprotected:
            log.info(
                "Holding the %s recovery for %s: it could clear a fault of GPU %s, which this poll skips",
                held.watch,
                held.entities,
                index,
            )
        return unprotected

    def _held_recovery_events(
        self, released: list[device_inventory.HeldRecovery], timestamp: Timestamp
    ) -> list[platformconnector_pb2.HealthEvent]:
        """The healthy events for the held recoveries that go out in this poll, named with their stored entities."""
        if not released:
            return []
        event_metadata = {}
        chassis_serial = self._metadata_reader.get_chassis_serial()
        if chassis_serial:
            event_metadata["chassis_serial"] = chassis_serial
        events = []
        for held in released:
            check_name = self._convert_dcgm_watch_name_to_check_name(held.watch)
            events.append(
                platformconnector_pb2.HealthEvent(
                    version=self._version,
                    agent=self._agent,
                    componentClass=self._component_class,
                    checkName=check_name,
                    generatedTimestamp=timestamp,
                    isFatal=False,
                    isHealthy=True,
                    errorCode=[],
                    entitiesImpacted=_entities(held.entities),
                    message=f"GPU moved or was replaced; {self._get_dcgm_watch(held.watch)} watch fault cleared",
                    recommendedAction=platformconnector_pb2.NONE,
                    nodeName=self._node_name,
                    metadata=event_metadata,
                    processingStrategy=self._effective_strategy(check_name),
                )
            )
        return events

    def _compare_inventory(
        self,
        health_details: dict[str, dcgmtypes.HealthDetails],
        gpu_ids: list[int],
        new_held: list[device_inventory.HeldRecovery],
    ) -> dict[str, device_inventory.GpuRecord] | None:
        """Compare the stored inventory with the GPUs seen now, once DCGM reports their identities.

        Returns the inventory to store, and adds a held recovery for every check
        of every GPU that moved or was replaced, or returns None to compare on a
        later poll.
        """
        current = self._current_gpus(gpu_ids)
        if current is None:
            log.warning("DCGM did not report the UUID and PCI address of every GPU; comparing the GPU inventory later")
            return None
        if self._stored_inventory is None:
            # Without a stored inventory, a GPU replaced before this start cannot be detected.
            return current

        comparison = device_inventory.compare(self._stored_inventory, current)
        # A field-based check reports only once it has a sample, so it can be absent from this
        # poll while it still holds a fault of the old GPU.
        watches = sorted(set(health_details) | self._enabled_field_watches)
        for recovery in comparison.recoveries:
            log.info("GPU %s moved or was replaced; sending healthy events for its old entities", recovery.entities)
            new_held.extend(
                device_inventory.HeldRecovery(watch=watch, gpu_uuid=recovery.gpu_uuid, entities=recovery.entities)
                for watch in watches
            )
        return comparison.inventory

    def _store_inventory(self, update: "_InventoryUpdate | None") -> None:
        """Store the inventory and held recoveries after their events were sent.

        A failed write leaves the comparison and the held recoveries as they were.
        """
        if update is None:
            return
        if device_inventory.save(self._inventory_path, update.inventory, update.held):
            self._stored_inventory = update.inventory
            self._held_recoveries = update.held
            if update.compared:
                self._inventory_pending = False

    def get_recommended_action_from_dcgm_error_map(self, error_code):
        if error_code in self.dcgm_errors_info_dict:
            recommended_action = self.dcgm_errors_info_dict[error_code]
            if recommended_action in platformconnector_pb2.RecommendedAction.keys():
                return platformconnector_pb2.RecommendedAction.Value(recommended_action)

        return platformconnector_pb2.RecommendedAction.CONTACT_SUPPORT

    def _is_platform_connector_socket_present(self) -> bool:
        # platform-connector removes the socket file on shutdown and on
        # startup before binding, so file-presence is a faithful proxy
        # for "PC is up" on this node.
        return os.path.exists(self._socket_path)

    def _token_metadata(self) -> list[tuple[str, str]] | None:
        """Bearer-token call metadata from the projected token file, or None.

        The kubelet rewrites the projected token file periodically, so the file
        is re-read on every call rather than cached. When a token path is
        configured but unreadable, the error propagates: a publisher configured
        to present a token must not fall back to publishing without one.
        """
        if not self._token_path:
            return None
        try:
            token = direct_publisher_mod.read_bearer_token(self._token_path, "platform-connector token file")
        except OSError as e:
            log.error("Failed to read platform-connector token from %s: %s", self._token_path, e)
            raise
        except ValueError:
            log.error("Platform-connector token file %s is empty", self._token_path)
            raise
        return [("authorization", "Bearer " + token)]

    def send_health_event_with_retries(
        self,
        health_events: list[platformconnector_pb2.HealthEvent],
        delivery_timeout_seconds: float | None = None,
    ) -> bool:
        """Send health events to the platform connector with retries.

        If the platform-connector Unix socket is absent at send time the send
        is skipped immediately (no gRPC call, no buffering, no cache mutation)
        and `False` is returned. The caller's cache must be left untouched so
        the next poll re-emits with a fresh `generatedTimestamp`.

        On the socket path every gRPC call is bounded by
        ``GRPC_CALL_TIMEOUT_SECONDS`` so a stalled connector cannot block a
        worker indefinitely. When
        ``delivery_timeout_seconds`` is set (critical pre-cleanup paths), the
        overall retry budget is also capped; ordinary health events keep the
        existing MAX_RETRIES backoff without an overall deadline.

        When a token path is configured, every attempt re-reads the projected
        token file and attaches it as bearer metadata; a failed token read
        raises out of this method instead of publishing without the token.

        Only ``RETRYABLE_STATUS_CODES`` are retried. Any other gRPC status is a
        deterministic rejection, so the loop stops on the first one and reports
        the failure immediately.

        In direct mode (HEALTH_PUBLISH_TARGET set) the direct publisher sends
        the batch, one batch at a time across all threads, and this method
        waits for its outcome: True once the server has stored it, False when
        it was rejected, dropped, or (with ``delivery_timeout_seconds``) not
        delivered in time, in which case the batch is withdrawn (an attempt
        the server had already stored is a duplicate it tolerates). Retries,
        the retry window and the stable idempotency key are the publisher's
        job. The socket-presence gate only governs the socket path.

        Returns:
            True on success. False if the socket was missing, a non-retryable
            status came back, or all retries were exhausted. Callers must update
            their cache only on True.
        """
        if self._direct_publisher is not None:
            return self._direct_publisher.publish(health_events, timeout=delivery_timeout_seconds)

        if not self._is_platform_connector_socket_present():
            metrics.health_events_insertion_skipped_pc_unavailable.inc()
            log.warning(
                "Platform-connector socket %s is missing; skipping send.",
                self._socket_path,
            )
            return False

        deadline = monotonic() + delivery_timeout_seconds if delivery_timeout_seconds is not None else None
        delay = INITIAL_DELAY
        attempts = 0
        timed_out = False
        non_retryable_code: grpc.StatusCode | None = None
        for attempt in range(MAX_RETRIES):
            remaining = deadline - monotonic() if deadline is not None else None
            if remaining is not None and remaining <= 0:
                timed_out = True
                break

            attempts = attempt + 1

            # Re-check between retries so a connector that disappears
            # mid-flight short-circuits instead of burning the budget.
            if attempt > 0 and not self._is_platform_connector_socket_present():
                metrics.health_events_insertion_skipped_pc_unavailable.inc()
                log.warning(
                    "Platform-connector socket %s disappeared mid-retry; aborting send.",
                    self._socket_path,
                )
                return False

            with grpc.insecure_channel(f"unix://{self._socket_path}") as chan:
                stub = platformconnector_pb2_grpc.PlatformConnectorStub(chan)
                try:
                    request = platformconnector_pb2.HealthEvents(events=health_events, version=1)
                    rpc_timeout = GRPC_CALL_TIMEOUT_SECONDS
                    if remaining is not None:
                        rpc_timeout = min(GRPC_CALL_TIMEOUT_SECONDS, remaining)
                    stub.HealthEventOccurredV1(request, timeout=rpc_timeout, metadata=self._token_metadata())
                    metrics.health_events_insertion_to_uds_succeed.inc()
                    return True
                except grpc.RpcError as e:
                    log.error(f"Failed to send health event {health_events} to UDS: {e}")
                    code = direct_publisher_mod.rpc_status_code(e)
                    if code is not None and code not in RETRYABLE_STATUS_CODES:
                        # The same request will earn the same status next time,
                        # so stop here instead of spending the backoff budget.
                        non_retryable_code = code
                        log.error(
                            "Platform-connector returned non-retryable status %s; "
                            "abandoning the remaining %d attempt(s).",
                            code.name,
                            MAX_RETRIES - attempts,
                        )
                        break
                    if attempt == MAX_RETRIES - 1:
                        break
                    sleep_seconds = delay
                    if deadline is not None:
                        remaining = deadline - monotonic()
                        if remaining <= 0:
                            timed_out = True
                            break
                        sleep_seconds = min(sleep_seconds, remaining)
                    sleep(sleep_seconds)
                    delay *= 1.5
        metrics.health_events_insertion_to_uds_error.inc()
        if non_retryable_code is not None:
            reason = f"non-retryable status {non_retryable_code.name} on attempt {attempts}"
        elif timed_out:
            reason = (
                f"delivery budget exhausted after {attempts} attempt(s) "
                f"(delivery_timeout_seconds={delivery_timeout_seconds})"
            )
        else:
            reason = f"retry limit exhausted after {attempts} attempt(s)"
        log.warning(
            "Failed to send health event: %s. Events will be retried on next health check cycle.",
            reason,
        )
        return False

    @_serialized_critical_event
    def dcgm_connectivity_failed(self) -> bool:
        """Handle a DCGM connectivity failure.

        Returns whether the event is already active or was delivered within the
        bounded critical-event budget. DCGMWatcher uses this synchronously before
        cleanup because cleanup itself can hang on an unresponsive DCGM probe.
        """
        self._consecutive_connectivity_failures += 1
        self._consecutive_connectivity_successes = 0
        self._note_connectivity_failure(time.time())
        metrics.dcgm_connectivity_consecutive_observations.labels(result="failure").set(
            self._consecutive_connectivity_failures
        )
        metrics.dcgm_connectivity_consecutive_observations.labels(result="success").set(0)

        if self._consecutive_connectivity_failures < self._connectivity_failure_threshold:
            log.warning(
                "DCGM connectivity failure observed %d/%d consecutive cycles; suppressing health event",
                self._consecutive_connectivity_failures,
                self._connectivity_failure_threshold,
            )
            return True

        with metrics.dcgm_health_events_publish_time_to_grpc_channel.labels(
            "dcgm_connectivity_failure_to_grpc_channel"
        ).time():
            log.error("DCGM connectivity failure threshold reached")
            timestamp = Timestamp()
            timestamp.GetCurrentTime()
            health_events = []
            check_name = "GpuDcgmConnectivityFailure"
            key = self._build_cache_key(check_name, "DCGM", "ALL")
            entry = self.entity_cache.get(key)

            # Once the debounce threshold is met, persistent node-local
            # unreachability may indicate a stuck driver. Escalate the action
            # separately once the operator's escalation threshold is hit.
            escalate = (
                self._connectivity_failure_escalation_threshold > 0
                and self._consecutive_connectivity_failures >= self._connectivity_failure_escalation_threshold
            )
            # Remediation ignores a STORE_ONLY escalation, so it does not stand in for
            # an actionable one.
            newly_escalated = escalate and (
                self._connectivity_escalation_strategy is None
                or (
                    self._connectivity_escalation_strategy == platformconnector_pb2.STORE_ONLY
                    and self._processing_strategy != platformconnector_pb2.STORE_ONLY
                )
            )
            upgrades_observe_only = (
                self._dcgm_state_strategies.get(check_name) == platformconnector_pb2.STORE_ONLY
                and self._processing_strategy != platformconnector_pb2.STORE_ONLY
            )

            if entry is None or entry.is_healthy or newly_escalated or upgrades_observe_only:
                message = "Failed to connect to DCGM for health check"
                recommended_action = platformconnector_pb2.CONTACT_SUPPORT
                if escalate:
                    message = (
                        "Failed to connect to DCGM for health check on "
                        f"{self._consecutive_connectivity_failures} consecutive cycles"
                    )
                    recommended_action = platformconnector_pb2.RESTART_BM

                event_metadata = dict(FORCE_PUBLISH_METADATA)
                chassis_serial = self._metadata_reader.get_chassis_serial()
                if chassis_serial:
                    event_metadata["chassis_serial"] = chassis_serial

                health_event = platformconnector_pb2.HealthEvent(
                    version=self._version,
                    agent=self._agent,
                    componentClass=self._component_class,
                    checkName=check_name,
                    generatedTimestamp=timestamp,
                    isFatal=True,
                    isHealthy=False,
                    errorCode=["DCGM_CONNECTIVITY_ERROR"],
                    entitiesImpacted=[],
                    message=message,
                    recommendedAction=recommended_action,
                    nodeName=self._node_name,
                    metadata=event_metadata,
                    processingStrategy=self._processing_strategy,
                )
                health_events.append(health_event)

            if not health_events:
                return True

            log.error("Sending GpuDcgmConnectivityFailure health event")
            try:
                if self.send_health_event_with_retries(
                    health_events,
                    delivery_timeout_seconds=CRITICAL_EVENT_DELIVERY_TIMEOUT_SECONDS,
                ):
                    latched_errors = entry.active_errors if entry is not None else set()
                    error_strategies = dict(entry.error_strategies) if entry is not None else {}
                    # Recovery must reach the consumers that acted on the fault, so a
                    # STORE_ONLY escalation does not replace an actionable strategy.
                    recorded_strategy = self._processing_strategy
                    if (
                        self._processing_strategy == platformconnector_pb2.STORE_ONLY
                        and "DCGM_CONNECTIVITY_ERROR" in error_strategies
                    ):
                        recorded_strategy = error_strategies["DCGM_CONNECTIVITY_ERROR"]
                    error_strategies["DCGM_CONNECTIVITY_ERROR"] = recorded_strategy
                    self.entity_cache[key] = EntityCacheEntry(
                        active_errors=latched_errors | {"DCGM_CONNECTIVITY_ERROR"},
                        error_strategies=error_strategies,
                    )
                    if escalate:
                        # Kept with the fault, not with the window: a restarted process
                        # must not publish the escalation again until recovery is delivered.
                        self._connectivity_escalation_strategy = self._processing_strategy
                        self._dcgm_state_records.setdefault(check_name, {})["escalation_strategy"] = (
                            platformconnector_pb2.ProcessingStrategy.Name(self._processing_strategy)
                        )
                    # Persist every delivered connectivity fault, including
                    # when no probe-hang marker existed before this event.
                    self._persist_dcgm_unresponsive_state(
                        recorded_strategy,
                        check_name,
                        error_code="DCGM_CONNECTIVITY_ERROR",
                    )
                    log.info(f"Updated cache for key {key} with value {self.entity_cache[key]} after successful send")
                    metrics.dcgm_health_active_events.labels(
                        event_type=check_name,
                        gpu_id="",
                        error_code="DCGM_CONNECTIVITY_ERROR",
                        is_fatal="true",
                        processing_strategy=platformconnector_pb2.ProcessingStrategy.Name(recorded_strategy),
                    ).set(1)
                    return True
                return False
            except Exception as e:
                log.error(f"Exception while sending DCGM connectivity failure events: {e}")
                raise

    @_serialized_critical_event
    def dcgm_probe_unresponsive(
        self,
        operation: str,
        elapsed_seconds: float,
        dcgm_mode: str,
    ) -> bool:
        """Report a DCGM probe that stopped returning.

        An embedded (local-managed) hostengine hangs on-node, so the fault is
        local to this node even though it may still be DCGM userspace deadlock
        rather than a proven kernel-driver wedge. Classify that as
        GpuDcgmUnresponsive and recommend a reboot as the practical recovery.
        In remote modes the same symptom can be a service, DNS, or network
        outage; report it as a connectivity failure and leave the action at
        CONTACT_SUPPORT.

        Returns False when the event still needs publishing so the watchdog can
        retry: a hung poll loop has no later cycle to fall back on.
        """
        with metrics.dcgm_health_events_publish_time_to_grpc_channel.labels(
            "dcgm_probe_unresponsive_to_grpc_channel"
        ).time():
            local_managed = dcgm_mode == "local-managed"
            check_name = "GpuDcgmUnresponsive" if local_managed else "GpuDcgmConnectivityFailure"
            error_code = "DCGM_PROBE_HANG"
            recommended_action = (
                platformconnector_pb2.RESTART_BM if local_managed else platformconnector_pb2.CONTACT_SUPPORT
            )
            # Remote probe hangs use the same condition as ordinary connectivity
            # failures, but only the hang consults probeStoreOnly. Do not apply
            # this override to dcgm_connectivity_failed().
            processing_strategy = self._effective_strategy("GpuDcgmUnresponsive")

            timestamp = Timestamp()
            timestamp.GetCurrentTime()
            health_events = []
            # Remote probe hangs intentionally share GpuDcgmConnectivityFailure with
            # ordinary connectivity failures: both mean "DCGM is unreachable from
            # this node" and should collapse to one active condition. Embedded hangs
            # use a distinct check name so the node-local reboot signal is preserved.
            key = self._build_cache_key(check_name, "DCGM", "ALL")
            entry = self.entity_cache.get(key)
            if entry is not None and not entry.is_healthy:
                # Already recorded for this episode. DCGM is still unreachable, so keep
                # the window fresh: a stale one would drop the failure streak on restart.
                if not local_managed:
                    self._note_connectivity_failure(time.time() - elapsed_seconds)
                return True

            if not local_managed and self._connectivity_failure_window_seconds > 0:
                # A hung call has no later cycle to count, and liveness restarts the
                # process before a long deadline elapses, so debounce on how long DCGM
                # has been unreachable, persisted across restarts. False makes the
                # watchdog check again until the window is long enough.
                self._note_connectivity_failure(time.time() - elapsed_seconds)
                unreachable_for = time.time() - self._connectivity_failing_since
                if unreachable_for < self._connectivity_failure_window_seconds:
                    log.debug(
                        "DCGM unreachable for %.0fs of the %.0fs required; deferring the probe-hang event",
                        unreachable_for,
                        self._connectivity_failure_window_seconds,
                    )
                    return False

            log.error(
                f"DCGM probe {operation} unresponsive for {elapsed_seconds:.1f}s, "
                f"sending {check_name} health event (mode={dcgm_mode})"
            )
            event_metadata = {"probe_operation": operation, "dcgm_mode": dcgm_mode, **FORCE_PUBLISH_METADATA}
            chassis_serial = self._metadata_reader.get_chassis_serial()
            if chassis_serial:
                event_metadata["chassis_serial"] = chassis_serial

            if local_managed:
                message = (
                    f"DCGM probe {operation} did not return after {elapsed_seconds:.1f}s "
                    "in local-managed mode; DCGM on this node is unresponsive and a reboot "
                    "is the practical recovery"
                )
            else:
                message = (
                    f"DCGM probe {operation} did not return after {elapsed_seconds:.1f}s "
                    f"in {dcgm_mode} mode; investigate the DCGM endpoint, network, and local driver"
                )

            health_event = platformconnector_pb2.HealthEvent(
                version=self._version,
                agent=self._agent,
                componentClass=self._component_class,
                checkName=check_name,
                generatedTimestamp=timestamp,
                isFatal=True,
                isHealthy=False,
                errorCode=[error_code],
                entitiesImpacted=[],
                message=message,
                recommendedAction=recommended_action,
                nodeName=self._node_name,
                metadata=event_metadata,
                processingStrategy=processing_strategy,
            )
            health_events.append(health_event)

            try:
                if self.send_health_event_with_retries(
                    health_events,
                    delivery_timeout_seconds=CRITICAL_EVENT_DELIVERY_TIMEOUT_SECONDS,
                ):
                    self.entity_cache[key] = EntityCacheEntry(
                        active_errors={error_code},
                        error_strategies={error_code: processing_strategy},
                    )
                    self._persist_dcgm_unresponsive_state(processing_strategy, check_name)
                    log.info(f"Updated cache for key {key} with value {self.entity_cache[key]} after successful send")
                    metrics.dcgm_health_active_events.labels(
                        event_type=check_name,
                        gpu_id="",
                        error_code=error_code,
                        is_fatal="true",
                        processing_strategy=platformconnector_pb2.ProcessingStrategy.Name(processing_strategy),
                    ).set(1)
                    return True
                return False
            except Exception as e:
                log.error(f"Exception while sending DCGM unresponsive events: {e}")
                raise
