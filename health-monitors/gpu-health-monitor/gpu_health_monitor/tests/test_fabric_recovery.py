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

"""NVLink fabric health recoveries in progress get their own non-fatal error code."""

from dataclasses import dataclass
from pathlib import Path
from threading import Event
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import dcgm_errors
import dcgm_fields
import dcgm_structs
import pytest

from gpu_health_monitor.dcgm_watcher import dcgm
from gpu_health_monitor.platform_connector import platform_connector
from gpu_health_monitor.protos import health_event_pb2 as pb

NVLINK = "DCGM_HEALTH_WATCH_NVLINK"
CHECK = "GpuNvlinkWatch"
FIELD_VIOLATION = "DCGM_FR_FIELD_VIOLATION"
RECOVERY = dcgm.FABRIC_RECOVERY_ERROR_CODE
CODES = {FIELD_VIOLATION: "RESTART_VM", RECOVERY: "NONE"}


def fabric(mask: int, incident: str, gpu: int = 0) -> str:
    """One fabric health incident as DCGM 4.8 reports it, with the remediation text after the GPU id."""
    return (
        f"Detected {mask} Fabric Health: {incident} for GPU {gpu} Check DCGM and system logs for errors. "
        f"Reset GPU. Restart DCGM. Rerun diagnostics. {incident}"
    )


@dataclass(frozen=True)
class IncidentError:
    code: int
    msg: str


@dataclass(frozen=True)
class IncidentEntityInfo:
    entityId: int
    entityGroupId: int


@dataclass(frozen=True)
class Incident:
    system: int
    health: int
    error: IncidentError
    entityInfo: IncidentEntityInfo


def incident(
    message: str,
    code: str = FIELD_VIOLATION,
    system: int = dcgm_structs.DCGM_HEALTH_WATCH_NVLINK,
    gpu: int = 0,
) -> Incident:
    return Incident(
        system=system,
        health=dcgm_structs.DCGM_HEALTH_RESULT_FAIL,
        error=IncidentError(code=getattr(dcgm_errors, code), msg=message),
        entityInfo=IncidentEntityInfo(entityId=gpu, entityGroupId=dcgm_structs.DCGM_FE_GPU),
    )


def watcher(**config: Any) -> dcgm.DCGMWatcher:
    return dcgm.DCGMWatcher(
        config=dcgm.types.DCGMWatcherConfig(
            addr="localhost:5555", poll_interval_seconds=10, dcgm_k8s_service_enabled=False, **config
        ),
        callbacks=[],
    )


def poll(w: dcgm.DCGMWatcher, *incidents: Incident) -> dict[str, dcgm.types.HealthDetails]:
    """Run suppression, debounce and grouping in the real watcher."""
    group = MagicMock()
    group.health.Check.return_value = SimpleNamespace(
        overallHealth=dcgm_structs.DCGM_HEALTH_RESULT_FAIL, incidentCount=len(incidents), incidents=list(incidents)
    )
    health, connected = w._perform_health_check(group)
    assert connected
    return health


def codes(health: dict[str, dcgm.types.HealthDetails], watch: str = NVLINK) -> list[str]:
    return sorted(failure.code for failure in health[watch].entity_failures.get(0, []))


class Publisher:
    """The real event builder and cache, recording what it sends."""

    def __init__(self, tmp_path: Path) -> None:
        state = tmp_path / "state"
        state.write_text("test-boot-id")
        self.processor = platform_connector.PlatformConnectorEventProcessor(
            config=platform_connector.PlatformConnectorConfig(
                socket_path=str(tmp_path / "connector.sock"),
                node_name="node1",
                dcgm_errors_info_dict=dict(CODES),
                state_file_path=str(state),
                metadata_path=str(tmp_path / "metadata.json"),
                processing_strategy=pb.EXECUTE_REMEDIATION,
            ),
            exit=Event(),
        )
        self.processor._metadata_reader = MagicMock()
        self.processor._metadata_reader.get_pci_address.return_value = "0000:17:00.0"
        self.processor._metadata_reader.get_gpu_uuid.return_value = "GPU-test"
        self.processor._metadata_reader.get_chassis_serial.return_value = "CHASSIS-test"
        self.sent: list[pb.HealthEvent] = []

        def record(events: list[pb.HealthEvent], delivery_timeout_seconds: Any = None) -> bool:
            self.sent.extend(events)
            return True

        self.processor.send_health_event_with_retries = record  # type: ignore[method-assign]

    def publish(self, health: dict[str, dcgm.types.HealthDetails]) -> list[tuple[str, bool, bool, int]]:
        """(error code, isHealthy, isFatal, recommendedAction) of each NVLink event this poll sent.

        The event that reports the whole GPU healthy again carries no error code.
        """
        start = len(self.sent)
        self.processor.health_event_occurred({NVLINK: health[NVLINK]}, [0])
        return sorted(
            (event.errorCode[0] if event.errorCode else "", event.isHealthy, event.isFatal, event.recommendedAction)
            for event in self.sent[start:]
            if event.checkName == CHECK
        )


@pytest.fixture
def publisher(tmp_path: Path) -> Publisher:
    return Publisher(tmp_path)


@pytest.mark.parametrize(
    "message",
    [
        fabric(106, "Access Timeout Recovery"),
        fabric(4458, "Access Timeout Recovery"),
        fabric(106, "Route Recovery"),
        fabric(-5, "Route Recovery"),
    ],
)
def test_recovery_in_progress_is_published_non_fatal(publisher: Publisher, message: str) -> None:
    health = poll(watcher(), incident(message))
    assert codes(health) == [RECOVERY]
    assert health[NVLINK].entity_failures[0][0].message == message
    assert publisher.publish(health) == [(RECOVERY, False, False, pb.NONE)]


# What real DCGM defines; the shared mock only has the 128 fallback.
INCIDENT_CAPACITY = 1024


@pytest.mark.parametrize(
    ("count", "expected"),
    [
        (INCIDENT_CAPACITY - 1, (RECOVERY, False, False, pb.NONE)),
        # At capacity DCGM may have dropped a concurrent fault on the same GPU.
        (INCIDENT_CAPACITY, (FIELD_VIOLATION, False, True, pb.RESTART_VM)),
    ],
)
def test_recovery_is_reclassified_only_below_incident_capacity(
    publisher: Publisher, monkeypatch: pytest.MonkeyPatch, count: int, expected: tuple[str, bool, bool, int]
) -> None:
    monkeypatch.setattr(dcgm_structs, "DCGM_HEALTH_WATCH_MAX_INCIDENTS_V2", INCIDENT_CAPACITY, raising=False)
    health = poll(watcher(), *[incident(fabric(106, "Route Recovery"))] * count)
    assert health[NVLINK].is_complete == (expected[0] == RECOVERY)
    assert codes(health) == [expected[0]]
    assert publisher.publish(health) == [expected]


@pytest.mark.parametrize("fault", ["Route Unhealthy", "Bandwidth Degraded", "Incorrect Configuration"])
def test_fabric_fault_keeps_the_mapped_action(publisher: Publisher, fault: str) -> None:
    health = poll(watcher(), incident(fabric(5802, fault)))
    assert codes(health) == [FIELD_VIOLATION]
    assert publisher.publish(health) == [(FIELD_VIOLATION, False, True, pb.RESTART_VM)]


@pytest.mark.parametrize(
    "message",
    [
        "",
        "Detected 106 Fabric Health: Access Timeout Recovery",
        "NVLink fabric reported Access Timeout Recovery for GPU 0",
        "Detected 106 Fabric Health: Access Timeout Recovery Pending for GPU 0",
        "GPU 0 field 1 violated: Detected 106 Fabric Health: Route Recovery for GPU 0",
        "Detected 106 Fabric Health: Route Recovery for GPU",
        "Detected 106 Fabric Health: Route Recovery for 0",
    ],
)
def test_field_violation_that_is_not_a_recognized_recovery_keeps_its_code(message: str) -> None:
    assert codes(poll(watcher(), incident(message))) == [FIELD_VIOLATION]


def test_recovery_text_under_another_code_keeps_its_code() -> None:
    health = poll(watcher(), incident(fabric(106, "Route Recovery"), code="DCGM_FR_FIELD_THRESHOLD"))
    assert codes(health) == ["DCGM_FR_FIELD_THRESHOLD"]


def test_recovery_text_on_a_switch_keeps_its_code() -> None:
    switch = Incident(
        system=dcgm_structs.DCGM_HEALTH_WATCH_NVLINK,
        health=dcgm_structs.DCGM_HEALTH_RESULT_FAIL,
        error=IncidentError(code=dcgm_errors.DCGM_FR_FIELD_VIOLATION, msg=fabric(106, "Route Recovery")),
        entityInfo=IncidentEntityInfo(entityId=0, entityGroupId=dcgm_fields.DCGM_FE_SWITCH),
    )
    failures = poll(watcher(), switch)[NVLINK].entity_failures
    assert [failure.code for failure in failures[(dcgm_fields.DCGM_FE_SWITCH, 0)]] == [FIELD_VIOLATION]


def test_recovery_text_under_another_watch_keeps_its_code() -> None:
    message = fabric(106, "Route Recovery")
    health = poll(watcher(), incident(message, system=dcgm_structs.DCGM_HEALTH_WATCH_PCIE))
    assert codes(health, "DCGM_HEALTH_WATCH_PCIE") == [FIELD_VIOLATION]


@pytest.mark.parametrize("reverse", [False, True])
def test_fault_and_recovery_on_one_gpu_are_separate_events(publisher: Publisher, reverse: bool) -> None:
    incidents = [incident(fabric(5802, "Route Unhealthy")), incident(fabric(5802, "Access Timeout Recovery"))]
    if reverse:
        incidents.reverse()
    health = poll(watcher(), *incidents)
    by_code = {failure.code: failure.message for failure in health[NVLINK].entity_failures[0]}
    assert by_code == {
        FIELD_VIOLATION: fabric(5802, "Route Unhealthy"),
        RECOVERY: fabric(5802, "Access Timeout Recovery"),
    }
    assert publisher.publish(health) == [
        (FIELD_VIOLATION, False, True, pb.RESTART_VM),
        (RECOVERY, False, False, pb.NONE),
    ]


def test_fault_while_a_recovery_is_active_is_published_fatal(publisher: Publisher) -> None:
    w = watcher()
    recovery = incident(fabric(106, "Access Timeout Recovery"))
    assert publisher.publish(poll(w, recovery)) == [(RECOVERY, False, False, pb.NONE)]
    fault = incident(fabric(5802, "Route Unhealthy"))
    assert publisher.publish(poll(w, recovery, fault)) == [(FIELD_VIOLATION, False, True, pb.RESTART_VM)]
    # The recovery ends while the fault stays: only the recovery clears.
    assert publisher.publish(poll(w, fault)) == [(RECOVERY, True, False, pb.NONE)]
    assert publisher.publish(poll(w)) == [("", True, False, pb.NONE)]


def test_recovery_while_a_fault_is_active_leaves_the_fault(publisher: Publisher) -> None:
    w = watcher()
    fault = incident(fabric(5802, "Route Unhealthy"))
    assert publisher.publish(poll(w, fault)) == [(FIELD_VIOLATION, False, True, pb.RESTART_VM)]
    assert publisher.publish(poll(w, fault, incident(fabric(106, "Route Recovery")))) == [
        (RECOVERY, False, False, pb.NONE)
    ]
    key = publisher.processor._build_cache_key(CHECK, "GPU", "0")
    assert publisher.processor.entity_cache[key].active_errors == {FIELD_VIOLATION, RECOVERY}


def test_suppressing_the_recovery_code_keeps_the_fault(publisher: Publisher) -> None:
    w = watcher(suppressed_error_codes=frozenset({RECOVERY}))
    health = poll(w, incident(fabric(106, "Route Recovery")), incident(fabric(5802, "Route Unhealthy")))
    assert publisher.publish(health) == [(FIELD_VIOLATION, False, True, pb.RESTART_VM)]


def test_severity_entry_for_the_recovery_code_suppresses_without_a_warning(
    publisher: Publisher, caplog: pytest.LogCaptureFixture
) -> None:
    with caplog.at_level("WARNING"):
        w = watcher(suppressed_error_code_severities=frozenset({(RECOVERY, dcgm.types.HealthStatus.FAIL)}))
    assert not [r for r in caplog.records if "suppresses nothing" in r.getMessage()]
    health = poll(w, incident(fabric(106, "Route Recovery")), incident(fabric(5802, "Route Unhealthy")))
    assert publisher.publish(health) == [(FIELD_VIOLATION, False, True, pb.RESTART_VM)]


def test_suppressing_field_violation_does_not_suppress_the_recovery() -> None:
    w = watcher(suppressed_error_codes=frozenset({FIELD_VIOLATION}))
    health = poll(w, incident(fabric(106, "Route Recovery")), incident(fabric(5802, "Route Unhealthy")))
    assert codes(health) == [RECOVERY]


def test_field_violation_debounce_does_not_withhold_the_recovery() -> None:
    w = watcher(health_check_min_consecutive_polls={FIELD_VIOLATION: 4})
    health = poll(w, incident(fabric(106, "Route Recovery")), incident(fabric(5802, "Route Unhealthy")))
    assert codes(health) == [RECOVERY]


def test_recovery_debounce_withholds_a_short_recovery() -> None:
    w = watcher(health_check_min_consecutive_polls={RECOVERY: 2})
    recovery = incident(fabric(106, "Route Recovery"))
    assert codes(poll(w, recovery)) == []
    assert codes(poll(w, recovery)) == [RECOVERY]
