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

from gpu_health_monitor.dcgm_watcher import dcgm
from threading import Event, Thread
import contextlib
import grpc
import time
import unittest
import unittest.mock
import json
import os
import shutil
import tempfile
from typing import Any, Callable, Iterator
from concurrent import futures
import dcgm_fields
from gpu_health_monitor.dcgm_watcher import types as dcgmtypes
from gpu_health_monitor.platform_connector import platform_connector
from gpu_health_monitor.platform_connector import metrics as pc_metrics

from gpu_health_monitor.protos import (
    health_event_pb2 as platformconnector_pb2,
    health_event_pb2_grpc as platformconnector_pb2_grpc,
)
from google.protobuf.timestamp_pb2 import Timestamp

socket_path = "/tmp/nvsentinel.sock"
node_name = "node1"


def sample_metadata():
    """Sample GPU metadata for testing."""
    return {
        "version": "1.0",
        "timestamp": "2025-11-07T10:00:00Z",
        "node_name": "test-node",
        "chassis_serial": "CHASSIS-12345",
        "gpus": [
            {
                "gpu_id": 0,
                "uuid": "GPU-00000000-0000-0000-0000-000000000000",
                "pci_address": "0000:17:00.0",
                "serial_number": "SN-GPU-0",
                "device_name": "NVIDIA A100",
                "nvlinks": [],
            }
        ],
        "nvswitches": [],
    }


def metadata_file():
    """Create a temporary metadata file for testing."""
    f = tempfile.NamedTemporaryFile(mode="w", delete=False, suffix=".json")
    json.dump(sample_metadata(), f)
    return f.name


_env_patch: Any = None


def setUpModule() -> None:
    """These tests exercise the socket path; a direct-mode environment leaking in from the shell would silently switch the processor over."""
    global _env_patch
    _env_patch = unittest.mock.patch.dict(
        os.environ, {k: v for k, v in os.environ.items() if not k.startswith("HEALTH_PUBLISH_")}, clear=True
    )
    _env_patch.start()


def tearDownModule() -> None:
    _env_patch.stop()


class PlatformConnectorServicer(platformconnector_pb2_grpc.PlatformConnectorServicer):
    def __init__(self) -> None:
        self.health_events: platformconnector_pb2.HealthEvents = None
        self.health_event: platformconnector_pb2.HealthEvent = None

    def HealthEventOccurredV1(self, request: platformconnector_pb2.HealthEvents, context: Any):
        assert isinstance(request, platformconnector_pb2.HealthEvents) == True
        self.health_events = request.events
        return platformconnector_pb2.HealthEvents()


class TestPlatformConnectors(unittest.TestCase):

    def test_blocked_publish_serializes_polls(self) -> None:
        """While the first fault publish is blocked (an outage in direct mode), a repeated fault poll waits its turn
        under the event lock; when publishing resumes it finds the cache already published and sends nothing, so
        the fault goes out once. A healthy poll afterwards publishes the recovery and the cache ends healthy."""
        temp_file_path = metadata_file()
        processor = platform_connector.PlatformConnectorEventProcessor(
            config=platform_connector.PlatformConnectorConfig(
                socket_path=socket_path,
                node_name=node_name,
                dcgm_errors_info_dict={"GPU_ERROR": "CONTACT_SUPPORT"},
                state_file_path="statefile",
                metadata_path=temp_file_path,
                processing_strategy=platformconnector_pb2.EXECUTE_REMEDIATION,
            ),
            exit=Event(),
        )
        pcie_check = processor._convert_dcgm_watch_name_to_check_name("DCGM_HEALTH_WATCH_PCIE")
        release = Event()
        first_fault_started = Event()
        sends: list[list[platformconnector_pb2.HealthEvent]] = []

        def blocking_send(
            events: list[platformconnector_pb2.HealthEvent],
            delivery_timeout_seconds: float | None = None,
        ) -> bool:
            sends.append(list(events))
            # The first PCIe fault publish blocks, as it would during an outage;
            # the startup events the first poll may publish before it do not.
            is_pcie_fault = any(event.checkName == pcie_check and not event.isHealthy for event in events)
            if is_pcie_fault and not first_fault_started.is_set():
                first_fault_started.set()
                assert release.wait(10.0), "the test releases the first fault publish"
            return True

        processor.send_health_event_with_retries = blocking_send
        fault = {
            "DCGM_HEALTH_WATCH_PCIE": dcgmtypes.HealthDetails(
                status=dcgmtypes.HealthStatus.FAIL,
                entity_failures={0: [dcgmtypes.ErrorDetails(code="GPU_ERROR", message="GPU 0 failed")]},
            )
        }
        healthy = {
            "DCGM_HEALTH_WATCH_PCIE": dcgmtypes.HealthDetails(status=dcgmtypes.HealthStatus.PASS, entity_failures={})
        }

        try:
            polls = [Thread(target=processor.health_event_occurred, args=(fault, [0]))]
            polls[0].start()
            assert first_fault_started.wait(5.0), "the first fault publish is in progress"
            polls.append(Thread(target=processor.health_event_occurred, args=(fault, [0])))
            polls[1].start()
            # The repeated poll is queued on the lock behind the blocked publish.
            polls[1].join(0.2)
            assert polls[1].is_alive(), "the repeated poll waits behind the blocked publish"
            release.set()
            for poll in polls:
                poll.join(10.0)
                assert not poll.is_alive()

            def pcie_sends() -> list[list[bool]]:
                return [
                    [event.isHealthy for event in batch if event.checkName == pcie_check]
                    for batch in sends
                    if any(event.checkName == pcie_check for event in batch)
                ]

            assert pcie_sends() == [[False]], "the fault once, nothing from the queued poll: %r" % (sends,)
            processor.health_event_occurred(healthy, [0])
            assert pcie_sends() == [[False], [True]], "then the recovery: %r" % (sends,)
            key = processor._build_cache_key(pcie_check, "GPU", "0")
            assert processor.entity_cache[key].is_healthy
        finally:
            os.remove(temp_file_path)

    def test_partial_evaluation_does_not_clear_unobserved_gpu(self):
        """Only a GPU with a valid sample may create or clear a field-watch event."""
        temp_file_path = metadata_file()
        processor = platform_connector.PlatformConnectorEventProcessor(
            config=platform_connector.PlatformConnectorConfig(
                socket_path=socket_path,
                node_name=node_name,
                dcgm_errors_info_dict={"DCGM_FR_THERMAL_VIOLATION": "CONTACT_SUPPORT"},
                state_file_path="statefile",
                metadata_path=temp_file_path,
                processing_strategy=platformconnector_pb2.STORE_ONLY,
            ),
            exit=Event(),
        )
        processor.entity_cache[processor._build_cache_key("GpuDcgmConnectivityFailure", "DCGM", "ALL")] = (
            platform_connector.EntityCacheEntry()
        )
        watch_name = "DCGM_HEALTH_WATCH_THERMAL_MARGIN"
        check_name = "GpuThermalMarginWatch"
        gpu0_key = processor._build_cache_key(check_name, "GPU", "0")

        try:
            with unittest.mock.patch.object(processor, "send_health_event_with_retries", return_value=True) as send:
                processor.health_event_occurred(
                    {
                        watch_name: dcgmtypes.HealthDetails(
                            status=dcgmtypes.HealthStatus.FAIL,
                            entity_failures={
                                0: [
                                    dcgmtypes.ErrorDetails(code="DCGM_FR_THERMAL_VIOLATION", message="GPU 0 is too hot")
                                ]
                            },
                            evaluated_gpu_ids={0},
                        )
                    },
                    [0, 1],
                )
                assert processor.entity_cache[gpu0_key].active_errors == {"DCGM_FR_THERMAL_VIOLATION"}

                send.reset_mock()
                processor.health_event_occurred(
                    {
                        watch_name: dcgmtypes.HealthDetails(
                            status=dcgmtypes.HealthStatus.PASS, entity_failures={}, evaluated_gpu_ids={1}
                        )
                    },
                    [0, 1],
                )
                assert not processor.entity_cache[gpu0_key].is_healthy
                assert all(
                    event.checkName != check_name or event.entitiesImpacted[0].entityValue != "0"
                    for event in send.call_args.args[0]
                )

                send.reset_mock()
                processor.health_event_occurred(
                    {
                        watch_name: dcgmtypes.HealthDetails(
                            status=dcgmtypes.HealthStatus.PASS, entity_failures={}, evaluated_gpu_ids={0, 1}
                        )
                    },
                    [0, 1],
                )
                assert processor.entity_cache[gpu0_key].is_healthy
                assert any(
                    event.checkName == check_name and event.isHealthy and event.entitiesImpacted[0].entityValue == "0"
                    for event in send.call_args.args[0]
                )
        finally:
            os.unlink(temp_file_path)

    def test_nvswitch_events_follow_the_check_strategy_when_opted_in(self) -> None:
        """With nvswitch_store_only off, every NVSwitch event uses the check's strategy.

        Covers the fault, a per-code recovery and the full recovery, under both
        the global strategy and a per-check observe-only override.
        """
        cases = [
            ("global strategy", frozenset(), platformconnector_pb2.EXECUTE_REMEDIATION),
            ("observe-only check", frozenset({"GpuPcieWatch"}), platformconnector_pb2.STORE_ONLY),
        ]
        for name, store_only_checks, expected in cases:
            with self.subTest(name):
                temp_file_path = metadata_file()
                processor = platform_connector.PlatformConnectorEventProcessor(
                    config=platform_connector.PlatformConnectorConfig(
                        socket_path=socket_path,
                        node_name=node_name,
                        dcgm_errors_info_dict={"SWITCH_ERROR": "CONTACT_SUPPORT", "SWITCH_ERROR_2": "NONE"},
                        state_file_path="statefile",
                        metadata_path=temp_file_path,
                        processing_strategy=platformconnector_pb2.EXECUTE_REMEDIATION,
                        store_only_checks=store_only_checks,
                        nvswitch_store_only=False,
                    ),
                    exit=Event(),
                )
                published_events: list[platformconnector_pb2.HealthEvent] = []

                def capture_events(
                    events: list[platformconnector_pb2.HealthEvent],
                    delivery_timeout_seconds: float | None = None,
                ) -> bool:
                    published_events.extend(events)
                    return True

                processor.send_health_event_with_retries = capture_events

                def switch_details(status, codes):
                    failures = [dcgmtypes.ErrorDetails(code=code, message=code) for code in codes]
                    return {
                        "DCGM_HEALTH_WATCH_PCIE": dcgmtypes.HealthDetails(
                            status=status,
                            entity_failures={(dcgm_fields.DCGM_FE_SWITCH, 0): failures} if failures else {},
                        )
                    }

                def switch_events():
                    events = [event for event in published_events if event.componentClass == "NVSWITCH"]
                    published_events.clear()
                    return events

                try:
                    processor.health_event_occurred(
                        switch_details(dcgmtypes.HealthStatus.FAIL, ["SWITCH_ERROR", "SWITCH_ERROR_2"]), [], [0]
                    )
                    faults = switch_events()
                    assert len(faults) == 2 and not any(event.isHealthy for event in faults)
                    assert {event.processingStrategy for event in faults} == {expected}

                    processor.health_event_occurred(
                        switch_details(dcgmtypes.HealthStatus.WARN, ["SWITCH_ERROR_2"]), [], [0]
                    )
                    (partial,) = switch_events()
                    assert partial.isHealthy and list(partial.errorCode) == ["SWITCH_ERROR"]
                    assert partial.processingStrategy == expected

                    processor.health_event_occurred(switch_details(dcgmtypes.HealthStatus.PASS, []), [], [0])
                    (cleared,) = switch_events()
                    assert cleared.isHealthy and list(cleared.errorCode) == []
                    assert cleared.processingStrategy == expected
                finally:
                    os.unlink(temp_file_path)

    def test_nvswitch_fault_published_while_opted_in_clears_only_when_opted_in(self) -> None:
        """The clearing event after a restart uses the flag in force at that time.

        Documents the recovery path for a flag set back to true while an
        NVSwitch fault is active: only a restart with the flag false again emits
        a clearing event that downstream components act on.
        """
        temp_file_path = metadata_file()

        def run(nvswitch_store_only: bool, status, codes) -> list[platformconnector_pb2.HealthEvent]:
            processor = platform_connector.PlatformConnectorEventProcessor(
                config=platform_connector.PlatformConnectorConfig(
                    socket_path=socket_path,
                    node_name=node_name,
                    dcgm_errors_info_dict={"SWITCH_ERROR": "CONTACT_SUPPORT"},
                    state_file_path="statefile",
                    metadata_path=temp_file_path,
                    processing_strategy=platformconnector_pb2.EXECUTE_REMEDIATION,
                    nvswitch_store_only=nvswitch_store_only,
                ),
                exit=Event(),
            )
            published: list[platformconnector_pb2.HealthEvent] = []

            def capture_events(
                events: list[platformconnector_pb2.HealthEvent],
                delivery_timeout_seconds: float | None = None,
            ) -> bool:
                published.extend(events)
                return True

            processor.send_health_event_with_retries = capture_events
            failures = [dcgmtypes.ErrorDetails(code=code, message=code) for code in codes]
            processor.health_event_occurred(
                {
                    "DCGM_HEALTH_WATCH_PCIE": dcgmtypes.HealthDetails(
                        status=status,
                        entity_failures={(dcgm_fields.DCGM_FE_SWITCH, 0): failures} if failures else {},
                    )
                },
                [],
                [0],
            )
            return [event for event in published if event.componentClass == "NVSWITCH"]

        try:
            (fault,) = run(False, dcgmtypes.HealthStatus.FAIL, ["SWITCH_ERROR"])
            assert not fault.isHealthy
            assert fault.processingStrategy == platformconnector_pb2.EXECUTE_REMEDIATION

            (skipped_clear,) = run(True, dcgmtypes.HealthStatus.PASS, [])
            assert skipped_clear.isHealthy
            assert skipped_clear.processingStrategy == platformconnector_pb2.STORE_ONLY

            (clear,) = run(False, dcgmtypes.HealthStatus.PASS, [])
            assert clear.isHealthy
            assert clear.processingStrategy == platformconnector_pb2.EXECUTE_REMEDIATION
        finally:
            os.unlink(temp_file_path)

    def test_uptime_limit_failure_recommends_reboot_on_gpu_only(self) -> None:
        """GpuUptimeLimitWatch publishes a GPU event with the mapped reboot and never an NVSwitch event."""
        temp_file_path = metadata_file()
        processor = platform_connector.PlatformConnectorEventProcessor(
            config=platform_connector.PlatformConnectorConfig(
                socket_path=socket_path,
                node_name=node_name,
                dcgm_errors_info_dict={"GPU_UPTIME_LIMIT_EXCEEDED": "RESTART_BM"},
                state_file_path="statefile",
                metadata_path=temp_file_path,
                processing_strategy=platformconnector_pb2.EXECUTE_REMEDIATION,
                store_only_checks=frozenset({"GpuUptimeLimitWatch"}),
            ),
            exit=Event(),
        )
        processor.entity_cache[processor._build_cache_key("GpuDcgmConnectivityFailure", "DCGM", "ALL")] = (
            platform_connector.EntityCacheEntry()
        )

        try:
            with unittest.mock.patch.object(processor, "send_health_event_with_retries", return_value=True) as send:
                processor.health_event_occurred(
                    {
                        dcgmtypes.UPTIME_LIMIT_WATCH_NAME: dcgmtypes.HealthDetails(
                            status=dcgmtypes.HealthStatus.FAIL,
                            entity_failures={
                                0: [
                                    dcgmtypes.ErrorDetails(
                                        code="GPU_UPTIME_LIMIT_EXCEEDED", message="GPU 0 is past the uptime limit"
                                    )
                                ]
                            },
                            evaluated_gpu_ids={0, 1},
                        )
                    },
                    [0, 1],
                    [0],
                )

            events = send.call_args.args[0]
            assert all(event.componentClass != "NVSWITCH" for event in events)
            uptime_events = {
                event.entitiesImpacted[0].entityValue: event
                for event in events
                if event.checkName == "GpuUptimeLimitWatch"
            }
            failed = uptime_events["0"]
            assert not failed.isHealthy
            assert failed.isFatal
            assert failed.errorCode == ["GPU_UPTIME_LIMIT_EXCEEDED"]
            assert failed.recommendedAction == platformconnector_pb2.RESTART_BM
            assert failed.processingStrategy == platformconnector_pb2.STORE_ONLY
            assert uptime_events["1"].isHealthy
            assert uptime_events["1"].recommendedAction == platformconnector_pb2.NONE
        finally:
            os.unlink(temp_file_path)

    def test_health_event_preserves_nvswitch_identity_and_recovery(self) -> None:
        temp_file_path = metadata_file()
        processor = platform_connector.PlatformConnectorEventProcessor(
            config=platform_connector.PlatformConnectorConfig(
                socket_path=socket_path,
                node_name=node_name,
                dcgm_errors_info_dict={
                    "GPU_ERROR": "CONTACT_SUPPORT",
                    "SWITCH_ERROR": "CONTACT_SUPPORT",
                    "SWITCH_ERROR_2": "NONE",
                },
                state_file_path="statefile",
                metadata_path=temp_file_path,
                processing_strategy=platformconnector_pb2.EXECUTE_REMEDIATION,
            ),
            exit=Event(),
        )
        published_events = []

        def capture_events(
            events: list[platformconnector_pb2.HealthEvent],
            delivery_timeout_seconds: float | None = None,
        ) -> bool:
            published_events.extend(events)
            return True

        processor.send_health_event_with_retries = capture_events

        try:
            health_details = {
                "DCGM_HEALTH_WATCH_PCIE": dcgmtypes.HealthDetails(
                    status=dcgmtypes.HealthStatus.FAIL,
                    entity_failures={
                        0: [dcgmtypes.ErrorDetails(code="GPU_ERROR", message="GPU 0 failed")],
                        (dcgm_fields.DCGM_FE_SWITCH, 0): [
                            dcgmtypes.ErrorDetails(
                                code="SWITCH_ERROR",
                                message="NVSwitch 0 failed",
                            ),
                            dcgmtypes.ErrorDetails(
                                code="SWITCH_ERROR_2",
                                message="NVSwitch 0 reported a second error",
                            ),
                        ],
                        (999, 20): [
                            dcgmtypes.ErrorDetails(
                                code="SWITCH_ERROR",
                                message="Unsupported entity failed",
                            )
                        ],
                    },
                )
            }

            processor.health_event_occurred(health_details, [0])

            unhealthy_events = [event for event in published_events if not event.isHealthy]
            assert len(unhealthy_events) == 3
            assert {
                (
                    event.componentClass,
                    event.entitiesImpacted[0].entityType,
                    event.entitiesImpacted[0].entityValue,
                )
                for event in unhealthy_events
            } == {
                ("GPU", "GPU", "0"),
                ("NVSWITCH", "NVSWITCH", "0"),
            }
            gpu_event = next(event for event in unhealthy_events if event.componentClass == "GPU")
            switch_events = [event for event in unhealthy_events if event.componentClass == "NVSWITCH"]
            assert {event.errorCode[0] for event in switch_events} == {"SWITCH_ERROR", "SWITCH_ERROR_2"}
            assert gpu_event.processingStrategy == platformconnector_pb2.EXECUTE_REMEDIATION
            assert all(event.processingStrategy == platformconnector_pb2.STORE_ONLY for event in switch_events)

            published_events.clear()
            processor.health_event_occurred(health_details, [0])
            assert published_events == []

            # Keep the non-fatal switch code active. The fatal switch code must
            # clear by a scoped healthy event, without clearing the remaining code.
            health_details["DCGM_HEALTH_WATCH_PCIE"] = dcgmtypes.HealthDetails(
                status=dcgmtypes.HealthStatus.WARN,
                entity_failures={
                    0: [dcgmtypes.ErrorDetails(code="GPU_ERROR", message="GPU 0 failed")],
                    (dcgm_fields.DCGM_FE_SWITCH, 0): [
                        dcgmtypes.ErrorDetails(
                            code="SWITCH_ERROR_2",
                            message="NVSwitch 0 reported a second error",
                        )
                    ],
                },
            )
            processor.health_event_occurred(health_details, [0], [0])
            switch_partial_recovery = [event for event in published_events if event.componentClass == "NVSWITCH"]
            assert len(switch_partial_recovery) == 1
            assert switch_partial_recovery[0].isHealthy
            assert list(switch_partial_recovery[0].errorCode) == ["SWITCH_ERROR"]
            assert switch_partial_recovery[0].processingStrategy == platformconnector_pb2.STORE_ONLY
            switch_key = processor._build_cache_key("GpuPcieWatch", "NVSWITCH", "0")
            assert processor.entity_cache[switch_key].active_errors == {"SWITCH_ERROR_2"}

            # The recovered fatal switch code must publish again when it recurs.
            published_events.clear()
            health_details["DCGM_HEALTH_WATCH_PCIE"] = dcgmtypes.HealthDetails(
                status=dcgmtypes.HealthStatus.FAIL,
                entity_failures={
                    0: [dcgmtypes.ErrorDetails(code="GPU_ERROR", message="GPU 0 failed")],
                    (dcgm_fields.DCGM_FE_SWITCH, 0): [
                        dcgmtypes.ErrorDetails(code="SWITCH_ERROR", message="NVSwitch 0 failed"),
                        dcgmtypes.ErrorDetails(
                            code="SWITCH_ERROR_2",
                            message="NVSwitch 0 reported a second error",
                        ),
                    ],
                },
            )
            processor.health_event_occurred(health_details, [0], [0])
            switch_recurrence = [event for event in published_events if event.componentClass == "NVSWITCH"]
            assert len(switch_recurrence) == 1
            assert not switch_recurrence[0].isHealthy
            assert list(switch_recurrence[0].errorCode) == ["SWITCH_ERROR"]
            assert processor.entity_cache[switch_key].active_errors == {"SWITCH_ERROR", "SWITCH_ERROR_2"}

            published_events.clear()
            health_details["DCGM_HEALTH_WATCH_PCIE"] = dcgmtypes.HealthDetails(
                status=dcgmtypes.HealthStatus.PASS,
                entity_failures={},
            )
            processor.health_event_occurred(health_details, [0], [0])

            assert len(published_events) == 2
            assert all(event.isHealthy for event in published_events)
            assert {
                (
                    event.componentClass,
                    event.entitiesImpacted[0].entityType,
                    event.entitiesImpacted[0].entityValue,
                )
                for event in published_events
            } == {
                ("GPU", "GPU", "0"),
                ("NVSWITCH", "NVSWITCH", "0"),
            }
            gpu_event = next(event for event in published_events if event.componentClass == "GPU")
            switch_events = [event for event in published_events if event.componentClass == "NVSWITCH"]
            assert gpu_event.processingStrategy == platformconnector_pb2.EXECUTE_REMEDIATION
            assert all(event.processingStrategy == platformconnector_pb2.STORE_ONLY for event in switch_events)
        finally:
            os.unlink(temp_file_path)

    def test_active_events_metric_carries_error_code_and_clears_every_code(self) -> None:
        """Each code gets its own series, and recovery zeroes all of them.

        The gauge is cleared per label set, so a recovery that zeroed only one
        assumed code would leave the entity's other codes reading 1 forever.
        """
        temp_file_path = metadata_file()
        processor = platform_connector.PlatformConnectorEventProcessor(
            config=platform_connector.PlatformConnectorConfig(
                socket_path=socket_path,
                node_name=node_name,
                dcgm_errors_info_dict={"GPU_ERROR": "CONTACT_SUPPORT", "GPU_ERROR_2": "CONTACT_SUPPORT"},
                state_file_path="statefile",
                metadata_path=temp_file_path,
                processing_strategy=platformconnector_pb2.EXECUTE_REMEDIATION,
            ),
            exit=Event(),
        )
        processor.send_health_event_with_retries = (
            lambda events, delivery_timeout_seconds=None: True  # type: ignore[method-assign]
        )

        observed: dict[tuple[str, Any, str], int] = {}

        def fake_labels(**kwargs: Any) -> unittest.mock.MagicMock:
            child = unittest.mock.MagicMock()
            key = (kwargs["event_type"], kwargs["gpu_id"], kwargs["error_code"])
            child.set.side_effect = lambda value: observed.__setitem__(key, value)
            return child

        try:
            with unittest.mock.patch.object(pc_metrics, "dcgm_health_active_events") as gauge:
                gauge.labels.side_effect = fake_labels

                failing = {
                    "DCGM_HEALTH_WATCH_PCIE": dcgmtypes.HealthDetails(
                        status=dcgmtypes.HealthStatus.FAIL,
                        entity_failures={
                            0: [
                                dcgmtypes.ErrorDetails(code="GPU_ERROR", message="GPU 0 failed"),
                                dcgmtypes.ErrorDetails(code="GPU_ERROR_2", message="GPU 0 failed again"),
                            ]
                        },
                    )
                }
                processor.health_event_occurred(failing, [0])

                assert observed == {
                    ("GpuPcieWatch", 0, "GPU_ERROR"): 1,
                    ("GpuPcieWatch", 0, "GPU_ERROR_2"): 1,
                }

                processor.health_event_occurred(
                    {
                        "DCGM_HEALTH_WATCH_PCIE": dcgmtypes.HealthDetails(
                            status=dcgmtypes.HealthStatus.PASS, entity_failures={}
                        )
                    },
                    [0],
                )

                assert observed == {
                    ("GpuPcieWatch", 0, "GPU_ERROR"): 0,
                    ("GpuPcieWatch", 0, "GPU_ERROR_2"): 0,
                }
        finally:
            os.unlink(temp_file_path)

    def test_active_events_metric_is_fatal_matches_sent_event(self) -> None:
        """is_fatal mirrors the event's isFatal, and every recovery zeroes the same series.

        The label is derived from the error code on both set and clear. A clear
        that computed a different value would create a second series and leave
        the first reading 1 for the process lifetime.
        """
        temp_file_path = metadata_file()
        processor = platform_connector.PlatformConnectorEventProcessor(
            config=platform_connector.PlatformConnectorConfig(
                socket_path=socket_path,
                node_name=node_name,
                dcgm_errors_info_dict={
                    "DCGM_FR_NVLINK_DOWN": "RESTART_VM",
                    "DCGM_FR_NVLINK_ERROR_CRITICAL": "NONE",
                },
                state_file_path="statefile",
                metadata_path=temp_file_path,
                processing_strategy=platformconnector_pb2.EXECUTE_REMEDIATION,
            ),
            exit=Event(),
        )
        sent: list[platformconnector_pb2.HealthEvent] = []

        def record_send(events: list[platformconnector_pb2.HealthEvent], delivery_timeout_seconds: Any = None) -> bool:
            sent.extend(events)
            return True

        processor.send_health_event_with_retries = record_send  # type: ignore[method-assign]

        observed: dict[tuple[str, Any, str, str], int] = {}

        def fake_labels(**kwargs: Any) -> unittest.mock.MagicMock:
            child = unittest.mock.MagicMock()
            key = (kwargs["event_type"], kwargs["gpu_id"], kwargs["error_code"], kwargs["is_fatal"])
            child.set.side_effect = lambda value: observed.__setitem__(key, value)
            return child

        def nvlink_failing(*codes: str) -> dict[str, dcgmtypes.HealthDetails]:
            return {
                "DCGM_HEALTH_WATCH_NVLINK": dcgmtypes.HealthDetails(
                    status=dcgmtypes.HealthStatus.FAIL,
                    entity_failures={0: [dcgmtypes.ErrorDetails(code=code, message=code) for code in codes]},
                )
            }

        try:
            with unittest.mock.patch.object(pc_metrics, "dcgm_health_active_events") as gauge:
                gauge.labels.side_effect = fake_labels

                # Mapped fatal, mapped NONE, and unmapped (CONTACT_SUPPORT fallback).
                processor.health_event_occurred(
                    nvlink_failing("DCGM_FR_NVLINK_DOWN", "DCGM_FR_NVLINK_ERROR_CRITICAL", "DCGM_FR_UNMAPPED"),
                    [0],
                )

                assert observed == {
                    ("GpuNvlinkWatch", 0, "DCGM_FR_NVLINK_DOWN", "true"): 1,
                    ("GpuNvlinkWatch", 0, "DCGM_FR_NVLINK_ERROR_CRITICAL", "false"): 1,
                    ("GpuNvlinkWatch", 0, "DCGM_FR_UNMAPPED", "true"): 1,
                }
                # sent also holds the first-poll connectivity baseline, so compare only NVLink failures.
                sent_is_fatal = {
                    event.errorCode[0]: str(event.isFatal).lower()
                    for event in sent
                    if event.checkName == "GpuNvlinkWatch" and not event.isHealthy
                }
                assert sent_is_fatal == {code: is_fatal for (_, _, code, is_fatal) in observed}

                # Partial recovery zeroes the recovered codes' existing series.
                processor.health_event_occurred(nvlink_failing("DCGM_FR_NVLINK_DOWN"), [0])

                assert observed == {
                    ("GpuNvlinkWatch", 0, "DCGM_FR_NVLINK_DOWN", "true"): 1,
                    ("GpuNvlinkWatch", 0, "DCGM_FR_NVLINK_ERROR_CRITICAL", "false"): 0,
                    ("GpuNvlinkWatch", 0, "DCGM_FR_UNMAPPED", "true"): 0,
                }

                processor.health_event_occurred(
                    {
                        "DCGM_HEALTH_WATCH_NVLINK": dcgmtypes.HealthDetails(
                            status=dcgmtypes.HealthStatus.PASS, entity_failures={}
                        )
                    },
                    [0],
                )

                assert observed == {
                    ("GpuNvlinkWatch", 0, "DCGM_FR_NVLINK_DOWN", "true"): 0,
                    ("GpuNvlinkWatch", 0, "DCGM_FR_NVLINK_ERROR_CRITICAL", "false"): 0,
                    ("GpuNvlinkWatch", 0, "DCGM_FR_UNMAPPED", "true"): 0,
                }
        finally:
            os.unlink(temp_file_path)

    def test_active_events_metric_processing_strategy_matches_sent_strategy(self) -> None:
        """processing_strategy mirrors the strategy sent with the event, and recovery zeroes the same series.

        A per-check flag forces only that check to STORE_ONLY. Every other check
        uses the global strategy.
        """
        thermal_code = "GPU_TEMP_HW_SLOWDOWN_VIOLATION"
        # (name, global strategy, store-only checks, thermal label, pcie label)
        cases = [
            (
                "default",
                platformconnector_pb2.EXECUTE_REMEDIATION,
                frozenset(),
                "EXECUTE_REMEDIATION",
                "EXECUTE_REMEDIATION",
            ),
            (
                "per-check",
                platformconnector_pb2.EXECUTE_REMEDIATION,
                frozenset({"GpuThermalMarginWatch"}),
                "STORE_ONLY",
                "EXECUTE_REMEDIATION",
            ),
            ("global", platformconnector_pb2.STORE_ONLY, frozenset(), "STORE_ONLY", "STORE_ONLY"),
        ]
        for name, strategy, store_only_checks, thermal_strategy, pcie_strategy in cases:
            with self.subTest(name):
                temp_file_path = metadata_file()
                processor = platform_connector.PlatformConnectorEventProcessor(
                    config=platform_connector.PlatformConnectorConfig(
                        socket_path=socket_path,
                        node_name=node_name,
                        dcgm_errors_info_dict={thermal_code: "CONTACT_SUPPORT", "GPU_ERROR": "CONTACT_SUPPORT"},
                        state_file_path="statefile",
                        metadata_path=temp_file_path,
                        processing_strategy=strategy,
                        store_only_checks=store_only_checks,
                    ),
                    exit=Event(),
                )
                sent: list[platformconnector_pb2.HealthEvent] = []

                def record_send(
                    events: list[platformconnector_pb2.HealthEvent], delivery_timeout_seconds: Any = None
                ) -> bool:
                    sent.extend(events)
                    return True

                processor.send_health_event_with_retries = record_send  # type: ignore[method-assign]

                observed: dict[tuple[str, Any, str, str], int] = {}

                def fake_labels(**kwargs: Any) -> unittest.mock.MagicMock:
                    child = unittest.mock.MagicMock()
                    key = (kwargs["event_type"], kwargs["gpu_id"], kwargs["error_code"], kwargs["processing_strategy"])
                    child.set.side_effect = lambda value: observed.__setitem__(key, value)
                    return child

                def details(status: dcgmtypes.HealthStatus, code: str = "") -> dcgmtypes.HealthDetails:
                    failures = {0: [dcgmtypes.ErrorDetails(code=code, message=code)]} if code else {}
                    return dcgmtypes.HealthDetails(status=status, entity_failures=failures)

                try:
                    with unittest.mock.patch.object(pc_metrics, "dcgm_health_active_events") as gauge:
                        gauge.labels.side_effect = fake_labels

                        processor.health_event_occurred(
                            {
                                "DCGM_HEALTH_WATCH_THERMAL_MARGIN": details(dcgmtypes.HealthStatus.FAIL, thermal_code),
                                "DCGM_HEALTH_WATCH_PCIE": details(dcgmtypes.HealthStatus.FAIL, "GPU_ERROR"),
                            },
                            [0],
                        )

                        expected = {
                            ("GpuThermalMarginWatch", 0, thermal_code, thermal_strategy): 1,
                            ("GpuPcieWatch", 0, "GPU_ERROR", pcie_strategy): 1,
                        }
                        assert observed == expected
                        # sent also holds the first-poll connectivity baseline, so compare only the two watches.
                        sent_strategy = {
                            event.checkName: platformconnector_pb2.ProcessingStrategy.Name(event.processingStrategy)
                            for event in sent
                            if event.checkName in ("GpuThermalMarginWatch", "GpuPcieWatch") and not event.isHealthy
                        }
                        assert sent_strategy == {
                            "GpuThermalMarginWatch": thermal_strategy,
                            "GpuPcieWatch": pcie_strategy,
                        }

                        processor.health_event_occurred(
                            {
                                "DCGM_HEALTH_WATCH_THERMAL_MARGIN": details(dcgmtypes.HealthStatus.PASS),
                                "DCGM_HEALTH_WATCH_PCIE": details(dcgmtypes.HealthStatus.PASS),
                            },
                            [0],
                        )

                        assert observed == {key: 0 for key in expected}
                finally:
                    os.unlink(temp_file_path)

    def test_active_events_metric_covers_nvswitch_entities(self) -> None:
        """NVSwitch faults must reach the gauge, and recovery must zero every code.

        The NVSwitch branch previously appended to health_events and to the entity
        cache but never to pending_metric_updates, so a switch fault was recorded in
        the datastore and appeared in no Prometheus metric. Being STORE_ONLY it is
        also absent from health_events_total, so the gauge is its only exposure.

        Both halves matter. The clear half is the one that catches a narrowed
        recovery: zeroing a single assumed code would leave the switch's other codes
        reading 1 for the process lifetime.

        The partial WARN step in the middle is deliberate. A FAIL followed straight
        by PASS only exercises the full-recovery branch, so a regression in the
        per-code recovery branch would still pass every assertion.
        """
        temp_file_path = metadata_file()
        processor = platform_connector.PlatformConnectorEventProcessor(
            config=platform_connector.PlatformConnectorConfig(
                socket_path=socket_path,
                node_name=node_name,
                dcgm_errors_info_dict={
                    "DCGM_FR_NVSWITCH_FATAL_ERROR": "CONTACT_SUPPORT",
                    "DCGM_FR_NVSWITCH_NVLINK_DOWN": "CONTACT_SUPPORT",
                },
                state_file_path="statefile",
                metadata_path=temp_file_path,
                processing_strategy=platformconnector_pb2.EXECUTE_REMEDIATION,
            ),
            exit=Event(),
        )
        processor.send_health_event_with_retries = (
            lambda events, delivery_timeout_seconds=None: True  # type: ignore[method-assign]
        )

        observed: dict[tuple[str, Any, str], int] = {}

        def fake_labels(**kwargs: Any) -> unittest.mock.MagicMock:
            child = unittest.mock.MagicMock()
            key = (kwargs["event_type"], kwargs["switch_id"], kwargs["error_code"])
            child.set.side_effect = lambda value: observed.__setitem__(key, value)
            return child

        try:
            with unittest.mock.patch.object(pc_metrics, "dcgm_health_active_switch_events") as gauge:
                gauge.labels.side_effect = fake_labels

                processor.health_event_occurred(
                    {
                        "DCGM_HEALTH_WATCH_NVSWITCH_FATAL": dcgmtypes.HealthDetails(
                            status=dcgmtypes.HealthStatus.FAIL,
                            entity_failures={
                                (dcgm_fields.DCGM_FE_SWITCH, 3): [
                                    dcgmtypes.ErrorDetails(
                                        code="DCGM_FR_NVSWITCH_FATAL_ERROR",
                                        message="switch 3 fatal",
                                    ),
                                    dcgmtypes.ErrorDetails(
                                        code="DCGM_FR_NVSWITCH_NVLINK_DOWN",
                                        message="switch 3 link down",
                                    ),
                                ]
                            },
                        )
                    },
                    [],
                    [3],
                )

                assert observed == {
                    ("GpuNvswitchFatalWatch", 3, "DCGM_FR_NVSWITCH_FATAL_ERROR"): 1,
                    ("GpuNvswitchFatalWatch", 3, "DCGM_FR_NVSWITCH_NVLINK_DOWN"): 1,
                }

                # Partial recovery: the fatal code clears while the link stays down.
                # This is the per-code branch, which a FAIL straight to PASS skips.
                processor.health_event_occurred(
                    {
                        "DCGM_HEALTH_WATCH_NVSWITCH_FATAL": dcgmtypes.HealthDetails(
                            status=dcgmtypes.HealthStatus.WARN,
                            entity_failures={
                                (dcgm_fields.DCGM_FE_SWITCH, 3): [
                                    dcgmtypes.ErrorDetails(
                                        code="DCGM_FR_NVSWITCH_NVLINK_DOWN",
                                        message="switch 3 link down",
                                    ),
                                ]
                            },
                        )
                    },
                    [],
                    [3],
                )

                assert observed == {
                    ("GpuNvswitchFatalWatch", 3, "DCGM_FR_NVSWITCH_FATAL_ERROR"): 0,
                    ("GpuNvswitchFatalWatch", 3, "DCGM_FR_NVSWITCH_NVLINK_DOWN"): 1,
                }

                processor.health_event_occurred(
                    {
                        "DCGM_HEALTH_WATCH_NVSWITCH_FATAL": dcgmtypes.HealthDetails(
                            status=dcgmtypes.HealthStatus.PASS, entity_failures={}
                        )
                    },
                    [],
                    [3],
                )

                assert observed == {
                    ("GpuNvswitchFatalWatch", 3, "DCGM_FR_NVSWITCH_FATAL_ERROR"): 0,
                    ("GpuNvswitchFatalWatch", 3, "DCGM_FR_NVSWITCH_NVLINK_DOWN"): 0,
                }
        finally:
            os.unlink(temp_file_path)

    def test_health_event_reports_healthy_nvswitch_after_restart(self) -> None:
        temp_file_path = metadata_file()
        with tempfile.NamedTemporaryFile(delete=False) as state_file:
            state_file_path = state_file.name

        def make_processor(
            published_events: list[platformconnector_pb2.HealthEvent],
        ) -> platform_connector.PlatformConnectorEventProcessor:
            processor = platform_connector.PlatformConnectorEventProcessor(
                config=platform_connector.PlatformConnectorConfig(
                    socket_path=socket_path,
                    node_name=node_name,
                    dcgm_errors_info_dict={"SWITCH_ERROR": "CONTACT_SUPPORT"},
                    state_file_path=state_file_path,
                    metadata_path=temp_file_path,
                    processing_strategy=platformconnector_pb2.EXECUTE_REMEDIATION,
                ),
                exit=Event(),
            )

            def capture_events(
                events: list[platformconnector_pb2.HealthEvent],
                delivery_timeout_seconds: float | None = None,
            ) -> bool:
                published_events.extend(events)
                return True

            processor.send_health_event_with_retries = capture_events
            return processor

        try:
            unhealthy_events: list[platformconnector_pb2.HealthEvent] = []
            processor = make_processor(unhealthy_events)
            processor.health_event_occurred(
                {
                    "DCGM_HEALTH_WATCH_PCIE": dcgmtypes.HealthDetails(
                        status=dcgmtypes.HealthStatus.FAIL,
                        entity_failures={
                            (dcgm_fields.DCGM_FE_SWITCH, 0): [
                                dcgmtypes.ErrorDetails(
                                    code="SWITCH_ERROR",
                                    message="NVSwitch 0 failed",
                                )
                            ]
                        },
                    )
                },
                [],
                [0],
            )
            assert any(event.componentClass == "NVSWITCH" and not event.isHealthy for event in unhealthy_events)

            recovered_events: list[platformconnector_pb2.HealthEvent] = []
            restarted_processor = make_processor(recovered_events)
            assert restarted_processor.entity_cache == {}

            restarted_processor.health_event_occurred(
                {
                    "DCGM_HEALTH_WATCH_PCIE": dcgmtypes.HealthDetails(
                        status=dcgmtypes.HealthStatus.PASS,
                        entity_failures={},
                    ),
                    "DCGM_HEALTH_WATCH_POWER_BRAKE": dcgmtypes.HealthDetails(
                        status=dcgmtypes.HealthStatus.PASS,
                        entity_failures={},
                    ),
                    "DCGM_HEALTH_WATCH_THERMAL_MARGIN": dcgmtypes.HealthDetails(
                        status=dcgmtypes.HealthStatus.PASS,
                        entity_failures={},
                    ),
                },
                [],
                [0],
            )

            switch_events = [event for event in recovered_events if event.componentClass == "NVSWITCH"]
            assert len(switch_events) == 1
            assert switch_events[0].isHealthy
            assert switch_events[0].entitiesImpacted == [
                platformconnector_pb2.Entity(entityType="NVSWITCH", entityValue="0")
            ]
            assert switch_events[0].checkName == "GpuPcieWatch"
            assert switch_events[0].processingStrategy == platformconnector_pb2.STORE_ONLY
        finally:
            os.unlink(temp_file_path)
            os.unlink(state_file_path)

    def test_health_event_occurred(self):
        healthEventProcessor = PlatformConnectorServicer()
        server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
        platformconnector_pb2_grpc.add_PlatformConnectorServicer_to_server(healthEventProcessor, server)
        server.add_insecure_port(f"unix://{socket_path}")
        server.start()
        watcher = dcgm.DCGMWatcher(
            config=dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555",
                poll_interval_seconds=10,
                dcgm_k8s_service_enabled=False,
            ),
            callbacks=[],
        )
        gpu_serials = {
            0: "1650924060039",
            1: "1650924060040",
            2: "1650924060041",
            3: "1650924060042",
            4: "1650924060043",
            5: "1650924060044",
            6: "1650924060045",
            7: "1650924060046",
        }
        exit = Event()

        dcgm_errors_info_dict = {}
        dcgm_errors_info_dict["DCGM_FR_UNKNOWN"] = "CONTACT_SUPPORT"
        dcgm_errors_info_dict["DCGM_FR_UNRECOGNIZED"] = "CONTACT_SUPPORT"
        dcgm_errors_info_dict["DCGM_FR_PCI_REPLAY_RATE"] = "CONTACT_SUPPORT"
        dcgm_errors_info_dict["DCGM_FR_VOLATILE_DBE_DETECTED"] = "COMPONENT_RESET"
        dcgm_errors_info_dict["DCGM_FR_VOLATILE_SBE_DETECTED"] = "NONE"
        dcgm_errors_info_dict["DCGM_FR_PENDING_PAGE_RETIREMENTS"] = "NONE"
        dcgm_errors_info_dict["DCGM_FR_RETIRED_PAGES_LIMIT"] = "CONTECT_SUPPORT"
        dcgm_errors_info_dict["DCGM_FR_CORRUPT_INFOROM"] = "COMPONENT_RESET"
        dcgm_errors_info_dict["DCGM_HEALTH_WATCH_INFOROM"] = "NONE"

        temp_file_path = metadata_file()

        platform_connector_test = platform_connector.PlatformConnectorEventProcessor(
            config=platform_connector.PlatformConnectorConfig(
                socket_path=socket_path,
                node_name=node_name,
                dcgm_errors_info_dict=dcgm_errors_info_dict,
                state_file_path="statefile",
                metadata_path=temp_file_path,
                processing_strategy=platformconnector_pb2.STORE_ONLY,
            ),
            exit=exit,
        )
        dcgm_health_events = watcher._get_health_status_dict()
        dcgm_health_events["DCGM_HEALTH_WATCH_INFOROM"] = dcgmtypes.HealthDetails(
            status=dcgmtypes.HealthStatus.FAIL,
            entity_failures={
                0: [
                    dcgm.types.ErrorDetails(
                        code="DCGM_FR_CORRUPT_INFOROM",
                        message="A corrupt InfoROM has been detected in GPU 0. Flash the InfoROM to clear this corruption.",
                    )
                ]
            },
        )

        gpu_ids = [0, 1, 2, 3, 4, 5, 6, 7]
        platform_connector_test.health_event_occurred(dcgm_health_events, gpu_ids)
        health_events = healthEventProcessor.health_events
        for event in health_events:
            if event.checkName == "GpuInforomWatch" and event.isHealthy == False:
                assert event.errorCode[0] == "DCGM_FR_CORRUPT_INFOROM"
                assert event.entitiesImpacted[0].entityValue == "0"
                assert event.recommendedAction == platformconnector_pb2.RecommendedAction.COMPONENT_RESET
            else:
                assert event.isHealthy == True
                assert event.checkName != ""
        assert len(dcgm_health_events) * len(gpu_ids) == len(health_events)

        # check if cache is not updated with change no in event
        dcgm_health_events["DCGM_HEALTH_WATCH_INFOROM"] = dcgmtypes.HealthDetails(
            status=dcgmtypes.HealthStatus.FAIL,
            entity_failures={
                0: [
                    dcgm.types.ErrorDetails(
                        code="DCGM_FR_CORRUPT_INFOROM",
                        message="A corrupt InfoROM has been detected in GPU 0. Flash the InfoROM to clear this corruption.",
                    )
                ]
            },
        )

        check_name = platform_connector_test._convert_dcgm_watch_name_to_check_name("DCGM_HEALTH_WATCH_INFOROM")
        dcgm_health_event_key = platform_connector_test._build_cache_key(check_name, "GPU", "0")
        before_insertion_cache_value = platform_connector_test.entity_cache[dcgm_health_event_key]
        cache_length = len(platform_connector_test.entity_cache)
        platform_connector_test.health_event_occurred(dcgm_health_events, gpu_ids)
        health_events = healthEventProcessor.health_events
        assert len(platform_connector_test.entity_cache) == cache_length
        assert (
            platform_connector_test.entity_cache[dcgm_health_event_key].active_errors
            == before_insertion_cache_value.active_errors
        )

        # check if cache is updated with change in event
        dcgm_health_events["DCGM_HEALTH_WATCH_INFOROM"] = dcgmtypes.HealthDetails(
            status=dcgmtypes.HealthStatus.PASS, entity_failures={}
        )

        check_name = platform_connector_test._convert_dcgm_watch_name_to_check_name("DCGM_HEALTH_WATCH_INFOROM")
        cache_length = len(platform_connector_test.entity_cache)
        platform_connector_test.health_event_occurred(dcgm_health_events, gpu_ids)

        dcgm_health_event_key = platform_connector_test._build_cache_key(check_name, "GPU", "0")
        assert dcgm_health_event_key in platform_connector_test.entity_cache
        assert platform_connector_test.entity_cache[dcgm_health_event_key].is_healthy

        server.stop(0)
        os.unlink(temp_file_path)

    def test_health_event_multiple_failures_same_gpu(self):
        """Test that multiple NvLink failures for the same GPU are properly published to gRPC."""
        healthEventProcessor = PlatformConnectorServicer()
        server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
        platformconnector_pb2_grpc.add_PlatformConnectorServicer_to_server(healthEventProcessor, server)
        server.add_insecure_port(f"unix://{socket_path}")
        server.start()

        watcher = dcgm.DCGMWatcher(
            config=dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555",
                poll_interval_seconds=10,
                dcgm_k8s_service_enabled=False,
            ),
            callbacks=[],
        )

        gpu_serials = {
            0: "1650924060039",
            1: "1650924060040",
            2: "1650924060041",
            3: "1650924060042",
            4: "1650924060043",
            5: "1650924060044",
            6: "1650924060045",
            7: "1650924060046",
        }

        exit = Event()
        dcgm_errors_info_dict = {}
        dcgm_errors_info_dict["DCGM_FR_NVLINK_DOWN"] = "COMPONENT_RESET"

        temp_file_path = metadata_file()

        platform_connector_test = platform_connector.PlatformConnectorEventProcessor(
            config=platform_connector.PlatformConnectorConfig(
                socket_path=socket_path,
                node_name=node_name,
                dcgm_errors_info_dict=dcgm_errors_info_dict,
                state_file_path="statefile",
                metadata_path=temp_file_path,
                processing_strategy=platformconnector_pb2.STORE_ONLY,
            ),
            exit=exit,
        )

        # Simulate multiple NvLink failures for GPU 0 (4 links down: 8, 9, 14, 15)
        # This mimics the aggregated message from dcgm.py after the fix
        dcgm_health_events = watcher._get_health_status_dict()
        aggregated_message = (
            "GPU 0's NvLink link 8 is currently down Check DCGM and system logs for errors. Reset GPU. Restart DCGM. Rerun diagnostics.; "
            "GPU 0's NvLink link 9 is currently down Check DCGM and system logs for errors. Reset GPU. Restart DCGM. Rerun diagnostics.; "
            "GPU 0's NvLink link 14 is currently down Check DCGM and system logs for errors. Reset GPU. Restart DCGM. Rerun diagnostics.; "
            "GPU 0's NvLink link 15 is currently down Check DCGM and system logs for errors. Reset GPU. Restart DCGM. Rerun diagnostics."
        )

        dcgm_health_events["DCGM_HEALTH_WATCH_NVLINK"] = dcgmtypes.HealthDetails(
            status=dcgmtypes.HealthStatus.FAIL,
            entity_failures={
                0: [
                    dcgm.types.ErrorDetails(
                        code="DCGM_FR_NVLINK_DOWN",
                        message=aggregated_message,
                    )
                ]
            },
        )

        gpu_ids = [0, 1, 2, 3, 4, 5, 6, 7]
        platform_connector_test.health_event_occurred(dcgm_health_events, gpu_ids)

        health_events = healthEventProcessor.health_events

        # Find the NvLink failure event for GPU 0
        nvlink_failure_event = None
        for event in health_events:
            if (
                event.checkName == "GpuNvlinkWatch"
                and not event.isHealthy
                and event.entitiesImpacted[0].entityValue == "0"
            ):
                nvlink_failure_event = event
                break

        # Verify the event was published
        assert nvlink_failure_event is not None, "NvLink failure event for GPU 0 not found"
        assert nvlink_failure_event.errorCode[0] == "DCGM_FR_NVLINK_DOWN"
        assert nvlink_failure_event.isFatal == True
        assert nvlink_failure_event.isHealthy == False
        assert nvlink_failure_event.entitiesImpacted[0].entityValue == "0"
        assert nvlink_failure_event.recommendedAction == platformconnector_pb2.RecommendedAction.COMPONENT_RESET

        # Verify all 4 NvLink failures are in the message
        assert "link 8" in nvlink_failure_event.message, "Link 8 failure missing from message"
        assert "link 9" in nvlink_failure_event.message, "Link 9 failure missing from message"
        assert "link 14" in nvlink_failure_event.message, "Link 14 failure missing from message"
        assert "link 15" in nvlink_failure_event.message, "Link 15 failure missing from message"

        # Verify messages are properly separated
        assert nvlink_failure_event.message.count(";") == 3, "Expected 3 semicolons separating 4 messages"

        # Verify the complete aggregated message is preserved
        assert nvlink_failure_event.message == aggregated_message

        assert nvlink_failure_event.processingStrategy == platformconnector_pb2.STORE_ONLY

        server.stop(0)
        os.unlink(temp_file_path)

    def test_health_event_multiple_gpus_multiple_failures_each(self):
        """Test full lifecycle of NvLink failures across multiple GPUs:
        Phase 1: Both GPU 0 and GPU 1 fail -> both events published, cache tracks each independently
        Phase 2: Same errors persist -> no re-publish (idempotent)
        Phase 3: GPU 0 recovers, GPU 1 stays unhealthy -> healthy event only for GPU 0
        Phase 4: GPU 1 recovers -> healthy event only for GPU 1
        Phase 5: All healthy, steady state -> no events sent
        """
        metadata_dir = tempfile.TemporaryDirectory()
        self.addCleanup(metadata_dir.cleanup)
        healthEventProcessor = PlatformConnectorServicer()
        server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
        platformconnector_pb2_grpc.add_PlatformConnectorServicer_to_server(healthEventProcessor, server)
        server.add_insecure_port(f"unix://{socket_path}")
        server.start()

        watcher = dcgm.DCGMWatcher(
            config=dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555",
                poll_interval_seconds=10,
                dcgm_k8s_service_enabled=False,
            ),
            callbacks=[],
        )

        gpu_serials = {
            0: "1650924060039",
            1: "1650924060040",
            2: "1650924060041",
            3: "1650924060042",
            4: "1650924060043",
            5: "1650924060044",
            6: "1650924060045",
            7: "1650924060046",
        }

        exit = Event()
        dcgm_errors_info_dict = {}
        dcgm_errors_info_dict["DCGM_FR_NVLINK_DOWN"] = "COMPONENT_RESET"

        platform_connector_test = platform_connector.PlatformConnectorEventProcessor(
            config=platform_connector.PlatformConnectorConfig(
                socket_path=socket_path,
                node_name=node_name,
                dcgm_errors_info_dict=dcgm_errors_info_dict,
                state_file_path="statefile",
                metadata_path=os.path.join(metadata_dir.name, "metadata.json"),
                processing_strategy=platformconnector_pb2.STORE_ONLY,
            ),
            exit=exit,
        )

        # Simulate multiple NvLink failures for GPU 0 and GPU 1
        dcgm_health_events = watcher._get_health_status_dict()

        gpu0_message = (
            "GPU 0's NvLink link 8 is currently down Check DCGM and system logs for errors. Reset GPU. Restart DCGM. Rerun diagnostics.; "
            "GPU 0's NvLink link 9 is currently down Check DCGM and system logs for errors. Reset GPU. Restart DCGM. Rerun diagnostics.; "
            "GPU 0's NvLink link 14 is currently down Check DCGM and system logs for errors. Reset GPU. Restart DCGM. Rerun diagnostics.; "
            "GPU 0's NvLink link 15 is currently down Check DCGM and system logs for errors. Reset GPU. Restart DCGM. Rerun diagnostics."
        )

        gpu1_message = (
            "GPU 1's NvLink link 8 is currently down Check DCGM and system logs for errors. Reset GPU. Restart DCGM. Rerun diagnostics.; "
            "GPU 1's NvLink link 9 is currently down Check DCGM and system logs for errors. Reset GPU. Restart DCGM. Rerun diagnostics.; "
            "GPU 1's NvLink link 12 is currently down Check DCGM and system logs for errors. Reset GPU. Restart DCGM. Rerun diagnostics.; "
            "GPU 1's NvLink link 13 is currently down Check DCGM and system logs for errors. Reset GPU. Restart DCGM. Rerun diagnostics."
        )

        dcgm_health_events["DCGM_HEALTH_WATCH_NVLINK"] = dcgmtypes.HealthDetails(
            status=dcgmtypes.HealthStatus.FAIL,
            entity_failures={
                0: [
                    dcgm.types.ErrorDetails(
                        code="DCGM_FR_NVLINK_DOWN",
                        message=gpu0_message,
                    )
                ],
                1: [
                    dcgm.types.ErrorDetails(
                        code="DCGM_FR_NVLINK_DOWN",
                        message=gpu1_message,
                    )
                ],
            },
        )

        gpu_ids = [0, 1, 2, 3, 4, 5, 6, 7]
        platform_connector_test.health_event_occurred(dcgm_health_events, gpu_ids)

        health_events = healthEventProcessor.health_events

        # Find NvLink failure events for both GPUs
        gpu0_event = None
        gpu1_event = None
        for event in health_events:
            if event.checkName == "GpuNvlinkWatch" and not event.isHealthy:
                if event.entitiesImpacted[0].entityValue == "0":
                    gpu0_event = event
                elif event.entitiesImpacted[0].entityValue == "1":
                    gpu1_event = event

        # Verify GPU 0 event
        assert gpu0_event is not None, "NvLink failure event for GPU 0 not found"
        assert gpu0_event.errorCode[0] == "DCGM_FR_NVLINK_DOWN"
        assert gpu0_event.isFatal == True
        assert gpu0_event.isHealthy == False

        # Verify all 4 NvLink failures for GPU 0
        assert "link 8" in gpu0_event.message
        assert "link 9" in gpu0_event.message
        assert "link 14" in gpu0_event.message
        assert "link 15" in gpu0_event.message
        assert gpu0_event.message.count(";") == 3
        assert gpu0_event.message == gpu0_message
        assert gpu0_event.processingStrategy == platformconnector_pb2.STORE_ONLY

        # Verify GPU 1 event
        assert gpu1_event is not None, "NvLink failure event for GPU 1 not found"
        assert gpu1_event.errorCode[0] == "DCGM_FR_NVLINK_DOWN"
        assert gpu1_event.isFatal == True
        assert gpu1_event.isHealthy == False

        # Verify all 4 NvLink failures for GPU 1
        assert "link 8" in gpu1_event.message
        assert "link 9" in gpu1_event.message
        assert "link 12" in gpu1_event.message
        assert "link 13" in gpu1_event.message
        assert gpu1_event.message.count(";") == 3
        assert gpu1_event.message == gpu1_message
        assert gpu1_event.processingStrategy == platformconnector_pb2.STORE_ONLY

        gpu0_cache_key = platform_connector_test._build_cache_key("GpuNvlinkWatch", "GPU", "0")
        gpu1_cache_key = platform_connector_test._build_cache_key("GpuNvlinkWatch", "GPU", "1")
        assert "DCGM_FR_NVLINK_DOWN" in platform_connector_test.entity_cache[gpu0_cache_key].active_errors
        assert not platform_connector_test.entity_cache[gpu0_cache_key].is_healthy
        assert "DCGM_FR_NVLINK_DOWN" in platform_connector_test.entity_cache[gpu1_cache_key].active_errors
        assert not platform_connector_test.entity_cache[gpu1_cache_key].is_healthy

        # --- Phase 2: Same errors persist -> no re-publish ---
        healthEventProcessor.health_events = None
        platform_connector_test.health_event_occurred(dcgm_health_events, gpu_ids)
        assert healthEventProcessor.health_events is None, "Duplicate errors should not be re-published"

        # --- Phase 3: GPU 0 recovers, GPU 1 stays unhealthy ---
        dcgm_health_events["DCGM_HEALTH_WATCH_NVLINK"] = dcgmtypes.HealthDetails(
            status=dcgmtypes.HealthStatus.FAIL,
            entity_failures={
                1: [
                    dcgm.types.ErrorDetails(
                        code="DCGM_FR_NVLINK_DOWN",
                        message=gpu1_message,
                    )
                ],
            },
        )

        healthEventProcessor.health_events = None
        platform_connector_test.health_event_occurred(dcgm_health_events, gpu_ids)
        recovery_events = healthEventProcessor.health_events

        gpu0_recovery = None
        gpu1_unexpected_recovery = None
        gpu1_unexpected_failure = None
        for event in recovery_events:
            if event.checkName == "GpuNvlinkWatch":
                if event.entitiesImpacted[0].entityValue == "0" and event.isHealthy:
                    gpu0_recovery = event
                elif event.entitiesImpacted[0].entityValue == "1" and event.isHealthy:
                    gpu1_unexpected_recovery = event
                elif event.entitiesImpacted[0].entityValue == "1" and not event.isHealthy:
                    gpu1_unexpected_failure = event

        assert gpu0_recovery is not None, "Healthy event should be sent for GPU 0 recovery"
        assert gpu0_recovery.isHealthy == True
        assert gpu0_recovery.isFatal == False
        assert gpu1_unexpected_recovery is None, "GPU 1 should NOT get a healthy event (still failing)"
        assert gpu1_unexpected_failure is None, "GPU 1 should NOT get a duplicate failure event"

        assert platform_connector_test.entity_cache[gpu0_cache_key].is_healthy
        assert not platform_connector_test.entity_cache[gpu1_cache_key].is_healthy
        assert "DCGM_FR_NVLINK_DOWN" in platform_connector_test.entity_cache[gpu1_cache_key].active_errors

        # --- Phase 4: GPU 1 also recovers ---
        dcgm_health_events["DCGM_HEALTH_WATCH_NVLINK"] = dcgmtypes.HealthDetails(
            status=dcgmtypes.HealthStatus.PASS,
            entity_failures={},
        )

        healthEventProcessor.health_events = None
        platform_connector_test.health_event_occurred(dcgm_health_events, gpu_ids)
        final_recovery_events = healthEventProcessor.health_events

        gpu1_recovery = None
        gpu0_dup_recovery = None
        for event in final_recovery_events:
            if event.checkName == "GpuNvlinkWatch" and event.isHealthy:
                if event.entitiesImpacted[0].entityValue == "1":
                    gpu1_recovery = event
                elif event.entitiesImpacted[0].entityValue == "0":
                    gpu0_dup_recovery = event

        assert gpu1_recovery is not None, "Healthy event should be sent for GPU 1 recovery"
        assert gpu1_recovery.isHealthy == True
        assert gpu0_dup_recovery is None, "GPU 0 should NOT get a duplicate healthy event (already recovered)"

        assert platform_connector_test.entity_cache[gpu0_cache_key].is_healthy
        assert platform_connector_test.entity_cache[gpu1_cache_key].is_healthy

        # --- Phase 5: Steady state -> no events ---
        healthEventProcessor.health_events = None
        platform_connector_test.health_event_occurred(dcgm_health_events, gpu_ids)
        assert healthEventProcessor.health_events is None, "No events should be sent when all cached as healthy"

        server.stop(0)

    def test_health_event_multiple_recommended_action_override(self):
        """Test that only events with PCI and GPU_UUID are published with the COMPONENT_RESET action"""
        healthEventProcessor = PlatformConnectorServicer()
        server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
        platformconnector_pb2_grpc.add_PlatformConnectorServicer_to_server(healthEventProcessor, server)
        server.add_insecure_port(f"unix://{socket_path}")
        server.start()

        watcher = dcgm.DCGMWatcher(
            config=dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555",
                poll_interval_seconds=10,
                dcgm_k8s_service_enabled=False,
            ),
            callbacks=[],
        )

        gpu_serials = {
            0: "1650924060039",
            1: "1650924060040",
            2: "1650924060041",
            3: "1650924060042",
            4: "1650924060043",
            5: "1650924060044",
            6: "1650924060045",
            7: "1650924060046",
        }

        exit = Event()
        dcgm_errors_info_dict = {}
        dcgm_errors_info_dict["DCGM_FR_NVLINK_DOWN"] = "COMPONENT_RESET"

        temp_file_path = metadata_file()

        platform_connector_test = platform_connector.PlatformConnectorEventProcessor(
            config=platform_connector.PlatformConnectorConfig(
                socket_path=socket_path,
                node_name=node_name,
                dcgm_errors_info_dict=dcgm_errors_info_dict,
                state_file_path="statefile",
                metadata_path=temp_file_path,
                processing_strategy=platformconnector_pb2.STORE_ONLY,
            ),
            exit=exit,
        )

        # Simulate multiple NvLink failures for GPU 0 and GPU 1
        dcgm_health_events = watcher._get_health_status_dict()

        gpu0_message = (
            "GPU 0's NvLink link 8 is currently down Check DCGM and system logs for errors. Reset GPU. Restart DCGM. Rerun diagnostics.; "
            "GPU 0's NvLink link 9 is currently down Check DCGM and system logs for errors. Reset GPU. Restart DCGM. Rerun diagnostics.; "
            "GPU 0's NvLink link 14 is currently down Check DCGM and system logs for errors. Reset GPU. Restart DCGM. Rerun diagnostics.; "
            "GPU 0's NvLink link 15 is currently down Check DCGM and system logs for errors. Reset GPU. Restart DCGM. Rerun diagnostics."
        )

        gpu1_message = (
            "GPU 1's NvLink link 8 is currently down Check DCGM and system logs for errors. Reset GPU. Restart DCGM. Rerun diagnostics.; "
            "GPU 1's NvLink link 9 is currently down Check DCGM and system logs for errors. Reset GPU. Restart DCGM. Rerun diagnostics.; "
            "GPU 1's NvLink link 12 is currently down Check DCGM and system logs for errors. Reset GPU. Restart DCGM. Rerun diagnostics.; "
            "GPU 1's NvLink link 13 is currently down Check DCGM and system logs for errors. Reset GPU. Restart DCGM. Rerun diagnostics."
        )

        dcgm_health_events["DCGM_HEALTH_WATCH_NVLINK"] = dcgmtypes.HealthDetails(
            status=dcgmtypes.HealthStatus.FAIL,
            entity_failures={
                0: [
                    dcgm.types.ErrorDetails(
                        code="DCGM_FR_NVLINK_DOWN",
                        message=gpu0_message,
                    )
                ],
                1: [
                    dcgm.types.ErrorDetails(
                        code="DCGM_FR_NVLINK_DOWN",
                        message=gpu1_message,
                    )
                ],
            },
        )

        gpu_ids = [0, 1, 2, 3, 4, 5, 6, 7]
        platform_connector_test.health_event_occurred(dcgm_health_events, gpu_ids)

        health_events = healthEventProcessor.health_events

        # Find NvLink failure events for both GPUs
        gpu0_event = None
        gpu1_event = None
        for event in health_events:
            if event.checkName == "GpuNvlinkWatch" and not event.isHealthy:
                if event.entitiesImpacted[0].entityValue == "0":
                    gpu0_event = event
                elif event.entitiesImpacted[0].entityValue == "1":
                    gpu1_event = event

        # Verify GPU 0 event
        assert gpu0_event is not None, "NvLink failure event for GPU 0 not found"
        assert gpu0_event.errorCode[0] == "DCGM_FR_NVLINK_DOWN"
        assert gpu0_event.isFatal == True
        assert gpu0_event.isHealthy == False

        # Verify all 4 NvLink failures for GPU 0
        assert "link 8" in gpu0_event.message
        assert "link 9" in gpu0_event.message
        assert "link 14" in gpu0_event.message
        assert "link 15" in gpu0_event.message
        assert gpu0_event.message.count(";") == 3
        assert gpu0_event.message == gpu0_message
        assert gpu0_event.processingStrategy == platformconnector_pb2.STORE_ONLY
        # Metadata collector includes PCI and GPU_UUID only for GPU 0.
        # Since the PCI and GPU_UUID are present in entitiesImpacted, the
        # recommendedAction will not be overridden from COMPONENT_RESET.
        assert gpu0_event.recommendedAction == platformconnector_pb2.COMPONENT_RESET
        assert len(gpu0_event.entitiesImpacted) == 3

        # Verify GPU 1 event
        assert gpu1_event is not None, "NvLink failure event for GPU 1 not found"
        assert gpu1_event.errorCode[0] == "DCGM_FR_NVLINK_DOWN"
        assert gpu1_event.isFatal == True
        assert gpu1_event.isHealthy == False
        # Since the PCI and GPU_UUID are not present in entitiesImpacted for
        # GPU 1, the recommendedAction will be overridden from COMPONENT_RESET
        # to RESTART_VM.
        assert gpu1_event.recommendedAction == platformconnector_pb2.RESTART_VM
        assert len(gpu1_event.entitiesImpacted) == 1

        # Verify all 4 NvLink failures for GPU 1
        assert "link 8" in gpu1_event.message
        assert "link 9" in gpu1_event.message
        assert "link 12" in gpu1_event.message
        assert "link 13" in gpu1_event.message
        assert gpu1_event.message.count(";") == 3
        assert gpu1_event.message == gpu1_message
        assert gpu1_event.processingStrategy == platformconnector_pb2.STORE_ONLY

        server.stop(0)
        os.unlink(temp_file_path)

    @staticmethod
    def _metadata_with_gpus(*gpus: tuple[int, str, str]) -> dict:
        """gpu_metadata.json content with one entry per (gpu_id, uuid, pci_address)."""
        metadata = sample_metadata()
        metadata["gpus"] = [
            {
                "gpu_id": gpu_id,
                "uuid": uuid,
                "pci_address": pci_address,
                "serial_number": f"SN-GPU-{gpu_id}",
                "device_name": "NVIDIA H100 80GB HBM3",
                "nvlinks": [],
            }
            for gpu_id, uuid, pci_address in gpus
        ]
        return metadata

    def _processor_on_metadata(
        self, metadata: dict, gpu_ids: list[int]
    ) -> tuple[Callable[[dict], None], Callable[..., list[platformconnector_pb2.HealthEvent]]]:
        """Starts the event processor on a metadata file that holds metadata, like the previous boot's
        file after a reboot. Returns rewrite(metadata), which replaces the file the way metadata-collector
        does, and poll(failing, codes), which runs one poll that reports codes, a double-bit ECC error
        unless given, on the GPU id failing, or the codes that failing maps each GPU id to, or every watch
        healthy when failing is None, and returns the events that poll published."""
        metadata_dir = tempfile.TemporaryDirectory()
        self.addCleanup(metadata_dir.cleanup)
        metadata_path = os.path.join(metadata_dir.name, "gpu_metadata.json")

        def write_like_metadata_collector(metadata: dict) -> None:
            tmp_path = metadata_path + ".tmp"
            with open(tmp_path, "w") as f:
                json.dump(metadata, f)
            os.rename(tmp_path, metadata_path)

        healthEventProcessor = PlatformConnectorServicer()
        server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
        platformconnector_pb2_grpc.add_PlatformConnectorServicer_to_server(healthEventProcessor, server)
        server.add_insecure_port(f"unix://{socket_path}")
        server.start()
        self.addCleanup(server.stop, 0)

        watcher = dcgm.DCGMWatcher(
            config=dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555",
                poll_interval_seconds=10,
                dcgm_k8s_service_enabled=False,
            ),
            callbacks=[],
        )

        # After a reboot the hostPath still holds the previous boot's file.
        write_like_metadata_collector(metadata)
        processor = platform_connector.PlatformConnectorEventProcessor(
            config=platform_connector.PlatformConnectorConfig(
                socket_path=socket_path,
                node_name=node_name,
                dcgm_errors_info_dict={"DCGM_FR_VOLATILE_DBE_DETECTED": "COMPONENT_RESET"},
                state_file_path=os.path.join(metadata_dir.name, "statefile"),
                metadata_path=metadata_path,
                processing_strategy=platformconnector_pb2.EXECUTE_REMEDIATION,
            ),
            exit=Event(),
        )
        self.addCleanup(processor.close)

        def poll(
            failing: int | dict[int, tuple[str, ...]] | None,
            codes: tuple[str, ...] = ("DCGM_FR_VOLATILE_DBE_DETECTED",),
        ) -> list[platformconnector_pb2.HealthEvent]:
            dcgm_health_events = watcher._get_health_status_dict()
            failing_codes = {failing: codes} if isinstance(failing, int) else failing or {}
            if failing_codes:
                dcgm_health_events["DCGM_HEALTH_WATCH_MEM"] = dcgmtypes.HealthDetails(
                    status=dcgmtypes.HealthStatus.FAIL,
                    entity_failures={
                        gpu_id: [
                            dcgm.types.ErrorDetails(code=code, message=f"{code} on GPU {gpu_id}") for code in gpu_codes
                        ]
                        for gpu_id, gpu_codes in failing_codes.items()
                    },
                )
            healthEventProcessor.health_events = None
            processor.health_event_occurred(dcgm_health_events, gpu_ids)
            return list(healthEventProcessor.health_events or [])

        return write_like_metadata_collector, poll

    def _fault_after_metadata_rewrite(
        self, metadata_before: dict, metadata_after: dict, gpu_ids: list[int], failing_gpu_id: int
    ) -> platformconnector_pb2.HealthEvent:
        """Publishes a healthy poll with metadata_before on disk, replaces the file with metadata_after
        the way metadata-collector does, then publishes a double-bit ECC error on failing_gpu_id and
        returns the fault event."""
        rewrite, poll = self._processor_on_metadata(metadata_before, gpu_ids)

        # The first poll finds every watch healthy and reads the file for the healthy events.
        poll(None)

        # metadata-collector starts, collects and replaces the file.
        rewrite(metadata_after)

        faults = [event for event in poll(failing_gpu_id) if not event.isHealthy]
        assert len(faults) == 1
        return faults[0]

    def test_health_event_names_gpu_from_rewritten_metadata(self) -> None:
        """A fault on the board swapped into slot 0 must name that board's UUID, not the UUID of the
        board the previous boot's file lists there. Partial drains and GPU resets go by that UUID."""
        fault = self._fault_after_metadata_rewrite(
            metadata_before=self._metadata_with_gpus(
                (0, "GPU-aaaaaaaa-0000-0000-0000-000000000000", "0000:17:00.0"),
                (1, "GPU-bbbbbbbb-0000-0000-0000-000000000000", "0000:2a:00.0"),
            ),
            metadata_after=self._metadata_with_gpus(
                (0, "GPU-cccccccc-0000-0000-0000-000000000000", "0000:17:00.0"),
                (1, "GPU-bbbbbbbb-0000-0000-0000-000000000000", "0000:2a:00.0"),
            ),
            gpu_ids=[0, 1],
            failing_gpu_id=0,
        )

        entities = {entity.entityType: entity.entityValue for entity in fault.entitiesImpacted}
        assert entities == {
            "GPU": "0",
            "PCI": "0000:17:00.0",
            "GPU_UUID": "GPU-cccccccc-0000-0000-0000-000000000000",
        }
        assert fault.recommendedAction == platformconnector_pb2.COMPONENT_RESET

    def test_health_event_names_pci_from_rewritten_metadata_when_a_gpu_is_missing(self) -> None:
        """When the board at 2a:00 does not come up after the reboot, DCGM id 1 is the board at 3d:00.
        A fault on id 1 must name 3d:00 and its UUID, not the slot of the board that is gone."""
        fault = self._fault_after_metadata_rewrite(
            metadata_before=self._metadata_with_gpus(
                (0, "GPU-00000000-0000-0000-0000-000000000000", "0000:17:00.0"),
                (1, "GPU-11111111-0000-0000-0000-000000000000", "0000:2a:00.0"),
                (2, "GPU-22222222-0000-0000-0000-000000000000", "0000:3d:00.0"),
            ),
            metadata_after=self._metadata_with_gpus(
                (0, "GPU-00000000-0000-0000-0000-000000000000", "0000:17:00.0"),
                (1, "GPU-22222222-0000-0000-0000-000000000000", "0000:3d:00.0"),
            ),
            gpu_ids=[0, 1],
            failing_gpu_id=1,
        )

        entities = {entity.entityType: entity.entityValue for entity in fault.entitiesImpacted}
        assert entities == {
            "GPU": "1",
            "PCI": "0000:3d:00.0",
            "GPU_UUID": "GPU-22222222-0000-0000-0000-000000000000",
        }

    def test_health_event_recovery_after_metadata_rewrite_names_the_gpu_of_its_fault(self) -> None:
        """Faults published from the previous boot's file name the slot of the board that is gone. After the
        rewrite, the recovery of one error code and the recovery of the GPU must name that slot: a recovery
        that names 3d:00 leaves the fault on 2a:00 in fault-quarantine and in the node condition."""
        dbe, pages = "DCGM_FR_VOLATILE_DBE_DETECTED", "DCGM_FR_PENDING_PAGE_RETIREMENTS"
        rewrite, poll = self._processor_on_metadata(
            self._metadata_with_gpus(
                (0, "GPU-00000000-0000-0000-0000-000000000000", "0000:17:00.0"),
                (1, "GPU-11111111-0000-0000-0000-000000000000", "0000:2a:00.0"),
                (2, "GPU-22222222-0000-0000-0000-000000000000", "0000:3d:00.0"),
            ),
            gpu_ids=[0, 1],
        )

        def entities(event: platformconnector_pb2.HealthEvent) -> dict[str, str]:
            return {entity.entityType: entity.entityValue for entity in event.entitiesImpacted}

        faults = [entities(event) for event in poll(1, (dbe, pages)) if not event.isHealthy]
        # The previous boot's file lists the board at 2a:00 as DCGM id 1.
        assert [fault["PCI"] for fault in faults] == ["0000:2a:00.0", "0000:2a:00.0"]

        rewrite(
            self._metadata_with_gpus(
                (0, "GPU-00000000-0000-0000-0000-000000000000", "0000:17:00.0"),
                (1, "GPU-22222222-0000-0000-0000-000000000000", "0000:3d:00.0"),
            )
        )
        # The double-bit error clears while the page retirements stay pending.
        recoveries = [event for event in poll(1, (pages,)) if event.isHealthy]
        assert [(list(event.errorCode), entities(event)) for event in recoveries] == [([dbe], faults[0])]
        # Then the GPU recovers.
        assert faults[0] in [entities(event) for event in poll(None)]

    def test_health_event_fault_is_published_again_for_the_gpu_in_rewritten_metadata(self) -> None:
        """A fault that lasts across the rewrite is published again for the board now in slot 0, so a GPU
        reset goes to that board. A copy without a UUID or PCI address for slot 0 names no other board.
        The event for the old board stays active while the fault lasts. When the fault clears, both events
        are recovered."""
        rewrite, poll = self._processor_on_metadata(
            self._metadata_with_gpus(
                (0, "GPU-aaaaaaaa-0000-0000-0000-000000000000", "0000:17:00.0"),
                (1, "GPU-bbbbbbbb-0000-0000-0000-000000000000", "0000:2a:00.0"),
            ),
            gpu_ids=[0, 1],
        )
        poll(0)
        rewrite(
            self._metadata_with_gpus(
                (0, "GPU-cccccccc-0000-0000-0000-000000000000", "0000:17:00.0"),
                (1, "GPU-bbbbbbbb-0000-0000-0000-000000000000", "0000:2a:00.0"),
            )
        )

        def uuid(event: platformconnector_pb2.HealthEvent) -> str | None:
            uuids = [entity.entityValue for entity in event.entitiesImpacted if entity.entityType == "GPU_UUID"]
            return uuids[0] if uuids else None

        events = poll(0)
        assert len(events) == 1 and not events[0].isHealthy, events
        assert uuid(events[0]) == "GPU-cccccccc-0000-0000-0000-000000000000"
        assert events[0].recommendedAction == platformconnector_pb2.COMPONENT_RESET

        rewrite(self._metadata_with_gpus((0, "", ""), (1, "GPU-bbbbbbbb-0000-0000-0000-000000000000", "0000:2a:00.0")))
        assert poll(0) == []

        recoveries = poll(None)
        assert all(event.isHealthy for event in recoveries)
        assert sorted(uuid(event) for event in recoveries) == [
            "GPU-aaaaaaaa-0000-0000-0000-000000000000",
            "GPU-cccccccc-0000-0000-0000-000000000000",
        ]

    def test_health_event_recovery_keeps_the_published_uuid_after_metadata_is_rewritten(self) -> None:
        """When the board at 17:00 does not come up after the reboot, the board at 2a:00 becomes DCGM id 0.
        The faults of id 1 published from the previous boot's file name the UUID of that board. Their
        recoveries name the same entities, with that UUID, so they do not match the fault of id 0, which
        names another GPU index."""
        dbe, pages = "DCGM_FR_VOLATILE_DBE_DETECTED", "DCGM_FR_PENDING_PAGE_RETIREMENTS"
        uuid_a, uuid_b = "GPU-aaaaaaaa-0000-0000-0000-000000000000", "GPU-bbbbbbbb-0000-0000-0000-000000000000"
        rewrite, poll = self._processor_on_metadata(
            self._metadata_with_gpus(
                (0, "GPU-00000000-0000-0000-0000-000000000000", "0000:17:00.0"),
                (1, uuid_a, "0000:2a:00.0"),
                (2, uuid_b, "0000:3d:00.0"),
            ),
            gpu_ids=[0, 1],
        )

        def events(failing: dict[int, tuple[str, ...]]) -> list[tuple[bool, list[str], dict[str, str]]]:
            return [
                (
                    event.isHealthy,
                    list(event.errorCode),
                    {entity.entityType: entity.entityValue for entity in event.entitiesImpacted},
                )
                for event in poll(failing)
            ]

        poll(1, (dbe, pages))
        rewrite(self._metadata_with_gpus((0, uuid_a, "0000:2a:00.0"), (1, uuid_b, "0000:3d:00.0")))
        # Board a, now id 0, fails too, and the faults of id 1 are published again for board b.
        board_a = {"GPU": "0", "PCI": "0000:2a:00.0", "GPU_UUID": uuid_a}
        board_b = {"GPU": "1", "PCI": "0000:3d:00.0", "GPU_UUID": uuid_b}
        assert events({0: (dbe,), 1: (dbe, pages)}) == [
            (False, [dbe], board_a),
            (False, [dbe], board_b),
            (False, [pages], board_b),
        ]

        old_slot = {"GPU": "1", "PCI": "0000:2a:00.0", "GPU_UUID": uuid_a}
        # The double-bit error of id 1 clears while its page retirements stay pending.
        assert events({0: (dbe,), 1: (pages,)}) == [(True, [dbe], old_slot), (True, [dbe], board_b)]
        # Then id 1 recovers while board a still fails.
        assert events({0: (dbe,)}) == [(True, [], old_slot), (True, [], board_b)]

    def test_health_event_poll_checks_metadata_file_once(self) -> None:
        """A poll looks up every GPU once per watch but checks the metadata file only once."""
        with self._running_connector() as (servicer, processor):
            watcher = dcgm.DCGMWatcher(
                config=dcgm.types.DCGMWatcherConfig(
                    addr="localhost:5555",
                    poll_interval_seconds=10,
                    dcgm_k8s_service_enabled=False,
                ),
                callbacks=[],
            )
            metadata_path = processor._metadata_reader._path
            stat_calls = []
            real_stat = os.stat

            def counting_stat(path: Any, *args: Any, **kwargs: Any) -> os.stat_result:
                if path == metadata_path:
                    stat_calls.append(path)
                return real_stat(path, *args, **kwargs)

            with unittest.mock.patch.object(os, "stat", counting_stat):
                processor.health_event_occurred(watcher._get_health_status_dict(), [0, 1, 2, 3, 4, 5, 6, 7])

            assert servicer.health_events is not None
            assert len(stat_calls) == 1

    def test_dcgm_connectivity_failed(self):
        """Test that GpuDcgmConnectivityFailure health event is sent when DCGM connectivity fails."""
        import tempfile
        import os

        metadata_dir = tempfile.TemporaryDirectory()
        self.addCleanup(metadata_dir.cleanup)
        # Create a temporary state file with test boot ID
        with tempfile.NamedTemporaryFile(mode="w", delete=False, suffix="_test_state") as f:
            f.write("test_boot_id")
            state_file_path = f.name

        try:
            healthEventProcessor = PlatformConnectorServicer()
            server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
            platformconnector_pb2_grpc.add_PlatformConnectorServicer_to_server(healthEventProcessor, server)
            server.add_insecure_port(f"unix://{socket_path}")
            server.start()

            exit = Event()

            dcgm_errors_info_dict = {}

            platform_connector_processor = platform_connector.PlatformConnectorEventProcessor(
                config=platform_connector.PlatformConnectorConfig(
                    socket_path=socket_path,
                    node_name=node_name,
                    dcgm_errors_info_dict=dcgm_errors_info_dict,
                    state_file_path=state_file_path,
                    metadata_path=os.path.join(metadata_dir.name, "metadata.json"),
                    processing_strategy=platformconnector_pb2.STORE_ONLY,
                ),
                exit=exit,
            )

            # Trigger connectivity failure
            platform_connector_processor.dcgm_connectivity_failed()
            time.sleep(1)  # Allow time for event to be sent

            # Verify the health events
            health_events = healthEventProcessor.health_events
            assert len(health_events) == 1

            for i, event in enumerate(health_events):
                assert event.checkName == "GpuDcgmConnectivityFailure"
                assert event.isFatal == True
                assert event.isHealthy == False
                assert event.errorCode == ["DCGM_CONNECTIVITY_ERROR"]
                assert event.message == "Failed to connect to DCGM for health check"
                assert event.recommendedAction == platformconnector_pb2.CONTACT_SUPPORT
                assert event.nodeName == node_name
                assert event.entitiesImpacted == []
                assert event.processingStrategy == platformconnector_pb2.STORE_ONLY

            server.stop(0)
        finally:
            # Clean up the temporary state file
            if os.path.exists(state_file_path):
                os.unlink(state_file_path)

    def test_dcgm_connectivity_restored(self):
        """Test that connectivity restored event is sent when DCGM connectivity is restored."""
        metadata_dir = tempfile.TemporaryDirectory()
        self.addCleanup(metadata_dir.cleanup)
        healthEventProcessor = PlatformConnectorServicer()
        server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
        platformconnector_pb2_grpc.add_PlatformConnectorServicer_to_server(healthEventProcessor, server)
        server.add_insecure_port(f"unix://{socket_path}")
        server.start()
        exit = Event()

        dcgm_errors_info_dict = {}

        platform_connector_processor = platform_connector.PlatformConnectorEventProcessor(
            config=platform_connector.PlatformConnectorConfig(
                socket_path=socket_path,
                node_name=node_name,
                dcgm_errors_info_dict=dcgm_errors_info_dict,
                state_file_path="statefile",
                metadata_path=os.path.join(metadata_dir.name, "metadata.json"),
                processing_strategy=platformconnector_pb2.EXECUTE_REMEDIATION,
            ),
            exit=exit,
        )

        timestamp = Timestamp()
        timestamp.GetCurrentTime()
        platform_connector_processor.clear_dcgm_connectivity_failure(timestamp)
        time.sleep(1)

        # The events should include connectivity restored
        health_events = healthEventProcessor.health_events

        # Find the connectivity restored event
        restored_event = None
        for event in health_events:
            if event.checkName == "GpuDcgmConnectivityFailure" and event.isHealthy == True:
                restored_event = event
                break

        assert (
            restored_event is not None
        ), f"No restored event found. Events: {[f'{e.checkName}:{e.isHealthy}' for e in health_events]}"
        assert restored_event.isFatal == False
        assert restored_event.isHealthy == True
        assert restored_event.errorCode == []
        assert restored_event.message == "DCGM connectivity reported no errors"
        assert restored_event.recommendedAction == platformconnector_pb2.NONE
        assert restored_event.processingStrategy == platformconnector_pb2.EXECUTE_REMEDIATION

        server.stop(0)

    def test_nonfatal_event_lifecycle_downgrade_and_native(self):
        """Test the full lifecycle of non-fatal events from two sources:
        1. MEM watch with DCGM_FR_XID_ERROR (recommendedAction=NONE → non-fatal)
        2. THERMAL watch with DCGM_FR_TEMP_VIOLATION (recommendedAction=NONE → non-fatal)
        Both should be published on state change and suppressed when unchanged.
        On recovery, healthy events are sent for all watches to clear state in
        the platform connector.
        """
        healthEventProcessor = PlatformConnectorServicer()
        server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
        platformconnector_pb2_grpc.add_PlatformConnectorServicer_to_server(healthEventProcessor, server)
        server.add_insecure_port(f"unix://{socket_path}")
        server.start()

        watcher = dcgm.DCGMWatcher(
            config=dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555",
                poll_interval_seconds=10,
                dcgm_k8s_service_enabled=False,
            ),
            callbacks=[],
        )

        exit = Event()
        dcgm_errors_info_dict = {
            "DCGM_FR_XID_ERROR": "NONE",
            "DCGM_FR_TEMP_VIOLATION": "NONE",
        }

        temp_file_path = metadata_file()

        platform_connector_test = platform_connector.PlatformConnectorEventProcessor(
            config=platform_connector.PlatformConnectorConfig(
                socket_path=socket_path,
                node_name=node_name,
                dcgm_errors_info_dict=dcgm_errors_info_dict,
                state_file_path="statefile",
                metadata_path=temp_file_path,
                processing_strategy=platformconnector_pb2.STORE_ONLY,
            ),
            exit=exit,
        )

        try:
            # --- Phase 1: Both watches go unhealthy ---
            # MEM fails with DCGM_FR_XID_ERROR (recommendedAction=NONE → non-fatal)
            # THERMAL fails with DCGM_FR_TEMP_VIOLATION (recommendedAction=NONE → non-fatal)
            dcgm_health_events = watcher._get_health_status_dict()
            dcgm_health_events["DCGM_HEALTH_WATCH_MEM"] = dcgmtypes.HealthDetails(
                status=dcgmtypes.HealthStatus.FAIL,
                entity_failures={
                    4: [
                        dcgm.types.ErrorDetails(
                            code="DCGM_FR_XID_ERROR",
                            message="ErrorCode:DCGM_FR_XID_ERROR GPU:4 PCI:0000:c4:00.0 "
                            "Detected XID 31 for GPU 4 .Recommended Action=NONE;",
                        )
                    ]
                },
            )
            dcgm_health_events["DCGM_HEALTH_WATCH_THERMAL"] = dcgmtypes.HealthDetails(
                status=dcgmtypes.HealthStatus.FAIL,
                entity_failures={
                    2: [
                        dcgm.types.ErrorDetails(
                            code="DCGM_FR_TEMP_VIOLATION",
                            message="GPU 2 temperature exceeds threshold",
                        )
                    ]
                },
            )

            gpu_ids = [0, 1, 2, 3, 4, 5, 6, 7]
            platform_connector_test.health_event_occurred(dcgm_health_events, gpu_ids)
            health_events = healthEventProcessor.health_events

            # Verify non-fatal (MEM watch, GPU 4, recommendedAction=NONE)
            mem_failure = None
            for event in health_events:
                if (
                    event.checkName == "GpuMemWatch"
                    and not event.isHealthy
                    and event.entitiesImpacted[0].entityValue == "4"
                ):
                    mem_failure = event
                    break

            assert mem_failure is not None, "GpuMemWatch failure event for GPU 4 not found"
            assert not mem_failure.isFatal, "Event with recommendedAction=NONE should be non-fatal"
            assert mem_failure.errorCode[0] == "DCGM_FR_XID_ERROR"
            assert mem_failure.recommendedAction == platformconnector_pb2.NONE

            mem_cache_key = platform_connector_test._build_cache_key("GpuMemWatch", "GPU", "4")
            assert "DCGM_FR_XID_ERROR" in platform_connector_test.entity_cache[mem_cache_key].active_errors
            assert not platform_connector_test.entity_cache[mem_cache_key].is_healthy

            # Verify non-fatal (THERMAL watch, GPU 2, recommendedAction=NONE)
            thermal_failure = None
            for event in health_events:
                if (
                    event.checkName == "GpuThermalWatch"
                    and not event.isHealthy
                    and event.entitiesImpacted[0].entityValue == "2"
                ):
                    thermal_failure = event
                    break

            assert thermal_failure is not None, "GpuThermalWatch failure event for GPU 2 not found"
            assert not thermal_failure.isFatal, "Event with recommendedAction=NONE should be non-fatal"
            assert thermal_failure.errorCode[0] == "DCGM_FR_TEMP_VIOLATION"
            assert thermal_failure.recommendedAction == platformconnector_pb2.NONE

            thermal_cache_key = platform_connector_test._build_cache_key("GpuThermalWatch", "GPU", "2")
            assert "DCGM_FR_TEMP_VIOLATION" in platform_connector_test.entity_cache[thermal_cache_key].active_errors
            assert not platform_connector_test.entity_cache[thermal_cache_key].is_healthy

            # --- Phase 2: Same errors persist — should NOT be re-published (no state change) ---
            healthEventProcessor.health_events = None
            platform_connector_test.health_event_occurred(dcgm_health_events, gpu_ids)
            assert (
                healthEventProcessor.health_events is None
            ), "Non-fatal unhealthy events should not be re-published when cache state unchanged"

            # --- Phase 3: Both watches recover ---
            # Both MEM and THERMAL have recommendedAction=NONE → non-fatal
            # Healthy events are sent for all recoveries to clear the state in platform connector
            dcgm_health_events["DCGM_HEALTH_WATCH_MEM"] = dcgmtypes.HealthDetails(
                status=dcgmtypes.HealthStatus.PASS,
                entity_failures={},
            )
            dcgm_health_events["DCGM_HEALTH_WATCH_THERMAL"] = dcgmtypes.HealthDetails(
                status=dcgmtypes.HealthStatus.PASS,
                entity_failures={},
            )
            healthEventProcessor.health_events = None
            platform_connector_test.health_event_occurred(dcgm_health_events, gpu_ids)
            recovery_events = healthEventProcessor.health_events

            mem_recovery = None
            thermal_recovery = None
            for event in recovery_events:
                if (
                    event.checkName == "GpuMemWatch"
                    and event.isHealthy
                    and event.entitiesImpacted[0].entityValue == "4"
                ):
                    mem_recovery = event
                if (
                    event.checkName == "GpuThermalWatch"
                    and event.isHealthy
                    and event.entitiesImpacted[0].entityValue == "2"
                ):
                    thermal_recovery = event

            assert mem_recovery is not None, "Healthy event must be sent for MEM recovery"
            assert thermal_recovery is not None, "Healthy event must be sent for THERMAL recovery"

            assert platform_connector_test.entity_cache[mem_cache_key].is_healthy
            assert platform_connector_test.entity_cache[thermal_cache_key].is_healthy

            # --- Phase 4: Steady state — no events sent (all cached as healthy) ---
            healthEventProcessor.health_events = None
            platform_connector_test.health_event_occurred(dcgm_health_events, gpu_ids)
            assert (
                healthEventProcessor.health_events is None
            ), "No events should be sent when all watches are healthy and cached"
        finally:
            server.stop(0)
            if os.path.exists(temp_file_path):
                os.unlink(temp_file_path)

    def test_fatal_error_lifecycle_when_recommended_action_requires_remediation(self):
        """Test that an error with recommendedAction != NONE is treated as fatal.

        DCGM_FR_POWER_UNREADABLE maps to RESTART_VM (not NONE), so isFatal=True
        and the event creates a node condition. On recovery, a healthy event is
        sent to clear the condition.
        """
        healthEventProcessor = PlatformConnectorServicer()
        server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
        platformconnector_pb2_grpc.add_PlatformConnectorServicer_to_server(healthEventProcessor, server)
        server.add_insecure_port(f"unix://{socket_path}")
        server.start()

        watcher = dcgm.DCGMWatcher(
            config=dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555",
                poll_interval_seconds=10,
                dcgm_k8s_service_enabled=False,
            ),
            callbacks=[],
        )

        exit = Event()
        dcgm_errors_info_dict = {
            "DCGM_FR_POWER_UNREADABLE": "RESTART_VM",
        }

        temp_file_path = metadata_file()

        platform_connector_test = platform_connector.PlatformConnectorEventProcessor(
            config=platform_connector.PlatformConnectorConfig(
                socket_path=socket_path,
                node_name=node_name,
                dcgm_errors_info_dict=dcgm_errors_info_dict,
                state_file_path="statefile",
                metadata_path=temp_file_path,
                processing_strategy=platformconnector_pb2.STORE_ONLY,
            ),
            exit=exit,
        )

        try:
            dcgm_health_events = watcher._get_health_status_dict()
            dcgm_health_events["DCGM_HEALTH_WATCH_POWER"] = dcgmtypes.HealthDetails(
                status=dcgmtypes.HealthStatus.FAIL,
                entity_failures={
                    3: [
                        dcgm.types.ErrorDetails(
                            code="DCGM_FR_POWER_UNREADABLE",
                            message="GPU 3 power reading is unavailable",
                        )
                    ]
                },
            )

            gpu_ids = [0, 1, 2, 3, 4, 5, 6, 7]
            platform_connector_test.health_event_occurred(dcgm_health_events, gpu_ids)
            health_events = healthEventProcessor.health_events

            power_failure = None
            for event in health_events:
                if (
                    event.checkName == "GpuPowerWatch"
                    and not event.isHealthy
                    and event.entitiesImpacted[0].entityValue == "3"
                ):
                    power_failure = event
                    break

            assert power_failure is not None, "GpuPowerWatch failure event for GPU 3 not found"
            assert power_failure.isFatal, "Event with recommendedAction=RESTART_VM should be fatal"
            assert power_failure.errorCode[0] == "DCGM_FR_POWER_UNREADABLE"
            assert power_failure.recommendedAction == platformconnector_pb2.RESTART_VM

            cache_key = platform_connector_test._build_cache_key("GpuPowerWatch", "GPU", "3")
            assert "DCGM_FR_POWER_UNREADABLE" in platform_connector_test.entity_cache[cache_key].active_errors
            assert not platform_connector_test.entity_cache[cache_key].is_healthy

            # Recovery: since it was fatal (recommendedAction!=NONE), healthy event IS sent via gRPC
            dcgm_health_events["DCGM_HEALTH_WATCH_POWER"] = dcgmtypes.HealthDetails(
                status=dcgmtypes.HealthStatus.PASS,
                entity_failures={},
            )
            healthEventProcessor.health_events = None
            platform_connector_test.health_event_occurred(dcgm_health_events, gpu_ids)
            recovery_events = healthEventProcessor.health_events

            power_recovery = None
            for event in recovery_events:
                if (
                    event.checkName == "GpuPowerWatch"
                    and event.isHealthy
                    and event.entitiesImpacted[0].entityValue == "3"
                ):
                    power_recovery = event
                    break

            assert power_recovery is not None, "Healthy event must be sent for fatal watch to clear node condition"
            assert platform_connector_test.entity_cache[cache_key].is_healthy
        finally:
            server.stop(0)
            if os.path.exists(temp_file_path):
                os.unlink(temp_file_path)

    def test_multiple_error_codes_accumulate_and_single_pass_clears_all(self):
        """Test a per-code recovery when a different error replaces an active error.

        Scenario (GpuPowerWatch, GPU 3):
          Phase 1: DCGM_FR_CLOCK_THROTTLE_POWER (action=NONE -> non-fatal) -> published
          Phase 2: DCGM_FR_POWER_UNREADABLE (action=RESTART_VM -> fatal) -> published,
                   followed by a scoped healthy event for the disappeared throttle code
          Phase 3: DCGM_FR_POWER_UNREADABLE again -> not re-published
          Phase 4: PASS -> one full healthy event clears the remaining error
          Phase 5: PASS again -> no event
        """
        healthEventProcessor = PlatformConnectorServicer()
        server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
        platformconnector_pb2_grpc.add_PlatformConnectorServicer_to_server(healthEventProcessor, server)
        server.add_insecure_port(f"unix://{socket_path}")
        server.start()

        watcher = dcgm.DCGMWatcher(
            config=dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555",
                poll_interval_seconds=10,
                dcgm_k8s_service_enabled=False,
            ),
            callbacks=[],
        )

        exit = Event()
        dcgm_errors_info_dict = {
            "DCGM_FR_CLOCK_THROTTLE_POWER": "NONE",
            "DCGM_FR_POWER_UNREADABLE": "RESTART_VM",
        }

        temp_file_path = metadata_file()

        platform_connector_test = platform_connector.PlatformConnectorEventProcessor(
            config=platform_connector.PlatformConnectorConfig(
                socket_path=socket_path,
                node_name=node_name,
                dcgm_errors_info_dict=dcgm_errors_info_dict,
                state_file_path="statefile",
                metadata_path=temp_file_path,
                processing_strategy=platformconnector_pb2.STORE_ONLY,
            ),
            exit=exit,
        )

        cache_key = platform_connector_test._build_cache_key("GpuPowerWatch", "GPU", "3")

        try:
            # --- Phase 1: Non-fatal error ---
            dcgm_health_events = watcher._get_health_status_dict()
            dcgm_health_events["DCGM_HEALTH_WATCH_POWER"] = dcgmtypes.HealthDetails(
                status=dcgmtypes.HealthStatus.FAIL,
                entity_failures={
                    3: [
                        dcgm.types.ErrorDetails(
                            code="DCGM_FR_CLOCK_THROTTLE_POWER",
                            message="GPU 3 clock throttled due to power",
                        )
                    ]
                },
            )

            gpu_ids = [0, 1, 2, 3, 4, 5, 6, 7]
            platform_connector_test.health_event_occurred(dcgm_health_events, gpu_ids)
            health_events = healthEventProcessor.health_events

            throttle_event = None
            for event in health_events:
                if (
                    event.checkName == "GpuPowerWatch"
                    and not event.isHealthy
                    and event.entitiesImpacted[0].entityValue == "3"
                ):
                    throttle_event = event
                    break

            assert throttle_event is not None, "Non-fatal power throttle event should be published"
            assert not throttle_event.isFatal, "DCGM_FR_CLOCK_THROTTLE_POWER (action=NONE) should be non-fatal"
            assert throttle_event.errorCode[0] == "DCGM_FR_CLOCK_THROTTLE_POWER"

            assert cache_key in platform_connector_test.entity_cache
            assert platform_connector_test.entity_cache[cache_key].active_errors == {"DCGM_FR_CLOCK_THROTTLE_POWER"}
            assert not platform_connector_test.entity_cache[cache_key].is_healthy

            # --- Phase 2: Different fatal error on same (watch, GPU) ---
            dcgm_health_events["DCGM_HEALTH_WATCH_POWER"] = dcgmtypes.HealthDetails(
                status=dcgmtypes.HealthStatus.FAIL,
                entity_failures={
                    3: [
                        dcgm.types.ErrorDetails(
                            code="DCGM_FR_POWER_UNREADABLE",
                            message="GPU 3 power reading is unavailable",
                        )
                    ]
                },
            )

            healthEventProcessor.health_events = None
            platform_connector_test.health_event_occurred(dcgm_health_events, gpu_ids)
            health_events = healthEventProcessor.health_events

            power_event = None
            for event in health_events:
                if (
                    event.checkName == "GpuPowerWatch"
                    and not event.isHealthy
                    and event.entitiesImpacted[0].entityValue == "3"
                ):
                    power_event = event
                    break

            assert power_event is not None, "Fatal power unreadable event should be published (new error code)"
            assert power_event.isFatal, "DCGM_FR_POWER_UNREADABLE (action=RESTART_VM) should be fatal"
            assert power_event.errorCode[0] == "DCGM_FR_POWER_UNREADABLE"

            throttle_recovery = next(
                event
                for event in health_events
                if event.checkName == "GpuPowerWatch"
                and event.isHealthy
                and event.entitiesImpacted[0].entityValue == "3"
            )
            assert list(throttle_recovery.errorCode) == ["DCGM_FR_CLOCK_THROTTLE_POWER"]
            assert platform_connector_test.entity_cache[cache_key].active_errors == {"DCGM_FR_POWER_UNREADABLE"}

            # --- Phase 3: Same fatal error again -> should NOT re-publish ---
            healthEventProcessor.health_events = None
            platform_connector_test.health_event_occurred(dcgm_health_events, gpu_ids)

            if healthEventProcessor.health_events:
                power_duplicate = None
                for event in healthEventProcessor.health_events:
                    if (
                        event.checkName == "GpuPowerWatch"
                        and not event.isHealthy
                        and event.entitiesImpacted[0].entityValue == "3"
                    ):
                        power_duplicate = event
                        break
                assert power_duplicate is None, "Same error code should not be re-published"

            # --- Phase 4: PASS -> full healthy event clears the remaining error ---
            dcgm_health_events["DCGM_HEALTH_WATCH_POWER"] = dcgmtypes.HealthDetails(
                status=dcgmtypes.HealthStatus.PASS,
                entity_failures={},
            )

            healthEventProcessor.health_events = None
            platform_connector_test.health_event_occurred(dcgm_health_events, gpu_ids)
            recovery_events = healthEventProcessor.health_events

            power_recovery = None
            for event in recovery_events:
                if (
                    event.checkName == "GpuPowerWatch"
                    and event.isHealthy
                    and event.entitiesImpacted[0].entityValue == "3"
                ):
                    power_recovery = event
                    break

            assert power_recovery is not None, "Healthy event must be sent to clear the remaining error"
            assert platform_connector_test.entity_cache[cache_key].is_healthy
            assert platform_connector_test.entity_cache[cache_key].active_errors == set()

            # --- Phase 5: PASS again -> no event (already healthy) ---
            healthEventProcessor.health_events = None
            platform_connector_test.health_event_occurred(dcgm_health_events, gpu_ids)

            if healthEventProcessor.health_events:
                power_dup_recovery = None
                for event in healthEventProcessor.health_events:
                    if (
                        event.checkName == "GpuPowerWatch"
                        and event.isHealthy
                        and event.entitiesImpacted[0].entityValue == "3"
                    ):
                        power_dup_recovery = event
                        break
                assert power_dup_recovery is None, "Healthy event should not be re-sent when already healthy"
        finally:
            server.stop(0)
            if os.path.exists(temp_file_path):
                os.unlink(temp_file_path)

    def test_event_retry_and_cache_cleanup_when_platform_connector_down(self) -> None:
        """Test when platform connector goes down and comes back up."""
        import tempfile
        import os

        metadata_dir = tempfile.TemporaryDirectory()
        self.addCleanup(metadata_dir.cleanup)
        original_max_retries = platform_connector.MAX_RETRIES
        original_initial_delay = platform_connector.INITIAL_DELAY
        platform_connector.MAX_RETRIES = 3
        platform_connector.INITIAL_DELAY = 1

        with tempfile.NamedTemporaryFile(mode="w", delete=False, suffix="_test_state") as f:
            f.write("test_boot_id")
            state_file_path = f.name

        try:
            watcher = dcgm.DCGMWatcher(
                config=dcgm.types.DCGMWatcherConfig(
                    addr="localhost:5555",
                    poll_interval_seconds=10,
                    dcgm_k8s_service_enabled=False,
                ),
                callbacks=[],
            )
            gpu_serials = {0: "1650924060039"}
            exit = Event()

            dcgm_errors_info_dict = {"DCGM_FR_CORRUPT_INFOROM": "COMPONENT_RESET"}

            platform_connector_processor = platform_connector.PlatformConnectorEventProcessor(
                config=platform_connector.PlatformConnectorConfig(
                    socket_path=socket_path,
                    node_name=node_name,
                    dcgm_errors_info_dict=dcgm_errors_info_dict,
                    state_file_path=state_file_path,
                    metadata_path=os.path.join(metadata_dir.name, "metadata.json"),
                    processing_strategy=platformconnector_pb2.STORE_ONLY,
                ),
                exit=exit,
            )

            # Verify cache is empty initially
            assert len(platform_connector_processor.entity_cache) == 0

            # Platform-connector is DOWN - send will fail, cache should NOT be updated
            platform_connector_processor.dcgm_connectivity_failed()
            dcgm_failure_cache_key = platform_connector_processor._build_cache_key(
                "GpuDcgmConnectivityFailure", "DCGM", "ALL"
            )
            assert (
                dcgm_failure_cache_key not in platform_connector_processor.entity_cache
            ), "Cache should NOT be updated when send fails"

            # Test 2: DCGM Connectivity Restored
            timestamp = Timestamp()
            timestamp.GetCurrentTime()
            platform_connector_processor.clear_dcgm_connectivity_failure(timestamp)
            assert (
                dcgm_failure_cache_key not in platform_connector_processor.entity_cache
            ), "Cache should NOT be updated when send fails"

            # GPU Health Event - send will fail, cache should NOT be updated
            dcgm_health_events = watcher._get_health_status_dict()
            dcgm_health_events["DCGM_HEALTH_WATCH_INFOROM"] = dcgmtypes.HealthDetails(
                status=dcgmtypes.HealthStatus.FAIL,
                entity_failures={
                    0: [
                        dcgm.types.ErrorDetails(
                            code="DCGM_FR_CORRUPT_INFOROM",
                            message="A corrupt InfoROM has been detected in GPU 0.",
                        )
                    ]
                },
            )
            gpu_ids = [0]
            platform_connector_processor.health_event_occurred(dcgm_health_events, gpu_ids)
            gpu_health_cache_key = platform_connector_processor._build_cache_key("GpuInforomWatch", "GPU", "0")
            assert (
                gpu_health_cache_key not in platform_connector_processor.entity_cache
            ), "Cache should NOT be updated when send fails"

            # Platform connector comes UP - Start server
            healthEventProcessor = PlatformConnectorServicer()
            server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
            platformconnector_pb2_grpc.add_PlatformConnectorServicer_to_server(healthEventProcessor, server)
            server.add_insecure_port(f"unix://{socket_path}")
            server.start()

            # DCGM Connectivity Failure - send succeeds, cache should be updated
            platform_connector_processor.dcgm_connectivity_failed()
            time.sleep(1)
            assert (
                dcgm_failure_cache_key in platform_connector_processor.entity_cache
            ), "Cache should be updated after successful send"
            assert not platform_connector_processor.entity_cache[dcgm_failure_cache_key].is_healthy
            assert (
                "DCGM_CONNECTIVITY_ERROR"
                in platform_connector_processor.entity_cache[dcgm_failure_cache_key].active_errors
            )

            # Verify DCGM failure event was sent
            health_events = healthEventProcessor.health_events
            dcgm_failure_event = None
            for event in health_events:
                if event.checkName == "GpuDcgmConnectivityFailure" and not event.isHealthy:
                    dcgm_failure_event = event
                    break
            assert dcgm_failure_event is not None, "DCGM failure event should be sent"
            assert dcgm_failure_event.isFatal == True
            assert dcgm_failure_event.errorCode == ["DCGM_CONNECTIVITY_ERROR"]
            assert dcgm_failure_event.entitiesImpacted == []

            # DCGM Connectivity Restored - send succeeds, cache should be updated
            timestamp = Timestamp()
            timestamp.GetCurrentTime()
            platform_connector_processor.clear_dcgm_connectivity_failure(timestamp)
            time.sleep(1)
            assert platform_connector_processor.entity_cache[
                dcgm_failure_cache_key
            ].is_healthy, "Cache should be updated after successful send"

            # Verify DCGM restored event was sent
            health_events = healthEventProcessor.health_events
            dcgm_restored_event = None
            for event in health_events:
                if event.checkName == "GpuDcgmConnectivityFailure" and event.isHealthy:
                    dcgm_restored_event = event
                    break
            assert dcgm_restored_event is not None, "DCGM restored event should be sent"
            assert dcgm_restored_event.isFatal == False
            assert dcgm_restored_event.isHealthy == True

            # GPU Health Event - send succeeds, cache should be updated
            platform_connector_processor.health_event_occurred(dcgm_health_events, gpu_ids)
            time.sleep(1)
            assert (
                gpu_health_cache_key in platform_connector_processor.entity_cache
            ), "Cache should be updated after successful send"
            assert not platform_connector_processor.entity_cache[gpu_health_cache_key].is_healthy
            assert (
                "DCGM_FR_CORRUPT_INFOROM"
                in platform_connector_processor.entity_cache[gpu_health_cache_key].active_errors
            )

            # Verify GPU health event was sent
            health_events = healthEventProcessor.health_events
            gpu_health_event = None
            for event in health_events:
                if event.checkName == "GpuInforomWatch" and not event.isHealthy:
                    gpu_health_event = event
                    break
            assert gpu_health_event is not None, "GPU health event should be sent"
            assert gpu_health_event.errorCode[0] == "DCGM_FR_CORRUPT_INFOROM"
            assert gpu_health_event.entitiesImpacted[0].entityValue == "0"

            server.stop(0)
        finally:
            platform_connector.MAX_RETRIES = original_max_retries
            platform_connector.INITIAL_DELAY = original_initial_delay
            if os.path.exists(state_file_path):
                os.unlink(state_file_path)

    def test_send_skipped_when_socket_missing_dcgm_connectivity_failure(self) -> None:
        """Socket missing -> dcgm_connectivity_failed must skip without invoking gRPC,
        leave entity_cache empty, and increment the skip counter.
        """
        tmpdir = tempfile.mkdtemp(prefix="ghm_no_socket_")
        nonexistent_socket = os.path.join(tmpdir, "nvsentinel.sock")
        assert not os.path.exists(nonexistent_socket)

        with tempfile.NamedTemporaryFile(mode="w", delete=False, suffix="_test_state") as f:
            f.write("test_boot_id")
            state_file_path = f.name

        metadata_path = metadata_file()

        original_max_retries = platform_connector.MAX_RETRIES
        original_initial_delay = platform_connector.INITIAL_DELAY
        platform_connector.MAX_RETRIES = 3
        platform_connector.INITIAL_DELAY = 1

        try:
            stop_event = Event()
            platform_connector_processor = platform_connector.PlatformConnectorEventProcessor(
                config=platform_connector.PlatformConnectorConfig(
                    socket_path=nonexistent_socket,
                    node_name=node_name,
                    dcgm_errors_info_dict={},
                    state_file_path=state_file_path,
                    metadata_path=metadata_path,
                    processing_strategy=platformconnector_pb2.STORE_ONLY,
                ),
                exit=stop_event,
            )

            before_skipped = pc_metrics.health_events_insertion_skipped_pc_unavailable._value.get()
            cache_key = platform_connector_processor._build_cache_key("GpuDcgmConnectivityFailure", "DCGM", "ALL")
            assert cache_key not in platform_connector_processor.entity_cache

            start = time.monotonic()
            platform_connector_processor.dcgm_connectivity_failed()
            elapsed = time.monotonic() - start

            # Gate must short-circuit; retry budget would be ~4.75s.
            assert elapsed < 1.0, f"expected fast-skip, took {elapsed:.2f}s"

            assert cache_key not in platform_connector_processor.entity_cache
            after_skipped = pc_metrics.health_events_insertion_skipped_pc_unavailable._value.get()
            assert after_skipped == before_skipped + 1
        finally:
            platform_connector.MAX_RETRIES = original_max_retries
            platform_connector.INITIAL_DELAY = original_initial_delay
            for p in (state_file_path, metadata_path):
                if os.path.exists(p):
                    os.unlink(p)
            if os.path.exists(tmpdir):
                os.rmdir(tmpdir)

    def test_send_skipped_when_socket_missing_health_event_occurred(self) -> None:
        """Same gate must apply to the per-watch publishing path.

        We pre-seed the connectivity cache key as healthy so
        clear_dcgm_connectivity_failure short-circuits and only the
        per-watch unhealthy InforomWatch event triggers a publish — that
        gives us exactly one skip to assert against.
        """
        tmpdir = tempfile.mkdtemp(prefix="ghm_no_socket_")
        nonexistent_socket = os.path.join(tmpdir, "nvsentinel.sock")
        assert not os.path.exists(nonexistent_socket)

        with tempfile.NamedTemporaryFile(mode="w", delete=False, suffix="_test_state") as f:
            f.write("test_boot_id")
            state_file_path = f.name

        metadata_path = metadata_file()

        original_max_retries = platform_connector.MAX_RETRIES
        original_initial_delay = platform_connector.INITIAL_DELAY
        platform_connector.MAX_RETRIES = 3
        platform_connector.INITIAL_DELAY = 1

        try:
            watcher = dcgm.DCGMWatcher(
                config=dcgm.types.DCGMWatcherConfig(
                    addr="localhost:5555",
                    poll_interval_seconds=10,
                    dcgm_k8s_service_enabled=False,
                ),
                callbacks=[],
            )
            stop_event = Event()
            dcgm_errors_info_dict = {"DCGM_FR_CORRUPT_INFOROM": "COMPONENT_RESET"}

            platform_connector_processor = platform_connector.PlatformConnectorEventProcessor(
                config=platform_connector.PlatformConnectorConfig(
                    socket_path=nonexistent_socket,
                    node_name=node_name,
                    dcgm_errors_info_dict=dcgm_errors_info_dict,
                    state_file_path=state_file_path,
                    metadata_path=metadata_path,
                    processing_strategy=platformconnector_pb2.STORE_ONLY,
                ),
                exit=stop_event,
            )

            # Pre-seed connectivity cache as healthy so the clear path
            # is suppressed; only the per-watch publish path runs.
            connectivity_key = platform_connector_processor._build_cache_key(
                "GpuDcgmConnectivityFailure", "DCGM", "ALL"
            )
            platform_connector_processor.entity_cache[connectivity_key] = platform_connector.EntityCacheEntry()

            dcgm_health_events = watcher._get_health_status_dict()
            dcgm_health_events["DCGM_HEALTH_WATCH_INFOROM"] = dcgmtypes.HealthDetails(
                status=dcgmtypes.HealthStatus.FAIL,
                entity_failures={
                    0: [
                        dcgm.types.ErrorDetails(
                            code="DCGM_FR_CORRUPT_INFOROM",
                            message="A corrupt InfoROM has been detected in GPU 0.",
                        )
                    ]
                },
            )

            before_skipped = pc_metrics.health_events_insertion_skipped_pc_unavailable._value.get()
            gpu_cache_key = platform_connector_processor._build_cache_key("GpuInforomWatch", "GPU", "0")
            assert gpu_cache_key not in platform_connector_processor.entity_cache

            start = time.monotonic()
            platform_connector_processor.health_event_occurred(dcgm_health_events, [0])
            elapsed = time.monotonic() - start

            assert elapsed < 1.0, f"expected fast-skip, took {elapsed:.2f}s"
            assert gpu_cache_key not in platform_connector_processor.entity_cache
            after_skipped = pc_metrics.health_events_insertion_skipped_pc_unavailable._value.get()
            assert after_skipped - before_skipped == 1
        finally:
            platform_connector.MAX_RETRIES = original_max_retries
            platform_connector.INITIAL_DELAY = original_initial_delay
            for p in (state_file_path, metadata_path):
                if os.path.exists(p):
                    os.unlink(p)
            if os.path.exists(tmpdir):
                os.rmdir(tmpdir)

    def test_send_proceeds_normally_when_socket_present(self) -> None:
        """Happy path: gate must NOT skip when the socket exists."""
        healthEventProcessor = PlatformConnectorServicer()
        server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
        platformconnector_pb2_grpc.add_PlatformConnectorServicer_to_server(healthEventProcessor, server)
        server.add_insecure_port(f"unix://{socket_path}")
        server.start()

        with tempfile.NamedTemporaryFile(mode="w", delete=False, suffix="_test_state") as f:
            f.write("test_boot_id")
            state_file_path = f.name

        metadata_path = metadata_file()

        try:
            stop_event = Event()
            platform_connector_processor = platform_connector.PlatformConnectorEventProcessor(
                config=platform_connector.PlatformConnectorConfig(
                    socket_path=socket_path,
                    node_name=node_name,
                    dcgm_errors_info_dict={},
                    state_file_path=state_file_path,
                    metadata_path=metadata_path,
                    processing_strategy=platformconnector_pb2.STORE_ONLY,
                ),
                exit=stop_event,
            )

            before_skipped = pc_metrics.health_events_insertion_skipped_pc_unavailable._value.get()
            platform_connector_processor.dcgm_connectivity_failed()
            time.sleep(1)

            cache_key = platform_connector_processor._build_cache_key("GpuDcgmConnectivityFailure", "DCGM", "ALL")
            assert cache_key in platform_connector_processor.entity_cache
            assert healthEventProcessor.health_events is not None
            assert len(healthEventProcessor.health_events) == 1
            assert healthEventProcessor.health_events[0].checkName == "GpuDcgmConnectivityFailure"

            after_skipped = pc_metrics.health_events_insertion_skipped_pc_unavailable._value.get()
            assert after_skipped == before_skipped
        finally:
            server.stop(0)
            for p in (state_file_path, metadata_path):
                if os.path.exists(p):
                    os.unlink(p)

    def test_connectivity_failure_stale_socket_respects_delivery_budget(self) -> None:
        """Pre-cleanup publication must remain shorter than the liveness budget."""
        tmpdir = tempfile.mkdtemp(prefix="ghm_connectivity_stale_socket_")
        stale_socket = os.path.join(tmpdir, "nvsentinel.sock")
        with open(stale_socket, "w"):
            pass
        with tempfile.NamedTemporaryFile(mode="w", delete=False, suffix="_test_state") as f:
            f.write("test_boot_id")
            state_file_path = f.name
        metadata_path = metadata_file()
        original_delivery_timeout = platform_connector.CRITICAL_EVENT_DELIVERY_TIMEOUT_SECONDS
        original_rpc_timeout = platform_connector.GRPC_CALL_TIMEOUT_SECONDS
        platform_connector.CRITICAL_EVENT_DELIVERY_TIMEOUT_SECONDS = 0.1
        platform_connector.GRPC_CALL_TIMEOUT_SECONDS = 0.05

        try:
            processor = platform_connector.PlatformConnectorEventProcessor(
                config=platform_connector.PlatformConnectorConfig(
                    socket_path=stale_socket,
                    node_name=node_name,
                    dcgm_errors_info_dict={},
                    state_file_path=state_file_path,
                    metadata_path=metadata_path,
                    processing_strategy=platformconnector_pb2.STORE_ONLY,
                ),
                exit=Event(),
            )
            started = time.monotonic()
            assert processor.dcgm_connectivity_failed() is False
            assert time.monotonic() - started < 1
        finally:
            platform_connector.CRITICAL_EVENT_DELIVERY_TIMEOUT_SECONDS = original_delivery_timeout
            platform_connector.GRPC_CALL_TIMEOUT_SECONDS = original_rpc_timeout
            for p in (stale_socket, state_file_path, metadata_path):
                if os.path.exists(p):
                    os.unlink(p)
            os.rmdir(tmpdir)

    def _make_processor(
        self, state_file_path: str, metadata_path: str, **kwargs: Any
    ) -> platform_connector.PlatformConnectorEventProcessor:
        return platform_connector.PlatformConnectorEventProcessor(
            config=platform_connector.PlatformConnectorConfig(
                socket_path=socket_path,
                node_name=node_name,
                dcgm_errors_info_dict={},
                state_file_path=state_file_path,
                metadata_path=metadata_path,
                **{"processing_strategy": platformconnector_pb2.EXECUTE_REMEDIATION, **kwargs},
            ),
            exit=Event(),
        )

    @contextlib.contextmanager
    def _running_connector(
        self, **kwargs: Any
    ) -> Iterator[tuple[PlatformConnectorServicer, platform_connector.PlatformConnectorEventProcessor]]:
        """Yields (servicer, processor) with a live gRPC server on the unix socket."""
        healthEventProcessor = PlatformConnectorServicer()
        server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
        platformconnector_pb2_grpc.add_PlatformConnectorServicer_to_server(healthEventProcessor, server)
        server.add_insecure_port(f"unix://{socket_path}")
        server.start()

        with tempfile.NamedTemporaryFile(mode="w", delete=False, suffix="_test_state") as f:
            f.write("test_boot_id")
            state_file_path = f.name
        metadata_path = metadata_file()

        try:
            yield healthEventProcessor, self._make_processor(state_file_path, metadata_path, **kwargs)
        finally:
            server.stop(0)
            for p in (
                state_file_path,
                f"{state_file_path}.dcgm-state",
                f"{state_file_path}.dcgm-state.tmp",
                f"{state_file_path}.dcgm-unresponsive",
                f"{state_file_path}.dcgm-connectivity-failure",
                metadata_path,
            ):
                if os.path.exists(p):
                    os.unlink(p)

    def test_probe_unresponsive_recommends_reboot(self):
        """A DCGM probe that never returns must publish a fatal reboot recommendation."""
        with self._running_connector() as (servicer, processor):
            assert processor.dcgm_probe_unresponsive("dcgm_health_check", 42.5, "local-managed") is True

            assert servicer.health_events is not None
            assert len(servicer.health_events) == 1
            event = servicer.health_events[0]
            assert event.checkName == "GpuDcgmUnresponsive"
            assert event.isFatal is True
            assert event.isHealthy is False
            assert event.errorCode == ["DCGM_PROBE_HANG"]
            assert event.recommendedAction == platformconnector_pb2.RESTART_BM
            assert event.nodeName == node_name
            assert "dcgm_health_check" in event.message
            assert "42.5s" in event.message
            assert event.metadata["probe_operation"] == "dcgm_health_check"
            assert event.processingStrategy == platformconnector_pb2.EXECUTE_REMEDIATION

    def test_remote_probe_hang_is_connectivity_failure_not_reboot(self):
        """A remote endpoint hang does not prove that this node's driver wedged."""
        with self._running_connector() as (servicer, processor):
            assert processor.dcgm_probe_unresponsive("dcgm_health_check", 42.5, "remote") is True

            event = servicer.health_events[0]
            assert event.checkName == "GpuDcgmConnectivityFailure"
            assert event.errorCode == ["DCGM_PROBE_HANG"]
            assert event.recommendedAction == platformconnector_pb2.CONTACT_SUPPORT
            assert event.metadata["dcgm_mode"] == "remote"
            assert event.processingStrategy == platformconnector_pb2.EXECUTE_REMEDIATION

    def test_only_unhealthy_events_set_force_publish(self) -> None:
        """Each unhealthy event sets forcePublish, so that Kubernetes mode also writes the first report of an open
        fault after a restart. No healthy event sets it."""
        with self._running_connector(nvswitch_store_only=False) as (servicer, processor):
            events: list[platformconnector_pb2.HealthEvent] = []
            processor.health_event_occurred(
                {
                    "DCGM_HEALTH_WATCH_PCIE": dcgmtypes.HealthDetails(
                        status=dcgmtypes.HealthStatus.FAIL,
                        entity_failures={
                            0: [dcgmtypes.ErrorDetails(code="GPU_ERROR", message="GPU 0 failed")],
                            (dcgm_fields.DCGM_FE_SWITCH, 0): [
                                dcgmtypes.ErrorDetails(code="SWITCH_ERROR", message="NVSwitch 0 failed")
                            ],
                        },
                    )
                },
                [0, 1],
                [0, 1],
            )
            events.extend(servicer.health_events)
            assert processor.dcgm_connectivity_failed() is True
            events.extend(servicer.health_events)
            assert processor.dcgm_probe_unresponsive("dcgm_health_check", 42.5, "local-managed") is True
            events.extend(servicer.health_events)

        unhealthy = [event for event in events if not event.isHealthy]
        assert sorted((event.componentClass, event.checkName) for event in unhealthy) == [
            ("GPU", "GpuDcgmConnectivityFailure"),
            ("GPU", "GpuDcgmUnresponsive"),
            ("GPU", "GpuPcieWatch"),
            ("NVSWITCH", "GpuPcieWatch"),
        ]
        for event in unhealthy:
            assert event.metadata.get("forcePublish") == "true", event
        healthy = [event for event in events if event.isHealthy]
        assert {event.componentClass for event in healthy} == {"GPU", "NVSWITCH"}
        for event in healthy:
            assert "forcePublish" not in event.metadata, event

    def test_remote_probe_hang_respects_probe_store_only_and_clears_with_same_strategy(self):
        """Remote probe hangs honor the probe setting across recovery and restart."""
        with self._running_connector(store_only_checks=frozenset({"GpuDcgmUnresponsive"})) as (
            servicer,
            processor,
        ):
            assert processor.dcgm_probe_unresponsive("dcgm_health_check", 42.5, "remote") is True

            event = servicer.health_events[0]
            assert event.checkName == "GpuDcgmConnectivityFailure"
            assert event.errorCode == ["DCGM_PROBE_HANG"]
            assert event.processingStrategy == platformconnector_pb2.STORE_ONLY

            restarted = self._make_processor(
                processor.state_file_path,
                processor._metadata_reader._path,
                store_only_checks=frozenset(),
            )
            assert restarted._dcgm_state_strategies["GpuDcgmConnectivityFailure"] == platformconnector_pb2.STORE_ONLY
            servicer.health_events = None

            timestamp = Timestamp()
            timestamp.GetCurrentTime()
            restarted.clear_dcgm_connectivity_failure(timestamp)

            clear_event = servicer.health_events[0]
            assert clear_event.isHealthy is True
            assert clear_event.processingStrategy == platformconnector_pb2.STORE_ONLY
            assert not os.path.exists(processor._dcgm_state_path)

    def test_probe_store_only_does_not_change_regular_remote_connectivity_failures(self):
        """The probe-specific setting must not suppress ordinary connectivity events."""
        with self._running_connector(store_only_checks=frozenset({"GpuDcgmUnresponsive"})) as (
            servicer,
            processor,
        ):
            assert processor.dcgm_connectivity_failed() is True

            event = servicer.health_events[0]
            assert event.errorCode == ["DCGM_CONNECTIVITY_ERROR"]
            assert event.processingStrategy == platformconnector_pb2.EXECUTE_REMEDIATION

    def test_probe_unresponsive_returns_false_when_socket_missing(self):
        """Watchdog must retry when the platform-connector socket is not yet up."""
        tmpdir = tempfile.mkdtemp(prefix="ghm_probe_no_socket_")
        nonexistent_socket = os.path.join(tmpdir, "nvsentinel.sock")
        with tempfile.NamedTemporaryFile(mode="w", delete=False, suffix="_test_state") as f:
            f.write("test_boot_id")
            state_file_path = f.name
        metadata_path = metadata_file()
        try:
            processor = platform_connector.PlatformConnectorEventProcessor(
                config=platform_connector.PlatformConnectorConfig(
                    socket_path=nonexistent_socket,
                    node_name=node_name,
                    dcgm_errors_info_dict={},
                    state_file_path=state_file_path,
                    metadata_path=metadata_path,
                    processing_strategy=platformconnector_pb2.EXECUTE_REMEDIATION,
                ),
                exit=Event(),
            )
            assert processor.dcgm_probe_unresponsive("dcgm_health_check", 42.5, "local-managed") is False
            assert not any("GpuDcgmUnresponsive" in k for k in processor.entity_cache)
        finally:
            for p in (state_file_path, metadata_path):
                if os.path.exists(p):
                    os.unlink(p)
            os.rmdir(tmpdir)

    def test_probe_unresponsive_stale_socket_respects_delivery_budget(self):
        """An existing but unserved socket must not consume the liveness window."""
        tmpdir = tempfile.mkdtemp(prefix="ghm_probe_stale_socket_")
        stale_socket = os.path.join(tmpdir, "nvsentinel.sock")
        # Existence passes the fast-path check, while gRPC cannot connect.
        with open(stale_socket, "w"):
            pass
        with tempfile.NamedTemporaryFile(mode="w", delete=False, suffix="_test_state") as f:
            f.write("test_boot_id")
            state_file_path = f.name
        metadata_path = metadata_file()
        original_delivery_timeout = platform_connector.CRITICAL_EVENT_DELIVERY_TIMEOUT_SECONDS
        original_rpc_timeout = platform_connector.GRPC_CALL_TIMEOUT_SECONDS
        platform_connector.CRITICAL_EVENT_DELIVERY_TIMEOUT_SECONDS = 0.1
        platform_connector.GRPC_CALL_TIMEOUT_SECONDS = 0.05

        try:
            processor = platform_connector.PlatformConnectorEventProcessor(
                config=platform_connector.PlatformConnectorConfig(
                    socket_path=stale_socket,
                    node_name=node_name,
                    dcgm_errors_info_dict={},
                    state_file_path=state_file_path,
                    metadata_path=metadata_path,
                    processing_strategy=platformconnector_pb2.EXECUTE_REMEDIATION,
                ),
                exit=Event(),
            )
            started = time.monotonic()
            assert processor.dcgm_probe_unresponsive("dcgm_health_check", 42.5, "local-managed") is False
            assert time.monotonic() - started < 1
        finally:
            platform_connector.CRITICAL_EVENT_DELIVERY_TIMEOUT_SECONDS = original_delivery_timeout
            platform_connector.GRPC_CALL_TIMEOUT_SECONDS = original_rpc_timeout
            for p in (stale_socket, state_file_path, metadata_path):
                if os.path.exists(p):
                    os.unlink(p)
            os.rmdir(tmpdir)

    def test_probe_unresponsive_is_observe_only_when_configured(self):
        """Shipping default: detected but kept out of the remediation pipeline."""
        with self._running_connector(store_only_checks=frozenset({"GpuDcgmUnresponsive"})) as (
            servicer,
            processor,
        ):
            assert processor.dcgm_probe_unresponsive("dcgm_health_check", 42.5, "local-managed") is True

            event = servicer.health_events[0]
            assert event.processingStrategy == platformconnector_pb2.STORE_ONLY
            # The recommendation still records what the node needs.
            assert event.recommendedAction == platformconnector_pb2.RESTART_BM

            # Already cached: further calls report success without republishing.
            servicer.health_events = None
            assert processor.dcgm_probe_unresponsive("dcgm_health_check", 90.0, "local-managed") is True
            assert servicer.health_events is None

    def test_dcgm_unresponsive_clear_matches_observe_only_strategy(self):
        """The clearing event must carry the same strategy as the event it clears."""
        with self._running_connector(store_only_checks=frozenset({"GpuDcgmUnresponsive"})) as (
            servicer,
            processor,
        ):
            processor.dcgm_probe_unresponsive("dcgm_health_check", 42.5, "local-managed")

            timestamp = Timestamp()
            timestamp.GetCurrentTime()
            processor.clear_dcgm_unresponsive(timestamp)

            event = servicer.health_events[0]
            assert event.isHealthy is True
            assert event.processingStrategy == platformconnector_pb2.STORE_ONLY

    @staticmethod
    def _dcgm_state(processor: platform_connector.PlatformConnectorEventProcessor) -> dict:
        path = f"{processor.state_file_path}.dcgm-state"
        if not os.path.exists(path):
            return {}
        with open(path) as state_file:
            return json.load(state_file)

    @staticmethod
    def _write_window(processor: platform_connector.PlatformConnectorEventProcessor, since: float, last: float) -> None:
        with open(f"{processor.state_file_path}.dcgm-state", "w") as state_file:
            json.dump(
                {"GpuDcgmConnectivityFailure": {"connectivity_window": {"since": since, "last": last}}}, state_file
            )

    def _age_window(self, processor: platform_connector.PlatformConnectorEventProcessor, seconds: float) -> None:
        state = self._dcgm_state(processor)
        for bound in ("since", "last"):
            state["GpuDcgmConnectivityFailure"]["connectivity_window"][bound] -= seconds
        with open(f"{processor.state_file_path}.dcgm-state", "w") as state_file:
            json.dump(state, state_file)

    def _restart(
        self, processor: platform_connector.PlatformConnectorEventProcessor, **kwargs: Any
    ) -> platform_connector.PlatformConnectorEventProcessor:
        return self._make_processor(processor.state_file_path, processor._metadata_reader._path, **kwargs)

    def test_remote_probe_hang_is_deferred_until_window_elapses(self):
        """With a debounce, a remote hang waits until DCGM has been unreachable long enough."""
        with self._running_connector(connectivity_failure_window_seconds=240) as (servicer, processor):
            # The watchdog retries a deferred hang every second, so deferral stays quiet.
            with self.assertNoLogs(level="ERROR"):
                assert processor.dcgm_probe_unresponsive("dcgm_health_check", 45.6, "remote") is False
            assert servicer.health_events is None
            record = self._dcgm_state(processor)["GpuDcgmConnectivityFailure"]
            assert set(record) == {"connectivity_window"}, "a deferred hang publishes nothing"

            processor._connectivity_failing_since -= 200
            with self.assertLogs(level="ERROR"):
                assert processor.dcgm_probe_unresponsive("dcgm_health_check", 46.6, "remote") is True
            event = servicer.health_events[0]
            assert event.checkName == "GpuDcgmConnectivityFailure"
            assert event.errorCode == ["DCGM_PROBE_HANG"]
            record = self._dcgm_state(processor)["GpuDcgmConnectivityFailure"]
            assert record["error_codes"] == ["DCGM_PROBE_HANG"]
            assert "connectivity_window" in record

    def test_remote_probe_hang_window_survives_process_restart(self):
        """A liveness restart during a hang resumes the window instead of starting over."""
        with self._running_connector(connectivity_failure_window_seconds=240) as (servicer, first):
            now = time.time()
            self._write_window(first, since=now - 250, last=now - 60)

            restarted = self._restart(first, connectivity_failure_window_seconds=240)
            assert restarted._connectivity_failing_since == now - 250
            assert restarted.dcgm_probe_unresponsive("dcgm_health_check", 45.6, "remote") is True
            assert servicer.health_events[0].errorCode == ["DCGM_PROBE_HANG"]

    def test_window_only_record_restores_no_event(self):
        """A pending window is not a published fault: restore latches nothing for it."""
        with self._running_connector(connectivity_failure_window_seconds=240) as (servicer, first):
            now = time.time()
            self._write_window(first, since=now - 30, last=now - 10)

            restarted = self._restart(first, connectivity_failure_window_seconds=240)
            key = restarted._build_cache_key("GpuDcgmConnectivityFailure", "DCGM", "ALL")
            assert key not in restarted.entity_cache
            assert "GpuDcgmConnectivityFailure" not in restarted._dcgm_state_strategies
            assert restarted._connectivity_failing_since == now - 30

    def test_hang_starting_inside_the_gap_continues_the_window(self):
        """The gap is measured to when the hang began, not to when the watchdog reported it."""
        gap = platform_connector.DCGM_CONNECTIVITY_WINDOW_MAX_GAP_SECONDS
        with self._running_connector(connectivity_failure_window_seconds=240) as (servicer, first):
            now = time.time()
            self._write_window(first, since=now - gap - 300, last=now - gap + 10)

            restarted = self._restart(first, connectivity_failure_window_seconds=240)
            # Detected 10s past the gap, but the hang began 45.6s earlier.
            restarted._connectivity_last_failure -= 20
            assert restarted.dcgm_probe_unresponsive("dcgm_health_check", 45.6, "remote") is True
            assert restarted._connectivity_failing_since == now - gap - 300

    def test_window_survives_a_capped_restart_backoff(self):
        """The kubelet's restart backoff caps at 300s; a restart after it plus startup still resumes."""
        with self._running_connector(connectivity_failure_window_seconds=240) as (servicer, first):
            now = time.time()
            self._write_window(first, since=now - 400, last=now - 330)

            restarted = self._restart(first, connectivity_failure_window_seconds=240)
            assert restarted._connectivity_failing_since == now - 400
            assert restarted.dcgm_probe_unresponsive("dcgm_health_check", 45.6, "remote") is True

    def test_failed_window_write_is_retried_without_throttling(self):
        """A failed write must not start the persist interval, or a restart could lose the window."""
        with self._running_connector(connectivity_failure_window_seconds=240) as (servicer, processor):
            write = processor._write_dcgm_state
            attempts = []

            def flaky_write() -> bool:
                attempts.append(1)
                return False if len(attempts) == 1 else write()

            processor._write_dcgm_state = flaky_write
            processor._note_connectivity_failure(time.time())
            processor._note_connectivity_failure(time.time())

            assert len(attempts) == 2
            assert "connectivity_window" in self._dcgm_state(processor)["GpuDcgmConnectivityFailure"]

    def test_stale_connectivity_window_is_not_resumed(self):
        """A window whose last failure is older than the gap limit starts over."""
        gap = platform_connector.DCGM_CONNECTIVITY_WINDOW_MAX_GAP_SECONDS
        with self._running_connector(connectivity_failure_window_seconds=240) as (servicer, first):
            now = time.time()
            self._write_window(first, since=now - gap - 600, last=now - gap - 100)

            restarted = self._restart(first, connectivity_failure_window_seconds=240)
            assert restarted._connectivity_failing_since is None
            assert not os.path.exists(f"{first.state_file_path}.dcgm-state")
            assert restarted.dcgm_probe_unresponsive("dcgm_health_check", 45.6, "remote") is False
            assert servicer.health_events is None

    def test_connectivity_failure_streak_survives_process_restart(self):
        """DCGM calls that time out get the process restarted after each failure; the streak must still add up."""
        config = {"connectivity_failure_threshold": 3, "connectivity_failure_window_seconds": 45}
        with self._running_connector(**config) as (servicer, processor):
            for failures in (1, 2):
                assert processor.dcgm_connectivity_failed() is True
                assert servicer.health_events is None
                processor = self._restart(processor, **config)
                assert processor._consecutive_connectivity_failures == failures

            assert processor.dcgm_connectivity_failed() is True
            assert servicer.health_events[0].errorCode == ["DCGM_CONNECTIVITY_ERROR"]

            # Published once: a later restart restores the fault and does not repeat it.
            servicer.health_events = None
            processor = self._restart(processor, **config)
            assert processor.dcgm_connectivity_failed() is True
            assert servicer.health_events is None

    def test_published_hang_that_keeps_blocking_does_not_age_out_the_streak(self):
        """Restarts that end in a hung call count no failure, but DCGM is still unreachable."""
        config = {
            "connectivity_failure_threshold": 3,
            "connectivity_failure_window_seconds": 45,
            "store_only_checks": frozenset({"GpuDcgmUnresponsive"}),
        }
        with self._running_connector(**config) as (servicer, processor):
            assert processor.dcgm_probe_unresponsive("dcgm_health_check", 45.6, "remote") is True
            processor.dcgm_connectivity_failed()
            processor.dcgm_connectivity_failed()

            servicer.health_events = None
            for _ in range(3):
                self._age_window(processor, 330)
                processor = self._restart(processor, **config)
                assert processor.dcgm_probe_unresponsive("dcgm_health_check", 45.6, "remote") is True
            assert servicer.health_events is None

            assert processor.dcgm_connectivity_failed() is True
            assert servicer.health_events[0].errorCode == ["DCGM_CONNECTIVITY_ERROR"]

    def test_success_after_a_restart_ends_the_failure_streak(self):
        """One successful cycle ends a restored streak, in memory and in the state file."""
        config = {"connectivity_failure_threshold": 3, "connectivity_failure_window_seconds": 45}
        with self._running_connector(**config) as (servicer, first):
            first.dcgm_connectivity_failed()
            first.dcgm_connectivity_failed()

            restarted = self._restart(first, **config)
            timestamp = Timestamp()
            timestamp.GetCurrentTime()
            restarted.clear_dcgm_connectivity_failure(timestamp)
            assert restarted._consecutive_connectivity_failures == 0
            assert not os.path.exists(f"{first.state_file_path}.dcgm-state")

            servicer.health_events = None
            again = self._restart(restarted, **config)
            again.dcgm_connectivity_failed()
            assert again._consecutive_connectivity_failures == 1
            assert servicer.health_events is None

    def test_stale_failure_streak_is_not_resumed(self):
        """A streak whose last failure is older than the gap limit starts over with its window."""
        gap = platform_connector.DCGM_CONNECTIVITY_WINDOW_MAX_GAP_SECONDS
        config = {"connectivity_failure_threshold": 3, "connectivity_failure_window_seconds": 45}
        with self._running_connector(**config) as (_, first):
            first.dcgm_connectivity_failed()
            first.dcgm_connectivity_failed()
            self._age_window(first, gap + 100)

            restarted = self._restart(first, **config)
            assert restarted._connectivity_failing_since is None
            assert restarted._consecutive_connectivity_failures == 0

    def test_restored_streak_ends_when_the_next_failure_is_past_the_gap(self):
        """Restored just inside the gap limit, but the next failure comes after it: that failure is the first."""
        gap = platform_connector.DCGM_CONNECTIVITY_WINDOW_MAX_GAP_SECONDS
        config = {"connectivity_failure_threshold": 3, "connectivity_failure_window_seconds": 45}
        with self._running_connector(**config) as (servicer, first):
            first.dcgm_connectivity_failed()
            first.dcgm_connectivity_failed()
            self._age_window(first, gap - 10)

            restarted = self._restart(first, **config)
            assert restarted._consecutive_connectivity_failures == 2
            restarted._connectivity_last_failure -= 21
            restarted.dcgm_connectivity_failed()
            assert restarted._consecutive_connectivity_failures == 1
            window = self._dcgm_state(restarted)["GpuDcgmConnectivityFailure"]["connectivity_window"]
            assert window["failures"] == 1
            restarted.dcgm_connectivity_failed()
            assert servicer.health_events is None

            restarted.dcgm_connectivity_failed()
            assert servicer.health_events[0].errorCode == ["DCGM_CONNECTIVITY_ERROR"]

    def test_failures_far_apart_in_one_process_still_add_up(self):
        """The gap limit is for time without a monitor; a poll interval above it must not end the streak."""
        gap = platform_connector.DCGM_CONNECTIVITY_WINDOW_MAX_GAP_SECONDS
        config = {"connectivity_failure_threshold": 3, "connectivity_failure_window_seconds": 3 * (gap + 300)}
        with self._running_connector(**config) as (servicer, processor):
            for _ in range(2):
                processor.dcgm_connectivity_failed()
                assert servicer.health_events is None
                processor._connectivity_last_failure -= gap + 300

            processor.dcgm_connectivity_failed()
            assert servicer.health_events[0].errorCode == ["DCGM_CONNECTIVITY_ERROR"]

    def test_watchdog_that_drops_a_restored_streak_updates_the_gauge(self):
        """A hung first probe may never reach dcgm_connectivity_failed, so the reset itself must set the gauge."""
        gap = platform_connector.DCGM_CONNECTIVITY_WINDOW_MAX_GAP_SECONDS
        config = {"connectivity_failure_threshold": 3, "connectivity_failure_window_seconds": 45}
        gauge = pc_metrics.dcgm_connectivity_consecutive_observations.labels(result="failure")
        with self._running_connector(**config) as (_, first):
            first.dcgm_connectivity_failed()
            first.dcgm_connectivity_failed()
            self._age_window(first, gap - 10)

            restarted = self._restart(first, **config)
            assert gauge._value.get() == 2
            restarted._connectivity_last_failure -= 60
            assert restarted.dcgm_probe_unresponsive("dcgm_health_check", 45.6, "remote") is True
            assert self._dcgm_state(restarted)["GpuDcgmConnectivityFailure"]["connectivity_window"]["failures"] == 0
            assert gauge._value.get() == 0

    def test_counted_failure_is_written_inside_the_persist_interval(self):
        """The throttle is for the watchdog's retries; a new failure must reach the file before cleanup."""
        with self._running_connector(connectivity_failure_threshold=3, connectivity_failure_window_seconds=45) as (
            _,
            processor,
        ):
            # The watchdog reports the hang, then the same call returns with a timeout.
            processor._note_connectivity_failure(time.time())
            processor.dcgm_connectivity_failed()
            assert self._dcgm_state(processor)["GpuDcgmConnectivityFailure"]["connectivity_window"]["failures"] == 1
            processor.dcgm_connectivity_failed()
            assert self._dcgm_state(processor)["GpuDcgmConnectivityFailure"]["connectivity_window"]["failures"] == 2

    def test_window_without_a_usable_streak_starts_from_zero(self):
        """A record from an older release has no streak, and a malformed one is ignored."""
        config = {"connectivity_failure_threshold": 3, "connectivity_failure_window_seconds": 45}
        with self._running_connector(**config) as (_, first):
            now = time.time()
            for extra in ({}, {"failures": "2"}, {"failures": True}, {"failures": -1}):
                with self.subTest(extra=extra):
                    with open(f"{first.state_file_path}.dcgm-state", "w") as state_file:
                        window = {"since": now - 60, "last": now - 10, **extra}
                        json.dump({"GpuDcgmConnectivityFailure": {"connectivity_window": window}}, state_file)

                    restarted = self._restart(first, **config)
                    assert restarted._connectivity_failing_since == now - 60
                    assert restarted._consecutive_connectivity_failures == 0

    def test_connectivity_window_resets_on_success(self):
        """A successful cycle ends the window, so the next hang starts counting again."""
        with self._running_connector(connectivity_failure_window_seconds=240) as (servicer, processor):
            assert processor.dcgm_probe_unresponsive("dcgm_health_check", 45.6, "remote") is False

            timestamp = Timestamp()
            timestamp.GetCurrentTime()
            processor.clear_dcgm_connectivity_failure(timestamp)

            assert processor._connectivity_failing_since is None
            assert not os.path.exists(f"{processor.state_file_path}.dcgm-state")

    def test_published_hang_and_window_restore_together(self):
        """After a restart the latched hang and its window both come back, and one success clears both."""
        with self._running_connector(connectivity_failure_window_seconds=240) as (servicer, first):
            assert first.dcgm_probe_unresponsive("dcgm_health_check", 45.6, "remote") is False
            first._connectivity_failing_since -= 300
            first._connectivity_window_persisted_at = None
            assert first.dcgm_probe_unresponsive("dcgm_health_check", 46.6, "remote") is True
            since = first._connectivity_failing_since

            restarted = self._restart(first, connectivity_failure_window_seconds=240)
            key = restarted._build_cache_key("GpuDcgmConnectivityFailure", "DCGM", "ALL")
            assert restarted.entity_cache[key].active_errors == {"DCGM_PROBE_HANG"}
            assert restarted._connectivity_failing_since == since

            timestamp = Timestamp()
            timestamp.GetCurrentTime()
            restarted.clear_dcgm_connectivity_failure(timestamp)
            assert servicer.health_events[0].isHealthy is True
            assert not os.path.exists(f"{first.state_file_path}.dcgm-state")

    def test_clearing_the_window_keeps_an_embedded_hang_record(self):
        """The window shares the state file with the embedded hang; ending it must not drop that record."""
        with self._running_connector(connectivity_failure_threshold=2, connectivity_failure_window_seconds=240) as (
            servicer,
            processor,
        ):
            assert processor.dcgm_probe_unresponsive("dcgm_health_check", 45.6, "local-managed") is True
            # Below the cycle threshold: only the window is recorded.
            assert processor.dcgm_connectivity_failed() is True
            assert "connectivity_window" in self._dcgm_state(processor)["GpuDcgmConnectivityFailure"]

            timestamp = Timestamp()
            timestamp.GetCurrentTime()
            processor.clear_dcgm_connectivity_failure(timestamp)

            state = self._dcgm_state(processor)
            assert "GpuDcgmConnectivityFailure" not in state
            assert state["GpuDcgmUnresponsive"]["error_codes"] == ["DCGM_PROBE_HANG"]

    def test_no_window_configured_publishes_at_once_and_records_no_window(self):
        """Without a window the hang publishes at once and a leftover window is dropped on restart."""
        with self._running_connector() as (servicer, first):
            now = time.time()
            self._write_window(first, since=now - 30, last=now - 10)

            restarted = self._restart(first)
            assert restarted._connectivity_failing_since is None
            assert not os.path.exists(f"{first.state_file_path}.dcgm-state")
            assert restarted.dcgm_probe_unresponsive("dcgm_health_check", 45.6, "remote") is True
            assert "connectivity_window" not in self._dcgm_state(restarted)["GpuDcgmConnectivityFailure"]

    def test_dropping_the_window_keeps_the_latched_hang(self):
        """Disabling the window after a hang was published drops only the window, not the fault."""
        with self._running_connector(connectivity_failure_window_seconds=240) as (servicer, first):
            now = time.time()
            with open(f"{first.state_file_path}.dcgm-state", "w") as state_file:
                json.dump(
                    {
                        "GpuDcgmConnectivityFailure": {
                            "connectivity_window": {"since": now - 300, "last": now - 10},
                            "error_codes": ["DCGM_PROBE_HANG"],
                            "strategy": "EXECUTE_REMEDIATION",
                        }
                    },
                    state_file,
                )

            restarted = self._restart(first)
            assert self._dcgm_state(restarted) == {
                "GpuDcgmConnectivityFailure": {"error_codes": ["DCGM_PROBE_HANG"], "strategy": "EXECUTE_REMEDIATION"}
            }
            key = restarted._build_cache_key("GpuDcgmConnectivityFailure", "DCGM", "ALL")
            assert restarted.entity_cache[key].active_errors == {"DCGM_PROBE_HANG"}

    def test_local_managed_hang_is_not_deferred_by_window(self):
        """The embedded hang keeps publishing at once: its fault is node-local."""
        with self._running_connector(connectivity_failure_window_seconds=240) as (servicer, processor):
            assert processor.dcgm_probe_unresponsive("dcgm_health_check", 45.6, "local-managed") is True
            assert servicer.health_events[0].checkName == "GpuDcgmUnresponsive"

    def test_probe_unresponsive_is_not_republished_while_active(self):
        """The watchdog reports once per episode; a repeat must not duplicate the event."""
        with self._running_connector() as (servicer, processor):
            processor.dcgm_probe_unresponsive("dcgm_health_check", 42.5, "local-managed")
            servicer.health_events = None

            processor.dcgm_probe_unresponsive("dcgm_health_check", 90.0, "local-managed")

            assert servicer.health_events is None

    def test_dcgm_unresponsive_state_survives_process_restart(self):
        """Persistent wedges must not republish on every liveness restart."""
        with self._running_connector() as (servicer, processor):
            assert processor.dcgm_probe_unresponsive("dcgm_health_check", 42.5, "local-managed") is True
            marker = processor._dcgm_state_path
            assert os.path.exists(marker)
            with open(marker) as marker_file:
                assert json.load(marker_file) == {
                    "GpuDcgmUnresponsive": {
                        "error_codes": ["DCGM_PROBE_HANG"],
                        "strategy": "EXECUTE_REMEDIATION",
                    }
                }

            with unittest.mock.patch.object(pc_metrics, "dcgm_health_active_events") as gauge:
                gauge_labels = unittest.mock.MagicMock()
                gauge.labels.return_value = gauge_labels
                restarted = self._make_processor(
                    processor.state_file_path,
                    processor._metadata_reader._path,
                )
                gauge.labels.assert_called_with(
                    event_type="GpuDcgmUnresponsive",
                    gpu_id="",
                    error_code="DCGM_PROBE_HANG",
                    is_fatal="true",
                    processing_strategy="EXECUTE_REMEDIATION",
                )
                gauge_labels.set.assert_called_with(1)

            servicer.health_events = None

            # The persisted marker restores the active cache entry.
            assert restarted.dcgm_probe_unresponsive("dcgm_health_check", 90.0, "local-managed") is True
            assert servicer.health_events is None

            timestamp = Timestamp()
            timestamp.GetCurrentTime()
            restarted.clear_dcgm_unresponsive(timestamp)

            assert servicer.health_events[0].isHealthy is True
            assert servicer.health_events[0].processingStrategy == platformconnector_pb2.EXECUTE_REMEDIATION
            assert not os.path.exists(marker)

    def test_dcgm_unresponsive_clear_keeps_strategy_after_config_change(self):
        """A clear after restart must use the strategy stored with the unhealthy event."""
        with self._running_connector(store_only_checks=frozenset({"GpuDcgmUnresponsive"})) as (
            servicer,
            processor,
        ):
            assert processor.dcgm_probe_unresponsive("dcgm_health_check", 42.5, "local-managed") is True
            assert servicer.health_events[0].processingStrategy == platformconnector_pb2.STORE_ONLY
            marker = processor._dcgm_state_path

            # Simulate a Helm change that removes observe-only for this check
            # before the liveness restart recreates the processor.
            restarted = self._make_processor(
                processor.state_file_path,
                processor._metadata_reader._path,
                store_only_checks=frozenset(),
            )
            assert restarted._dcgm_state_strategies["GpuDcgmUnresponsive"] == platformconnector_pb2.STORE_ONLY

            timestamp = Timestamp()
            timestamp.GetCurrentTime()
            restarted.clear_dcgm_unresponsive(timestamp)

            assert servicer.health_events[0].isHealthy is True
            assert servicer.health_events[0].processingStrategy == platformconnector_pb2.STORE_ONLY
            assert not os.path.exists(marker)

    def test_dcgm_unresponsive_metric_keeps_processing_strategy_after_config_change(self):
        """Set, restore and clear must use one processing_strategy series across a config change.

        A restore or clear that took processing_strategy from the new config would
        create a second series and leave the first reading 1 for the process lifetime.
        """
        observed: dict[tuple[str, Any, str, str], int] = {}

        def fake_labels(**kwargs: Any) -> unittest.mock.MagicMock:
            child = unittest.mock.MagicMock()
            key = (kwargs["event_type"], kwargs["gpu_id"], kwargs["error_code"], kwargs["processing_strategy"])
            child.set.side_effect = lambda value: observed.__setitem__(key, value)
            return child

        with self._running_connector(store_only_checks=frozenset({"GpuDcgmUnresponsive"})) as (
            servicer,
            processor,
        ):
            with unittest.mock.patch.object(pc_metrics, "dcgm_health_active_events") as gauge:
                gauge.labels.side_effect = fake_labels

                assert processor.dcgm_probe_unresponsive("dcgm_health_check", 42.5, "local-managed") is True
                assert observed == {("GpuDcgmUnresponsive", "", "DCGM_PROBE_HANG", "STORE_ONLY"): 1}

                # Remove observe-only for this check before the liveness restart.
                restarted = self._make_processor(
                    processor.state_file_path,
                    processor._metadata_reader._path,
                    store_only_checks=frozenset(),
                )
                assert observed == {("GpuDcgmUnresponsive", "", "DCGM_PROBE_HANG", "STORE_ONLY"): 1}

                timestamp = Timestamp()
                timestamp.GetCurrentTime()
                restarted.clear_dcgm_unresponsive(timestamp)

                assert servicer.health_events[0].isHealthy is True
                assert servicer.health_events[0].processingStrategy == platformconnector_pb2.STORE_ONLY
                assert observed == {("GpuDcgmUnresponsive", "", "DCGM_PROBE_HANG", "STORE_ONLY"): 0}

    def test_connectivity_recovery_preserves_local_probe_hang_state(self):
        """Connectivity recovery must not consume a separate local probe-hang marker."""
        with self._running_connector(store_only_checks=frozenset({"GpuDcgmUnresponsive"})) as (
            servicer,
            processor,
        ):
            processor.dcgm_probe_unresponsive("dcgm_health_check", 42.5, "local-managed")
            marker = processor._dcgm_state_path
            assert os.path.exists(marker)
            restarted = self._make_processor(
                processor.state_file_path,
                processor._metadata_reader._path,
                store_only_checks=frozenset(),
            )

            servicer.health_events = None
            timestamp = Timestamp()
            timestamp.GetCurrentTime()
            restarted.clear_dcgm_connectivity_failure(timestamp)

            assert servicer.health_events[0].checkName == "GpuDcgmConnectivityFailure"
            assert servicer.health_events[0].isHealthy is True
            assert servicer.health_events[0].processingStrategy == platformconnector_pb2.EXECUTE_REMEDIATION
            assert os.path.exists(marker)

            servicer.health_events = None
            restarted.clear_dcgm_unresponsive(timestamp)

            assert servicer.health_events[0].checkName == "GpuDcgmUnresponsive"
            assert servicer.health_events[0].isHealthy is True
            assert servicer.health_events[0].processingStrategy == platformconnector_pb2.STORE_ONLY
            assert not os.path.exists(marker)

    def test_escalated_remote_probe_hang_uses_replacement_strategy_on_recovery(self):
        """Escalation replaces the saved remote-hang strategy with the active event strategy."""
        with self._running_connector(
            store_only_checks=frozenset({"GpuDcgmUnresponsive"}),
            connectivity_failure_escalation_threshold=2,
        ) as (servicer, processor):
            processor.dcgm_probe_unresponsive("dcgm_health_check", 42.5, "remote")
            marker = processor._dcgm_state_path
            assert servicer.health_events[0].processingStrategy == platformconnector_pb2.STORE_ONLY
            assert processor._dcgm_state_strategies["GpuDcgmConnectivityFailure"] == platformconnector_pb2.STORE_ONLY

            processor.dcgm_connectivity_failed()
            servicer.health_events = None
            processor.dcgm_connectivity_failed()

            escalation = servicer.health_events[0]
            assert escalation.checkName == "GpuDcgmConnectivityFailure"
            assert escalation.isHealthy is False
            assert escalation.recommendedAction == platformconnector_pb2.RESTART_BM
            assert escalation.processingStrategy == platformconnector_pb2.EXECUTE_REMEDIATION
            with open(marker) as marker_file:
                state = json.load(marker_file)
                assert state["GpuDcgmConnectivityFailure"].pop("connectivity_window")["failures"] == 2
                assert state == {
                    "GpuDcgmConnectivityFailure": {
                        "escalation_strategy": "EXECUTE_REMEDIATION",
                        "error_codes": ["DCGM_CONNECTIVITY_ERROR", "DCGM_PROBE_HANG"],
                        "error_strategies": {
                            "DCGM_CONNECTIVITY_ERROR": "EXECUTE_REMEDIATION",
                            "DCGM_PROBE_HANG": "STORE_ONLY",
                        },
                        "strategy": "EXECUTE_REMEDIATION",
                    }
                }

            servicer.health_events = None
            with unittest.mock.patch.object(pc_metrics, "dcgm_health_active_events") as gauge:
                gauge_labels = unittest.mock.MagicMock()
                gauge.labels.return_value = gauge_labels
                restarted = self._make_processor(
                    processor.state_file_path,
                    processor._metadata_reader._path,
                )
                gauge.labels.assert_any_call(
                    event_type="GpuDcgmConnectivityFailure",
                    gpu_id="",
                    error_code="DCGM_CONNECTIVITY_ERROR",
                    is_fatal="true",
                    processing_strategy="EXECUTE_REMEDIATION",
                )
                gauge.labels.assert_any_call(
                    event_type="GpuDcgmConnectivityFailure",
                    gpu_id="",
                    error_code="DCGM_PROBE_HANG",
                    is_fatal="true",
                    processing_strategy="STORE_ONLY",
                )
                self.assertEqual(gauge_labels.set.call_args_list, [unittest.mock.call(1), unittest.mock.call(1)])

            key = restarted._build_cache_key("GpuDcgmConnectivityFailure", "DCGM", "ALL")
            assert restarted.entity_cache[key].active_errors == {
                "DCGM_CONNECTIVITY_ERROR",
                "DCGM_PROBE_HANG",
            }
            timestamp = Timestamp()
            timestamp.GetCurrentTime()
            restarted.clear_dcgm_connectivity_failure(timestamp)

            recovery = servicer.health_events[0]
            assert recovery.checkName == "GpuDcgmConnectivityFailure"
            assert recovery.isHealthy is True
            assert recovery.processingStrategy == platformconnector_pb2.EXECUTE_REMEDIATION
            assert not os.path.exists(marker)

    def test_connectivity_failure_without_probe_marker_survives_restart(self):
        """A persisted actionable connectivity fault is cleared after restart, even if a remote hang follows."""
        with self._running_connector(store_only_checks=frozenset({"GpuDcgmUnresponsive"})) as (
            servicer,
            processor,
        ):
            assert processor.dcgm_connectivity_failed() is True
            failure = servicer.health_events[0]
            assert failure.errorCode == ["DCGM_CONNECTIVITY_ERROR"]
            assert failure.processingStrategy == platformconnector_pb2.EXECUTE_REMEDIATION

            marker = processor._dcgm_state_path
            assert os.path.exists(marker)
            with open(marker) as marker_file:
                assert json.load(marker_file) == {
                    "GpuDcgmConnectivityFailure": {
                        "error_codes": ["DCGM_CONNECTIVITY_ERROR"],
                        "strategy": "EXECUTE_REMEDIATION",
                    }
                }

            restarted = self._make_processor(
                processor.state_file_path,
                processor._metadata_reader._path,
                store_only_checks=frozenset({"GpuDcgmUnresponsive"}),
            )
            key = restarted._build_cache_key("GpuDcgmConnectivityFailure", "DCGM", "ALL")
            assert restarted.entity_cache[key].active_errors == {"DCGM_CONNECTIVITY_ERROR"}
            assert (
                restarted._dcgm_state_strategies["GpuDcgmConnectivityFailure"]
                == platformconnector_pb2.EXECUTE_REMEDIATION
            )

            # A later remote probe hang shares the active connectivity check;
            # it must not replace the actionable fault with STORE_ONLY state.
            servicer.health_events = None
            assert restarted.dcgm_probe_unresponsive("dcgm_health_check", 42.5, "remote") is True
            assert servicer.health_events is None

            timestamp = Timestamp()
            timestamp.GetCurrentTime()
            restarted.clear_dcgm_connectivity_failure(timestamp)

            recovery = servicer.health_events[0]
            assert recovery.checkName == "GpuDcgmConnectivityFailure"
            assert recovery.isHealthy is True
            assert recovery.processingStrategy == platformconnector_pb2.EXECUTE_REMEDIATION
            assert restarted.entity_cache[key].is_healthy
            assert not os.path.exists(marker)

    def test_remote_probe_and_connectivity_metrics_restore_and_clear_per_code_strategy(self):
        """Mixed strategies for one check must restore and clear their own metric series."""
        observed: dict[tuple[str, str, str, str, str], int] = {}

        def fake_labels(**kwargs: Any) -> unittest.mock.MagicMock:
            child = unittest.mock.MagicMock()
            key = (
                kwargs["event_type"],
                kwargs["gpu_id"],
                kwargs["error_code"],
                kwargs["is_fatal"],
                kwargs["processing_strategy"],
            )
            child.set.side_effect = lambda value: observed.__setitem__(key, value)
            return child

        with self._running_connector(store_only_checks=frozenset({"GpuDcgmUnresponsive"})) as (
            servicer,
            processor,
        ):
            with unittest.mock.patch.object(pc_metrics, "dcgm_health_active_events") as gauge:
                gauge.labels.side_effect = fake_labels

                assert processor.dcgm_probe_unresponsive("dcgm_health_check", 42.5, "remote") is True
                assert processor.dcgm_connectivity_failed() is True

                probe_series = (
                    "GpuDcgmConnectivityFailure",
                    "",
                    "DCGM_PROBE_HANG",
                    "true",
                    "STORE_ONLY",
                )
                connectivity_series = (
                    "GpuDcgmConnectivityFailure",
                    "",
                    "DCGM_CONNECTIVITY_ERROR",
                    "true",
                    "EXECUTE_REMEDIATION",
                )
                assert observed == {probe_series: 1, connectivity_series: 1}

                state_path = processor._dcgm_state_path
                with open(state_path) as state_file:
                    assert json.load(state_file) == {
                        "GpuDcgmConnectivityFailure": {
                            "error_codes": ["DCGM_CONNECTIVITY_ERROR", "DCGM_PROBE_HANG"],
                            "error_strategies": {
                                "DCGM_CONNECTIVITY_ERROR": "EXECUTE_REMEDIATION",
                                "DCGM_PROBE_HANG": "STORE_ONLY",
                            },
                            "strategy": "EXECUTE_REMEDIATION",
                        }
                    }

                restarted = self._make_processor(
                    processor.state_file_path,
                    processor._metadata_reader._path,
                    store_only_checks=frozenset({"GpuDcgmUnresponsive"}),
                )
                assert observed == {probe_series: 1, connectivity_series: 1}

                servicer.health_events = None
                timestamp = Timestamp()
                timestamp.GetCurrentTime()
                restarted.clear_dcgm_connectivity_failure(timestamp)

                assert servicer.health_events[0].isHealthy is True
                assert observed == {probe_series: 0, connectivity_series: 0}

    def test_embedded_probe_and_connectivity_state_survive_restart_independently(self):
        """A connectivity marker must not replace an embedded probe-hang marker."""
        with self._running_connector(store_only_checks=frozenset({"GpuDcgmUnresponsive"})) as (servicer, processor):
            assert processor.dcgm_probe_unresponsive("dcgm_health_check", 42.5, "local-managed") is True
            assert processor.dcgm_connectivity_failed() is True

            state_path = processor._dcgm_state_path
            assert os.path.exists(state_path)
            assert processor._dcgm_state_records == {
                "GpuDcgmUnresponsive": {
                    "error_codes": ["DCGM_PROBE_HANG"],
                    "strategy": "STORE_ONLY",
                },
                "GpuDcgmConnectivityFailure": {
                    "error_codes": ["DCGM_CONNECTIVITY_ERROR"],
                    "strategy": "EXECUTE_REMEDIATION",
                },
            }

            restarted = self._make_processor(
                processor.state_file_path,
                processor._metadata_reader._path,
            )
            unresponsive_key = restarted._build_cache_key("GpuDcgmUnresponsive", "DCGM", "ALL")
            connectivity_key = restarted._build_cache_key("GpuDcgmConnectivityFailure", "DCGM", "ALL")
            assert restarted.entity_cache[unresponsive_key].active_errors == {"DCGM_PROBE_HANG"}
            assert restarted.entity_cache[connectivity_key].active_errors == {"DCGM_CONNECTIVITY_ERROR"}

            timestamp = Timestamp()
            timestamp.GetCurrentTime()
            servicer.health_events = None
            restarted.clear_dcgm_connectivity_failure(timestamp)
            assert servicer.health_events[0].checkName == "GpuDcgmConnectivityFailure"
            assert servicer.health_events[0].processingStrategy == platformconnector_pb2.EXECUTE_REMEDIATION
            assert os.path.exists(state_path)
            with open(state_path) as state_file:
                assert json.load(state_file) == {
                    "GpuDcgmUnresponsive": {
                        "error_codes": ["DCGM_PROBE_HANG"],
                        "strategy": "STORE_ONLY",
                    }
                }

            servicer.health_events = None
            restarted.clear_dcgm_unresponsive(timestamp)
            assert servicer.health_events[0].checkName == "GpuDcgmUnresponsive"
            assert servicer.health_events[0].processingStrategy == platformconnector_pb2.STORE_ONLY
            assert not os.path.exists(state_path)

    def test_legacy_dcgm_state_files_migrate_to_one_state_file(self):
        with self._running_connector() as (_, processor):
            legacy_unresponsive = f"{processor.state_file_path}.dcgm-unresponsive"
            legacy_connectivity = f"{processor.state_file_path}.dcgm-connectivity-failure"
            with open(legacy_unresponsive, "w") as state_file:
                state_file.write("DCGM_PROBE_HANG\nSTORE_ONLY\n")
            with open(legacy_connectivity, "w") as state_file:
                state_file.write("DCGM_CONNECTIVITY_ERROR\nEXECUTE_REMEDIATION\nGpuDcgmConnectivityFailure\n")

            restarted = self._make_processor(
                processor.state_file_path,
                processor._metadata_reader._path,
            )
            assert restarted._dcgm_state_records == {
                "GpuDcgmUnresponsive": {
                    "error_codes": ["DCGM_PROBE_HANG"],
                    "strategy": "STORE_ONLY",
                },
                "GpuDcgmConnectivityFailure": {
                    "error_codes": ["DCGM_CONNECTIVITY_ERROR"],
                    "strategy": "EXECUTE_REMEDIATION",
                },
            }
            assert os.path.exists(restarted._dcgm_state_path)
            assert not os.path.exists(legacy_unresponsive)
            assert not os.path.exists(legacy_connectivity)

    def test_remediable_connectivity_failure_replaces_store_only_probe_hang_and_clears_all_metrics(self):
        """An observe-only hang must not mask a later remediable failure or leave its gauge latched."""
        with self._running_connector(
            store_only_checks=frozenset({"GpuDcgmUnresponsive"}),
            connectivity_failure_escalation_threshold=2,
        ) as (servicer, processor):
            processor.dcgm_probe_unresponsive("dcgm_health_check", 42.5, "remote")
            servicer.health_events = None

            assert processor.dcgm_connectivity_failed() is True
            connectivity_event = servicer.health_events[0]
            assert connectivity_event.errorCode == ["DCGM_CONNECTIVITY_ERROR"]
            assert connectivity_event.recommendedAction == platformconnector_pb2.CONTACT_SUPPORT
            assert connectivity_event.processingStrategy == platformconnector_pb2.EXECUTE_REMEDIATION

            servicer.health_events = None
            assert processor.dcgm_connectivity_failed() is True
            escalation_event = servicer.health_events[0]
            assert escalation_event.recommendedAction == platformconnector_pb2.RESTART_BM
            assert escalation_event.processingStrategy == platformconnector_pb2.EXECUTE_REMEDIATION

            key = processor._build_cache_key("GpuDcgmConnectivityFailure", "DCGM", "ALL")
            assert processor.entity_cache[key].active_errors == {
                "DCGM_CONNECTIVITY_ERROR",
                "DCGM_PROBE_HANG",
            }

            servicer.health_events = None
            with unittest.mock.patch.object(pc_metrics, "dcgm_health_active_events") as gauge:
                gauge_labels = unittest.mock.MagicMock()
                gauge.labels.return_value = gauge_labels
                timestamp = Timestamp()
                timestamp.GetCurrentTime()
                processor.clear_dcgm_connectivity_failure(timestamp)

                gauge.labels.assert_any_call(
                    event_type="GpuDcgmConnectivityFailure",
                    gpu_id="",
                    error_code="DCGM_CONNECTIVITY_ERROR",
                    is_fatal="true",
                    processing_strategy="EXECUTE_REMEDIATION",
                )
                gauge.labels.assert_any_call(
                    event_type="GpuDcgmConnectivityFailure",
                    gpu_id="",
                    error_code="DCGM_PROBE_HANG",
                    is_fatal="true",
                    processing_strategy="STORE_ONLY",
                )
                assert gauge_labels.set.call_args_list[-2:] == [unittest.mock.call(0), unittest.mock.call(0)]

            recovery_event = servicer.health_events[0]
            assert recovery_event.isHealthy is True
            assert recovery_event.processingStrategy == platformconnector_pb2.EXECUTE_REMEDIATION

    def test_dcgm_unresponsive_cleared_when_probe_returns(self):
        """A completed health check proves DCGM answered, so the event must clear."""
        with self._running_connector() as (servicer, processor):
            processor.dcgm_probe_unresponsive("dcgm_health_check", 42.5, "local-managed")

            timestamp = Timestamp()
            timestamp.GetCurrentTime()
            processor.clear_dcgm_unresponsive(timestamp)

            event = servicer.health_events[0]
            assert event.checkName == "GpuDcgmUnresponsive"
            assert event.isHealthy is True
            assert event.isFatal is False
            assert event.errorCode == []
            assert event.recommendedAction == platformconnector_pb2.NONE

    def test_dcgm_unresponsive_publish_and_clear_are_serialized(self):
        """Recovery cannot observe an empty cache while unhealthy send is in flight."""
        with self._running_connector() as (_, processor):
            unhealthy_send_started = Event()
            release_unhealthy_send = Event()
            send_order = []

            def controlled_send(events, delivery_timeout_seconds=None):
                if events[0].isHealthy:
                    send_order.append("healthy")
                else:
                    unhealthy_send_started.set()
                    assert release_unhealthy_send.wait(1)
                    send_order.append("unhealthy")
                return True

            processor.send_health_event_with_retries = controlled_send
            unhealthy_thread = Thread(
                target=processor.dcgm_probe_unresponsive,
                args=("dcgm_health_check", 42.5, "local-managed"),
            )
            unhealthy_thread.start()
            assert unhealthy_send_started.wait(1)

            timestamp = Timestamp()
            timestamp.GetCurrentTime()
            clear_thread = Thread(target=processor.clear_dcgm_unresponsive, args=(timestamp,))
            clear_thread.start()
            time.sleep(0.05)
            assert clear_thread.is_alive()

            release_unhealthy_send.set()
            unhealthy_thread.join(1)
            clear_thread.join(1)

            assert send_order == ["unhealthy", "healthy"]

    def test_dcgm_unresponsive_clear_is_noop_when_never_fired(self):
        """Clearing an event that was never raised must not emit anything."""
        with self._running_connector() as (servicer, processor):
            timestamp = Timestamp()
            timestamp.GetCurrentTime()
            processor.clear_dcgm_unresponsive(timestamp)

            assert servicer.health_events is None

    def test_connectivity_failure_waits_for_configured_threshold(self) -> None:
        """Transient failures stay internal until the configured streak is reached."""
        with self._running_connector(connectivity_failure_threshold=3) as (servicer, processor):
            assert processor.dcgm_connectivity_failed() is True
            assert processor.dcgm_connectivity_failed() is True
            assert servicer.health_events is None
            assert processor._consecutive_connectivity_failures == 2

            assert processor.dcgm_connectivity_failed() is True
            assert len(servicer.health_events) == 1
            event = servicer.health_events[0]
            assert event.checkName == "GpuDcgmConnectivityFailure"
            assert event.isHealthy is False
            assert event.errorCode == ["DCGM_CONNECTIVITY_ERROR"]

    def test_connectivity_success_resets_a_pending_failure_streak(self) -> None:
        """A successful cycle before the failure threshold starts a new streak."""
        with self._running_connector(connectivity_failure_threshold=3) as (servicer, processor):
            timestamp = Timestamp()
            timestamp.GetCurrentTime()
            processor.clear_dcgm_connectivity_failure(timestamp)
            assert servicer.health_events[0].isHealthy is True

            servicer.health_events = None
            processor.dcgm_connectivity_failed()
            processor.dcgm_connectivity_failed()
            assert servicer.health_events is None

            processor.clear_dcgm_connectivity_failure(timestamp)
            assert processor._consecutive_connectivity_failures == 0
            assert servicer.health_events is None

            processor.dcgm_connectivity_failed()
            processor.dcgm_connectivity_failed()
            assert servicer.health_events is None
            processor.dcgm_connectivity_failed()
            assert servicer.health_events[0].isHealthy is False

    def test_connectivity_recovery_waits_for_configured_threshold(self) -> None:
        """An active failure clears only after the configured successful streak."""
        with self._running_connector(connectivity_success_threshold=2) as (servicer, processor):
            processor.dcgm_connectivity_failed()
            assert servicer.health_events[0].isHealthy is False

            servicer.health_events = None
            timestamp = Timestamp()
            timestamp.GetCurrentTime()
            processor.clear_dcgm_connectivity_failure(timestamp)
            assert servicer.health_events is None
            assert processor._consecutive_connectivity_successes == 1

            processor.clear_dcgm_connectivity_failure(timestamp)
            assert len(servicer.health_events) == 1
            assert servicer.health_events[0].isHealthy is True
            assert processor._consecutive_connectivity_successes == 0

    def test_connectivity_failure_active_events_metric_is_fatal(self) -> None:
        """The connectivity event is always fatal, and its clear zeroes the series it set."""
        observed: dict[tuple[str, Any, str, str], int] = {}

        def fake_labels(**kwargs: Any) -> unittest.mock.MagicMock:
            child = unittest.mock.MagicMock()
            key = (kwargs["event_type"], kwargs["gpu_id"], kwargs["error_code"], kwargs["is_fatal"])
            child.set.side_effect = lambda value: observed.__setitem__(key, value)
            return child

        with self._running_connector() as (servicer, processor):
            with unittest.mock.patch.object(pc_metrics, "dcgm_health_active_events") as gauge:
                gauge.labels.side_effect = fake_labels

                assert processor.dcgm_connectivity_failed() is True
                assert servicer.health_events[0].isFatal is True
                assert observed == {("GpuDcgmConnectivityFailure", "", "DCGM_CONNECTIVITY_ERROR", "true"): 1}

                timestamp = Timestamp()
                timestamp.GetCurrentTime()
                processor.clear_dcgm_connectivity_failure(timestamp)

                assert servicer.health_events[0].isHealthy is True
                assert observed == {("GpuDcgmConnectivityFailure", "", "DCGM_CONNECTIVITY_ERROR", "true"): 0}

    def test_connectivity_failure_active_events_metric_processing_strategy_matches_strategy(self) -> None:
        """The connectivity series carries the global strategy, and its clear zeroes that series."""
        cases = [
            (platformconnector_pb2.EXECUTE_REMEDIATION, "EXECUTE_REMEDIATION"),
            (platformconnector_pb2.STORE_ONLY, "STORE_ONLY"),
        ]
        for strategy, strategy_label in cases:
            with self.subTest(strategy=platformconnector_pb2.ProcessingStrategy.Name(strategy)):
                temp_file_path = metadata_file()
                processor = platform_connector.PlatformConnectorEventProcessor(
                    config=platform_connector.PlatformConnectorConfig(
                        socket_path=socket_path,
                        node_name=node_name,
                        dcgm_errors_info_dict={},
                        state_file_path="statefile",
                        metadata_path=temp_file_path,
                        processing_strategy=strategy,
                    ),
                    exit=Event(),
                )
                sent: list[platformconnector_pb2.HealthEvent] = []

                def record_send(
                    events: list[platformconnector_pb2.HealthEvent], delivery_timeout_seconds: Any = None
                ) -> bool:
                    sent.extend(events)
                    return True

                processor.send_health_event_with_retries = record_send  # type: ignore[method-assign]

                observed: dict[tuple[str, Any, str, str], int] = {}

                def fake_labels(**kwargs: Any) -> unittest.mock.MagicMock:
                    child = unittest.mock.MagicMock()
                    key = (kwargs["event_type"], kwargs["gpu_id"], kwargs["error_code"], kwargs["processing_strategy"])
                    child.set.side_effect = lambda value: observed.__setitem__(key, value)
                    return child

                try:
                    with unittest.mock.patch.object(pc_metrics, "dcgm_health_active_events") as gauge:
                        gauge.labels.side_effect = fake_labels

                        assert processor.dcgm_connectivity_failed() is True
                        assert sent[-1].isHealthy is False
                        assert sent[-1].processingStrategy == strategy
                        assert observed == {
                            ("GpuDcgmConnectivityFailure", "", "DCGM_CONNECTIVITY_ERROR", strategy_label): 1
                        }

                        timestamp = Timestamp()
                        timestamp.GetCurrentTime()
                        processor.clear_dcgm_connectivity_failure(timestamp)

                        assert sent[-1].isHealthy is True
                        assert observed == {
                            ("GpuDcgmConnectivityFailure", "", "DCGM_CONNECTIVITY_ERROR", strategy_label): 0
                        }
                finally:
                    os.unlink(temp_file_path)

    def test_connectivity_failure_interrupts_pending_recovery(self) -> None:
        """A failed cycle resets recovery confirmation without duplicating the active event."""
        with self._running_connector(connectivity_success_threshold=2) as (servicer, processor):
            processor.dcgm_connectivity_failed()
            servicer.health_events = None

            timestamp = Timestamp()
            timestamp.GetCurrentTime()
            processor.clear_dcgm_connectivity_failure(timestamp)
            assert processor._consecutive_connectivity_successes == 1

            processor.dcgm_connectivity_failed()
            assert processor._consecutive_connectivity_successes == 0
            assert servicer.health_events is None

            processor.clear_dcgm_connectivity_failure(timestamp)
            assert servicer.health_events is None
            processor.clear_dcgm_connectivity_failure(timestamp)
            assert servicer.health_events[0].isHealthy is True

    def test_connectivity_initial_healthy_baseline_bypasses_recovery_threshold(self) -> None:
        """Recovery debounce must not delay initial healthy Condition creation."""
        with self._running_connector(connectivity_success_threshold=3) as (servicer, processor):
            timestamp = Timestamp()
            timestamp.GetCurrentTime()
            processor.clear_dcgm_connectivity_failure(timestamp)

            assert len(servicer.health_events) == 1
            assert servicer.health_events[0].isHealthy is True
            assert processor._consecutive_connectivity_successes == 0

    def test_connectivity_debounce_retries_failed_transition_delivery(self) -> None:
        """A publish failure leaves the transition eligible for the next observation."""
        with self._running_connector(connectivity_failure_threshold=2) as (servicer, processor):
            processor.send_health_event_with_retries = unittest.mock.Mock(side_effect=[False, True])

            assert processor.dcgm_connectivity_failed() is True
            assert processor.send_health_event_with_retries.call_count == 0
            assert processor.dcgm_connectivity_failed() is False
            assert processor.send_health_event_with_retries.call_count == 1

            assert processor.dcgm_connectivity_failed() is True
            assert processor.send_health_event_with_retries.call_count == 2
            key = processor._build_cache_key("GpuDcgmConnectivityFailure", "DCGM", "ALL")
            assert processor.entity_cache[key].active_errors == {"DCGM_CONNECTIVITY_ERROR"}
            assert servicer.health_events is None

    def test_connectivity_debounce_retries_failed_recovery_delivery(self) -> None:
        """A failed healthy publish keeps the active event and retries on the next success."""
        with self._running_connector(connectivity_success_threshold=2) as (_servicer, processor):
            processor.dcgm_connectivity_failed()
            key = processor._build_cache_key("GpuDcgmConnectivityFailure", "DCGM", "ALL")

            processor.send_health_event_with_retries = unittest.mock.Mock(side_effect=[False, True])
            timestamp = Timestamp()
            timestamp.GetCurrentTime()

            processor.clear_dcgm_connectivity_failure(timestamp)
            assert processor.send_health_event_with_retries.call_count == 0
            processor.clear_dcgm_connectivity_failure(timestamp)
            assert processor.send_health_event_with_retries.call_count == 1
            assert processor.entity_cache[key].active_errors == {"DCGM_CONNECTIVITY_ERROR"}

            processor.clear_dcgm_connectivity_failure(timestamp)
            assert processor.send_health_event_with_retries.call_count == 2
            assert processor.entity_cache[key].is_healthy

    def test_connectivity_failure_escalates_to_reboot_at_threshold(self):
        """DCGM unreachable cycle after cycle is a stuck driver, which needs a reboot."""
        with self._running_connector(connectivity_failure_escalation_threshold=3) as (servicer, processor):
            processor.dcgm_connectivity_failed()
            assert servicer.health_events[0].recommendedAction == platformconnector_pb2.CONTACT_SUPPORT

            # Second failure is deduplicated: same action, nothing new to say.
            servicer.health_events = None
            processor.dcgm_connectivity_failed()
            assert servicer.health_events is None

            # Third failure crosses the threshold, so the action changes.
            processor.dcgm_connectivity_failed()
            event = servicer.health_events[0]
            assert event.checkName == "GpuDcgmConnectivityFailure"
            assert event.recommendedAction == platformconnector_pb2.RESTART_BM
            assert "3 consecutive cycles" in event.message

            # Already escalated: no further duplicates.
            servicer.health_events = None
            processor.dcgm_connectivity_failed()
            assert servicer.health_events is None

    def test_escalation_counts_across_restarts_and_is_published_once(self):
        """Escalation needs the streak too, also with failureThreshold 1, and a restart must not repeat it."""
        config = {"connectivity_failure_escalation_threshold": 3}
        with self._running_connector(**config) as (servicer, processor):
            processor.dcgm_connectivity_failed()
            assert servicer.health_events[0].recommendedAction == platformconnector_pb2.CONTACT_SUPPORT

            servicer.health_events = None
            processor = self._restart(processor, **config)
            processor.dcgm_connectivity_failed()
            assert servicer.health_events is None

            processor = self._restart(processor, **config)
            processor.dcgm_connectivity_failed()
            assert servicer.health_events[0].recommendedAction == platformconnector_pb2.RESTART_BM

            servicer.health_events = None
            for _ in range(2):
                processor = self._restart(processor, **config)
                processor.dcgm_connectivity_failed()
            assert servicer.health_events is None

    def test_escalation_is_not_repeated_before_recovery_is_delivered(self):
        """A success below successThreshold ends the streak, but the escalated fault is still active."""
        config = {"connectivity_failure_escalation_threshold": 2, "connectivity_success_threshold": 2}
        with self._running_connector(**config) as (servicer, first):
            first.dcgm_connectivity_failed()
            first.dcgm_connectivity_failed()
            assert servicer.health_events[0].recommendedAction == platformconnector_pb2.RESTART_BM

            servicer.health_events = None
            timestamp = Timestamp()
            timestamp.GetCurrentTime()
            first.clear_dcgm_connectivity_failure(timestamp)

            restarted = self._restart(first, **config)
            assert restarted._consecutive_connectivity_failures == 0
            restarted.dcgm_connectivity_failed()
            restarted.dcgm_connectivity_failed()
            assert servicer.health_events is None

            # Delivered recovery ends the episode, so the next one can escalate.
            restarted.clear_dcgm_connectivity_failure(timestamp)
            restarted.clear_dcgm_connectivity_failure(timestamp)
            assert servicer.health_events[0].isHealthy is True
            again = self._restart(restarted, **config)
            again.dcgm_connectivity_failed()
            again.dcgm_connectivity_failed()
            assert servicer.health_events[0].recommendedAction == platformconnector_pb2.RESTART_BM

    def test_failures_of_another_dcgm_source_do_not_count_towards_escalation(self):
        """Failures of a shared Service are no evidence of a stuck driver behind a node-local hostengine."""
        service = {"connectivity_failure_threshold": 3, "dcgm_source": "remote nvidia-dcgm.gpu-operator.svc:5555"}
        local = {
            "connectivity_failure_threshold": 3,
            "connectivity_failure_escalation_threshold": 3,
            "dcgm_source": "remote localhost:5555",
        }
        with self._running_connector(**service) as (servicer, first):
            first.dcgm_connectivity_failed()
            first.dcgm_connectivity_failed()

            switched = self._restart(first, **local)
            assert switched._connectivity_failing_since is None
            switched.dcgm_connectivity_failed()
            switched.dcgm_connectivity_failed()
            assert servicer.health_events is None

            # The new source's own failures count, also across its restarts.
            switched = self._restart(switched, **local)
            switched.dcgm_connectivity_failed()
            assert servicer.health_events[0].recommendedAction == platformconnector_pb2.RESTART_BM

    def test_fault_published_for_another_dcgm_source_still_recovers(self):
        """A changed source drops the streak, not the published fault: the first success must clear it."""
        with self._running_connector(connectivity_failure_escalation_threshold=3, dcgm_source="remote a:5555") as (
            servicer,
            first,
        ):
            first.dcgm_connectivity_failed()
            assert servicer.health_events[0].recommendedAction == platformconnector_pb2.CONTACT_SUPPORT

            servicer.health_events = None
            switched = self._restart(first, connectivity_failure_escalation_threshold=3, dcgm_source="remote b:5555")
            switched.dcgm_connectivity_failed()
            assert switched._consecutive_connectivity_failures == 1
            assert servicer.health_events is None, "the fault is already published"

            timestamp = Timestamp()
            timestamp.GetCurrentTime()
            switched.clear_dcgm_connectivity_failure(timestamp)
            assert servicer.health_events[0].isHealthy is True

    def test_observe_only_escalation_is_published_again_once_actionable(self):
        """Remediation never saw a STORE_ONLY escalation, so it must not suppress the actionable one."""
        config = {"connectivity_failure_escalation_threshold": 2, "connectivity_success_threshold": 2}
        observe = {**config, "processing_strategy": platformconnector_pb2.STORE_ONLY}
        with self._running_connector(**observe) as (servicer, first):
            first.dcgm_connectivity_failed()
            first.dcgm_connectivity_failed()
            assert servicer.health_events[0].recommendedAction == platformconnector_pb2.RESTART_BM
            assert servicer.health_events[0].processingStrategy == platformconnector_pb2.STORE_ONLY
            timestamp = Timestamp()
            timestamp.GetCurrentTime()
            first.clear_dcgm_connectivity_failure(timestamp)

            # Unchanged strategy: no repeat.
            servicer.health_events = None
            same = self._restart(first, **observe)
            same.dcgm_connectivity_failed()
            same.dcgm_connectivity_failed()
            assert servicer.health_events is None
            same.clear_dcgm_connectivity_failure(timestamp)

            actionable = self._restart(same, **config)
            actionable.dcgm_connectivity_failed()
            assert servicer.health_events[0].recommendedAction == platformconnector_pb2.CONTACT_SUPPORT
            assert servicer.health_events[0].processingStrategy == platformconnector_pb2.EXECUTE_REMEDIATION
            actionable.dcgm_connectivity_failed()
            assert servicer.health_events[0].recommendedAction == platformconnector_pb2.RESTART_BM
            assert servicer.health_events[0].processingStrategy == platformconnector_pb2.EXECUTE_REMEDIATION

            servicer.health_events = None
            again = self._restart(actionable, **config)
            again.dcgm_connectivity_failed()
            assert servicer.health_events is None

    def test_observe_only_connectivity_error_keeps_the_recovery_strategy_of_an_actionable_hang(self):
        """The two faults share a condition: each code keeps its own strategy, recovery takes the actionable one."""
        config = {"connectivity_failure_escalation_threshold": 1}
        with self._running_connector(**config) as (servicer, first):
            first.dcgm_probe_unresponsive("dcgm_health_check", 45.6, "remote")
            assert servicer.health_events[0].processingStrategy == platformconnector_pb2.EXECUTE_REMEDIATION

            observe = {**config, "processing_strategy": platformconnector_pb2.STORE_ONLY}
            restarted = self._restart(first, **observe)
            restarted.dcgm_connectivity_failed()
            assert servicer.health_events[0].processingStrategy == platformconnector_pb2.STORE_ONLY

            restarted = self._restart(restarted, **observe)
            key = restarted._build_cache_key("GpuDcgmConnectivityFailure", "DCGM", "ALL")
            assert restarted.entity_cache[key].error_strategies == {
                "DCGM_CONNECTIVITY_ERROR": platformconnector_pb2.STORE_ONLY,
                "DCGM_PROBE_HANG": platformconnector_pb2.EXECUTE_REMEDIATION,
            }
            timestamp = Timestamp()
            timestamp.GetCurrentTime()
            restarted.clear_dcgm_connectivity_failure(timestamp)
            assert servicer.health_events[0].processingStrategy == platformconnector_pb2.EXECUTE_REMEDIATION

    def test_observe_only_escalation_keeps_the_recovery_strategy_of_an_actionable_fault(self):
        """Recovery must reach the consumers that acted on the fault, whatever the current strategy is."""
        config = {"connectivity_failure_escalation_threshold": 2}
        observe = {**config, "processing_strategy": platformconnector_pb2.STORE_ONLY}
        with self._running_connector(**config) as (servicer, first):
            first.dcgm_connectivity_failed()
            assert servicer.health_events[0].processingStrategy == platformconnector_pb2.EXECUTE_REMEDIATION

            restarted = self._restart(first, **observe)
            restarted.dcgm_connectivity_failed()
            assert servicer.health_events[0].recommendedAction == platformconnector_pb2.RESTART_BM
            assert servicer.health_events[0].processingStrategy == platformconnector_pb2.STORE_ONLY

            # The active-event gauge is zeroed with this strategy, so it must be the published one.
            key = restarted._build_cache_key("GpuDcgmConnectivityFailure", "DCGM", "ALL")
            actionable = {"DCGM_CONNECTIVITY_ERROR": platformconnector_pb2.EXECUTE_REMEDIATION}
            assert restarted.entity_cache[key].error_strategies == actionable

            # Also when the recovery is published by yet another process.
            restarted = self._restart(restarted, **observe)
            assert restarted.entity_cache[key].error_strategies == actionable
            timestamp = Timestamp()
            timestamp.GetCurrentTime()
            restarted.clear_dcgm_connectivity_failure(timestamp)
            assert servicer.health_events[0].isHealthy is True
            assert servicer.health_events[0].processingStrategy == platformconnector_pb2.EXECUTE_REMEDIATION

    def test_connectivity_failure_never_escalates_when_disabled(self):
        """Escalation is opt-in; the default must preserve CONTACT_SUPPORT."""
        with self._running_connector(connectivity_failure_escalation_threshold=0) as (servicer, processor):
            for _ in range(5):
                processor.dcgm_connectivity_failed()

            assert servicer.health_events[0].recommendedAction == platformconnector_pb2.CONTACT_SUPPORT
            assert processor._connectivity_escalation_strategy is None

    def test_recovery_resets_the_escalation_counter(self):
        """After connectivity returns, the next failure starts over at CONTACT_SUPPORT."""
        with self._running_connector(connectivity_failure_escalation_threshold=2) as (servicer, processor):
            processor.dcgm_connectivity_failed()
            processor.dcgm_connectivity_failed()
            assert servicer.health_events[0].recommendedAction == platformconnector_pb2.RESTART_BM

            timestamp = Timestamp()
            timestamp.GetCurrentTime()
            processor.clear_dcgm_connectivity_failure(timestamp)
            assert processor._consecutive_connectivity_failures == 0
            assert processor._connectivity_escalation_strategy is None

            processor.dcgm_connectivity_failed()
            assert servicer.health_events[0].recommendedAction == platformconnector_pb2.CONTACT_SUPPORT


class RpcErrorWithCode(grpc.RpcError):
    """An RpcError carrying a status code, the way a live channel's failures do."""

    def __init__(self, code: grpc.StatusCode) -> None:
        super().__init__()
        self._code = code

    def code(self) -> grpc.StatusCode:
        return self._code


class TestPlatformConnectorTokenAuth(unittest.TestCase):
    """Bearer-token call metadata attached to HealthEventOccurredV1 publishes."""

    def setUp(self) -> None:
        # Snapshot the environment so tests can set or clear the token env var
        # without leaking into each other.
        self._env_patcher = unittest.mock.patch.dict(os.environ)
        self._env_patcher.start()
        os.environ.pop("PLATFORM_CONNECTOR_TOKEN_PATH", None)

        self._tmpdir = tempfile.mkdtemp(prefix="ghm_token_auth_")
        # The availability gate only checks file presence, so a plain file
        # stands in for the platform-connector socket.
        self._socket_path = os.path.join(self._tmpdir, "nvsentinel.sock")
        with open(self._socket_path, "w"):
            pass
        self._state_file_path = os.path.join(self._tmpdir, "statefile")
        with open(self._state_file_path, "w") as state_file:
            state_file.write("test_boot_id")
        self._metadata_path = metadata_file()

    def tearDown(self) -> None:
        self._env_patcher.stop()
        if os.path.exists(self._metadata_path):
            os.unlink(self._metadata_path)
        shutil.rmtree(self._tmpdir, ignore_errors=True)

    def _write_token(self, contents: str) -> str:
        token_path = os.path.join(self._tmpdir, "token")
        with open(token_path, "w") as token_file:
            token_file.write(contents)
        return token_path

    def _make_processor(self, token_path: str | None = None) -> platform_connector.PlatformConnectorEventProcessor:
        return platform_connector.PlatformConnectorEventProcessor(
            config=platform_connector.PlatformConnectorConfig(
                socket_path=self._socket_path,
                node_name=node_name,
                dcgm_errors_info_dict={},
                state_file_path=self._state_file_path,
                metadata_path=self._metadata_path,
                processing_strategy=platformconnector_pb2.STORE_ONLY,
                token_path=token_path,
            ),
            exit=Event(),
        )

    @staticmethod
    def _sample_events() -> list[platformconnector_pb2.HealthEvent]:
        timestamp = Timestamp()
        timestamp.GetCurrentTime()
        return [
            platformconnector_pb2.HealthEvent(
                version=1,
                agent="gpu-health-monitor",
                componentClass="GPU",
                checkName="GpuMemWatch",
                generatedTimestamp=timestamp,
                isFatal=False,
                isHealthy=True,
                nodeName=node_name,
                processingStrategy=platformconnector_pb2.STORE_ONLY,
            )
        ]

    def _send_with_mock_stub(
        self, processor: platform_connector.PlatformConnectorEventProcessor
    ) -> tuple[bool, unittest.mock.MagicMock]:
        """Runs one send with the gRPC stub mocked out; returns (result, stub)."""
        stub = unittest.mock.MagicMock()
        with unittest.mock.patch.object(
            platform_connector.platformconnector_pb2_grpc, "PlatformConnectorStub", return_value=stub
        ):
            result = processor.send_health_event_with_retries(self._sample_events())
        return result, stub

    def test_metadata_carries_bearer_token_from_file(self) -> None:
        processor = self._make_processor(token_path=self._write_token("projected-token"))

        result, stub = self._send_with_mock_stub(processor)

        assert result is True
        stub.HealthEventOccurredV1.assert_called_once()
        assert stub.HealthEventOccurredV1.call_args.kwargs["metadata"] == [("authorization", "Bearer projected-token")]

    def test_token_file_is_reread_on_every_call(self) -> None:
        """The kubelet rewrites the projected token file, so every send must read it fresh."""
        token_path = self._write_token("token-one")
        processor = self._make_processor(token_path=token_path)

        _, first_stub = self._send_with_mock_stub(processor)
        self._write_token("token-two")
        _, second_stub = self._send_with_mock_stub(processor)

        assert first_stub.HealthEventOccurredV1.call_args.kwargs["metadata"] == [("authorization", "Bearer token-one")]
        assert second_stub.HealthEventOccurredV1.call_args.kwargs["metadata"] == [("authorization", "Bearer token-two")]

    def test_token_file_is_sent_verbatim(self) -> None:
        """Kubelet writes the token with no surrounding whitespace, so none is removed.

        Verified on-cluster: a projected token file's byte count is identical
        before and after stripping whitespace. Trimming here would only mask a
        mount that is not a projected token volume, and gRPC rejects a header
        value containing a newline anyway.
        """
        processor = self._make_processor(token_path=self._write_token("plain-token"))

        _, stub = self._send_with_mock_stub(processor)

        assert stub.HealthEventOccurredV1.call_args.kwargs["metadata"] == [("authorization", "Bearer plain-token")]

    def test_no_metadata_when_token_path_unconfigured(self) -> None:
        processor = self._make_processor(token_path=None)

        result, stub = self._send_with_mock_stub(processor)

        assert result is True
        stub.HealthEventOccurredV1.assert_called_once()
        assert stub.HealthEventOccurredV1.call_args.kwargs["metadata"] is None

    def test_ambient_env_var_does_not_override_an_explicit_empty_token_path(self) -> None:
        """The CLI layer owns PLATFORM_CONNECTOR_TOKEN_PATH; the processor uses what it is given.

        Resolving the environment a second time here would let ambient process
        state re-enable token auth for a caller that explicitly disabled it.
        """
        os.environ["PLATFORM_CONNECTOR_TOKEN_PATH"] = self._write_token("env-token")
        processor = self._make_processor(token_path=None)

        _, stub = self._send_with_mock_stub(processor)

        assert stub.HealthEventOccurredV1.call_args.kwargs["metadata"] is None

    def test_missing_token_file_raises_instead_of_sending_without_token(self) -> None:
        """A publisher configured with a token path must not publish when the read fails."""
        processor = self._make_processor(token_path=os.path.join(self._tmpdir, "does-not-exist"))

        stub = unittest.mock.MagicMock()
        with unittest.mock.patch.object(
            platform_connector.platformconnector_pb2_grpc, "PlatformConnectorStub", return_value=stub
        ):
            with self.assertRaises(OSError):
                processor.send_health_event_with_retries(self._sample_events())

        stub.HealthEventOccurredV1.assert_not_called()

    def _assert_blank_token_is_not_published(self, contents: str) -> None:
        token_path = self._write_token(contents)
        processor = self._make_processor(token_path=token_path)

        stub = unittest.mock.MagicMock()
        with unittest.mock.patch.object(
            platform_connector.platformconnector_pb2_grpc, "PlatformConnectorStub", return_value=stub
        ):
            with self.assertRaises(ValueError) as raised:
                processor.send_health_event_with_retries(self._sample_events())

        # The message must name the file, since "Bearer " would come back as a
        # generic authentication error that says nothing about the mount.
        assert token_path in str(raised.exception)
        stub.HealthEventOccurredV1.assert_not_called()

    def test_empty_token_file_raises_instead_of_publishing_a_blank_credential(self) -> None:
        """An empty file is a broken mount, not a credential."""
        self._assert_blank_token_is_not_published("")

    def _send_with_failing_stub(
        self,
        processor: platform_connector.PlatformConnectorEventProcessor,
        error: grpc.RpcError,
    ) -> tuple[bool, unittest.mock.MagicMock]:
        """Runs one send whose every attempt raises `error`; returns (result, stub)."""
        stub = unittest.mock.MagicMock()
        stub.HealthEventOccurredV1.side_effect = error
        with unittest.mock.patch.object(
            platform_connector.platformconnector_pb2_grpc, "PlatformConnectorStub", return_value=stub
        ), unittest.mock.patch.object(platform_connector, "MAX_RETRIES", 3), unittest.mock.patch.object(
            platform_connector, "INITIAL_DELAY", 0
        ), unittest.mock.patch.object(
            platform_connector, "sleep"
        ):
            result = processor.send_health_event_with_retries(self._sample_events())
        return result, stub

    def test_non_retryable_status_is_not_retried(self) -> None:
        """A deterministic rejection answers the same way every time, so retrying only stalls."""
        for code in (
            grpc.StatusCode.PERMISSION_DENIED,
            grpc.StatusCode.UNAUTHENTICATED,
            grpc.StatusCode.INVALID_ARGUMENT,
        ):
            with self.subTest(code=code):
                processor = self._make_processor(token_path=self._write_token("projected-token"))

                result, stub = self._send_with_failing_stub(processor, RpcErrorWithCode(code))

                assert result is False
                stub.HealthEventOccurredV1.assert_called_once()
                # The dedup cache only advances on a True return, so the event
                # is re-emitted on the next poll rather than being swallowed.
                assert processor.entity_cache == {}

    def test_transient_status_is_retried(self) -> None:
        for code in (grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED):
            with self.subTest(code=code):
                processor = self._make_processor(token_path=self._write_token("projected-token"))

                result, stub = self._send_with_failing_stub(processor, RpcErrorWithCode(code))

                assert result is False
                assert stub.HealthEventOccurredV1.call_count > 1
                assert processor.entity_cache == {}


class TestDisabledPassiveWatchInventory(unittest.TestCase):
    def test_held_recoveries_for_disabled_passive_watches_are_dropped_on_startup(self) -> None:
        with tempfile.TemporaryDirectory(prefix="ghm_disabled_watch_inv_") as tmpdir:
            state_path = os.path.join(tmpdir, "state")
            with open(state_path, "w") as f:
                f.write("boot-1")
            inv_path = os.path.join(tmpdir, "gpu-inventory.json")
            gpu_entities = (("GPU", "0"), ("PCI", "0000:01:00.0"), ("GPU_UUID", "GPU-old"))
            platform_connector.device_inventory.save(
                inv_path,
                {
                    "GPU-new": platform_connector.device_inventory.GpuRecord(
                        uuid="GPU-new", index="0", pci="0000:01:00.0"
                    )
                },
                held=[
                    platform_connector.device_inventory.HeldRecovery(
                        watch="DCGM_HEALTH_WATCH_PCIE", gpu_uuid="GPU-new", entities=gpu_entities
                    ),
                    platform_connector.device_inventory.HeldRecovery(
                        watch="DCGM_HEALTH_WATCH_THERMAL_MARGIN", gpu_uuid="GPU-new", entities=gpu_entities
                    ),
                ],
            )
            processor = platform_connector.PlatformConnectorEventProcessor(
                config=platform_connector.PlatformConnectorConfig(
                    socket_path=os.path.join(tmpdir, "nvsentinel.sock"),
                    node_name=node_name,
                    dcgm_errors_info_dict={},
                    state_file_path=state_path,
                    metadata_path=os.path.join(tmpdir, "metadata.json"),
                    processing_strategy=platformconnector_pb2.EXECUTE_REMEDIATION,
                    inventory_file_path=inv_path,
                    enabled_field_watches=frozenset({"DCGM_HEALTH_WATCH_THERMAL_MARGIN"}),
                    health_watches_enabled=False,
                ),
                exit=Event(),
            )
            assert [h.watch for h in processor._held_recoveries] == ["DCGM_HEALTH_WATCH_THERMAL_MARGIN"]

    def test_connectivity_failure_recovers_when_health_details_is_empty(self) -> None:
        """Even with passive watches disabled and no field watches enabled, connectivity recovery clears."""
        with tempfile.TemporaryDirectory(prefix="ghm_empty_snapshot_conn_") as tmpdir:
            state_path = os.path.join(tmpdir, "state")
            with open(state_path, "w") as f:
                f.write("boot-1")
            processor = platform_connector.PlatformConnectorEventProcessor(
                config=platform_connector.PlatformConnectorConfig(
                    socket_path=os.path.join(tmpdir, "nvsentinel.sock"),
                    node_name=node_name,
                    dcgm_errors_info_dict={},
                    state_file_path=state_path,
                    metadata_path=os.path.join(tmpdir, "metadata.json"),
                    processing_strategy=platformconnector_pb2.EXECUTE_REMEDIATION,
                    enabled_field_watches=frozenset(),
                    health_watches_enabled=False,
                ),
                exit=Event(),
            )
            published: list[platformconnector_pb2.HealthEvent] = []
            with unittest.mock.patch.object(
                processor,
                "send_health_event_with_retries",
                side_effect=lambda events, **kw: (published.extend(events) or True),
            ):
                assert processor.dcgm_connectivity_failed() is True
                assert len(published) == 1
                assert published[0].checkName == "GpuDcgmConnectivityFailure"
                assert published[0].isHealthy is False

                processor.health_event_occurred({}, [0], [])

                assert len(published) == 2
                assert published[1].checkName == "GpuDcgmConnectivityFailure"
                assert published[1].isHealthy is True
