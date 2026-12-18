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
from gpu_health_monitor.metadata import MetadataReader
from gpu_health_monitor.tests.nvlink_fixtures import (
    A100_PCIE_UNBRIDGED,
    H100_SXM_TRAINED,
    L40_NO_NVLINK,
    RTX_3090_UNBRIDGED,
    make_metadata_reader,
)
from unittest.mock import MagicMock, patch
import dcgm_structs, dcgm_errors, dcgm_fields, dcgmvalue
from pathlib import Path
from threading import Event, Thread
from types import SimpleNamespace
from concurrent.futures import ThreadPoolExecutor
from collections.abc import Callable
from typing import Optional
from ctypes import c_void_p, pointer
import copy
import json
import logging
import pytest
import time


class FakeEventProcessorInTest(dcgm.types.CallbackInterface):
    def __init__(self) -> None:
        self.health_details = None
        self.gpu_id = None
        self.switch_ids = None
        self.error_num = None
        self.serial = None
        self.fields_changes = None
        self.connectivity_failed_called = False
        self.probe_unresponsive_calls: list[tuple[str, float, str]] = []

    def health_event_occurred(
        self,
        health_details: dict[str, dcgm.types.HealthDetails],
        gpu_ids: list[int],
        switch_ids: list[int] | None = None,
        gpu_identities: dict[int, dcgm.types.GpuIdentity] | None = None,
    ) -> None:
        self.health_details = health_details
        self.switch_ids = switch_ids
        self.gpu_identities = gpu_identities

    def dcgm_connectivity_failed(self) -> bool:
        self.connectivity_failed_called = True
        return True

    def dcgm_probe_unresponsive(
        self,
        operation: str,
        elapsed_seconds: float,
        dcgm_mode: str,
    ) -> bool:
        self.probe_unresponsive_calls.append((operation, elapsed_seconds, dcgm_mode))
        return True


class TestDCGMHealthChecks:
    def _make_thermal_margin_watcher(
        self, metadata_reader: MetadataReader, min_consecutive_polls: int = 1
    ) -> dcgm.DCGMWatcher:
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555",
                poll_interval_seconds=10,
                dcgm_k8s_service_enabled=False,
                thermal_margin_enabled=True,
                thermal_margin_min_consecutive_polls=min_consecutive_polls,
            ),
            callbacks=[],
            metadata_reader=metadata_reader,
        )
        watcher._field_group = MagicMock()
        watcher._read_thermal_margin_samples = MagicMock()
        return watcher

    @staticmethod
    def _thermal_read_result(margins):
        timestamp = 1_000_000_000
        return {gpu_id: dcgm.ThermalMarginSample(timestamp, 0, ord("i"), margin) for gpu_id, margin in margins.items()}

    @pytest.fixture
    def field_history_watcher(self):
        metadata = MagicMock()
        metadata.get_slowdown_tlimit_c.return_value = -2
        instance = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555",
                poll_interval_seconds=10,
                dcgm_k8s_service_enabled=False,
                thermal_margin_enabled=True,
            ),
            callbacks=[],
            metadata_reader=metadata,
        )
        instance._field_group = SimpleNamespace(fieldGroupId=456)
        yield instance
        instance._callback_thread_pool.shutdown()

    @staticmethod
    def _raw_field_sample(value=-3, timestamp=1_000_000_000, status=0, field_id=153, field_type=ord("i")):
        return SimpleNamespace(
            ts=timestamp, status=status, fieldId=field_id, fieldType=field_type, value=SimpleNamespace(i64=value)
        )

    @staticmethod
    def _install_history_reader(monkeypatch, batches, next_timestamp=1_000_000_001):
        def read(handle, group, field_group, since, callback, user_data):
            for entity_group, gpu_id, values in batches:
                assert callback(entity_group, gpu_id, values, len(values), user_data) == 0
            return next_timestamp

        reader = MagicMock(side_effect=read)
        monkeypatch.setattr(dcgm.dcgm_agent, "dcgmGetValuesSince_v2", reader, raising=False)
        monkeypatch.setattr(
            dcgm.dcgm_agent, "dcgmFieldValueEntityEnumeration_f", lambda callback: callback, raising=False
        )
        return reader

    def _make_power_brake_watcher(self, min_consecutive_polls: int = 1) -> dcgm.DCGMWatcher:
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555",
                poll_interval_seconds=10,
                dcgm_k8s_service_enabled=False,
                power_brake_enabled=True,
                power_brake_min_consecutive_polls=min_consecutive_polls,
            ),
            callbacks=[],
        )
        watcher._field_group = MagicMock()
        watcher._read_power_brake_samples = MagicMock()
        return watcher

    @staticmethod
    def _brake_samples(mask_by_gpu: dict[int, int]) -> dict[int, dcgm.ThermalMarginSample]:
        return {gpu: dcgm.ThermalMarginSample(1_000_000_000, 0, ord("i"), mask) for gpu, mask in mask_by_gpu.items()}

    def _get_pcie_incident(self, group_id, entity_id):
        incident = dcgm_structs.c_dcgmIncidentInfo_t()
        incident.system = dcgm_structs.DCGM_HEALTH_WATCH_PCIE
        incident.health = dcgm_structs.DCGM_HEALTH_RESULT_WARN
        incident.error = dcgm_structs.c_dcgmDiagErrorDetail_t()
        incident.error.msg = "Detected more than 8 PCIe replays per minute for GPU 1 : 99999 Reconnect PCIe card. Run system side PCIE diagnostic utilities to verify hops off the GPU board. If issue is on the board, run the field diagnostic."
        incident.error.code = dcgm_errors.DCGM_FR_PCI_REPLAY_RATE
        incident.entityInfo = dcgm_structs.c_dcgmGroupEntityPair_t()
        incident.entityInfo.entityGroupId = group_id
        incident.entityInfo.entityId = entity_id
        return incident

    def test_unsupported_thermal_margin_field_is_disabled(self, monkeypatch):
        monkeypatch.delitem(dcgm.DCGM_FIELDS_MONITORING, "gputemplimitmonitoringenabled")
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555",
                poll_interval_seconds=10,
                dcgm_k8s_service_enabled=False,
                thermal_margin_enabled=True,
            ),
            callbacks=[],
            metadata_reader=MagicMock(),
        )
        dcgm_group = MagicMock()
        dcgm_group.GetGpuIds.return_value = [0]
        watcher._create_dcgm_group_with_all_entities = MagicMock(return_value=(dcgm_group, []))
        watcher._get_gpu_identifiers = MagicMock(return_value=({}, {}))

        watcher._initialize_dcgm_monitoring(MagicMock())

        assert watcher._thermal_margin_enabled is False
        dcgm_group.health.Set.assert_called_once_with(dcgm_structs.DCGM_HEALTH_WATCH_ALL & ~0x2000 & ~0x1000)
        # Only the GPU identity fields are watched, not the thermal margin field.
        assert watcher._field_group.fieldIds == [dcgm_fields.DCGM_FI_DEV_UUID, dcgm_fields.DCGM_FI_DEV_PCI_BUSID]

    def test_unsupported_power_brake_field_is_disabled(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """No clocks-event-reasons field in this DCGM build → monitor disables itself."""
        monkeypatch.delitem(dcgm.DCGM_FIELDS_MONITORING, "gpupowerbrakemonitoringenabled")
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555",
                poll_interval_seconds=10,
                dcgm_k8s_service_enabled=False,
                power_brake_enabled=True,
            ),
            callbacks=[],
        )
        assert watcher._power_brake_enabled is False

    def test_power_brake_disabled_returns_none(self) -> None:
        """Watch off → nothing published, even with the bit set."""
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555", poll_interval_seconds=10, dcgm_k8s_service_enabled=False
            ),
            callbacks=[],
        )
        watcher._field_group = MagicMock()
        dcgm_group_mock = MagicMock()
        watcher._read_power_brake_samples = MagicMock(
            return_value=self._brake_samples({0: dcgm.HW_POWER_BRAKE_REASON_BIT})
        )

        assert watcher._evaluate_gpu_power_brake(MagicMock(), dcgm_group_mock, [0]) is None

    def test_evaluate_gpu_power_brake_detects_brake_bit(self) -> None:
        """Brake bit set, threshold of 1 → FAIL carrying the violation code."""
        watcher = self._make_power_brake_watcher()
        dcgm_group_mock = MagicMock()
        # 0x8c = SW power cap | HW slowdown | HW power brake, as seen on real hardware.
        watcher._read_power_brake_samples.return_value = self._brake_samples({0: 0x8C})

        result = watcher._evaluate_gpu_power_brake(MagicMock(), dcgm_group_mock, [0])

        assert result is not None
        assert result.status == dcgm.types.HealthStatus.FAIL
        assert result.entity_failures[0][0].code == "GPU_HW_POWER_BRAKE_VIOLATION"

    def test_evaluate_gpu_power_brake_ignores_sw_power_cap(self) -> None:
        """SW power cap alone is normal capping under load and must not fail."""
        watcher = self._make_power_brake_watcher()
        dcgm_group_mock = MagicMock()
        watcher._read_power_brake_samples.return_value = self._brake_samples({0: 0x04})

        result = watcher._evaluate_gpu_power_brake(MagicMock(), dcgm_group_mock, [0])

        assert result is not None
        assert result.status == dcgm.types.HealthStatus.PASS
        assert result.entity_failures == {}

    def test_evaluate_gpu_power_brake_requires_consecutive_polls(self) -> None:
        """With a threshold of 3, only the third consecutive assertion fails."""
        watcher = self._make_power_brake_watcher(min_consecutive_polls=3)
        dcgm_group_mock = MagicMock()
        watcher._read_power_brake_samples.return_value = self._brake_samples({0: dcgm.HW_POWER_BRAKE_REASON_BIT})

        first = watcher._evaluate_gpu_power_brake(MagicMock(), dcgm_group_mock, [0])
        second = watcher._evaluate_gpu_power_brake(MagicMock(), dcgm_group_mock, [0])
        third = watcher._evaluate_gpu_power_brake(MagicMock(), dcgm_group_mock, [0])

        # Polls still counting evaluate nothing, so no healthy result is published.
        assert first is None
        assert second is None
        assert third.status == dcgm.types.HealthStatus.FAIL
        assert third.entity_failures[0][0].code == "GPU_HW_POWER_BRAKE_VIOLATION"

    def test_evaluate_gpu_power_brake_streak_resets_when_cleared(self) -> None:
        """A clear resets the streak, so a transient never accumulates to a failure."""
        watcher = self._make_power_brake_watcher(min_consecutive_polls=2)
        dcgm_group_mock = MagicMock()

        watcher._read_power_brake_samples.return_value = self._brake_samples({0: dcgm.HW_POWER_BRAKE_REASON_BIT})
        assert watcher._evaluate_gpu_power_brake(MagicMock(), dcgm_group_mock, [0]) is None

        watcher._read_power_brake_samples.return_value = self._brake_samples({0: 0x00})
        assert (
            watcher._evaluate_gpu_power_brake(MagicMock(), dcgm_group_mock, [0]).status == dcgm.types.HealthStatus.PASS
        )
        assert watcher._power_brake_streaks == {}

        watcher._read_power_brake_samples.return_value = self._brake_samples({0: dcgm.HW_POWER_BRAKE_REASON_BIT})
        assert watcher._evaluate_gpu_power_brake(MagicMock(), dcgm_group_mock, [0]) is None
        assert watcher._power_brake_streaks == {0: 1}

    def test_evaluate_gpu_power_brake_mixed_gpus(self) -> None:
        """Only the braked GPU is failed; the other is left clean."""
        watcher = self._make_power_brake_watcher()
        dcgm_group_mock = MagicMock()
        watcher._read_power_brake_samples.return_value = self._brake_samples(
            {0: 0x01, 1: dcgm.HW_POWER_BRAKE_REASON_BIT}
        )

        result = watcher._evaluate_gpu_power_brake(MagicMock(), dcgm_group_mock, [0, 1])

        assert result.status == dcgm.types.HealthStatus.FAIL
        assert set(result.entity_failures) == {1}

    def test_evaluate_gpu_power_brake_returns_none_without_samples(self) -> None:
        """A DCGM data gap must neither raise nor clear a finding."""
        watcher = self._make_power_brake_watcher()
        dcgm_group_mock = MagicMock()
        watcher._read_power_brake_samples.return_value = {}

        assert watcher._evaluate_gpu_power_brake(MagicMock(), dcgm_group_mock, [0]) is None

    def test_evaluate_gpu_power_brake_ignores_blank_sentinel(self) -> None:
        """DCGM blank sentinels have bit 0x80 set in their low byte, so an
        unchecked blank would be indistinguishable from an asserted brake."""
        watcher = self._make_power_brake_watcher()
        dcgm_group_mock = MagicMock()
        watcher._read_power_brake_samples.return_value = self._brake_samples({0: dcgmvalue.DCGM_INT64_BLANK})

        # Nothing was evaluated, so the watch is not published at all.
        assert watcher._evaluate_gpu_power_brake(MagicMock(), dcgm_group_mock, [0]) is None

    @pytest.mark.parametrize(
        "sample",
        [
            dcgm.ThermalMarginSample(1, -3, ord("i"), 0),
            dcgm.ThermalMarginSample(1, 0, ord("d"), 0),
            dcgm.ThermalMarginSample(1, 0, ord("i"), 0, history_size=dcgm.THERMAL_HISTORY_SAMPLE_LIMIT + 1),
        ],
    )
    def test_evaluate_gpu_power_brake_skips_invalid_history_sample(self, sample) -> None:
        watcher = self._make_power_brake_watcher()
        watcher._read_power_brake_samples.return_value = {0: sample}

        assert watcher._evaluate_gpu_power_brake(MagicMock(), MagicMock(), [0]) is None

    def test_evaluate_gpu_power_brake_blank_does_not_accumulate_streak(self) -> None:
        """Repeated blanks must not accumulate to a failure, and must not clear
        a streak built from real assertions either."""
        watcher = self._make_power_brake_watcher(min_consecutive_polls=2)
        dcgm_group_mock = MagicMock()

        watcher._read_power_brake_samples.return_value = self._brake_samples({0: dcgm.HW_POWER_BRAKE_REASON_BIT})
        assert watcher._evaluate_gpu_power_brake(MagicMock(), dcgm_group_mock, [0]) is None
        assert watcher._power_brake_streaks == {0: 1}

        # A blank in the middle is skipped: the streak survives rather than
        # being cleared or advanced.
        watcher._read_power_brake_samples.return_value = self._brake_samples({0: dcgmvalue.DCGM_INT64_BLANK})
        assert watcher._evaluate_gpu_power_brake(MagicMock(), dcgm_group_mock, [0]) is None
        assert watcher._power_brake_streaks == {0: 1}

        watcher._read_power_brake_samples.return_value = self._brake_samples({0: dcgm.HW_POWER_BRAKE_REASON_BIT})
        assert (
            watcher._evaluate_gpu_power_brake(MagicMock(), dcgm_group_mock, [0]).status == dcgm.types.HealthStatus.FAIL
        )

    def test_get_available_health_watches(self):
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555", poll_interval_seconds=10, dcgm_k8s_service_enabled=False
            ),
            callbacks=[],
        )
        health_watches = watcher._get_available_health_watches()
        assert len(health_watches) == 13

    def test_get_available_error_codes(self):
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555", poll_interval_seconds=10, dcgm_k8s_service_enabled=False
            ),
            callbacks=[],
        )
        error_codes = watcher._get_available_error_codes()
        assert len(error_codes) == 116

    def test_get_available_fields(self):
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555", poll_interval_seconds=10, dcgm_k8s_service_enabled=False
            ),
            callbacks=[],
        )
        dcgm_fields = watcher._get_available_fields()
        assert len(dcgm_fields) == 320

    def test_get_health_status_dict(self):
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555", poll_interval_seconds=10, dcgm_k8s_service_enabled=False
            ),
            callbacks=[],
        )
        health_status_dict = watcher._get_health_status_dict()
        assert len(health_status_dict) == 13
        for _, val in health_status_dict.items():
            assert val.status == dcgm.types.HealthStatus.PASS
            assert val.entity_failures == {}

    @pytest.mark.parametrize(
        "threshold,sample",
        [
            (None, dcgm.ThermalMarginSample(1, 0, ord("i"), 43)),
            (-2, None),
            (-2, dcgm.ThermalMarginSample(1, -3, ord("i"), -3)),
            (-2, dcgm.ThermalMarginSample(1, 0, ord("i"), dcgmvalue.DCGM_INT64_BLANK)),
            (-2, dcgm.ThermalMarginSample(1, 0, ord("d"), -3)),
            (-2, dcgm.ThermalMarginSample(1, 0, ord("i"), -3, dcgm.THERMAL_HISTORY_SAMPLE_LIMIT + 1)),
        ],
        ids=["no-threshold", "no-sample", "field-status", "blank", "field-type", "history-overflow"],
    )
    def test_evaluate_gpu_thermal_margin_skips_unavailable_data(self, threshold, sample):
        """Missing metadata or invalid samples must not publish a healthy result."""
        metadata_reader = MagicMock()
        metadata_reader.get_slowdown_tlimit_c.return_value = threshold
        watcher = self._make_thermal_margin_watcher(metadata_reader)
        dcgm_group_mock = MagicMock()
        watcher._read_thermal_margin_samples.return_value = {} if sample is None else {0: sample}

        assert watcher._evaluate_gpu_thermal_margin(MagicMock(), dcgm_group_mock, [0]) is None

    def test_evaluate_gpu_thermal_margin_lifecycle(self, tmp_path):
        """Covers: PASS → FAIL → PASS lifecycle.

        Uses realistic negative offset values matching actual field semantics:
        - slowdown_tlimit_c=-2 is a signed negative offset (HW slowdown kicks in at T.Max - 2°C)
        - margin=-1 means GPU is 1°C below T.Max (near but not at slowdown)
        - violation occurs when margin < slowdown_tlimit_c (i.e., -1 < -2 is False, but -3 < -2 is True)
        """
        field_id = dcgm.DCGM_FIELDS_MONITORING["gputemplimitmonitoringenabled"].field_id
        violation_code = dcgm.DCGM_FIELDS_MONITORING["gputemplimitmonitoringenabled"].violation_code

        metadata_path = tmp_path / "gpu_metadata.json"
        metadata_path.write_text(
            json.dumps(
                {
                    "version": "1.0",
                    "gpus": [
                        {"gpu_id": 0, "uuid": "GPU-0", "pci_address": "0000:01:00.0", "slowdown_tlimit_c": -2},
                    ],
                }
            )
        )
        reader = MetadataReader(str(metadata_path))
        watcher = self._make_thermal_margin_watcher(reader)
        dcgm_group_mock = MagicMock()

        # Phase 1: Healthy (margin=-1 > threshold=-2) → PASS
        watcher._read_thermal_margin_samples.return_value = self._thermal_read_result({0: -1})
        healthy = watcher._evaluate_gpu_thermal_margin(MagicMock(), dcgm_group_mock, [0])
        assert healthy.status == dcgm.types.HealthStatus.PASS
        assert healthy.entity_failures == {}

        # Phase 2: Violation (margin=-3 < threshold=-2) → FAIL
        watcher._read_thermal_margin_samples.return_value = self._thermal_read_result({0: -3})
        triggered = watcher._evaluate_gpu_thermal_margin(MagicMock(), dcgm_group_mock, [0])
        assert triggered.status == dcgm.types.HealthStatus.FAIL
        assert triggered.entity_failures[0][0].code == violation_code

        # Phase 3: Adjust threshold to clear violation → PASS
        reader._metadata["gpus"][0]["slowdown_tlimit_c"] = -4
        cleared = watcher._evaluate_gpu_thermal_margin(MagicMock(), dcgm_group_mock, [0])
        assert cleared.status == dcgm.types.HealthStatus.PASS
        assert cleared.entity_failures == {}

    def _thermal_threshold_reader(self, threshold: int = -2) -> MagicMock:
        reader = MagicMock()
        reader.get_slowdown_tlimit_c.return_value = threshold
        return reader

    def test_evaluate_gpu_thermal_margin_requires_consecutive_polls(self):
        """With a threshold of 3, only the third consecutive sample below the limit fails."""
        watcher = self._make_thermal_margin_watcher(self._thermal_threshold_reader(), min_consecutive_polls=3)
        dcgm_group_mock = MagicMock()
        watcher._read_thermal_margin_samples.return_value = self._thermal_read_result({0: -3})

        first = watcher._evaluate_gpu_thermal_margin(MagicMock(), dcgm_group_mock, [0])
        second = watcher._evaluate_gpu_thermal_margin(MagicMock(), dcgm_group_mock, [0])
        third = watcher._evaluate_gpu_thermal_margin(MagicMock(), dcgm_group_mock, [0])

        # Polls still counting evaluate nothing, so no healthy result is published.
        assert first is None
        assert second is None
        assert third.status == dcgm.types.HealthStatus.FAIL
        assert third.evaluated_gpu_ids == {0}
        (failure,) = third.entity_failures[0]
        assert failure.code == "GPU_TEMP_HW_SLOWDOWN_VIOLATION"
        assert failure.message == "GPU 0 thermal margin -3°C below HW slowdown T.Limit (slowdown=-2°C)"

    def test_evaluate_gpu_thermal_margin_streak_resets_when_cleared(self):
        """A sample at or above the limit resets the streak, so isolated spikes never accumulate to a failure."""
        watcher = self._make_thermal_margin_watcher(self._thermal_threshold_reader(), min_consecutive_polls=2)
        dcgm_group_mock = MagicMock()

        for margin, expected in ((-3, None), (-2, dcgm.types.HealthStatus.PASS), (-3, None)):
            watcher._read_thermal_margin_samples.return_value = self._thermal_read_result({0: margin})
            result = watcher._evaluate_gpu_thermal_margin(MagicMock(), dcgm_group_mock, [0])
            assert (result and result.status) == expected
        assert watcher._thermal_margin_streaks == {0: 1}

        result = watcher._evaluate_gpu_thermal_margin(MagicMock(), dcgm_group_mock, [0])
        assert result.status == dcgm.types.HealthStatus.FAIL

        watcher._read_thermal_margin_samples.return_value = self._thermal_read_result({0: 10})
        recovered = watcher._evaluate_gpu_thermal_margin(MagicMock(), dcgm_group_mock, [0])
        assert recovered.status == dcgm.types.HealthStatus.PASS
        assert watcher._thermal_margin_streaks == {}

    def test_evaluate_gpu_thermal_margin_unusable_sample_keeps_streak(self):
        """A blank sample is skipped without resetting or advancing the streak."""
        watcher = self._make_thermal_margin_watcher(self._thermal_threshold_reader(), min_consecutive_polls=2)
        dcgm_group_mock = MagicMock()

        watcher._read_thermal_margin_samples.return_value = self._thermal_read_result({0: -3})
        assert watcher._evaluate_gpu_thermal_margin(MagicMock(), dcgm_group_mock, [0]) is None

        watcher._read_thermal_margin_samples.return_value = self._thermal_read_result({0: dcgmvalue.DCGM_INT64_BLANK})
        assert watcher._evaluate_gpu_thermal_margin(MagicMock(), dcgm_group_mock, [0]) is None
        assert watcher._thermal_margin_streaks == {0: 1}

        watcher._read_thermal_margin_samples.return_value = self._thermal_read_result({0: -3})
        assert watcher._evaluate_gpu_thermal_margin(MagicMock(), dcgm_group_mock, [0]).status == (
            dcgm.types.HealthStatus.FAIL
        )

    def test_evaluate_gpu_thermal_margin_streaks_are_per_gpu(self):
        """One GPU's streak neither advances nor resets another's."""
        watcher = self._make_thermal_margin_watcher(self._thermal_threshold_reader(), min_consecutive_polls=2)
        dcgm_group_mock = MagicMock()

        watcher._read_thermal_margin_samples.return_value = self._thermal_read_result({0: -3, 1: 5})
        watcher._evaluate_gpu_thermal_margin(MagicMock(), dcgm_group_mock, [0, 1])
        watcher._read_thermal_margin_samples.return_value = self._thermal_read_result({0: -3, 1: -3})
        result = watcher._evaluate_gpu_thermal_margin(MagicMock(), dcgm_group_mock, [0, 1])

        assert result.status == dcgm.types.HealthStatus.FAIL
        assert set(result.entity_failures) == {0}
        # GPU 1 is still counting, so it is left out rather than reported healthy.
        assert result.evaluated_gpu_ids == {0}
        assert watcher._thermal_margin_streaks == {0: 2, 1: 1}

    def test_evaluate_gpu_thermal_margin_mixed_gpus(self, tmp_path):
        """Test mixed scenario: GPU 0 passes, GPU 1 fails."""
        violation_code = dcgm.DCGM_FIELDS_MONITORING["gputemplimitmonitoringenabled"].violation_code

        metadata_path = tmp_path / "gpu_metadata.json"
        metadata_path.write_text(
            json.dumps(
                {
                    "version": "1.0",
                    "gpus": [
                        {"gpu_id": 0, "uuid": "GPU-0", "pci_address": "0000:01:00.0", "slowdown_tlimit_c": -2},
                        {"gpu_id": 1, "uuid": "GPU-1", "pci_address": "0000:02:00.0", "slowdown_tlimit_c": -2},
                    ],
                }
            )
        )
        reader = MetadataReader(str(metadata_path))
        watcher = self._make_thermal_margin_watcher(reader)
        dcgm_group_mock = MagicMock()

        # GPU 0: margin=-1 (healthy), GPU 1: margin=-3 (violation)
        watcher._read_thermal_margin_samples.return_value = self._thermal_read_result({0: -1, 1: -3})
        result = watcher._evaluate_gpu_thermal_margin(MagicMock(), dcgm_group_mock, [0, 1])

        assert result.status == dcgm.types.HealthStatus.FAIL
        assert 0 not in result.entity_failures  # GPU 0 passed
        assert 1 in result.entity_failures  # GPU 1 failed
        assert result.entity_failures[1][0].code == violation_code

    def test_reads_public_history_and_copies_only_newest_gpu_sample(self, monkeypatch, field_history_watcher):
        latest = self._raw_field_sample(-3)
        reader = self._install_history_reader(
            monkeypatch,
            [
                (dcgm.dcgm_fields.DCGM_FE_GPU, 0, [self._raw_field_sample(7, 999_000_000), latest]),
                (
                    dcgm.dcgm_fields.DCGM_FE_GPU,
                    0,
                    [self._raw_field_sample(9, 998_000_000), self._raw_field_sample(42, field_id=112)],
                ),
                (dcgm.dcgm_fields.DCGM_FE_SWITCH, 0, [self._raw_field_sample(100)]),
                (dcgm.dcgm_fields.DCGM_FE_GPU, 1, [self._raw_field_sample(status=-3)]),
                (dcgm.dcgm_fields.DCGM_FE_GPU, 2, [self._raw_field_sample(value=dcgmvalue.DCGM_INT64_BLANK)]),
                (dcgm.dcgm_fields.DCGM_FE_GPU, 3, [self._raw_field_sample(field_type=ord("d"))]),
            ],
        )
        group = MagicMock()
        group.GetId.return_value = 789

        samples = field_history_watcher._read_thermal_margin_samples(SimpleNamespace(handle=123), group)

        assert samples == {
            0: dcgm.ThermalMarginSample(1_000_000_000, 0, ord("i"), -3, history_size=3),
            1: dcgm.ThermalMarginSample(1_000_000_000, -3, ord("i"), -3),
            2: dcgm.ThermalMarginSample(1_000_000_000, 0, ord("i"), dcgmvalue.DCGM_INT64_BLANK),
            3: dcgm.ThermalMarginSample(1_000_000_000, 0, ord("d"), -3),
        }
        assert reader.call_args.args[:4] == (123, 789, 456, 0)
        latest.value.i64 = 100
        assert samples[0].value == -3

    def test_power_brake_and_thermal_margin_keep_independent_history_cursors(self, monkeypatch, field_history_watcher):
        thermal_field_id = dcgm.DCGM_FIELDS_MONITORING["gputemplimitmonitoringenabled"].field_id
        power_field_id = dcgm.DCGM_FIELDS_MONITORING["gpupowerbrakemonitoringenabled"].field_id
        calls = []
        responses = [(thermal_field_id, 101), (power_field_id, 202), (thermal_field_id, 303), (power_field_id, 404)]

        def read(handle, group, field_group, since, callback, user_data):
            calls.append(since)
            field_id, next_timestamp = responses[len(calls) - 1]
            callback(dcgm.dcgm_fields.DCGM_FE_GPU, 0, [self._raw_field_sample(-3, field_id=field_id)], 1, user_data)
            return next_timestamp

        monkeypatch.setattr(dcgm.dcgm_agent, "dcgmGetValuesSince_v2", read, raising=False)
        monkeypatch.setattr(
            dcgm.dcgm_agent, "dcgmFieldValueEntityEnumeration_f", lambda callback: callback, raising=False
        )
        group = MagicMock()
        group.GetId.return_value = 789
        handle = SimpleNamespace(handle=123)

        field_history_watcher._read_thermal_margin_samples(handle, group)
        field_history_watcher._read_power_brake_samples(handle, group)
        field_history_watcher._read_thermal_margin_samples(handle, group)
        field_history_watcher._read_power_brake_samples(handle, group)

        assert calls == [0, 0, 101, 202]

    def test_excessive_shared_history_skips_only_affected_gpu_then_resumes(self, monkeypatch, field_history_watcher):
        batches = [
            (dcgm.dcgm_fields.DCGM_FE_GPU, 0, [self._raw_field_sample(5)] * (dcgm.THERMAL_HISTORY_SAMPLE_LIMIT + 1)),
            (dcgm.dcgm_fields.DCGM_FE_GPU, 1, [self._raw_field_sample(-3)]),
        ]
        reader = self._install_history_reader(monkeypatch, batches)
        result = field_history_watcher._evaluate_gpu_thermal_margin(SimpleNamespace(handle=123), MagicMock(), [0, 1])
        assert result.evaluated_gpu_ids == {1}
        assert set(result.entity_failures) == {1}
        assert field_history_watcher._thermal_since_timestamp == 1_000_000_001

        batches[:] = [(dcgm.dcgm_fields.DCGM_FE_GPU, 0, [self._raw_field_sample(-3, timestamp=1_010_000_000)])]
        reader = self._install_history_reader(monkeypatch, batches, next_timestamp=1_010_000_001)
        result = field_history_watcher._evaluate_gpu_thermal_margin(SimpleNamespace(handle=123), MagicMock(), [0, 1])
        assert reader.call_args.args[3] == 1_000_000_001
        assert result.evaluated_gpu_ids == {0}
        assert set(result.entity_failures) == {0}

    def test_api_failure_discards_partial_read_and_preserves_cursor(self, monkeypatch, field_history_watcher):
        field_history_watcher._thermal_since_timestamp = 900_000_001
        reader = self._install_history_reader(monkeypatch, [])

        def fail(handle, group, field_group, since, callback, user_data):
            callback(dcgm.dcgm_fields.DCGM_FE_GPU, 0, [self._raw_field_sample(10)], 1, user_data)
            raise dcgm.dcgm_structs.DCGMError_Timeout("hostengine timeout")

        reader.side_effect = fail
        assert field_history_watcher._evaluate_gpu_thermal_margin(SimpleNamespace(handle=123), MagicMock(), [0]) is None
        assert field_history_watcher._thermal_since_timestamp == 900_000_001

    @patch("pydcgm.DcgmGroup.__new__")
    def test_dcgm_create_group(self, mock_dcgm_group):
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555", poll_interval_seconds=10, dcgm_k8s_service_enabled=False
            ),
            callbacks=[],
        )
        dcgm_handle_mock = MagicMock()
        dcgm_system_mock = MagicMock()
        dcgm_group_mock = MagicMock()
        mock_dcgm_group.return_value = dcgm_group_mock
        supported_gpus = [0, 1, 2, 3, 4, 5, 6, 7]
        supported_switches = [10, 11, 12, 13, 14]

        def GetEntityGroupEntities_mock(entityGroupId, onlySupported):
            if entityGroupId == dcgm_fields.DCGM_FE_GPU:
                return supported_gpus
            elif entityGroupId == dcgm_fields.DCGM_FE_SWITCH:
                return supported_switches
            else:
                raise ValueError("unknown entityGroupId")

        dcgm_system_mock.discovery.GetEntityGroupEntities = MagicMock(side_effect=GetEntityGroupEntities_mock)
        dcgm_handle_mock.GetSystem.return_value = dcgm_system_mock

        dcgm_group, switch_ids = watcher._create_dcgm_group_with_all_entities(dcgm_handle_mock)
        for gpu in supported_gpus:
            dcgm_group.AddEntity.assert_any_call(dcgm_fields.DCGM_FE_GPU, gpu)
        for switch in supported_switches:
            dcgm_group.AddEntity.assert_any_call(dcgm_fields.DCGM_FE_SWITCH, switch)
        assert switch_ids == supported_switches

    def test_perform_health_check_all_watch_pass(self):
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555", poll_interval_seconds=10, dcgm_k8s_service_enabled=False
            ),
            callbacks=[],
        )
        dcgm_group_mock = MagicMock()
        mock_response = dcgm_structs.c_dcgmHealthResponse_v4
        mock_response.version = dcgm_structs.dcgmHealthResponse_version4
        mock_response.overallHealth = dcgm_structs.DCGM_DIAG_RESULT_PASS
        mock_response.incidentCount = 0
        mock_response.incidents = dcgm_structs.c_dcgmIncidentInfo_t * dcgm_structs.DCGM_HEALTH_WATCH_MAX_INCIDENTS
        dcgm_group_mock.health.Check.return_value = mock_response()

        response, connectivity_success = watcher._perform_health_check(dcgm_group_mock)
        expected_response = watcher._get_health_status_dict()
        assert response == expected_response
        assert connectivity_success == True

    def test_perform_health_check_marks_capacity_response_incomplete(self):
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555", poll_interval_seconds=10, dcgm_k8s_service_enabled=False
            ),
            callbacks=[],
        )
        dcgm_group_mock = MagicMock()
        mock_response = dcgm_structs.c_dcgmHealthResponse_v4
        mock_response.version = dcgm_structs.dcgmHealthResponse_version4
        mock_response.overallHealth = dcgm_structs.DCGM_HEALTH_RESULT_WARN
        capacity = dcgm_structs.DCGM_HEALTH_WATCH_MAX_INCIDENTS
        mock_response.incidentCount = capacity
        mock_response.incidents = (dcgm_structs.c_dcgmIncidentInfo_t * capacity)()
        dcgm_group_mock.health.Check.return_value = mock_response()

        response, connectivity_success = watcher._perform_health_check(dcgm_group_mock)

        assert connectivity_success is True
        assert all(not details.is_complete for details in response.values())

    def test_perform_health_check_uses_v2_incident_capacity_when_available(self, monkeypatch):
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555", poll_interval_seconds=10, dcgm_k8s_service_enabled=False
            ),
            callbacks=[],
        )
        dcgm_group_mock = MagicMock()
        mock_response = dcgm_structs.c_dcgmHealthResponse_v4
        mock_response.version = dcgm_structs.dcgmHealthResponse_version4
        mock_response.incidentCount = 1
        mock_response.incidents = (dcgm_structs.c_dcgmIncidentInfo_t * dcgm_structs.DCGM_HEALTH_WATCH_MAX_INCIDENTS)()
        monkeypatch.setattr(dcgm_structs, "DCGM_HEALTH_WATCH_MAX_INCIDENTS_V2", 1, raising=False)
        dcgm_group_mock.health.Check.return_value = mock_response()

        response, connectivity_success = watcher._perform_health_check(dcgm_group_mock)

        assert connectivity_success is True
        assert all(not details.is_complete for details in response.values())

    def test_incomplete_response_preserves_absent_incident_debounce_streak(self) -> None:
        """A truncated response cannot prove an incident stopped occurring."""
        watcher = self._make_debounce_watcher({"DCGM_FR_NVLINK_DOWN": 2})
        dcgm_group_mock = MagicMock()
        down = [self._get_nvlink_incident(dcgm_fields.DCGM_FE_GPU, 1, 16)]

        self._poll(watcher, dcgm_group_mock, down)
        self._poll(watcher, dcgm_group_mock, down)
        assert watcher._incident_streaks == {("DCGM_FR_NVLINK_DOWN", 1): 2}

        truncated = dcgm_structs.c_dcgmHealthResponse_v4()
        truncated.version = dcgm_structs.dcgmHealthResponse_version4
        truncated.incidentCount = dcgm_structs.DCGM_HEALTH_WATCH_MAX_INCIDENTS
        truncated.incidents = (dcgm_structs.c_dcgmIncidentInfo_t * dcgm_structs.DCGM_HEALTH_WATCH_MAX_INCIDENTS)()
        dcgm_group_mock.health.Check.return_value = truncated
        watcher._perform_health_check(dcgm_group_mock)

        actual_fault = self._poll(watcher, dcgm_group_mock, down)
        assert actual_fault["DCGM_HEALTH_WATCH_NVLINK"].entity_failures[1][0].code == "DCGM_FR_NVLINK_DOWN"

    def test_health_callback_executor_preserves_poll_order_and_does_not_block_direct_callbacks(self):
        first_started = Event()
        release_first = Event()
        observed: list[str] = []

        class OrderedProcessor(FakeEventProcessorInTest):
            def health_event_occurred(self, health_details, gpu_ids, switch_ids=None, gpu_identities=None):
                name = health_details["name"]
                if name == "first":
                    first_started.set()
                    assert release_first.wait(1)
                observed.append(name)

            def dcgm_connectivity_failed(self):
                observed.append("connectivity")
                return True

        processor = OrderedProcessor()
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555", poll_interval_seconds=10, dcgm_k8s_service_enabled=False
            ),
            callbacks=[processor],
        )
        try:
            watcher._fire_callback_funcs("health_event_occurred", [{"name": "first"}, []])
            assert first_started.wait(1)
            watcher._fire_callback_funcs("health_event_occurred", [{"name": "second"}, []])

            assert watcher._invoke_callback_funcs_sync("dcgm_connectivity_failed", [])
            assert observed == ["connectivity"]

            release_first.set()
            watcher._callback_thread_pool.shutdown(wait=True)
            assert observed == ["connectivity", "first", "second"]
        finally:
            release_first.set()

    def test_perform_health_check_one_watch_fail_single_entity_failure(self):
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555", poll_interval_seconds=10, dcgm_k8s_service_enabled=False
            ),
            callbacks=[],
        )
        dcgm_group_mock = MagicMock()
        mock_response = dcgm_structs.c_dcgmHealthResponse_v4
        mock_response.version = dcgm_structs.dcgmHealthResponse_version4
        mock_response.overallHealth = dcgm_structs.DCGM_HEALTH_RESULT_WARN
        mock_response.incidentCount = 1
        mock_response.incidents = (dcgm_structs.c_dcgmIncidentInfo_t * dcgm_structs.DCGM_HEALTH_WATCH_MAX_INCIDENTS)()
        mock_response.incidents[0] = self._get_pcie_incident(dcgm_fields.DCGM_FE_GPU, 1)
        dcgm_group_mock.health.Check.return_value = mock_response()

        response, connectivity_success = watcher._perform_health_check(dcgm_group_mock)
        expected_response = watcher._get_health_status_dict()
        expected_response["DCGM_HEALTH_WATCH_PCIE"] = dcgm.types.HealthDetails(
            status=dcgm.types.HealthStatus.WARN,
            entity_failures={
                1: [
                    dcgm.types.ErrorDetails(
                        code="DCGM_FR_PCI_REPLAY_RATE",
                        message="Detected more than 8 PCIe replays per minute for GPU 1 : 99999 Reconnect PCIe card. Run system side PCIE diagnostic utilities to verify hops off the GPU board. If issue is on the board, run the field diagnostic.",
                    )
                ]
            },
        )
        assert response == expected_response
        assert connectivity_success == True

    def test_perform_health_check_one_watch_fail_multiple_entity_failure(self):
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555", poll_interval_seconds=10, dcgm_k8s_service_enabled=False
            ),
            callbacks=[],
        )
        dcgm_group_mock = MagicMock()
        mock_response = dcgm_structs.c_dcgmHealthResponse_v4
        mock_response.version = dcgm_structs.dcgmHealthResponse_version4
        mock_response.overallHealth = dcgm_structs.DCGM_HEALTH_RESULT_WARN
        mock_response.incidentCount = 2
        mock_response.incidents = (dcgm_structs.c_dcgmIncidentInfo_t * dcgm_structs.DCGM_HEALTH_WATCH_MAX_INCIDENTS)()
        mock_response.incidents[0] = self._get_pcie_incident(dcgm_fields.DCGM_FE_GPU, 1)
        mock_response.incidents[1] = self._get_pcie_incident(dcgm_fields.DCGM_FE_GPU, 2)
        dcgm_group_mock.health.Check.return_value = mock_response()

        response, connectivity_success = watcher._perform_health_check(dcgm_group_mock)
        expected_response = watcher._get_health_status_dict()
        expected_response["DCGM_HEALTH_WATCH_PCIE"] = dcgm.types.HealthDetails(
            status=dcgm.types.HealthStatus.WARN,
            entity_failures={
                1: [
                    dcgm.types.ErrorDetails(
                        code="DCGM_FR_PCI_REPLAY_RATE",
                        message="Detected more than 8 PCIe replays per minute for GPU 1 : 99999 Reconnect PCIe card. Run system side PCIE diagnostic utilities to verify hops off the GPU board. If issue is on the board, run the field diagnostic.",
                    )
                ],
                2: [
                    dcgm.types.ErrorDetails(
                        code="DCGM_FR_PCI_REPLAY_RATE",
                        message="Detected more than 8 PCIe replays per minute for GPU 1 : 99999 Reconnect PCIe card. Run system side PCIE diagnostic utilities to verify hops off the GPU board. If issue is on the board, run the field diagnostic.",
                    )
                ],
            },
        )

        assert response == expected_response
        assert connectivity_success == True

    def test_perform_health_check_keeps_gpu_and_switch_with_same_id_separate(self) -> None:
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555", poll_interval_seconds=10, dcgm_k8s_service_enabled=False
            ),
            callbacks=[],
        )
        dcgm_group_mock = MagicMock()
        mock_response = dcgm_structs.c_dcgmHealthResponse_v4
        mock_response.version = dcgm_structs.dcgmHealthResponse_version4
        mock_response.overallHealth = dcgm_structs.DCGM_HEALTH_RESULT_WARN
        mock_response.incidentCount = 2
        mock_response.incidents = (dcgm_structs.c_dcgmIncidentInfo_t * dcgm_structs.DCGM_HEALTH_WATCH_MAX_INCIDENTS)()
        gpu_incident = self._get_pcie_incident(dcgm_fields.DCGM_FE_GPU, 0)
        gpu_incident.error.msg = "GPU 0 PCIe failure"
        switch_incident = self._get_pcie_incident(dcgm_fields.DCGM_FE_SWITCH, 0)
        switch_incident.error.msg = "NVSwitch 0 PCIe failure"
        mock_response.incidents[0] = gpu_incident
        mock_response.incidents[1] = switch_incident
        dcgm_group_mock.health.Check.return_value = mock_response()

        response, connectivity_success = watcher._perform_health_check(dcgm_group_mock)

        failures = response["DCGM_HEALTH_WATCH_PCIE"].entity_failures
        assert connectivity_success is True
        assert len(failures) == 2
        assert failures[0][0].message == "GPU 0 PCIe failure"
        assert failures[(dcgm_fields.DCGM_FE_SWITCH, 0)][0].message == "NVSwitch 0 PCIe failure"

    def _get_power_throttle_incident(self, group_id, entity_id):
        """Helper to create a DCGM_FR_CLOCK_THROTTLE_POWER incident for testing."""
        incident = dcgm_structs.c_dcgmIncidentInfo_t()
        incident.system = dcgm_structs.DCGM_HEALTH_WATCH_POWER
        incident.health = dcgm_structs.DCGM_HEALTH_RESULT_WARN
        incident.error = dcgm_structs.c_dcgmDiagErrorDetail_t()
        incident.error.msg = f"ErrorCode:DCGM_FR_CLOCK_THROTTLE_POWER GPU:{entity_id} Recommended Action=NONE;"
        incident.error.code = dcgm_errors.DCGM_FR_CLOCK_THROTTLE_POWER
        incident.entityInfo = dcgm_structs.c_dcgmGroupEntityPair_t()
        incident.entityInfo.entityGroupId = group_id
        incident.entityInfo.entityId = entity_id
        return incident

    def test_perform_health_check_reports_clock_throttle_power(self):
        """_perform_health_check never suppresses configured error codes; that
        suppression is applied later against the fully assembled health_status
        (see _suppress_configured_error_codes). Only NVLINK_DOWN false positives
        on non-NVLink GPUs are filtered per-incident during the check itself."""
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555", poll_interval_seconds=10, dcgm_k8s_service_enabled=False
            ),
            callbacks=[],
        )
        dcgm_group_mock = MagicMock()
        mock_response = dcgm_structs.c_dcgmHealthResponse_v4
        mock_response.version = dcgm_structs.dcgmHealthResponse_version4
        mock_response.overallHealth = dcgm_structs.DCGM_HEALTH_RESULT_WARN
        mock_response.incidentCount = 1
        mock_response.incidents = (dcgm_structs.c_dcgmIncidentInfo_t * dcgm_structs.DCGM_HEALTH_WATCH_MAX_INCIDENTS)()
        mock_response.incidents[0] = self._get_power_throttle_incident(dcgm_fields.DCGM_FE_GPU, 1)
        dcgm_group_mock.health.Check.return_value = mock_response()

        response, connectivity_success = watcher._perform_health_check(dcgm_group_mock)

        expected_response = watcher._get_health_status_dict()
        expected_response["DCGM_HEALTH_WATCH_POWER"] = dcgm.types.HealthDetails(
            status=dcgm.types.HealthStatus.WARN,
            entity_failures={
                1: [
                    dcgm.types.ErrorDetails(
                        code="DCGM_FR_CLOCK_THROTTLE_POWER",
                        message="ErrorCode:DCGM_FR_CLOCK_THROTTLE_POWER GPU:1 Recommended Action=NONE;",
                    )
                ]
            },
        )
        assert response == expected_response
        assert connectivity_success == True

    def test_suppress_configured_error_codes_noop_by_default(self):
        """With no suppressed_error_codes configured, health_status is left untouched."""
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555", poll_interval_seconds=10, dcgm_k8s_service_enabled=False
            ),
            callbacks=[],
        )
        health_status = watcher._get_health_status_dict()
        health_status["DCGM_HEALTH_WATCH_POWER"] = dcgm.types.HealthDetails(
            status=dcgm.types.HealthStatus.WARN,
            entity_failures={
                1: [
                    dcgm.types.ErrorDetails(
                        code="DCGM_FR_CLOCK_THROTTLE_POWER",
                        message="ErrorCode:DCGM_FR_CLOCK_THROTTLE_POWER GPU:1 Recommended Action=NONE;",
                    )
                ]
            },
        )
        expected = copy.deepcopy(health_status)

        watcher._suppress_configured_error_codes(health_status)

        assert health_status == expected

    def test_suppress_configured_error_codes_clears_matching_dcgm_watch(self):
        """A DCGM health-watch incident (e.g. GpuPowerWatch) matching a suppressed
        error code is dropped and the watch reverts to PASS."""
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555",
                poll_interval_seconds=10,
                dcgm_k8s_service_enabled=False,
                suppressed_error_codes=frozenset({"DCGM_FR_CLOCK_THROTTLE_POWER"}),
            ),
            callbacks=[],
        )
        health_status = watcher._get_health_status_dict()
        health_status["DCGM_HEALTH_WATCH_POWER"] = dcgm.types.HealthDetails(
            status=dcgm.types.HealthStatus.WARN,
            entity_failures={
                1: [
                    dcgm.types.ErrorDetails(
                        code="DCGM_FR_CLOCK_THROTTLE_POWER",
                        message="ErrorCode:DCGM_FR_CLOCK_THROTTLE_POWER GPU:1 Recommended Action=NONE;",
                    )
                ]
            },
        )

        watcher._suppress_configured_error_codes(health_status)

        expected_response = watcher._get_health_status_dict()
        assert health_status == expected_response

    def test_suppress_configured_error_codes_only_suppresses_matching_entities(self):
        """A genuine (non-suppressed) incident on another GPU/watch must still be reported."""
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555",
                poll_interval_seconds=10,
                dcgm_k8s_service_enabled=False,
                suppressed_error_codes=frozenset({"DCGM_FR_CLOCK_THROTTLE_POWER"}),
            ),
            callbacks=[],
        )
        health_status = watcher._get_health_status_dict()
        health_status["DCGM_HEALTH_WATCH_POWER"] = dcgm.types.HealthDetails(
            status=dcgm.types.HealthStatus.WARN,
            entity_failures={
                1: [
                    dcgm.types.ErrorDetails(
                        code="DCGM_FR_CLOCK_THROTTLE_POWER",
                        message="ErrorCode:DCGM_FR_CLOCK_THROTTLE_POWER GPU:1 Recommended Action=NONE;",
                    )
                ]
            },
        )
        health_status["DCGM_HEALTH_WATCH_PCIE"] = dcgm.types.HealthDetails(
            status=dcgm.types.HealthStatus.WARN,
            entity_failures={
                2: [
                    dcgm.types.ErrorDetails(
                        code="DCGM_FR_PCI_REPLAY_RATE",
                        message="Detected more than 8 PCIe replays per minute for GPU 1.",
                    )
                ]
            },
        )

        watcher._suppress_configured_error_codes(health_status)

        expected_response = watcher._get_health_status_dict()
        expected_response["DCGM_HEALTH_WATCH_PCIE"] = dcgm.types.HealthDetails(
            status=dcgm.types.HealthStatus.WARN,
            entity_failures={
                2: [
                    dcgm.types.ErrorDetails(
                        code="DCGM_FR_PCI_REPLAY_RATE",
                        message="Detected more than 8 PCIe replays per minute for GPU 1.",
                    )
                ]
            },
        )
        assert health_status == expected_response

    def test_suppress_configured_error_codes_applies_to_custom_field_monitors(self):
        """Suppression is generalized: it also applies to non-DCGM-health-watch entries
        such as GpuThermalMarginWatch (custom field monitoring), not just native
        DCGM health check incidents."""
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555",
                poll_interval_seconds=10,
                dcgm_k8s_service_enabled=False,
                suppressed_error_codes=frozenset({"GPU_TEMP_HW_SLOWDOWN_VIOLATION"}),
            ),
            callbacks=[],
        )
        health_status = watcher._get_health_status_dict()
        health_status["DCGM_HEALTH_WATCH_THERMAL_MARGIN"] = dcgm.types.HealthDetails(
            status=dcgm.types.HealthStatus.WARN,
            entity_failures={
                0: [
                    dcgm.types.ErrorDetails(
                        code="GPU_TEMP_HW_SLOWDOWN_VIOLATION",
                        message="GPU 0 thermal margin below HW slowdown T.Limit",
                    )
                ]
            },
        )

        watcher._suppress_configured_error_codes(health_status)

        expected_response = watcher._get_health_status_dict()
        expected_response["DCGM_HEALTH_WATCH_THERMAL_MARGIN"] = dcgm.types.HealthDetails(
            status=dcgm.types.HealthStatus.PASS, entity_failures={}
        )
        assert health_status == expected_response

    def _get_nvlink_watch_incident(self, entity_id, error_code, error_msg):
        """Helper to create an arbitrary NVLINK-watch incident for testing."""
        incident = dcgm_structs.c_dcgmIncidentInfo_t()
        incident.system = dcgm_structs.DCGM_HEALTH_WATCH_NVLINK
        incident.health = dcgm_structs.DCGM_HEALTH_RESULT_FAIL
        incident.error = dcgm_structs.c_dcgmDiagErrorDetail_t()
        incident.error.msg = error_msg
        incident.error.code = error_code
        incident.entityInfo = dcgm_structs.c_dcgmGroupEntityPair_t()
        incident.entityInfo.entityGroupId = dcgm_fields.DCGM_FE_GPU
        incident.entityInfo.entityId = entity_id
        return incident

    def _make_suppressing_watcher(self, codes: set[str], **kwargs) -> dcgm.DCGMWatcher:
        return dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555",
                poll_interval_seconds=10,
                dcgm_k8s_service_enabled=False,
                suppressed_error_codes=frozenset(codes),
                **kwargs,
            ),
            callbacks=[],
        )

    def _poll_with_suppression(self, watcher: dcgm.DCGMWatcher, dcgm_group_mock: MagicMock, incidents: list) -> dict:
        health_status = self._poll(watcher, dcgm_group_mock, incidents)
        watcher._suppress_configured_error_codes(health_status)
        return health_status

    def test_suppressed_code_keeps_other_incidents_on_the_same_gpu(self) -> None:
        watcher = self._make_suppressing_watcher({"DCGM_FR_IMEX_UNHEALTHY"})

        health_status = self._poll_with_suppression(
            watcher,
            MagicMock(),
            [
                self._get_nvlink_watch_incident(0, dcgm_errors.DCGM_FR_IMEX_UNHEALTHY, "GPU 0 IMEX is not healthy"),
                self._get_nvlink_watch_incident(
                    0, dcgm_errors.DCGM_FR_FABRIC_PROBE_STATE, "GPU 0 fabric probe state is not complete"
                ),
            ],
        )

        details = health_status["DCGM_HEALTH_WATCH_NVLINK"]
        assert details.status == dcgm.types.HealthStatus.FAIL
        # The surviving incident keeps its own code — the code drives remediation —
        # and the suppressed incident's message is not merged into it.
        assert details.entity_failures == {
            0: [
                dcgm.types.ErrorDetails(
                    code="DCGM_FR_FABRIC_PROBE_STATE",
                    message="GPU 0 fabric probe state is not complete",
                )
            ]
        }

    def test_suppressed_code_alone_leaves_the_watch_passing(self) -> None:
        """A GPU whose only incident is suppressed still reports nothing, and the watch
        it was raised under stays PASS."""
        watcher = self._make_suppressing_watcher({"DCGM_FR_IMEX_UNHEALTHY"})

        health_status = self._poll_with_suppression(
            watcher,
            MagicMock(),
            [self._get_nvlink_watch_incident(0, dcgm_errors.DCGM_FR_IMEX_UNHEALTHY, "GPU 0 IMEX is not healthy")],
        )

        assert health_status["DCGM_HEALTH_WATCH_NVLINK"] == dcgm.types.HealthDetails(
            status=dcgm.types.HealthStatus.PASS, entity_failures={}
        )

    def test_suppressed_code_on_one_gpu_keeps_another_gpus_fault(self) -> None:
        """Suppression is scoped to the incident, so a genuine fault on a different GPU
        under the same watch is reported and degrades the watch."""
        watcher = self._make_suppressing_watcher({"DCGM_FR_IMEX_UNHEALTHY"})

        health_status = self._poll_with_suppression(
            watcher,
            MagicMock(),
            [
                self._get_nvlink_watch_incident(0, dcgm_errors.DCGM_FR_IMEX_UNHEALTHY, "GPU 0 IMEX is not healthy"),
                self._get_nvlink_incident(dcgm_fields.DCGM_FE_GPU, 1, 16),
            ],
        )

        details = health_status["DCGM_HEALTH_WATCH_NVLINK"]
        assert details.status == dcgm.types.HealthStatus.FAIL
        assert 0 not in details.entity_failures
        assert details.entity_failures[1][0].code == "DCGM_FR_NVLINK_DOWN"

    def test_suppressed_incidents_are_counted_per_incident(self) -> None:
        """Withheld incidents stay observable: the counter advances once per suppressed
        incident record, matching the metric's name and _is_nvlink_down_false_positive."""
        watcher = self._make_suppressing_watcher({"DCGM_FR_IMEX_UNHEALTHY"})
        counter = dcgm.metrics.dcgm_health_check_suppressed_incidents.labels("DCGM_FR_IMEX_UNHEALTHY")
        before = counter._value.get()

        self._poll_with_suppression(
            watcher,
            MagicMock(),
            [
                self._get_nvlink_watch_incident(0, dcgm_errors.DCGM_FR_IMEX_UNHEALTHY, "GPU 0 IMEX is not healthy"),
                self._get_nvlink_watch_incident(1, dcgm_errors.DCGM_FR_IMEX_UNHEALTHY, "GPU 1 IMEX is not healthy"),
            ],
        )

        assert counter._value.get() == before + 2

    def test_suppressed_code_does_not_build_a_debounce_streak(self) -> None:
        """A suppressed incident is not an observation, so it must not advance the
        streak of a code that is also debounced."""
        watcher = self._make_suppressing_watcher(
            {"DCGM_FR_NVLINK_DOWN"}, health_check_min_consecutive_polls={"DCGM_FR_NVLINK_DOWN": 2}
        )
        dcgm_group_mock = MagicMock()

        for _ in range(3):
            health_status = self._poll_with_suppression(
                watcher, dcgm_group_mock, [self._get_nvlink_incident(dcgm_fields.DCGM_FE_GPU, 1, 16)]
            )
            assert health_status["DCGM_HEALTH_WATCH_NVLINK"].entity_failures == {}

        assert watcher._incident_streaks == {}

    def _get_nvlink_incident(self, group_id, entity_id, link_id):
        """Helper to create NvLink down incident for testing."""
        incident = dcgm_structs.c_dcgmIncidentInfo_t()
        incident.system = dcgm_structs.DCGM_HEALTH_WATCH_NVLINK
        incident.health = dcgm_structs.DCGM_HEALTH_RESULT_FAIL
        incident.error = dcgm_structs.c_dcgmDiagErrorDetail_t()
        incident.error.msg = f"GPU {entity_id}'s NvLink link {link_id} is currently down Check DCGM and system logs for errors. Reset GPU. Restart DCGM. Rerun diagnostics."
        incident.error.code = dcgm_errors.DCGM_FR_NVLINK_DOWN
        incident.entityInfo = dcgm_structs.c_dcgmGroupEntityPair_t()
        incident.entityInfo.entityGroupId = group_id
        incident.entityInfo.entityId = entity_id
        return incident

    def _make_debounce_watcher(self, thresholds: dict[str, int]) -> dcgm.DCGMWatcher:
        return dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555",
                poll_interval_seconds=10,
                dcgm_k8s_service_enabled=False,
                health_check_min_consecutive_polls=thresholds,
            ),
            callbacks=[],
        )

    @staticmethod
    def _health_response(incidents: list) -> dcgm_structs.c_dcgmHealthResponse_v4:
        """Build a health check response carrying the given incidents."""
        response = dcgm_structs.c_dcgmHealthResponse_v4()
        response.version = dcgm_structs.dcgmHealthResponse_version4
        response.overallHealth = (
            dcgm_structs.DCGM_HEALTH_RESULT_FAIL if incidents else dcgm_structs.DCGM_DIAG_RESULT_PASS
        )
        response.incidentCount = len(incidents)
        # Allocated per response rather than on the class, so one test cannot leak
        # incidents into the next.
        response.incidents = (dcgm_structs.c_dcgmIncidentInfo_t * dcgm_structs.DCGM_HEALTH_WATCH_MAX_INCIDENTS)()
        for index, incident in enumerate(incidents):
            response.incidents[index] = incident
        return response

    def _poll(self, watcher: dcgm.DCGMWatcher, dcgm_group_mock: MagicMock, incidents: list) -> dict:
        dcgm_group_mock.health.Check.return_value = self._health_response(incidents)
        health_status, _ = watcher._perform_health_check(dcgm_group_mock)
        return health_status

    def test_incident_debounce_publishes_first_observation_by_default(self) -> None:
        """With no thresholds configured, an incident is published on the poll it appears."""
        watcher = self._make_debounce_watcher({})

        health_status = self._poll(watcher, MagicMock(), [self._get_nvlink_incident(dcgm_fields.DCGM_FE_GPU, 1, 16)])

        assert health_status["DCGM_HEALTH_WATCH_NVLINK"].entity_failures[1][0].code == "DCGM_FR_NVLINK_DOWN"
        # Unconfigured codes are never tracked, so the dict stays empty.
        assert watcher._incident_streaks == {}

    def test_incident_debounce_withholds_until_threshold_is_reached(self) -> None:
        """A threshold of 2 withholds the first observation and publishes the second."""
        watcher = self._make_debounce_watcher({"DCGM_FR_NVLINK_DOWN": 2})
        dcgm_group_mock = MagicMock()
        incidents = [self._get_nvlink_incident(dcgm_fields.DCGM_FE_GPU, 1, 16)]

        first = self._poll(watcher, dcgm_group_mock, incidents)
        assert first["DCGM_HEALTH_WATCH_NVLINK"] == dcgm.types.HealthDetails(
            status=dcgm.types.HealthStatus.PASS, entity_failures={}
        )

        second = self._poll(watcher, dcgm_group_mock, incidents)
        assert second["DCGM_HEALTH_WATCH_NVLINK"].status == dcgm.types.HealthStatus.FAIL
        assert second["DCGM_HEALTH_WATCH_NVLINK"].entity_failures[1][0].code == "DCGM_FR_NVLINK_DOWN"

    def test_incident_debounce_keeps_publishing_past_the_threshold(self) -> None:
        """A sustained fault keeps publishing once the threshold is met."""
        watcher = self._make_debounce_watcher({"DCGM_FR_NVLINK_DOWN": 2})
        dcgm_group_mock = MagicMock()
        incidents = [self._get_nvlink_incident(dcgm_fields.DCGM_FE_GPU, 1, 16)]

        self._poll(watcher, dcgm_group_mock, incidents)

        for _ in range(3):
            health_status = self._poll(watcher, dcgm_group_mock, incidents)
            assert health_status["DCGM_HEALTH_WATCH_NVLINK"].entity_failures[1][0].code == "DCGM_FR_NVLINK_DOWN"

    def test_incident_debounce_counts_one_streak_per_gpu_per_poll(self) -> None:
        """DCGM reports one incident per down link, so a GPU with several down links
        yields several records for the same code in a single poll. The streak must
        advance once per poll, or the threshold is reached within the first poll and
        the debounce is defeated."""
        watcher = self._make_debounce_watcher({"DCGM_FR_NVLINK_DOWN": 2})
        dcgm_group_mock = MagicMock()
        two_links_one_gpu = [
            self._get_nvlink_incident(dcgm_fields.DCGM_FE_GPU, 3, 16),
            self._get_nvlink_incident(dcgm_fields.DCGM_FE_GPU, 3, 17),
        ]

        first = self._poll(watcher, dcgm_group_mock, two_links_one_gpu)
        assert first["DCGM_HEALTH_WATCH_NVLINK"].entity_failures == {}
        assert watcher._incident_streaks == {("DCGM_FR_NVLINK_DOWN", 3): 1}

        # Both records are published together once the threshold is genuinely met.
        second = self._poll(watcher, dcgm_group_mock, two_links_one_gpu)
        failure = second["DCGM_HEALTH_WATCH_NVLINK"].entity_failures[3][0]
        assert failure.code == "DCGM_FR_NVLINK_DOWN"
        assert "link 16" in failure.message
        assert "link 17" in failure.message

    def test_incident_debounce_streak_resets_when_incident_is_absent(self) -> None:
        """A link down on alternate polls never reaches its threshold."""
        watcher = self._make_debounce_watcher({"DCGM_FR_NVLINK_DOWN": 2})
        dcgm_group_mock = MagicMock()
        down = [self._get_nvlink_incident(dcgm_fields.DCGM_FE_GPU, 1, 16)]

        for incidents in (down, [], down, [], down):
            health_status = self._poll(watcher, dcgm_group_mock, incidents)
            assert health_status["DCGM_HEALTH_WATCH_NVLINK"].entity_failures == {}

        assert watcher._incident_streaks == {("DCGM_FR_NVLINK_DOWN", 1): 1}

    def test_incident_debounce_is_tracked_per_gpu(self) -> None:
        """Reaching the threshold on one GPU does not publish another GPU's first observation."""
        watcher = self._make_debounce_watcher({"DCGM_FR_NVLINK_DOWN": 2})
        dcgm_group_mock = MagicMock()

        self._poll(watcher, dcgm_group_mock, [self._get_nvlink_incident(dcgm_fields.DCGM_FE_GPU, 1, 16)])
        health_status = self._poll(
            watcher,
            dcgm_group_mock,
            [
                self._get_nvlink_incident(dcgm_fields.DCGM_FE_GPU, 1, 16),
                self._get_nvlink_incident(dcgm_fields.DCGM_FE_GPU, 2, 16),
            ],
        )

        failures = health_status["DCGM_HEALTH_WATCH_NVLINK"].entity_failures
        assert 1 in failures
        assert 2 not in failures

    def test_incident_debounce_only_applies_to_configured_codes(self) -> None:
        """An unconfigured code in the same poll is published immediately."""
        watcher = self._make_debounce_watcher({"DCGM_FR_NVLINK_DOWN": 2})

        health_status = self._poll(
            watcher,
            MagicMock(),
            [
                self._get_nvlink_incident(dcgm_fields.DCGM_FE_GPU, 1, 16),
                self._get_pcie_incident(dcgm_fields.DCGM_FE_GPU, 1),
            ],
        )

        assert health_status["DCGM_HEALTH_WATCH_NVLINK"].entity_failures == {}
        assert health_status["DCGM_HEALTH_WATCH_PCIE"].entity_failures[1][0].code == "DCGM_FR_PCI_REPLAY_RATE"

    def test_incident_debounce_failed_poll_does_not_reset_the_streak(self) -> None:
        """A poll that observed nothing must not clear a streak, so a fault spanning a
        DCGM timeout still publishes on its next observation."""
        watcher = self._make_debounce_watcher({"DCGM_FR_NVLINK_DOWN": 2})
        dcgm_group_mock = MagicMock()
        incidents = [self._get_nvlink_incident(dcgm_fields.DCGM_FE_GPU, 1, 16)]

        self._poll(watcher, dcgm_group_mock, incidents)

        dcgm_group_mock.health.Check.side_effect = dcgm_structs.DCGMError_Timeout()
        _, connectivity_success = watcher._perform_health_check(dcgm_group_mock)
        assert connectivity_success is False
        assert watcher._incident_streaks == {("DCGM_FR_NVLINK_DOWN", 1): 1}

        dcgm_group_mock.health.Check.side_effect = None
        health_status = self._poll(watcher, dcgm_group_mock, incidents)
        assert health_status["DCGM_HEALTH_WATCH_NVLINK"].entity_failures[1][0].code == "DCGM_FR_NVLINK_DOWN"

    def test_incident_debounce_counts_withheld_incidents(self) -> None:
        """Withheld incidents are observable via the debounced counter."""
        watcher = self._make_debounce_watcher({"DCGM_FR_NVLINK_DOWN": 2})
        counter = dcgm.metrics.dcgm_health_check_debounced_incidents.labels("DCGM_FR_NVLINK_DOWN", "1")
        before = counter._value.get()

        # Two links on GPU 1 in one poll must count once, not twice.
        self._poll(
            watcher,
            MagicMock(),
            [
                self._get_nvlink_incident(dcgm_fields.DCGM_FE_GPU, 1, 16),
                self._get_nvlink_incident(dcgm_fields.DCGM_FE_GPU, 1, 17),
            ],
        )

        assert counter._value.get() == before + 1

    def test_incident_debounce_threshold_of_one_is_not_tracked(self) -> None:
        """A configured threshold of 1 is today's behaviour, so no streak is kept."""
        watcher = self._make_debounce_watcher({"DCGM_FR_NVLINK_DOWN": 1})

        health_status = self._poll(watcher, MagicMock(), [self._get_nvlink_incident(dcgm_fields.DCGM_FE_GPU, 1, 16)])

        assert health_status["DCGM_HEALTH_WATCH_NVLINK"].entity_failures[1][0].code == "DCGM_FR_NVLINK_DOWN"
        assert watcher._health_check_min_consecutive_polls == {}

    def test_perform_health_check_multiple_failures_same_gpu(self):
        """Test that multiple failures for the same GPU are aggregated into a single error message."""
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555", poll_interval_seconds=10, dcgm_k8s_service_enabled=False
            ),
            callbacks=[],
        )
        dcgm_group_mock = MagicMock()
        mock_response = dcgm_structs.c_dcgmHealthResponse_v4
        mock_response.version = dcgm_structs.dcgmHealthResponse_version4
        mock_response.overallHealth = dcgm_structs.DCGM_HEALTH_RESULT_FAIL
        mock_response.incidentCount = 4
        mock_response.incidents = (dcgm_structs.c_dcgmIncidentInfo_t * dcgm_structs.DCGM_HEALTH_WATCH_MAX_INCIDENTS)()

        # Simulate 4 NvLink failures for GPU 0 (links 8, 9, 14, 15)
        mock_response.incidents[0] = self._get_nvlink_incident(dcgm_fields.DCGM_FE_GPU, 0, 8)
        mock_response.incidents[1] = self._get_nvlink_incident(dcgm_fields.DCGM_FE_GPU, 0, 9)
        mock_response.incidents[2] = self._get_nvlink_incident(dcgm_fields.DCGM_FE_GPU, 0, 14)
        mock_response.incidents[3] = self._get_nvlink_incident(dcgm_fields.DCGM_FE_GPU, 0, 15)
        dcgm_group_mock.health.Check.return_value = mock_response()

        response, connectivity_success = watcher._perform_health_check(dcgm_group_mock)
        expected_response = watcher._get_health_status_dict()

        # Expected: All 4 NvLink failures should be aggregated into a single message
        expected_message = (
            "GPU 0's NvLink link 8 is currently down Check DCGM and system logs for errors. Reset GPU. Restart DCGM. Rerun diagnostics.; "
            "GPU 0's NvLink link 9 is currently down Check DCGM and system logs for errors. Reset GPU. Restart DCGM. Rerun diagnostics.; "
            "GPU 0's NvLink link 14 is currently down Check DCGM and system logs for errors. Reset GPU. Restart DCGM. Rerun diagnostics.; "
            "GPU 0's NvLink link 15 is currently down Check DCGM and system logs for errors. Reset GPU. Restart DCGM. Rerun diagnostics."
        )

        expected_response["DCGM_HEALTH_WATCH_NVLINK"] = dcgm.types.HealthDetails(
            status=dcgm.types.HealthStatus.FAIL,
            entity_failures={
                0: [
                    dcgm.types.ErrorDetails(
                        code="DCGM_FR_NVLINK_DOWN",
                        message=expected_message,
                    )
                ]
            },
        )

        assert response == expected_response
        assert connectivity_success == True

        # Verify that all 4 failures are captured in the message
        assert "link 8" in response["DCGM_HEALTH_WATCH_NVLINK"].entity_failures[0][0].message
        assert "link 9" in response["DCGM_HEALTH_WATCH_NVLINK"].entity_failures[0][0].message
        assert "link 14" in response["DCGM_HEALTH_WATCH_NVLINK"].entity_failures[0][0].message
        assert "link 15" in response["DCGM_HEALTH_WATCH_NVLINK"].entity_failures[0][0].message

        # Verify messages are separated by semicolons
        assert response["DCGM_HEALTH_WATCH_NVLINK"].entity_failures[0][0].message.count(";") == 3

    def test_perform_health_check_multiple_gpus_multiple_failures_each(self):
        """Test that multiple failures across multiple GPUs are properly handled."""
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555", poll_interval_seconds=10, dcgm_k8s_service_enabled=False
            ),
            callbacks=[],
        )
        dcgm_group_mock = MagicMock()
        mock_response = dcgm_structs.c_dcgmHealthResponse_v4
        mock_response.version = dcgm_structs.dcgmHealthResponse_version4
        mock_response.overallHealth = dcgm_structs.DCGM_HEALTH_RESULT_FAIL
        mock_response.incidentCount = 8
        mock_response.incidents = (dcgm_structs.c_dcgmIncidentInfo_t * dcgm_structs.DCGM_HEALTH_WATCH_MAX_INCIDENTS)()

        # Simulate 4 NvLink failures for GPU 0 and 4 for GPU 1
        mock_response.incidents[0] = self._get_nvlink_incident(dcgm_fields.DCGM_FE_GPU, 0, 8)
        mock_response.incidents[1] = self._get_nvlink_incident(dcgm_fields.DCGM_FE_GPU, 0, 9)
        mock_response.incidents[2] = self._get_nvlink_incident(dcgm_fields.DCGM_FE_GPU, 0, 14)
        mock_response.incidents[3] = self._get_nvlink_incident(dcgm_fields.DCGM_FE_GPU, 0, 15)
        mock_response.incidents[4] = self._get_nvlink_incident(dcgm_fields.DCGM_FE_GPU, 1, 8)
        mock_response.incidents[5] = self._get_nvlink_incident(dcgm_fields.DCGM_FE_GPU, 1, 9)
        mock_response.incidents[6] = self._get_nvlink_incident(dcgm_fields.DCGM_FE_GPU, 1, 12)
        mock_response.incidents[7] = self._get_nvlink_incident(dcgm_fields.DCGM_FE_GPU, 1, 13)
        dcgm_group_mock.health.Check.return_value = mock_response()

        response, connectivity_success = watcher._perform_health_check(dcgm_group_mock)

        # Verify both GPUs have entries
        assert 0 in response["DCGM_HEALTH_WATCH_NVLINK"].entity_failures
        assert 1 in response["DCGM_HEALTH_WATCH_NVLINK"].entity_failures

        # Verify GPU 0 has all 4 link failures
        gpu0_message = response["DCGM_HEALTH_WATCH_NVLINK"].entity_failures[0][0].message
        assert "link 8" in gpu0_message
        assert "link 9" in gpu0_message
        assert "link 14" in gpu0_message
        assert "link 15" in gpu0_message
        assert gpu0_message.count(";") == 3

        # Verify GPU 1 has all 4 link failures
        gpu1_message = response["DCGM_HEALTH_WATCH_NVLINK"].entity_failures[1][0].message
        assert "link 8" in gpu1_message
        assert "link 9" in gpu1_message
        assert "link 12" in gpu1_message
        assert "link 13" in gpu1_message
        assert gpu1_message.count(";") == 3

        assert connectivity_success == True

    @patch("pydcgm.DcgmHandle.__new__")
    @patch("pydcgm.DcgmGroup.__new__")
    def test_start(self, mock_dcgm_group, mock_dcgm_handle):
        event_processor_test = FakeEventProcessorInTest()
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555", poll_interval_seconds=10, dcgm_k8s_service_enabled=False
            ),
            callbacks=[event_processor_test],
        )
        exit = MagicMock(spec=Event)
        exit.is_set.side_effect = [False, False, False, True]
        exit.wait.side_effect = [False, False, True]
        dcgm_handle_mock = MagicMock()
        mock_dcgm_handle.return_value = dcgm_handle_mock

        dcgm_group_mock = MagicMock()
        mock_response = dcgm_structs.c_dcgmHealthResponse_v4
        mock_response.version = dcgm_structs.dcgmHealthResponse_version4
        mock_response.overallHealth = dcgm_structs.DCGM_DIAG_RESULT_PASS
        mock_response.incidentCount = 0
        mock_response.incidents = dcgm_structs.c_dcgmIncidentInfo_t * dcgm_structs.DCGM_HEALTH_WATCH_MAX_INCIDENTS
        dcgm_group_mock.health.Check.return_value = mock_response()

        mock_dcgm_group.return_value = dcgm_group_mock

        expected_response = watcher._get_health_status_dict()
        watcher.start([], exit)

        assert event_processor_test.health_details == expected_response
        assert dcgm_group_mock.health.Check.call_count == 1

    @patch("gpu_health_monitor.dcgm_watcher.dcgm._run_dcgm_server")
    @patch("gpu_health_monitor.dcgm_watcher.dcgm.pydcgm.DcgmHandle")
    def test_local_managed_exposes_in_process_embedded_handle(self, mock_handle, mock_run_server):
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555",
                poll_interval_seconds=10,
                dcgm_k8s_service_enabled=False,
                dcgm_mode="local-managed",
            ),
            callbacks=[],
        )

        handle = watcher._create_dcgm_handle()

        mock_handle.assert_called_once_with(opMode=dcgm_structs.DCGM_OPERATION_MODE_AUTO)
        mock_run_server.assert_called_once_with(5555, "127.0.0.1")
        assert handle == mock_handle.return_value

    @patch("gpu_health_monitor.dcgm_watcher.dcgm._run_dcgm_server", side_effect=RuntimeError("bind failed"))
    @patch("gpu_health_monitor.dcgm_watcher.dcgm.pydcgm.DcgmHandle")
    def test_local_managed_stops_embedded_handle_when_server_start_fails(self, mock_handle, _mock_run_server):
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555",
                poll_interval_seconds=10,
                dcgm_k8s_service_enabled=False,
                dcgm_mode="local-managed",
            ),
            callbacks=[],
        )

        with pytest.raises(RuntimeError, match="bind failed"):
            watcher._create_dcgm_handle()

        mock_handle.return_value.Shutdown.assert_called_once()

    @patch("gpu_health_monitor.dcgm_watcher.dcgm._run_dcgm_server")
    @patch("gpu_health_monitor.dcgm_watcher.dcgm.pydcgm.DcgmHandle")
    def test_local_managed_rejects_non_loopback_address(self, mock_handle, mock_run_server):
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="dcgm-hostengine.nvsentinel.svc:5555",
                poll_interval_seconds=10,
                dcgm_k8s_service_enabled=False,
                dcgm_mode="local-managed",
            ),
            callbacks=[],
        )

        with pytest.raises(ValueError, match="requires a loopback DCGM address"):
            watcher._create_dcgm_handle()

        mock_handle.assert_not_called()
        mock_run_server.assert_not_called()

    def test_run_dcgm_server_listens_on_tcp(self, monkeypatch):
        agent = MagicMock(spec=["dcgmServerRun"])
        monkeypatch.setattr(dcgm, "dcgm_agent", agent)

        dcgm._run_dcgm_server(5555, "127.0.0.1")

        agent.dcgmServerRun.assert_called_once_with(5555, "127.0.0.1", dcgm.DCGM_CONNECTION_TYPE_TCP)

    @patch("gpu_health_monitor.dcgm_watcher.dcgm.pydcgm.DcgmHandle")
    def test_remote_mode_connects_to_addr(self, mock_handle):
        """remote mode connects to the configured DCGM address over the network."""
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="dcgm-hostengine.nvsentinel.svc:5555",
                poll_interval_seconds=10,
                dcgm_k8s_service_enabled=True,
                dcgm_mode="remote",
            ),
            callbacks=[],
        )

        handle = watcher._create_dcgm_handle()

        mock_handle.assert_called_once_with(
            ipAddress="dcgm-hostengine.nvsentinel.svc:5555", opMode=dcgm_structs.DCGM_OPERATION_MODE_AUTO
        )
        assert handle == mock_handle.return_value

    def test_get_dcgm_handle_returns_none_on_error(self):
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555",
                poll_interval_seconds=10,
                dcgm_k8s_service_enabled=False,
                dcgm_mode="local-managed",
            ),
            callbacks=[],
        )
        watcher._create_dcgm_handle = MagicMock(side_effect=Exception("boom"))

        assert watcher._get_dcgm_handle() is None

    def test_perform_health_check_connectivity_failure_timeout(self):
        """Test that connectivity failure is detected when DCGM health check times out."""
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555", poll_interval_seconds=10, dcgm_k8s_service_enabled=False
            ),
            callbacks=[],
        )
        dcgm_group_mock = MagicMock()
        # Simulate timeout exception - DCGMError_Timeout doesn't take message parameter
        dcgm_group_mock.health.Check.side_effect = dcgm_structs.DCGMError_Timeout()

        response, connectivity_success = watcher._perform_health_check(dcgm_group_mock)
        expected_response = watcher._get_health_status_dict()

        assert response == expected_response  # Should return empty health status
        assert connectivity_success == False  # Should indicate connectivity failure

    def test_perform_health_check_connectivity_failure_generic_error(self):
        """Test that connectivity failure is detected when DCGM health check raises generic exception."""
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555", poll_interval_seconds=10, dcgm_k8s_service_enabled=False
            ),
            callbacks=[],
        )
        dcgm_group_mock = MagicMock()
        # Simulate generic exception
        dcgm_group_mock.health.Check.side_effect = Exception("Connection refused")

        response, connectivity_success = watcher._perform_health_check(dcgm_group_mock)
        expected_response = watcher._get_health_status_dict()

        assert response == expected_response  # Should return empty health status
        assert connectivity_success == False  # Should indicate connectivity failure

    def test_perform_health_check_watch_all_incident(self):
        """Test that DCGM_HEALTH_WATCH_ALL incidents are processed correctly."""
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555", poll_interval_seconds=10, dcgm_k8s_service_enabled=False
            ),
            callbacks=[],
        )
        dcgm_group_mock = MagicMock()
        mock_response = dcgm_structs.c_dcgmHealthResponse_v4
        mock_response.version = dcgm_structs.dcgmHealthResponse_version4
        mock_response.overallHealth = dcgm_structs.DCGM_HEALTH_RESULT_FAIL
        mock_response.incidentCount = 1
        mock_response.incidents = (dcgm_structs.c_dcgmIncidentInfo_t * dcgm_structs.DCGM_HEALTH_WATCH_MAX_INCIDENTS)()

        incident = dcgm_structs.c_dcgmIncidentInfo_t()
        incident.system = dcgm_structs.DCGM_HEALTH_WATCH_ALL
        incident.health = dcgm_structs.DCGM_HEALTH_RESULT_FAIL
        incident.error = dcgm_structs.c_dcgmDiagErrorDetail_t()
        incident.error.msg = "XID 95 detected on GPU 0"
        incident.error.code = dcgm_errors.DCGM_FR_PCI_REPLAY_RATE
        incident.entityInfo = dcgm_structs.c_dcgmGroupEntityPair_t()
        incident.entityInfo.entityGroupId = dcgm_fields.DCGM_FE_GPU
        incident.entityInfo.entityId = 0
        mock_response.incidents[0] = incident
        dcgm_group_mock.health.Check.return_value = mock_response()

        response, connectivity_success = watcher._perform_health_check(dcgm_group_mock)

        assert connectivity_success == True
        assert response["DCGM_HEALTH_WATCH_ALL"].status == dcgm.types.HealthStatus.FAIL
        assert 0 in response["DCGM_HEALTH_WATCH_ALL"].entity_failures
        assert response["DCGM_HEALTH_WATCH_ALL"].entity_failures[0][0].message == "XID 95 detected on GPU 0"

    def test_perform_health_check_unknown_error_code(self):
        """Test that incidents with unknown error codes use DCGM_FR_UNKNOWN fallback."""
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555", poll_interval_seconds=10, dcgm_k8s_service_enabled=False
            ),
            callbacks=[],
        )
        dcgm_group_mock = MagicMock()
        mock_response = dcgm_structs.c_dcgmHealthResponse_v4
        mock_response.version = dcgm_structs.dcgmHealthResponse_version4
        mock_response.overallHealth = dcgm_structs.DCGM_HEALTH_RESULT_WARN
        mock_response.incidentCount = 1
        mock_response.incidents = (dcgm_structs.c_dcgmIncidentInfo_t * dcgm_structs.DCGM_HEALTH_WATCH_MAX_INCIDENTS)()

        incident = dcgm_structs.c_dcgmIncidentInfo_t()
        incident.system = dcgm_structs.DCGM_HEALTH_WATCH_PCIE
        incident.health = dcgm_structs.DCGM_HEALTH_RESULT_WARN
        incident.error = dcgm_structs.c_dcgmDiagErrorDetail_t()
        incident.error.msg = "Some future error"
        incident.error.code = 99999
        incident.entityInfo = dcgm_structs.c_dcgmGroupEntityPair_t()
        incident.entityInfo.entityGroupId = dcgm_fields.DCGM_FE_GPU
        incident.entityInfo.entityId = 1
        mock_response.incidents[0] = incident
        dcgm_group_mock.health.Check.return_value = mock_response()

        response, connectivity_success = watcher._perform_health_check(dcgm_group_mock)

        assert connectivity_success == True
        assert response["DCGM_HEALTH_WATCH_PCIE"].status == dcgm.types.HealthStatus.WARN
        assert 1 in response["DCGM_HEALTH_WATCH_PCIE"].entity_failures
        assert response["DCGM_HEALTH_WATCH_PCIE"].entity_failures[1][0].code == "DCGM_FR_UNKNOWN"

    @pytest.mark.parametrize("attributes_supported", [True, False])
    @patch("pydcgm.DcgmHandle")
    @patch("pydcgm.DcgmGroup")
    def test_initialize_dcgm_monitoring(self, mock_dcgm_group, mock_dcgm_handle, attributes_supported):
        """Test that _initialize_dcgm_monitoring properly sets up monitoring components."""
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555", poll_interval_seconds=10, dcgm_k8s_service_enabled=False
            ),
            callbacks=[],
        )

        # Setup mocks
        dcgm_handle_mock = MagicMock()
        dcgm_group_mock = MagicMock()
        dcgm_group_mock.GetGpuIds.return_value = [0, 1, 2, 3]
        mock_dcgm_group.return_value = dcgm_group_mock

        # Mock system and discovery
        dcgm_system_mock = MagicMock()
        dcgm_system_mock.discovery.GetEntityGroupEntities.return_value = [0, 1, 2, 3]
        dcgm_system_mock.discovery.GetGpuAttributes.return_value = MagicMock(
            identifiers=MagicMock(serial="TEST_SERIAL")
        )
        if not attributes_supported:
            dcgm_system_mock.discovery.GetGpuAttributes.side_effect = dcgm_structs.DCGMError_FunctionNotFound()
        dcgm_handle_mock.GetSystem.return_value = dcgm_system_mock

        # Call the method
        group, gpu_ids, switch_ids, gpu_serials = watcher._initialize_dcgm_monitoring(dcgm_handle_mock)

        # Verify results
        # Note: group will be the conftest.py mock object, not our dcgm_group_mock
        assert group is not None
        assert hasattr(group, "health")
        assert hasattr(group, "GetGpuIds")
        assert gpu_ids == [0, 1, 2, 3]
        assert switch_ids == [0, 1, 2, 3]
        assert gpu_serials == ({gpu_id: "TEST_SERIAL" for gpu_id in gpu_ids} if attributes_supported else {})
        # Verify that health.Set was called on the actual group object
        group.health.Set.assert_called_once()


class _DcgmDuplicateKeyError(Exception):
    """Stands in for the DCGMError that DCGM raises for DCGM_ST_DUPLICATE_KEY (-26)."""


class _DcgmMaxLimitError(Exception):
    """Stands in for the DCGMError that DCGM raises for DCGM_ST_MAX_LIMIT."""


class _FakeHostengine:
    """Entity-group and field-group tables of one fake hostengine.

    Like the DCGM hostengine, it keeps at most 64 groups of each kind, a field-group
    name must be unique, and any client can list and delete any group. A group stays
    until a client deletes it or the hostengine restarts, because the hostengine does
    not see an unclean disconnect.
    """

    MAX_GROUPS = 64

    def __init__(self) -> None:
        """Start with no groups and no injected failures."""
        self.entity_groups: dict[int, str] = {}
        self.field_groups: dict[int, str] = {}
        self.destroyed: list[tuple[str, str]] = []
        self.fail_listing = False
        self.fail_delete = False
        self._next_id = 0

    def add(self, table: dict[int, str], name: str) -> int:
        """Add a group and return its ID, or raise if the table is full."""
        if len(table) >= self.MAX_GROUPS:
            raise _DcgmMaxLimitError("Max limit reached for the object")
        self._next_id += 1
        table[self._next_id] = name
        return self._next_id

    def install(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Replace the pydcgm group classes and the dcgm_agent group calls with this table."""
        engine = self

        class FakeDcgmGroup:
            """Stands in for pydcgm.DcgmGroup."""

            def __init__(self, dcgm_handle: object, groupName: str = "", groupType: object = None) -> None:
                """Add the entity group to the hostengine."""
                self.groupId = engine.add(engine.entity_groups, groupName)
                self.health = MagicMock()
                self.samples = MagicMock()

            def AddEntity(self, entity_type: int, entity_id: int) -> None:
                """Accept any entity."""

            def GetGpuIds(self) -> list[int]:
                """Return one GPU."""
                return [0]

            def Delete(self) -> None:
                """Remove the entity group from the hostengine."""
                engine.entity_groups.pop(self.groupId, None)

        class FakeDcgmFieldGroup:
            """Stands in for pydcgm.DcgmFieldGroup."""

            def __init__(self, dcgm_handle: object, name: str = "", fieldIds: list[int] | None = None) -> None:
                """Add the field group, or raise if a field group with this name exists."""
                if name in engine.field_groups.values():
                    raise _DcgmDuplicateKeyError("Duplicate key passed to function")
                self.fieldGroupId = engine.add(engine.field_groups, name)

            def Delete(self) -> None:
                """Remove the field group from the hostengine."""
                engine.field_groups.pop(self.fieldGroupId, None)

        def check_listing() -> None:
            """Raise if the test injects a listing failure."""
            if engine.fail_listing:
                raise RuntimeError("DCGM call failed")

        def group_get_all_ids(handle: object) -> list[int]:
            """Return the IDs of all entity groups."""
            check_listing()
            return list(engine.entity_groups)

        # The DCGM calls take pointer-sized group IDs, so the fake accepts only c_void_p.
        def group_get_info(handle: object, group_id: c_void_p) -> SimpleNamespace:
            """Return the name of the entity group, encoded as DCGM returns it."""
            return SimpleNamespace(groupName=engine.entity_groups[group_id.value].encode())

        def field_group_get_all(handle: object) -> SimpleNamespace:
            """Return all field groups in the layout that dcgmFieldGroupGetAll uses."""
            check_listing()
            infos = [SimpleNamespace(fieldGroupId=i, fieldGroupName=n.encode()) for i, n in engine.field_groups.items()]
            return SimpleNamespace(numFieldGroups=len(infos), fieldGroups=infos)

        def destroyer(kind: str, table: dict[int, str]) -> Callable[[object, c_void_p], None]:
            """Return a delete call for one table that records each deleted group."""

            def destroy(handle: object, group_id: c_void_p) -> None:
                """Delete the group, or raise if the test injects a delete failure."""
                if engine.fail_delete:
                    raise RuntimeError("DCGM call failed")
                engine.destroyed.append((kind, table.pop(group_id.value)))

            return destroy

        monkeypatch.setattr(dcgm.pydcgm, "DcgmGroup", FakeDcgmGroup)
        monkeypatch.setattr(dcgm.pydcgm, "DcgmFieldGroup", FakeDcgmFieldGroup, raising=False)
        agent_calls = {
            "dcgmGroupGetAllIds": group_get_all_ids,
            "dcgmGroupGetInfo": group_get_info,
            "dcgmGroupDestroy": destroyer("entity", self.entity_groups),
            "dcgmFieldGroupGetAll": field_group_get_all,
            "dcgmFieldGroupDestroy": destroyer("field", self.field_groups),
        }
        for name, call in agent_calls.items():
            monkeypatch.setattr(dcgm.dcgm_agent, name, call, raising=False)


class TestGroupsAfterStaleConnection:
    """Tests for DCGM group setup after a stale connection.

    The hostengine does not see an unclean client disconnect, so the groups of the
    stale connection stay. They count against the limit of 64 groups of each kind,
    and the stale field group blocks a new field group with the same name. Setup
    must delete these stale groups and must not delete the groups of other clients.
    """

    @pytest.fixture
    def engine(self, monkeypatch: pytest.MonkeyPatch) -> _FakeHostengine:
        """Return a fake hostengine that the DCGM calls of the watcher use."""
        engine = _FakeHostengine()
        engine.install(monkeypatch)
        return engine

    @staticmethod
    def _make_watcher() -> dcgm.DCGMWatcher:
        """Return a watcher that creates one entity group and one field group per setup."""
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555",
                poll_interval_seconds=10,
                dcgm_k8s_service_enabled=False,
                thermal_margin_enabled=True,
            ),
            callbacks=[],
            metadata_reader=MagicMock(),
        )
        watcher._get_gpu_identifiers = MagicMock(return_value=({}, {}))
        return watcher

    @staticmethod
    def _add_other_client_groups(engine: _FakeHostengine) -> tuple[list[str], list[str]]:
        """Add groups of other clients, some with names close to the monitor group names, and return their names."""
        entity_names = ["gpud-health", "gpu-collector-0", "dcgm_health_2", "DCGM_HEALTH"]
        field_names = ["dcgm-exporter", "gpu_temp_limit_2", "nvsentinel_field_monitors_2", "NVSENTINEL_FIELD_MONITORS"]
        for name in entity_names:
            engine.add(engine.entity_groups, name)
        for name in field_names:
            engine.add(engine.field_groups, name)
        return entity_names, field_names

    @pytest.mark.parametrize("restart_monitor", [False, True], ids=["reconnect_in_process", "monitor_restart"])
    def test_initialize_dcgm_monitoring_after_unclean_disconnect_replaces_stale_groups(
        self, engine: _FakeHostengine, restart_monitor: bool
    ) -> None:
        """A new connection deletes the groups of the stale connection and creates its own."""
        stale_watcher = self._make_watcher()
        stale_watcher._initialize_dcgm_monitoring(MagicMock())
        # Unclean disconnect: no cleanup reaches the hostengine, so the groups of the
        # stale connection stay.
        stale_ids = {*engine.entity_groups, *engine.field_groups}

        watcher = self._make_watcher() if restart_monitor else stale_watcher
        watcher._initialize_dcgm_monitoring(MagicMock())

        assert engine.destroyed == [("entity", "dcgm_health"), ("field", "nvsentinel_field_monitors")]
        assert list(engine.entity_groups.values()) == ["dcgm_health"]
        assert list(engine.field_groups.values()) == ["nvsentinel_field_monitors"]
        assert not stale_ids & {*engine.entity_groups, *engine.field_groups}

    @pytest.mark.parametrize("restart_monitor", [False, True], ids=["reconnect_in_process", "monitor_restart"])
    def test_repeated_unclean_disconnects_keep_one_group_of_each_kind(
        self, engine: _FakeHostengine, restart_monitor: bool
    ) -> None:
        """Twice as many unclean disconnects as the group limit leave one group of each kind."""
        watcher = self._make_watcher()
        for _ in range(2 * _FakeHostengine.MAX_GROUPS):
            if restart_monitor:
                watcher = self._make_watcher()
            # Unclean disconnect after each setup: no cleanup reaches the hostengine.
            watcher._initialize_dcgm_monitoring(MagicMock())

        assert list(engine.entity_groups.values()) == ["dcgm_health"]
        assert list(engine.field_groups.values()) == ["nvsentinel_field_monitors"]

    def test_setup_deletes_only_groups_with_the_monitor_group_names(self, engine: _FakeHostengine) -> None:
        """Setup deletes every stale group with a monitor group name and no group of another client."""
        entity_names, field_names = self._add_other_client_groups(engine)
        # Stale groups of earlier monitor connections. Entity-group names can repeat.
        for _ in range(3):
            engine.add(engine.entity_groups, "dcgm_health")
        engine.add(engine.field_groups, "nvsentinel_field_monitors")

        self._make_watcher()._initialize_dcgm_monitoring(MagicMock())

        assert engine.destroyed == [("entity", "dcgm_health")] * 3 + [("field", "nvsentinel_field_monitors")]
        assert list(engine.entity_groups.values()) == [*entity_names, "dcgm_health"]
        assert list(engine.field_groups.values()) == [*field_names, "nvsentinel_field_monitors"]

    def test_setup_after_upgrade_deletes_the_groups_of_an_older_release(self, engine: _FakeHostengine) -> None:
        """Setup deletes the stale groups of an older release, which named its field group gpu_temp_limit."""
        entity_names, field_names = self._add_other_client_groups(engine)
        # The older release stopped uncleanly, so its groups stay on the hostengine.
        engine.add(engine.entity_groups, "dcgm_health")
        engine.add(engine.field_groups, "gpu_temp_limit")

        self._make_watcher()._initialize_dcgm_monitoring(MagicMock())

        assert engine.destroyed == [("entity", "dcgm_health"), ("field", "gpu_temp_limit")]
        assert list(engine.entity_groups.values()) == [*entity_names, "dcgm_health"]
        assert list(engine.field_groups.values()) == [*field_names, "nvsentinel_field_monitors"]

    @pytest.mark.parametrize("case", ["first_setup", "clean_reconnect"])
    def test_setup_without_stale_groups_deletes_no_group(self, engine: _FakeHostengine, case: str) -> None:
        """With no stale group on the hostengine, setup deletes no group."""
        entity_names, field_names = self._add_other_client_groups(engine)
        watcher = self._make_watcher()
        if case == "clean_reconnect":
            dcgm_group, _, _, _ = watcher._initialize_dcgm_monitoring(MagicMock())
            watcher._cleanup_dcgm_resources(dcgm_group, MagicMock())

        watcher._initialize_dcgm_monitoring(MagicMock())

        assert engine.destroyed == []
        assert list(engine.entity_groups.values()) == [*entity_names, "dcgm_health"]
        assert list(engine.field_groups.values()) == [*field_names, "nvsentinel_field_monitors"]

    @pytest.mark.parametrize("failure", ["listing", "delete"])
    def test_stale_group_cleanup_failure_is_counted_and_setup_continues(
        self, engine: _FakeHostengine, failure: str, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A failed listing or delete is logged and counted, setup continues, and the next setup deletes the group."""
        engine.add(engine.entity_groups, "dcgm_health")
        counter = dcgm.metrics.dcgm_api_failures.labels("stale_group_cleanup")
        before = counter._value.get()
        setattr(engine, f"fail_{failure}", True)
        watcher = self._make_watcher()

        with caplog.at_level(logging.WARNING):
            watcher._initialize_dcgm_monitoring(MagicMock())

        # The cleanup lists the groups once for each of the three group names it deletes.
        assert counter._value.get() - before == (3 if failure == "listing" else 1)
        assert any(r.levelno == logging.WARNING and "stale" in r.getMessage() for r in caplog.records)
        assert list(engine.entity_groups.values()) == ["dcgm_health", "dcgm_health"]
        assert list(engine.field_groups.values()) == ["nvsentinel_field_monitors"]

        setattr(engine, f"fail_{failure}", False)
        watcher._initialize_dcgm_monitoring(MagicMock())

        assert list(engine.entity_groups.values()) == ["dcgm_health"]
        assert list(engine.field_groups.values()) == ["nvsentinel_field_monitors"]

    @pytest.mark.parametrize("setup_fails", [True, False], ids=["setup_fails", "setup_succeeds"])
    def test_monitoring_setup_failure_increments_counter(self, setup_fails: bool) -> None:
        """Only a failed DCGM monitoring setup increments the dcgm_initialize_monitoring counter."""
        watcher = self._make_watcher()
        watcher._get_dcgm_handle = MagicMock(return_value=MagicMock())
        if setup_fails:
            setup_error = _DcgmDuplicateKeyError("Duplicate key passed to function")
            watcher._initialize_dcgm_monitoring = MagicMock(side_effect=setup_error)
        else:
            watcher._initialize_dcgm_monitoring = MagicMock(return_value=(MagicMock(), [], [], {}))
        counter = dcgm.metrics.dcgm_api_failures.labels("dcgm_initialize_monitoring")
        before = counter._value.get()

        # Run one loop cycle: stop after the first monitoring setup.
        stop_event = MagicMock(spec=Event)
        stop_event.wait.return_value = False
        stop_event.is_set.side_effect = lambda: watcher._initialize_dcgm_monitoring.called
        watcher.start([], stop_event)

        watcher._initialize_dcgm_monitoring.assert_called_once()
        assert counter._value.get() - before == (1 if setup_fails else 0)


class TestDCGMHandleLeakFix:
    """Tests for the DCGM handle/connection leak fix (issue #1078).

    Covers: split try-blocks in cleanup and init rollback.
    """

    def _make_watcher(self):
        return dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555", poll_interval_seconds=10, dcgm_k8s_service_enabled=False
            ),
            callbacks=[],
        )

    @pytest.mark.parametrize(
        "group_is_none, delete_raises",
        [
            (False, True),
            (True, False),
        ],
        ids=["delete_throws", "none_group"],
    )
    def test_cleanup_dcgm_resources(self, group_is_none, delete_raises):
        """Shutdown() always runs regardless of Delete() outcome."""
        watcher = self._make_watcher()
        dcgm_handle_mock = MagicMock()

        dcgm_group_mock = None
        if not group_is_none:
            dcgm_group_mock = MagicMock()
            if delete_raises:
                dcgm_group_mock.Delete.side_effect = Exception("Delete failed")

        watcher._cleanup_dcgm_resources(dcgm_group_mock, dcgm_handle_mock)

        dcgm_handle_mock.Shutdown.assert_called_once()
        if not group_is_none:
            dcgm_group_mock.Delete.assert_called_once()

    @patch("pydcgm.DcgmGroup.__new__")
    def test_init_monitoring_rolls_back_group_on_failure(self, mock_dcgm_group):
        """Group must be deleted if initialization fails after group creation."""
        watcher = self._make_watcher()
        dcgm_handle_mock = MagicMock()
        dcgm_group_mock = MagicMock()
        mock_dcgm_group.return_value = dcgm_group_mock

        dcgm_system_mock = MagicMock()
        dcgm_system_mock.discovery.GetEntityGroupEntities.return_value = [0, 1]
        dcgm_handle_mock.GetSystem.return_value = dcgm_system_mock

        # health.Set() fails after group is created
        dcgm_group_mock.health.Set.side_effect = Exception("DCGM connection lost")

        with pytest.raises(Exception, match="DCGM connection lost"):
            watcher._initialize_dcgm_monitoring(dcgm_handle_mock)

        dcgm_group_mock.Delete.assert_called_once()


class TestSuppressNvlinkDownOnPcieGpus:
    """Tests for per-incident suppression of false positive DCGM_FR_NVLINK_DOWN.

    Two expected-down cases: GPUs with no NVLink silicon are always
    suppressed; unbridged bridge-capable PCIe cards are suppressed only with
    explicit operator opt-in (suppress_unbridged_pcie_nvlink_down), because
    metadata alone cannot distinguish them from a card whose bridge was dead
    at collection time.

    Suppression happens inside _perform_health_check at incident granularity,
    before incidents are aggregated per (watch, GPU), so genuine co-occurring
    incidents on the same GPU and watch are always preserved.
    """

    def _make_watcher(self):
        return dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555", poll_interval_seconds=10, dcgm_k8s_service_enabled=False
            ),
            callbacks=[],
        )

    @pytest.mark.parametrize(
        "group_is_none, delete_raises",
        [
            (False, True),
            (True, False),
        ],
        ids=["delete_throws", "none_group"],
    )
    def test_cleanup_dcgm_resources(self, group_is_none, delete_raises):
        """Shutdown() always runs regardless of Delete() outcome."""
        watcher = self._make_watcher()
        dcgm_handle_mock = MagicMock()

        dcgm_group_mock = None
        if not group_is_none:
            dcgm_group_mock = MagicMock()
            if delete_raises:
                dcgm_group_mock.Delete.side_effect = Exception("Delete failed")

        watcher._cleanup_dcgm_resources(dcgm_group_mock, dcgm_handle_mock)

        dcgm_handle_mock.Shutdown.assert_called_once()
        if not group_is_none:
            dcgm_group_mock.Delete.assert_called_once()

    @patch("pydcgm.DcgmGroup.__new__")
    def test_init_monitoring_rolls_back_group_on_failure(self, mock_dcgm_group):
        """Group must be deleted if initialization fails after group creation."""
        watcher = self._make_watcher()
        dcgm_handle_mock = MagicMock()
        dcgm_group_mock = MagicMock()
        mock_dcgm_group.return_value = dcgm_group_mock

        dcgm_system_mock = MagicMock()
        dcgm_system_mock.discovery.GetEntityGroupEntities.return_value = [0, 1]
        dcgm_handle_mock.GetSystem.return_value = dcgm_system_mock

        # health.Set() fails after group is created
        dcgm_group_mock.health.Set.side_effect = Exception("DCGM connection lost")

        with pytest.raises(Exception, match="DCGM connection lost"):
            watcher._initialize_dcgm_monitoring(dcgm_handle_mock)

        dcgm_group_mock.Delete.assert_called_once()


class TestSuppressNvlinkDownOnPcieGpus:
    """Tests for per-incident suppression of false positive DCGM_FR_NVLINK_DOWN.

    Two expected-down cases: GPUs with no NVLink silicon are always
    suppressed; unbridged bridge-capable PCIe cards are suppressed only with
    explicit operator opt-in (suppress_unbridged_pcie_nvlink_down), because
    metadata alone cannot distinguish them from a card whose bridge was dead
    at collection time.

    Suppression happens inside _perform_health_check at incident granularity,
    before incidents are aggregated per (watch, GPU), so genuine co-occurring
    incidents on the same GPU and watch are always preserved.
    """

    def _make_watcher(
        self,
        metadata_reader: Optional[MetadataReader] = None,
        suppress_unbridged_pcie: bool = False,
    ) -> dcgm.DCGMWatcher:
        return dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555",
                poll_interval_seconds=10,
                dcgm_k8s_service_enabled=False,
                suppress_unbridged_pcie_nvlink_down=suppress_unbridged_pcie,
            ),
            callbacks=[],
            metadata_reader=metadata_reader,
        )

    def _make_nvlink_incident(self, entity_id: int, msg: str, error_code: int) -> "dcgm_structs.c_dcgmIncidentInfo_t":
        incident = dcgm_structs.c_dcgmIncidentInfo_t()
        incident.system = dcgm_structs.DCGM_HEALTH_WATCH_NVLINK
        incident.health = dcgm_structs.DCGM_HEALTH_RESULT_FAIL
        incident.error = dcgm_structs.c_dcgmDiagErrorDetail_t()
        incident.error.msg = msg
        incident.error.code = error_code
        incident.entityInfo = dcgm_structs.c_dcgmGroupEntityPair_t()
        incident.entityInfo.entityGroupId = dcgm_fields.DCGM_FE_GPU
        incident.entityInfo.entityId = entity_id
        return incident

    def _nvlink_down_incident(self, entity_id: int, link_id: int) -> "dcgm_structs.c_dcgmIncidentInfo_t":
        return self._make_nvlink_incident(
            entity_id,
            f"GPU {entity_id}'s NvLink link {link_id} is currently down",
            dcgm_errors.DCGM_FR_NVLINK_DOWN,
        )

    def _fabric_probe_incident(self, entity_id: int) -> "dcgm_structs.c_dcgmIncidentInfo_t":
        return self._make_nvlink_incident(
            entity_id,
            f"GPU {entity_id}: Fabric State is NvmlTooOld (6). NVML version is too old to query Fabric Manager status",
            dcgm_errors.DCGM_FR_FABRIC_PROBE_STATE,
        )

    def _nvlink_threshold_incident(self, entity_id: int) -> "dcgm_structs.c_dcgmIncidentInfo_t":
        return self._make_nvlink_incident(
            entity_id,
            f"GPU {entity_id} NVLink error threshold exceeded",
            dcgm_errors.DCGM_FR_NVLINK_ERROR_THRESHOLD,
        )

    def _run_health_check(self, watcher: dcgm.DCGMWatcher, incidents: list) -> dict[str, dcgm.types.HealthDetails]:
        dcgm_group_mock = MagicMock()
        mock_response = dcgm_structs.c_dcgmHealthResponse_v4
        mock_response.version = dcgm_structs.dcgmHealthResponse_version4
        mock_response.overallHealth = dcgm_structs.DCGM_HEALTH_RESULT_FAIL
        mock_response.incidentCount = len(incidents)
        mock_response.incidents = (dcgm_structs.c_dcgmIncidentInfo_t * dcgm_structs.DCGM_HEALTH_WATCH_MAX_INCIDENTS)()
        for i, incident in enumerate(incidents):
            mock_response.incidents[i] = incident
        dcgm_group_mock.health.Check.return_value = mock_response()

        health_status, connectivity_success = watcher._perform_health_check(dcgm_group_mock)
        assert connectivity_success is True
        return health_status

    def _assert_not_suppressed(self, health_status: dict[str, dcgm.types.HealthDetails]) -> None:
        details = health_status["DCGM_HEALTH_WATCH_NVLINK"]
        assert details.status == dcgm.types.HealthStatus.FAIL
        assert details.entity_failures[0][0].code == "DCGM_FR_NVLINK_DOWN"

    def test_suppress_no_nvlink_silicon_without_opt_in(self, tmp_path: Path) -> None:
        """L40-class GPU (zero hardware links): suppressed unconditionally —
        no operator opt-in required for the unambiguous case."""
        reader = make_metadata_reader(tmp_path, [L40_NO_NVLINK])
        watcher = self._make_watcher(metadata_reader=reader)

        health_status = self._run_health_check(watcher, [self._nvlink_down_incident(0, 0)])

        assert health_status["DCGM_HEALTH_WATCH_NVLINK"].status == dcgm.types.HealthStatus.PASS
        assert len(health_status["DCGM_HEALTH_WATCH_NVLINK"].entity_failures) == 0

    def test_suppress_fabric_probe_state_without_nvlink_hardware(self, tmp_path: Path) -> None:
        """L40-class GPU: fabric probing has no hardware to inspect."""
        reader = make_metadata_reader(tmp_path, [L40_NO_NVLINK])
        watcher = self._make_watcher(metadata_reader=reader)

        health_status = self._run_health_check(watcher, [self._fabric_probe_incident(0)])

        assert health_status["DCGM_HEALTH_WATCH_NVLINK"].status == dcgm.types.HealthStatus.PASS
        assert len(health_status["DCGM_HEALTH_WATCH_NVLINK"].entity_failures) == 0

    @pytest.mark.parametrize(
        "gpu",
        [
            pytest.param(A100_PCIE_UNBRIDGED, id="unbridged-pcie"),
            pytest.param(H100_SXM_TRAINED, id="sxm-active-links"),
            pytest.param({**H100_SXM_TRAINED, "nvlink_active_link_count": 0}, id="sxm-inactive-links"),
        ],
    )
    def test_no_suppress_fabric_probe_state_when_nvlink_hardware_exists(self, tmp_path: Path, gpu: dict) -> None:
        """Fabric state remains actionable whenever NVLink hardware exists."""
        reader = make_metadata_reader(tmp_path, [gpu])
        watcher = self._make_watcher(metadata_reader=reader, suppress_unbridged_pcie=True)

        health_status = self._run_health_check(watcher, [self._fabric_probe_incident(0)])

        details = health_status["DCGM_HEALTH_WATCH_NVLINK"]
        assert details.status == dcgm.types.HealthStatus.FAIL
        assert details.entity_failures[0][0].code == "DCGM_FR_FABRIC_PROBE_STATE"

    @pytest.mark.parametrize(
        ("gpu", "suppresses"),
        [
            (L40_NO_NVLINK, True),
            ({**L40_NO_NVLINK, "nvlink_present_link_count": 12}, False),
            ({k: v for k, v in L40_NO_NVLINK.items() if k != "nvlink_present_link_count"}, False),
        ],
    )
    def test_fabric_probe_state_requires_verified_zero_present_link_count(
        self, tmp_path: Path, gpu: dict, suppresses: bool
    ) -> None:
        """Only an explicit field-91 zero suppresses fabric-probe state."""
        reader = make_metadata_reader(tmp_path, [gpu])
        watcher = self._make_watcher(metadata_reader=reader)

        health_status = self._run_health_check(watcher, [self._fabric_probe_incident(0)])

        details = health_status["DCGM_HEALTH_WATCH_NVLINK"]
        if suppresses:
            assert details.status == dcgm.types.HealthStatus.PASS
            assert len(details.entity_failures) == 0
        else:
            assert details.status == dcgm.types.HealthStatus.FAIL
            assert details.entity_failures[0][0].code == "DCGM_FR_FABRIC_PROBE_STATE"

    def test_fabric_probe_suppression_preserves_genuine_incident(self, tmp_path: Path) -> None:
        """Only the fabric-probe false positive is dropped on an L40-class GPU."""
        reader = make_metadata_reader(tmp_path, [L40_NO_NVLINK])
        watcher = self._make_watcher(metadata_reader=reader)

        health_status = self._run_health_check(
            watcher,
            [self._fabric_probe_incident(0), self._nvlink_threshold_incident(0)],
        )

        details = health_status["DCGM_HEALTH_WATCH_NVLINK"]
        assert details.status == dcgm.types.HealthStatus.FAIL
        assert details.entity_failures == {
            0: [
                dcgm.types.ErrorDetails(
                    code="DCGM_FR_NVLINK_ERROR_THRESHOLD",
                    message="GPU 0 NVLink error threshold exceeded",
                )
            ]
        }

    def test_no_suppress_unbridged_pcie_by_default(self, tmp_path: Path) -> None:
        """Unbridged A100 PCIe WITHOUT operator opt-in: NOT suppressed.

        Metadata alone cannot distinguish an unbridged card from one whose
        bridge was dead at collection time, so the default is fail-safe."""
        reader = make_metadata_reader(tmp_path, [A100_PCIE_UNBRIDGED])
        watcher = self._make_watcher(metadata_reader=reader)

        health_status = self._run_health_check(watcher, [self._nvlink_down_incident(0, 8)])

        self._assert_not_suppressed(health_status)

    def test_suppress_unbridged_pcie_with_opt_in(self, tmp_path: Path) -> None:
        """Unbridged A100 PCIe WITH operator opt-in (the live-repro shape):
        all NVLINK_DOWN incidents suppressed, watch stays PASS."""
        reader = make_metadata_reader(tmp_path, [A100_PCIE_UNBRIDGED])
        watcher = self._make_watcher(metadata_reader=reader, suppress_unbridged_pcie=True)

        health_status = self._run_health_check(
            watcher,
            [self._nvlink_down_incident(0, link) for link in range(12)],
        )

        assert health_status == watcher._get_health_status_dict()
        assert health_status["DCGM_HEALTH_WATCH_NVLINK"].status == dcgm.types.HealthStatus.PASS
        assert len(health_status["DCGM_HEALTH_WATCH_NVLINK"].entity_failures) == 0

    def test_no_suppress_sxm_gpu_with_active_nvlink(self, tmp_path: Path) -> None:
        """SXM GPU with trained links: incident NOT suppressed even with the
        opt-in enabled."""
        reader = make_metadata_reader(tmp_path, [H100_SXM_TRAINED])
        watcher = self._make_watcher(metadata_reader=reader, suppress_unbridged_pcie=True)

        health_status = self._run_health_check(watcher, [self._nvlink_down_incident(0, 5)])

        self._assert_not_suppressed(health_status)

    def test_no_suppress_unbridged_geforce_rtx_3090_by_default(self, tmp_path: Path) -> None:
        """Unbridged RTX 3090 WITHOUT operator opt-in: NOT suppressed."""
        reader = make_metadata_reader(tmp_path, [RTX_3090_UNBRIDGED])
        watcher = self._make_watcher(metadata_reader=reader)

        health_status = self._run_health_check(watcher, [self._nvlink_down_incident(0, 8)])

        self._assert_not_suppressed(health_status)

    def test_suppress_unbridged_geforce_rtx_3090_with_opt_in(self, tmp_path: Path) -> None:
        """Unbridged RTX 3090 WITH operator opt-in: suppressed."""
        reader = make_metadata_reader(tmp_path, [RTX_3090_UNBRIDGED])
        watcher = self._make_watcher(metadata_reader=reader, suppress_unbridged_pcie=True)

        health_status = self._run_health_check(watcher, [self._nvlink_down_incident(0, 8)])

        details = health_status["DCGM_HEALTH_WATCH_NVLINK"]
        assert details.status == dcgm.types.HealthStatus.PASS
        assert len(details.entity_failures) == 0

    def test_no_suppress_sxm_gpu_zero_active_links(self, tmp_path: Path) -> None:
        """SXM GPU whose metadata shows zero active links (fabric manager may
        not have trained links at collection time): NOT suppressed even with
        the opt-in enabled — the expectation is UNKNOWN, so we fail closed."""
        gpu = dict(H100_SXM_TRAINED, nvlink_active_link_count=0)
        reader = make_metadata_reader(tmp_path, [gpu])
        watcher = self._make_watcher(metadata_reader=reader, suppress_unbridged_pcie=True)

        health_status = self._run_health_check(watcher, [self._nvlink_down_incident(0, 5)])

        self._assert_not_suppressed(health_status)

    def test_mixed_topology_only_expected_down_suppressed(self, tmp_path: Path) -> None:
        """Mixed node with opt-in: unbridged PCIe GPU suppressed, trained SXM
        GPU kept."""
        gpu1 = dict(H100_SXM_TRAINED, gpu_id=1, uuid="GPU-1")
        reader = make_metadata_reader(tmp_path, [A100_PCIE_UNBRIDGED, gpu1])
        watcher = self._make_watcher(metadata_reader=reader, suppress_unbridged_pcie=True)

        health_status = self._run_health_check(
            watcher,
            [self._nvlink_down_incident(0, 3), self._nvlink_down_incident(1, 5)],
        )

        details = health_status["DCGM_HEALTH_WATCH_NVLINK"]
        assert details.status == dcgm.types.HealthStatus.FAIL
        assert 0 not in details.entity_failures
        assert details.entity_failures[1][0].code == "DCGM_FR_NVLINK_DOWN"

    @pytest.mark.parametrize(
        "critical_health", [None, dcgm_structs.DCGM_HEALTH_RESULT_WARN, dcgm_structs.DCGM_HEALTH_RESULT_FAIL]
    )
    def test_mixed_codes_same_gpu_preserves_genuine_incident(self, tmp_path: Path, critical_health) -> None:
        """A genuine incident survives either topology or configured-code suppression."""
        reader = make_metadata_reader(tmp_path, [A100_PCIE_UNBRIDGED])
        watcher = self._make_watcher(metadata_reader=reader, suppress_unbridged_pcie=True)
        suppressed_incidents = [self._nvlink_down_incident(0, 8), self._nvlink_down_incident(0, 9)]
        if critical_health is not None:
            watcher._suppressed_error_codes = frozenset({"DCGM_FR_NVLINK_ERROR_CRITICAL"})
            watcher._error_codes[71] = "DCGM_FR_NVLINK_ERROR_CRITICAL"
            for incident in suppressed_incidents:
                incident.error.code = 71
                incident.health = critical_health
                incident.error.msg = "GPU 0 NVLink recovery counter is nonzero"

        health_status = self._run_health_check(
            watcher,
            [
                suppressed_incidents[0],
                self._nvlink_threshold_incident(0),
                suppressed_incidents[1],
            ],
        )

        details = health_status["DCGM_HEALTH_WATCH_NVLINK"]
        assert details.status == dcgm.types.HealthStatus.FAIL
        assert details.entity_failures[0][0].code == "DCGM_FR_NVLINK_ERROR_THRESHOLD"
        assert details.entity_failures[0][0].message == "GPU 0 NVLink error threshold exceeded"
        assert "currently down" not in details.entity_failures[0][0].message

        assert self._run_health_check(watcher, suppressed_incidents) == watcher._get_health_status_dict()

    def test_no_suppress_when_metadata_unavailable(self) -> None:
        """Metadata file missing: incident NOT suppressed (fail closed)."""
        reader = MetadataReader("/nonexistent/file.json")
        watcher = self._make_watcher(metadata_reader=reader, suppress_unbridged_pcie=True)

        health_status = self._run_health_check(watcher, [self._nvlink_down_incident(0, 8)])

        self._assert_not_suppressed(health_status)

    def test_no_suppress_when_no_metadata_reader(self) -> None:
        """No metadata reader configured: incident NOT suppressed (fail closed)."""
        watcher = self._make_watcher(metadata_reader=None, suppress_unbridged_pcie=True)

        health_status = self._run_health_check(watcher, [self._nvlink_down_incident(0, 8)])

        self._assert_not_suppressed(health_status)

    def test_other_nvlink_error_code_not_suppressed(self, tmp_path: Path) -> None:
        """Non-NVLINK_DOWN codes on an expected-down GPU are never suppressed."""
        reader = make_metadata_reader(tmp_path, [A100_PCIE_UNBRIDGED])
        watcher = self._make_watcher(metadata_reader=reader, suppress_unbridged_pcie=True)

        health_status = self._run_health_check(watcher, [self._nvlink_threshold_incident(0)])

        details = health_status["DCGM_HEALTH_WATCH_NVLINK"]
        assert details.status == dcgm.types.HealthStatus.FAIL
        assert details.entity_failures[0][0].code == "DCGM_FR_NVLINK_ERROR_THRESHOLD"


class TestProbeWatchdog:
    """A wedged driver never returns, so the poll loop cannot report its own hang."""

    def _collector(self, succeed: bool = True):
        """Returns (recorded_hangs, on_hang_callback).

        ``succeed`` controls whether on_hang reports delivery success. False
        models a failed UDS publish that the watchdog must retry.
        """
        hangs: list[tuple[str, float]] = []

        def on_hang(operation: str, elapsed: float) -> bool:
            hangs.append((operation, elapsed))
            return succeed

        return hangs, on_hang

    def test_probe_within_deadline_is_not_reported(self):
        hangs, on_hang = self._collector()
        watchdog = dcgm.ProbeWatchdog(10.0, on_hang)

        with watchdog.probe("dcgm_health_check"):
            assert watchdog.poll_once() is False

        assert hangs == []

    def test_probe_past_deadline_is_reported_once(self):
        hangs, on_hang = self._collector()
        watchdog = dcgm.ProbeWatchdog(0.01, on_hang)

        with watchdog.probe("dcgm_health_check"):
            time.sleep(0.05)
            assert watchdog.poll_once() is True
            # Delivered successfully: further polls must not spam.
            assert watchdog.poll_once() is False

        assert len(hangs) == 1
        operation, elapsed = hangs[0]
        assert operation == "dcgm_health_check"
        assert elapsed >= 0.01

    @patch("gpu_health_monitor.dcgm_watcher.dcgm.metrics.dcgm_probe_hangs")
    def test_failed_delivery_is_retried_until_success(self, probe_hangs_metric):
        """A hung poll loop has no next cycle, so a failed publish must retry."""
        attempts: list[int] = []

        def on_hang(operation: str, elapsed: float) -> bool:
            attempts.append(1)
            # Fail the first publish (e.g. platform-connector socket missing),
            # then succeed — the pattern seen when the connector starts after us.
            return len(attempts) >= 2

        watchdog = dcgm.ProbeWatchdog(0.01, on_hang)

        with watchdog.probe("dcgm_health_check"):
            time.sleep(0.05)
            assert watchdog.poll_once() is False
            assert watchdog.poll_once() is True
            assert watchdog.poll_once() is False

        assert len(attempts) == 2
        # Detection is observable immediately and counted once, independent of
        # how many delivery attempts the event needs.
        probe_hangs_metric.labels.assert_called_once_with("dcgm_health_check")
        probe_hangs_metric.labels.return_value.inc.assert_called_once_with()

    def test_retry_warning_is_logged_once_per_probe(self, caplog):
        """A deferred publish is retried every interval without repeating the warning."""
        hangs, on_hang = self._collector(succeed=False)
        watchdog = dcgm.ProbeWatchdog(0.01, on_hang)

        with caplog.at_level(logging.WARNING):
            with watchdog.probe("dcgm_health_check"):
                time.sleep(0.05)
                for _ in range(3):
                    assert watchdog.poll_once() is False
            with watchdog.probe("dcgm_health_check"):
                time.sleep(0.05)
                assert watchdog.poll_once() is False

        assert len(hangs) == 4
        retries = [r for r in caplog.records if "not published yet; will retry" in r.getMessage()]
        assert len(retries) == 2, "once per probe, re-armed by the next probe"

    def test_completed_probe_is_never_reported(self):
        hangs, on_hang = self._collector()
        watchdog = dcgm.ProbeWatchdog(0.01, on_hang)

        with watchdog.probe("dcgm_connect"):
            pass

        time.sleep(0.05)

        assert watchdog.poll_once() is False
        assert hangs == []

    def test_probe_completion_waits_for_bounded_delivery(self):
        """Recovery cannot overtake the unhealthy event publication."""
        entered_probe = Event()
        finish_probe = Event()
        probe_returned = Event()
        delivery_started = Event()
        release_delivery = Event()
        poll_result = []

        def on_hang(operation: str, elapsed: float) -> bool:
            delivery_started.set()
            assert release_delivery.wait(1)
            return True

        watchdog = dcgm.ProbeWatchdog(0.01, on_hang)

        def run_probe():
            with watchdog.probe("dcgm_health_check"):
                entered_probe.set()
                finish_probe.wait()
            probe_returned.set()

        probe_thread = Thread(target=run_probe, daemon=True)
        probe_thread.start()
        assert entered_probe.wait(1)
        time.sleep(0.05)

        report_thread = Thread(target=lambda: poll_result.append(watchdog.poll_once()), daemon=True)
        report_thread.start()
        assert delivery_started.wait(1)

        finish_probe.set()
        assert not probe_returned.wait(0.05)

        release_delivery.set()
        report_thread.join(1)
        probe_thread.join(1)

        assert poll_result == [True]
        assert probe_returned.is_set()

    def test_second_hang_episode_is_reported_again(self):
        hangs, on_hang = self._collector()
        watchdog = dcgm.ProbeWatchdog(0.01, on_hang)

        for _ in range(2):
            with watchdog.probe("dcgm_health_check"):
                time.sleep(0.05)
                watchdog.poll_once()

        assert len(hangs) == 2

    def test_run_returns_when_exit_is_set(self):
        hangs, on_hang = self._collector()
        watchdog = dcgm.ProbeWatchdog(10.0, on_hang)
        exit_event = Event()
        exit_event.set()

        watchdog.run(exit_event, interval_seconds=0.01)

        assert hangs == []


class TestDCGMWatcherProbeWatchdog:
    def _make_watcher(self, probe_deadline_seconds: float, callbacks=None) -> dcgm.DCGMWatcher:
        return dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555",
                poll_interval_seconds=10,
                dcgm_k8s_service_enabled=False,
                probe_deadline_seconds=probe_deadline_seconds,
            ),
            callbacks=callbacks if callbacks is not None else [],
        )

    def test_watchdog_disabled_when_deadline_not_positive(self):
        watcher = self._make_watcher(probe_deadline_seconds=0)

        assert watcher._probe_watchdog is None
        # Probe tracking must degrade to a no-op rather than failing.
        with watcher._probe("dcgm_health_check"):
            pass

    def test_watchdog_enabled_tracks_probes(self):
        watcher = self._make_watcher(probe_deadline_seconds=30)

        assert watcher._probe_watchdog is not None
        with watcher._probe("dcgm_health_check"):
            assert watcher._probe_watchdog._operation == "dcgm_health_check"
        assert watcher._probe_watchdog._operation is None

    def test_hang_is_delivered_to_callbacks(self):
        fake = FakeEventProcessorInTest()
        watcher = self._make_watcher(probe_deadline_seconds=30, callbacks=[fake])

        assert watcher._report_probe_unresponsive("dcgm_health_check", 42.0) is True

        assert fake.probe_unresponsive_calls == [("dcgm_health_check", 42.0, "remote")]

    def test_cleanup_is_probe_tracked(self):
        watcher = self._make_watcher(probe_deadline_seconds=30)
        dcgm_handle_mock = MagicMock()
        observed = {}

        # Mid-loop cleanup after connectivity failure still reaches the driver
        # and must stay tracked.
        dcgm_handle_mock.Shutdown.side_effect = lambda: observed.update(operation=watcher._probe_watchdog._operation)

        watcher._cleanup_dcgm_resources(None, dcgm_handle_mock)

        assert observed["operation"] == "dcgm_cleanup"
        assert watcher._probe_watchdog._operation is None

    def test_teardown_cleanup_skips_probe_tracking(self):
        watcher = self._make_watcher(probe_deadline_seconds=30)
        dcgm_handle_mock = MagicMock()
        observed = {}

        # Intentional loop teardown must not publish GpuDcgmUnresponsive when
        # Shutdown() is merely slow (rolling upgrades / DCGM restarts).
        dcgm_handle_mock.Shutdown.side_effect = lambda: observed.update(operation=watcher._probe_watchdog._operation)

        watcher._cleanup_dcgm_resources(None, dcgm_handle_mock, track_probe=False)

        assert observed["operation"] is None
        assert watcher._probe_watchdog._operation is None


class TestDCGMWatcherHangSafeOrdering:
    """The loop must publish findings before making further DCGM calls.

    An unresponsive driver blocks every call including Shutdown(), so anything
    published only after cleanup is never published at all.
    """

    @patch("gpu_health_monitor.dcgm_watcher.dcgm.pydcgm.DcgmGroup")
    @patch("gpu_health_monitor.dcgm_watcher.dcgm.pydcgm.DcgmHandle")
    def test_connectivity_failure_is_published_before_cleanup(
        self, mock_dcgm_handle: MagicMock, mock_dcgm_group: MagicMock
    ) -> None:
        published = Event()
        observed = {}

        class SignallingProcessor(FakeEventProcessorInTest):
            def dcgm_connectivity_failed(self) -> bool:
                delivered = super().dcgm_connectivity_failed()
                published.set()
                return delivered

        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555", poll_interval_seconds=10, dcgm_k8s_service_enabled=False
            ),
            callbacks=[SignallingProcessor()],
        )

        # Saturate the shared callback executor. Critical connectivity delivery
        # must bypass it or the event remains queued behind these workers.
        release_workers = Event()
        saturated_workers = 8
        watcher._callback_thread_pool = ThreadPoolExecutor(max_workers=saturated_workers)
        for _ in range(saturated_workers):
            watcher._callback_thread_pool.submit(release_workers.wait, 10)

        dcgm_handle_mock = MagicMock()

        def cleanup() -> None:
            observed["published_before_cleanup"] = published.is_set()
            release_workers.set()

        dcgm_handle_mock.Shutdown.side_effect = cleanup
        mock_dcgm_handle.return_value = dcgm_handle_mock

        dcgm_group_mock = MagicMock()
        # A timeout from the health check is what flags connectivity failure.
        dcgm_group_mock.health.Check.side_effect = dcgm_structs.DCGMError_Timeout()
        mock_dcgm_group.return_value = dcgm_group_mock

        # The first cycle only connects; the health check runs on the second.
        stop_event = MagicMock(spec=Event)
        stop_event.is_set.side_effect = [False, False, False, True]
        stop_event.wait.side_effect = [False, False, True]
        watcher.start([], stop_event)

        assert observed["published_before_cleanup"] is True

    @patch("gpu_health_monitor.dcgm_watcher.dcgm.pydcgm.DcgmGroup")
    @patch("gpu_health_monitor.dcgm_watcher.dcgm.pydcgm.DcgmHandle")
    def test_thermal_margin_evaluation_is_probe_tracked(self, mock_dcgm_handle, mock_dcgm_group):
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555",
                poll_interval_seconds=10,
                dcgm_k8s_service_enabled=False,
                probe_deadline_seconds=30,
            ),
            callbacks=[FakeEventProcessorInTest()],
        )
        observed = {}
        watcher._evaluate_gpu_thermal_margin = lambda *_: observed.update(operation=watcher._probe_watchdog._operation)

        mock_dcgm_handle.return_value = MagicMock()
        dcgm_group_mock = MagicMock()
        health_response = dcgm_structs.c_dcgmHealthResponse_v4()
        health_response.version = dcgm_structs.dcgmHealthResponse_version4
        health_response.overallHealth = dcgm_structs.DCGM_DIAG_RESULT_PASS
        health_response.incidentCount = 0
        dcgm_group_mock.health.Check.return_value = health_response
        mock_dcgm_group.return_value = dcgm_group_mock

        # The first cycle only connects; the health check runs on the second.
        stop_event = MagicMock(spec=Event)
        stop_event.is_set.side_effect = [False, False, False, True]
        stop_event.wait.side_effect = [False, False, True]
        watcher.start([], stop_event)

        assert observed["operation"] == "dcgm_thermal_margin"


@patch("gpu_health_monitor.dcgm_watcher.dcgm.pydcgm.DcgmHandle")
def test_remote_handle_falls_back_to_next_address(mock_handle):
    """The first listed address fails; the second connects. The list is walked afresh on every connect."""
    handle = MagicMock()
    mock_handle.side_effect = [RuntimeError("no such host"), handle, RuntimeError("no such host"), handle]
    watcher = dcgm.DCGMWatcher(
        dcgm.types.DCGMWatcherConfig(
            addr="nvidia-dcgm-dra.gpu-operator.svc:5555, nvidia-dcgm.gpu-operator.svc:5555",
            poll_interval_seconds=10,
            dcgm_k8s_service_enabled=True,
        ),
        callbacks=[],
    )

    assert watcher._create_dcgm_handle() is handle
    assert watcher._create_dcgm_handle() is handle

    assert [c.kwargs["ipAddress"] for c in mock_handle.call_args_list] == [
        "nvidia-dcgm-dra.gpu-operator.svc:5555",
        "nvidia-dcgm.gpu-operator.svc:5555",
        "nvidia-dcgm-dra.gpu-operator.svc:5555",
        "nvidia-dcgm.gpu-operator.svc:5555",
    ]


@patch("gpu_health_monitor.dcgm_watcher.dcgm.pydcgm.DcgmHandle", side_effect=RuntimeError("no such host"))
def test_remote_handle_raises_when_no_address_connects(mock_handle):
    watcher = dcgm.DCGMWatcher(
        dcgm.types.DCGMWatcherConfig(addr="a:5555,b:5555", poll_interval_seconds=10, dcgm_k8s_service_enabled=True),
        callbacks=[],
    )
    with pytest.raises(RuntimeError, match="Unable to connect to any DCGM address: a:5555.*b:5555"):
        watcher._create_dcgm_handle()


@pytest.mark.parametrize(
    "defined, expected",
    [
        pytest.param({"DCGM_FI_DEV_UUID": 54, "DCGM_FI_DEV_PCI_BUSID": 57}, (54, 57), id="old-names-only"),
        pytest.param({"DCGM_FI_DEV_GPU_UUID": 54, "DCGM_FI_DEV_PCI_BUS_ID": 57}, (54, 57), id="new-names-only"),
        pytest.param({"DCGM_FI_DEV_UUID": 54}, None, id="pci-field-missing"),
        pytest.param({}, None, id="no-names"),
    ],
)
def test_gpu_identity_field_ids_accepts_old_and_new_field_names(
    monkeypatch: pytest.MonkeyPatch, defined: dict[str, int], expected: tuple[int, int] | None
) -> None:
    monkeypatch.setattr(dcgm, "dcgm_fields", SimpleNamespace(**defined))

    assert dcgm._gpu_identity_field_ids() == expected


class TestPassiveHealthChecksEnabled:
    """Verify disabling all passive DCGM health watches preserves field & connectivity checks."""

    def test_enabled_by_default_registers_watches_including_imex_and_nvswitch_policy(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555",
                poll_interval_seconds=10,
                dcgm_k8s_service_enabled=False,
                imex_monitoring_enabled=True,
            ),
            callbacks=[],
        )
        group = MagicMock()
        group.GetGpuIds.return_value = [0]
        handle = MagicMock()
        monkeypatch.setattr(watcher, "_create_dcgm_group_with_all_entities", lambda _h: (group, [0]))
        monkeypatch.setattr(watcher, "_get_gpu_identifiers", lambda _h: ({0: "SER0"}, {}))
        monkeypatch.setattr(dcgm, "_gpu_identity_field_ids", lambda: None)

        watcher._initialize_dcgm_monitoring(handle)

        group.health.Set.assert_called_once_with(
            dcgm.dcgm_structs.DCGM_HEALTH_WATCH_ALL & ~dcgm.DCGM_CONNECTX_HEALTH_WATCH_BIT
        )
        assert watcher._get_health_status_dict()

    def test_disabled_skips_health_set_drops_passive_incidents_and_keeps_connectivity_and_field_watches(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555",
                poll_interval_seconds=10,
                dcgm_k8s_service_enabled=False,
                imex_monitoring_enabled=True,
                power_brake_enabled=True,
                health_watches_enabled=False,
            ),
            callbacks=[],
        )
        group = MagicMock()
        group.GetGpuIds.return_value = [0]
        health_response = MagicMock()
        health_response.incidentCount = 1
        health_response.overallHealth = dcgm.dcgm_structs.DCGM_HEALTH_RESULT_FAIL
        group.health.Check.return_value = health_response

        handle = MagicMock()
        monkeypatch.setattr(watcher, "_create_dcgm_group_with_all_entities", lambda _h: (group, [0]))
        monkeypatch.setattr(watcher, "_get_gpu_identifiers", lambda _h: ({0: "SER0"}, {}))
        monkeypatch.setattr(dcgm, "_gpu_identity_field_ids", lambda: None)
        monkeypatch.setattr(dcgm.pydcgm, "DcgmFieldGroup", MagicMock())

        watcher._initialize_dcgm_monitoring(handle)

        group.health.Set.assert_not_called()
        group.samples.WatchFields.assert_called_once()
        assert watcher._get_health_status_dict() == {}

        health_status, ok = watcher._perform_health_check(group)
        assert ok is True
        assert health_status == {}
        group.health.Check.assert_called_once()

        # Connectivity failure must still be detected when passive watches are disabled.
        group.health.Check.side_effect = dcgm.dcgm_structs.DCGMError_Timeout("timeout")
        health_status, ok = watcher._perform_health_check(group)
        assert ok is False
        assert health_status == {}

    def test_start_loop_runs_field_monitors_and_connectivity_monitoring_when_passive_watches_disabled(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        snapshots: list[dict[str, dcgm.types.HealthDetails]] = []
        connectivity_failures: list[bool] = []
        snapshot_recorded = Event()
        exit_event = Event()

        class RecordingCallback(dcgm.types.CallbackInterface):
            def health_event_occurred(self, health_details, gpu_ids, switch_ids=None, gpu_identities=None) -> None:
                snapshots.append(dict(health_details))
                snapshot_recorded.set()

            def dcgm_connectivity_failed(self) -> bool:
                connectivity_failures.append(True)
                exit_event.set()
                return True

            def dcgm_probe_unresponsive(self, operation, elapsed_seconds, dcgm_mode) -> bool:
                return True

        watcher = dcgm.DCGMWatcher(
            dcgm.types.DCGMWatcherConfig(
                addr="localhost:5555",
                poll_interval_seconds=0,
                dcgm_k8s_service_enabled=False,
                imex_monitoring_enabled=True,
                thermal_margin_enabled=True,
                power_brake_enabled=True,
                uptime_limit_enabled=True,
                uptime_limit_affected_vbios_versions=frozenset({"97.00.82.00.4b"}),
                uptime_limit_max_uptime_hours=100.0,
                health_watches_enabled=False,
            ),
            callbacks=[RecordingCallback()],
        )

        group = MagicMock()
        group.GetGpuIds.return_value = [0]
        ok_response = MagicMock()
        ok_response.incidentCount = 0
        ok_response.overallHealth = dcgm.dcgm_structs.DCGM_HEALTH_RESULT_PASS
        check_calls = 0

        def check_side_effect():
            nonlocal check_calls
            check_calls += 1
            if check_calls == 1:
                return ok_response
            assert snapshot_recorded.wait(timeout=5), "health_event_occurred did not run before second poll"
            raise dcgm.dcgm_structs.DCGMError_Timeout("lost hostengine")

        group.health.Check.side_effect = check_side_effect
        handle = MagicMock()

        monkeypatch.setattr(watcher, "_get_dcgm_handle", lambda: handle)
        monkeypatch.setattr(watcher, "_create_dcgm_group_with_all_entities", lambda _h: (group, [0]))
        monkeypatch.setattr(watcher, "_get_gpu_identifiers", lambda _h: ({0: "SER0"}, {0: "97.00.82.00.4b"}))
        monkeypatch.setattr(dcgm, "_gpu_identity_field_ids", lambda: None)
        monkeypatch.setattr(dcgm.pydcgm, "DcgmFieldGroup", MagicMock())
        monkeypatch.setattr(
            watcher,
            "_evaluate_gpu_thermal_margin",
            lambda _h, _g, _ids: dcgm.types.HealthDetails(
                status=dcgm.types.HealthStatus.FAIL,
                entity_failures={0: [dcgm.types.ErrorDetails(code="GPU_TEMP_HW_SLOWDOWN_VIOLATION", message="hot")]},
                evaluated_gpu_ids={0},
            ),
        )
        monkeypatch.setattr(
            watcher,
            "_evaluate_gpu_power_brake",
            lambda _h, _g, _ids: dcgm.types.HealthDetails(
                status=dcgm.types.HealthStatus.PASS,
                entity_failures={},
                evaluated_gpu_ids={0},
            ),
        )
        monkeypatch.setattr(
            watcher,
            "_evaluate_uptime_limit",
            lambda _ids: dcgm.types.HealthDetails(
                status=dcgm.types.HealthStatus.PASS,
                entity_failures={},
                evaluated_gpu_ids={0},
            ),
        )
        monkeypatch.setattr(watcher, "_read_gpu_identities", lambda _h, _g, _ids: None)

        watcher.start([], exit_event)

        group.health.Set.assert_not_called()
        assert len(snapshots) == 1
        assert set(snapshots[0]) == {
            "DCGM_HEALTH_WATCH_THERMAL_MARGIN",
            "DCGM_HEALTH_WATCH_POWER_BRAKE",
            dcgm.types.UPTIME_LIMIT_WATCH_NAME,
        }
        assert snapshots[0]["DCGM_HEALTH_WATCH_THERMAL_MARGIN"].status == dcgm.types.HealthStatus.FAIL
        assert len(connectivity_failures) == 1
