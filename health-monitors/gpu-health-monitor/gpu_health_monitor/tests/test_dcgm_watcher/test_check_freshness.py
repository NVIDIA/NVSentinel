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

"""Tests for the per-check freshness and coverage metrics."""

from collections.abc import Iterator
from unittest.mock import MagicMock

import dcgm_structs
import pytest
from prometheus_client import REGISTRY

from gpu_health_monitor.dcgm_watcher import check_freshness, dcgm

NOW = 1_800_000_000.0
THRESHOLD_C = 5


def _sample(name: str, labels: dict[str, str]) -> float | None:
    return REGISTRY.get_sample_value(name, labels)


def _last_completed(check: str) -> float | None:
    return _sample("gpu_health_monitor_check_last_completed_timestamp_seconds", {"check": check})


def _last_success(check: str) -> float | None:
    return _sample("gpu_health_monitor_check_last_success_timestamp_seconds", {"check": check})


def _failures(check: str, reason: str) -> float:
    return _sample("gpu_health_monitor_check_failures_total", {"check": check, "reason": reason}) or 0.0


class FakeClock:
    def __init__(self, now: float = NOW) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def watchers() -> Iterator[list[dcgm.DCGMWatcher]]:
    created: list[dcgm.DCGMWatcher] = []
    yield created
    for watcher in created:
        watcher._callback_thread_pool.shutdown()


def _watcher(watchers: list[dcgm.DCGMWatcher], **config: object) -> dcgm.DCGMWatcher:
    watcher = dcgm.DCGMWatcher(
        dcgm.types.DCGMWatcherConfig(
            addr="localhost:5555", poll_interval_seconds=10, dcgm_k8s_service_enabled=False, **config
        ),
        callbacks=[],
        metadata_reader=MagicMock(get_slowdown_tlimit_c=MagicMock(return_value=THRESHOLD_C)),
    )
    watchers.append(watcher)
    return watcher


def _track(watcher: dcgm.DCGMWatcher, check: str, clock: FakeClock) -> None:
    """Replace the watcher's tracker with one on a fake clock, for one enabled check."""
    watcher._check_freshness = check_freshness.CheckFreshness({check: check_freshness.STATE_ENABLED}, clock=clock)


def _samples(values: dict[int, int]) -> dict[int, dcgm.ThermalMarginSample]:
    return {gpu: dcgm.ThermalMarginSample(1_000_000_000, 0, ord("i"), value) for gpu, value in values.items()}


class TestCheckFreshness:
    def test_startup_sets_completed_to_now_and_success_to_zero_for_enabled_checks_only(self) -> None:
        clock = FakeClock()
        check_freshness.CheckFreshness(
            {"TestStartupEnabled": check_freshness.STATE_ENABLED, "TestStartupOff": check_freshness.STATE_DISABLED},
            clock=clock,
        )

        assert _sample("gpu_health_monitor_check_enabled", {"check": "TestStartupEnabled", "reason": "enabled"}) == 1
        assert _sample("gpu_health_monitor_check_enabled", {"check": "TestStartupOff", "reason": "disabled"}) == 0
        assert _last_completed("TestStartupEnabled") == NOW
        assert _last_success("TestStartupEnabled") == 0
        assert _last_completed("TestStartupOff") is None
        assert _last_success("TestStartupOff") is None

    def test_failure_advances_completed_and_counts_reason_but_holds_success(self) -> None:
        clock = FakeClock()
        tracker = check_freshness.CheckFreshness({"TestRecord": check_freshness.STATE_ENABLED}, clock=clock)

        clock.now = NOW + 10
        tracker.record("TestRecord", check_freshness.REASON_INVALID_SAMPLE)
        assert _last_completed("TestRecord") == NOW + 10
        assert _last_success("TestRecord") == 0
        assert _failures("TestRecord", "invalid_sample") == 1

        clock.now = NOW + 20
        tracker.record("TestRecord", None)
        assert _last_completed("TestRecord") == NOW + 20
        assert _last_success("TestRecord") == NOW + 20
        assert _failures("TestRecord", "invalid_sample") == 1

    def test_record_all_failed_covers_every_enabled_check_and_skips_disabled_ones(self) -> None:
        clock = FakeClock()
        tracker = check_freshness.CheckFreshness(
            {
                "TestAllA": check_freshness.STATE_ENABLED,
                "TestAllB": check_freshness.STATE_ENABLED,
                "TestAllOff": check_freshness.STATE_UNSUPPORTED,
            },
            clock=clock,
        )

        clock.now = NOW + 5
        tracker.record_all_failed(check_freshness.REASON_DEPENDENCY_ERROR)
        tracker.record("TestAllOff", None)

        for check in ("TestAllA", "TestAllB"):
            assert _last_completed(check) == NOW + 5
            assert _last_success(check) == 0
            assert _failures(check, "dependency_error") == 1
        assert _last_completed("TestAllOff") is None
        assert _failures("TestAllOff", "dependency_error") == 0


class TestWatcherStartup:
    def test_check_states_report_disabled_and_unsupported_monitors(
        self, watchers: list[dcgm.DCGMWatcher], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.delitem(dcgm.DCGM_FIELDS_MONITORING, "gputemplimitmonitoringenabled")

        _watcher(watchers, thermal_margin_enabled=True, power_brake_enabled=False, uptime_limit_enabled=False)

        enabled = "gpu_health_monitor_check_enabled"
        assert _sample(enabled, {"check": "DcgmHealthWatch", "reason": "enabled"}) == 1
        assert _sample(enabled, {"check": "GpuThermalMarginWatch", "reason": "unsupported"}) == 0
        assert _sample(enabled, {"check": "GpuPowerBrakeWatch", "reason": "disabled"}) == 0
        assert _sample(enabled, {"check": "GpuUptimeLimitWatch", "reason": "disabled"}) == 0

    @pytest.mark.parametrize("imex_enabled", [False, True])
    def test_dcgm_watch_mask_reports_connectx_off_and_imex_by_setting(
        self, watchers: list[dcgm.DCGMWatcher], imex_enabled: bool
    ) -> None:
        _watcher(watchers, imex_monitoring_enabled=imex_enabled)

        watch = "gpu_health_monitor_dcgm_watch_enabled"
        assert _sample(watch, {"watch": "DCGM_HEALTH_WATCH_CONNECTX"}) == 0
        assert _sample(watch, {"watch": "DCGM_HEALTH_WATCH_IMEX"}) == (1 if imex_enabled else 0)
        assert _sample(watch, {"watch": "DCGM_HEALTH_WATCH_PCIE"}) == 1
        # The aggregate mask is not a watch of its own.
        assert _sample(watch, {"watch": "DCGM_HEALTH_WATCH_ALL"}) is None

    def test_initialize_reports_discovered_gpus_and_sets_the_reported_mask(
        self, watchers: list[dcgm.DCGMWatcher]
    ) -> None:
        watcher = _watcher(watchers)
        dcgm_group = MagicMock()
        dcgm_group.GetGpuIds.return_value = [0, 1, 2]
        watcher._create_dcgm_group_with_all_entities = MagicMock(return_value=(dcgm_group, []))
        watcher._get_gpu_identifiers = MagicMock(return_value=({}, {}))

        watcher._initialize_dcgm_monitoring(MagicMock())

        assert _sample("gpu_health_monitor_gpus_discovered", {}) == 3
        dcgm_group.health.Set.assert_called_once_with(dcgm_structs.DCGM_HEALTH_WATCH_ALL & ~0x2000 & ~0x1000)


class TestDcgmHealthWatch:
    @pytest.mark.parametrize(
        "gpu_ids, is_complete, reason",
        [([0], True, None), ([], True, "no_gpus"), ([0], False, "incomplete")],
    )
    def test_outcome(
        self, watchers: list[dcgm.DCGMWatcher], gpu_ids: list[int], is_complete: bool, reason: str | None
    ) -> None:
        watcher = _watcher(watchers)
        clock = FakeClock()
        _track(watcher, "DcgmHealthWatch", clock)
        health_status = watcher._get_health_status_dict()
        for details in health_status.values():
            details.is_complete = is_complete
        before = _failures("DcgmHealthWatch", reason) if reason else 0.0

        clock.now = NOW + 1
        watcher._record_dcgm_health_watch(health_status, gpu_ids)

        assert _last_completed("DcgmHealthWatch") == NOW + 1
        if reason is None:
            assert _last_success("DcgmHealthWatch") == NOW + 1
        else:
            assert _last_success("DcgmHealthWatch") == 0
            assert _failures("DcgmHealthWatch", reason) == before + 1


class TestThermalMarginCoverage:
    CHECK = "GpuThermalMarginWatch"

    def _thermal_watcher(
        self, watchers: list[dcgm.DCGMWatcher], min_polls: int = 1
    ) -> tuple[dcgm.DCGMWatcher, FakeClock]:
        watcher = _watcher(watchers, thermal_margin_enabled=True, thermal_margin_min_consecutive_polls=min_polls)
        watcher._field_group = MagicMock()
        watcher._read_thermal_margin_samples = MagicMock()
        clock = FakeClock(NOW + 1)
        _track(watcher, self.CHECK, clock)
        return watcher, clock

    def test_every_gpu_usable_is_a_success(self, watchers: list[dcgm.DCGMWatcher]) -> None:
        watcher, _ = self._thermal_watcher(watchers)
        watcher._read_thermal_margin_samples.return_value = _samples({0: 20, 1: 20})

        watcher._evaluate_gpu_thermal_margin(MagicMock(), MagicMock(), [0, 1])

        assert _last_success(self.CHECK) == NOW + 1

    def test_one_gpu_without_a_sample_holds_back_success_for_the_node(self, watchers: list[dcgm.DCGMWatcher]) -> None:
        watcher, _ = self._thermal_watcher(watchers)
        watcher._read_thermal_margin_samples.return_value = _samples({0: 20})
        before = _failures(self.CHECK, "invalid_sample")

        result = watcher._evaluate_gpu_thermal_margin(MagicMock(), MagicMock(), [0, 1])

        # GPU 0 is still evaluated and published; only the coverage signal fails.
        assert result is not None and result.evaluated_gpu_ids == {0}
        assert _last_completed(self.CHECK) == NOW + 1
        assert _last_success(self.CHECK) == 0
        assert _failures(self.CHECK, "invalid_sample") == before + 1

    def test_gpu_counting_toward_its_streak_had_usable_inputs(self, watchers: list[dcgm.DCGMWatcher]) -> None:
        watcher, _ = self._thermal_watcher(watchers, min_polls=3)
        watcher._read_thermal_margin_samples.return_value = _samples({0: THRESHOLD_C - 1})

        result = watcher._evaluate_gpu_thermal_margin(MagicMock(), MagicMock(), [0])

        # Not evaluated yet, so nothing is published, but the inputs were usable.
        assert result is None
        assert _last_success(self.CHECK) == NOW + 1

    def test_missing_threshold_is_missing_metadata(self, watchers: list[dcgm.DCGMWatcher]) -> None:
        watcher, _ = self._thermal_watcher(watchers)
        watcher._metadata_reader.get_slowdown_tlimit_c.side_effect = lambda gpu: None if gpu == 1 else THRESHOLD_C
        watcher._read_thermal_margin_samples.return_value = _samples({0: 20, 1: 20})
        before = _failures(self.CHECK, "missing_metadata")

        watcher._evaluate_gpu_thermal_margin(MagicMock(), MagicMock(), [0, 1])

        assert _last_success(self.CHECK) == 0
        assert _failures(self.CHECK, "missing_metadata") == before + 1

    def test_read_error_is_a_dependency_error(self, watchers: list[dcgm.DCGMWatcher]) -> None:
        watcher, _ = self._thermal_watcher(watchers)
        watcher._read_thermal_margin_samples.side_effect = RuntimeError("DCGM read failed")
        before = _failures(self.CHECK, "dependency_error")

        assert watcher._evaluate_gpu_thermal_margin(MagicMock(), MagicMock(), [0]) is None

        assert _last_completed(self.CHECK) == NOW + 1
        assert _failures(self.CHECK, "dependency_error") == before + 1

    def test_no_gpus_is_not_a_success(self, watchers: list[dcgm.DCGMWatcher]) -> None:
        watcher, _ = self._thermal_watcher(watchers)
        watcher._read_thermal_margin_samples.return_value = {}
        before = _failures(self.CHECK, "no_gpus")

        watcher._evaluate_gpu_thermal_margin(MagicMock(), MagicMock(), [])

        assert _last_success(self.CHECK) == 0
        assert _failures(self.CHECK, "no_gpus") == before + 1


class TestPowerBrakeCoverage:
    CHECK = "GpuPowerBrakeWatch"

    def test_blank_sample_on_one_gpu_fails_then_full_coverage_succeeds(self, watchers: list[dcgm.DCGMWatcher]) -> None:
        watcher = _watcher(watchers, power_brake_enabled=True)
        watcher._field_group = MagicMock()
        clock = FakeClock(NOW + 1)
        _track(watcher, self.CHECK, clock)
        before = _failures(self.CHECK, "invalid_sample")

        watcher._read_power_brake_samples = MagicMock(return_value=_samples({0: 0}))
        watcher._evaluate_gpu_power_brake(MagicMock(), MagicMock(), [0, 1])
        assert _last_success(self.CHECK) == 0
        assert _failures(self.CHECK, "invalid_sample") == before + 1

        clock.now = NOW + 2
        watcher._read_power_brake_samples = MagicMock(return_value=_samples({0: 0, 1: 0}))
        watcher._evaluate_gpu_power_brake(MagicMock(), MagicMock(), [0, 1])
        assert _last_success(self.CHECK) == NOW + 2


class TestUptimeLimitCoverage:
    CHECK = "GpuUptimeLimitWatch"

    def _uptime_watcher(self, watchers: list[dcgm.DCGMWatcher]) -> dcgm.DCGMWatcher:
        watcher = _watcher(
            watchers,
            uptime_limit_enabled=True,
            uptime_limit_affected_vbios_versions=frozenset({"97.00.82.00.4B"}),
            uptime_limit_max_uptime_hours=1.0,
            uptime_limit_stagger_hours=0.0,
            node_name="node-a",
        )
        _track(watcher, self.CHECK, FakeClock(NOW + 1))
        return watcher

    def test_unknown_vbios_past_the_limit_is_missing_metadata(
        self, watchers: list[dcgm.DCGMWatcher], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(dcgm, "_read_node_uptime_seconds", MagicMock(return_value=2 * 3600.0))
        watcher = self._uptime_watcher(watchers)
        watcher._gpu_vbios = {0: "97.00.90.00.01"}
        before = _failures(self.CHECK, "missing_metadata")

        watcher._evaluate_uptime_limit([0, 1])

        assert _last_success(self.CHECK) == 0
        assert _failures(self.CHECK, "missing_metadata") == before + 1

    def test_unreadable_uptime_is_a_dependency_error(
        self, watchers: list[dcgm.DCGMWatcher], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(dcgm, "_read_node_uptime_seconds", MagicMock(side_effect=OSError("no /proc/uptime")))
        watcher = self._uptime_watcher(watchers)
        before = _failures(self.CHECK, "dependency_error")

        assert watcher._evaluate_uptime_limit([0]) is None

        assert _failures(self.CHECK, "dependency_error") == before + 1

    def test_within_the_limit_every_gpu_is_covered(
        self, watchers: list[dcgm.DCGMWatcher], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(dcgm, "_read_node_uptime_seconds", MagicMock(return_value=60.0))
        watcher = self._uptime_watcher(watchers)

        watcher._evaluate_uptime_limit([0, 1])

        assert _last_success(self.CHECK) == NOW + 1
