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

from threading import Event
from types import SimpleNamespace
from unittest.mock import MagicMock

import dcgm_fields
import dcgm_structs
import dcgmvalue
import pytest
from prometheus_client import REGISTRY

from gpu_health_monitor.dcgm_watcher import check_freshness, dcgm
from gpu_health_monitor.tests.test_dcgm_watcher.field_samples import field_samples

NOW = 1_800_000_000.0
THRESHOLD_C = 5
POLL_INTERVAL_SECONDS = 10
THERMAL = "GpuThermalMarginWatch"
POWER_BRAKE = "GpuPowerBrakeWatch"
HEALTH_WATCH = "DcgmHealthWatch"
UPTIME = "GpuUptimeLimitWatch"


def _sample(name: str, labels: dict[str, str]) -> float | None:
    return REGISTRY.get_sample_value(name, labels)


def _last_completed(check: str) -> float | None:
    return _sample("gpu_health_monitor_check_last_completed_timestamp_seconds", {"check": check})


def _last_success(check: str) -> float | None:
    return _sample("gpu_health_monitor_check_last_success_timestamp_seconds", {"check": check})


def _failures(check: str, reason: str) -> float:
    return _sample("gpu_health_monitor_check_failures_total", {"check": check, "reason": reason}) or 0.0


def _usec(seconds: float) -> int:
    return int(seconds * 1_000_000)


class FakeClock:
    def __init__(self, now: float = NOW) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


def _watcher(
    watchers: list[dcgm.DCGMWatcher],
    clock: FakeClock | None = None,
    callbacks: list[object] | None = None,
    **config: object,
) -> dcgm.DCGMWatcher:
    watcher = dcgm.DCGMWatcher(
        dcgm.types.DCGMWatcherConfig(
            addr="localhost:5555",
            poll_interval_seconds=POLL_INTERVAL_SECONDS,
            dcgm_k8s_service_enabled=False,
            **config,
        ),
        callbacks=callbacks or [],
        metadata_reader=MagicMock(get_slowdown_tlimit_c=MagicMock(return_value=THRESHOLD_C)),
        clock=clock or FakeClock(),
    )
    watchers.append(watcher)
    return watcher


def _fresh(values: dict[int, int], clock: FakeClock) -> dict[int, dcgm.ThermalMarginSample]:
    """Samples that DCGM took one second before the current time."""
    return field_samples(values, _usec(clock.now - 1))


class FakeFieldCache:
    """Stands in for dcgmGetValuesSince_v2 on one field.

    Like DCGM with ``max_keep_samples=1``, it keeps the newest sample of each
    GPU and returns the samples at or after the requested timestamp.
    """

    def __init__(self, field_id: int) -> None:
        self.field_id = field_id
        self.samples: dict[int, tuple[int, int]] = {}

    def read(self, _handle, _group, _field_group, since: int, callback, user_data) -> int:
        next_since = since
        for gpu_id, (timestamp, value) in self.samples.items():
            if timestamp < since:
                continue
            raw = SimpleNamespace(
                ts=timestamp, status=0, fieldId=self.field_id, fieldType=ord("i"), value=SimpleNamespace(i64=value)
            )
            assert callback(dcgm_fields.DCGM_FE_GPU, gpu_id, [raw], 1, user_data) == 0
            next_since = max(next_since, timestamp + 1)
        return next_since


def _install_field_cache(monkeypatch: pytest.MonkeyPatch, monitor: str) -> FakeFieldCache:
    cache = FakeFieldCache(dcgm.DCGM_FIELDS_MONITORING[monitor].field_id)
    monkeypatch.setattr(dcgm.dcgm_agent, "dcgmGetValuesSince_v2", cache.read, raising=False)
    monkeypatch.setattr(dcgm.dcgm_agent, "dcgmFieldValueEntityEnumeration_f", lambda callback: callback, raising=False)
    return cache


def _reconnect(watcher: dcgm.DCGMWatcher, monkeypatch: pytest.MonkeyPatch, gpu_ids: list[int]) -> None:
    """Run the monitoring setup of a new DCGM connection, with the DCGM calls replaced."""
    dcgm_group = MagicMock()
    dcgm_group.GetGpuIds.return_value = gpu_ids
    watcher._create_dcgm_group_with_all_entities = MagicMock(return_value=(dcgm_group, []))
    watcher._get_gpu_identifiers = MagicMock(return_value=({}, {}))
    monkeypatch.setattr(dcgm.pydcgm, "DcgmFieldGroup", MagicMock())
    monkeypatch.setattr(dcgm.dcgm_agent, "dcgmUpdateAllFields", MagicMock(), raising=False)
    watcher._initialize_dcgm_monitoring(MagicMock())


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

        # A failure after a success keeps the time of that success.
        clock.now = NOW + 30
        tracker.record("TestRecord", check_freshness.REASON_INVALID_SAMPLE)
        assert _last_completed("TestRecord") == NOW + 30
        assert _last_success("TestRecord") == NOW + 20
        assert _failures("TestRecord", "invalid_sample") == 2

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

    @pytest.mark.parametrize(
        "current, candidate, expected",
        [
            (None, "invalid_sample", "invalid_sample"),
            ("invalid_sample", "missing_metadata", "missing_metadata"),
            ("missing_metadata", "invalid_sample", "missing_metadata"),
            ("stale_sample", "invalid_sample", "invalid_sample"),
            ("invalid_sample", "stale_sample", "invalid_sample"),
        ],
    )
    def test_worse_reason_does_not_depend_on_order(self, current: str | None, candidate: str, expected: str) -> None:
        assert check_freshness.worse_reason(current, candidate) == expected


class TestWatcherStartup:
    def test_check_states_report_disabled_and_unsupported_monitors(
        self, watchers: list[dcgm.DCGMWatcher], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.delitem(dcgm.DCGM_FIELDS_MONITORING, "gputemplimitmonitoringenabled")

        watcher = _watcher(watchers, thermal_margin_enabled=True, power_brake_enabled=False, uptime_limit_enabled=False)

        enabled = "gpu_health_monitor_check_enabled"
        assert _sample(enabled, {"check": HEALTH_WATCH, "reason": "enabled"}) == 1
        assert _sample(enabled, {"check": THERMAL, "reason": "unsupported"}) == 0
        assert _sample(enabled, {"check": POWER_BRAKE, "reason": "disabled"}) == 0
        assert _sample(enabled, {"check": UPTIME, "reason": "disabled"}) == 0
        # The monitor runs from the same state that the metric reports.
        assert not watcher._thermal_margin_enabled
        assert not watcher._power_brake_enabled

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

    def test_disabled_health_watches_report_no_watch_and_a_disabled_check(
        self, watchers: list[dcgm.DCGMWatcher]
    ) -> None:
        watcher = _watcher(watchers, health_watches_enabled=False)
        dcgm_group = MagicMock()
        dcgm_group.GetGpuIds.return_value = [0]
        watcher._create_dcgm_group_with_all_entities = MagicMock(return_value=(dcgm_group, []))
        watcher._get_gpu_identifiers = MagicMock(return_value=({}, {}))

        watcher._initialize_dcgm_monitoring(MagicMock())

        assert _sample("gpu_health_monitor_check_enabled", {"check": HEALTH_WATCH, "reason": "disabled"}) == 0
        assert _sample("gpu_health_monitor_dcgm_watch_enabled", {"watch": "DCGM_HEALTH_WATCH_PCIE"}) == 0
        dcgm_group.health.Set.assert_not_called()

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

    def test_failed_setup_keeps_the_gpu_count_of_the_last_successful_connection(
        self, watchers: list[dcgm.DCGMWatcher], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        watcher = _watcher(watchers, thermal_margin_enabled=True)
        _reconnect(watcher, monkeypatch, [0, 1, 2])
        assert _sample("gpu_health_monitor_gpus_discovered", {}) == 3

        # The next connection discovers two GPUs, but the field watch setup fails.
        dcgm_group = MagicMock()
        dcgm_group.GetGpuIds.return_value = [0, 1]
        dcgm_group.samples.WatchFields.side_effect = RuntimeError("WatchFields failed")
        watcher._create_dcgm_group_with_all_entities = MagicMock(return_value=(dcgm_group, []))

        with pytest.raises(RuntimeError):
            watcher._initialize_dcgm_monitoring(MagicMock())

        dcgm_group.Delete.assert_called_once()
        assert _sample("gpu_health_monitor_gpus_discovered", {}) == 3


class TestDcgmHealthWatch:
    @pytest.mark.parametrize(
        "gpu_ids, is_complete, reason",
        [([0], True, None), ([], True, "no_gpus"), ([0], False, "incomplete")],
    )
    def test_outcome(
        self, watchers: list[dcgm.DCGMWatcher], gpu_ids: list[int], is_complete: bool, reason: str | None
    ) -> None:
        clock = FakeClock()
        watcher = _watcher(watchers, clock=clock)
        health_status = watcher._get_health_status_dict()
        for details in health_status.values():
            details.is_complete = is_complete
        before = _failures(HEALTH_WATCH, reason) if reason else 0.0

        clock.now = NOW + 1
        watcher._record_dcgm_health_watch(health_status, gpu_ids)

        assert _last_completed(HEALTH_WATCH) == NOW + 1
        if reason is None:
            assert _last_success(HEALTH_WATCH) == NOW + 1
        else:
            assert _last_success(HEALTH_WATCH) == 0
            assert _failures(HEALTH_WATCH, reason) == before + 1


class TestConnectivityFailure:
    def test_every_enabled_check_is_failed_before_the_callback_runs(self, watchers: list[dcgm.DCGMWatcher]) -> None:
        seen: list[float | None] = []

        class Callback:
            def dcgm_connectivity_failed(self) -> bool:
                seen.append(_last_completed(THERMAL))
                return True

        clock = FakeClock()
        watcher = _watcher(watchers, clock=clock, callbacks=[Callback()], thermal_margin_enabled=True)
        before = {check: _failures(check, "dependency_error") for check in (HEALTH_WATCH, THERMAL, POWER_BRAKE)}

        clock.now = NOW + 7
        assert watcher._report_connectivity_failed() is True

        assert seen == [NOW + 7]
        assert _failures(HEALTH_WATCH, "dependency_error") == before[HEALTH_WATCH] + 1
        assert _failures(THERMAL, "dependency_error") == before[THERMAL] + 1
        # A disabled check records nothing.
        assert _failures(POWER_BRAKE, "dependency_error") == before[POWER_BRAKE]


class TestThermalMarginCoverage:
    def _thermal_watcher(
        self, watchers: list[dcgm.DCGMWatcher], min_polls: int = 1
    ) -> tuple[dcgm.DCGMWatcher, FakeClock]:
        clock = FakeClock()
        watcher = _watcher(
            watchers, clock=clock, thermal_margin_enabled=True, thermal_margin_min_consecutive_polls=min_polls
        )
        watcher._field_group = MagicMock()
        watcher._read_thermal_margin_samples = MagicMock()
        clock.now = NOW + 1
        return watcher, clock

    def test_every_gpu_usable_is_a_success(self, watchers: list[dcgm.DCGMWatcher]) -> None:
        watcher, clock = self._thermal_watcher(watchers)
        watcher._read_thermal_margin_samples.return_value = _fresh({0: 20, 1: 20}, clock)

        watcher._evaluate_gpu_thermal_margin(MagicMock(), MagicMock(), [0, 1])

        assert _last_success(THERMAL) == NOW + 1

    def test_one_gpu_without_a_sample_holds_back_success_for_the_node(self, watchers: list[dcgm.DCGMWatcher]) -> None:
        watcher, clock = self._thermal_watcher(watchers)
        watcher._read_thermal_margin_samples.return_value = _fresh({0: 20}, clock)
        before = _failures(THERMAL, "invalid_sample")

        result = watcher._evaluate_gpu_thermal_margin(MagicMock(), MagicMock(), [0, 1])

        # GPU 0 is still evaluated and published; only the coverage signal fails.
        assert result is not None and result.evaluated_gpu_ids == {0}
        assert _last_completed(THERMAL) == NOW + 1
        assert _last_success(THERMAL) == 0
        assert _failures(THERMAL, "invalid_sample") == before + 1

    def test_gpu_counting_toward_its_streak_had_usable_inputs(self, watchers: list[dcgm.DCGMWatcher]) -> None:
        watcher, clock = self._thermal_watcher(watchers, min_polls=3)
        watcher._read_thermal_margin_samples.return_value = _fresh({0: THRESHOLD_C - 1}, clock)

        result = watcher._evaluate_gpu_thermal_margin(MagicMock(), MagicMock(), [0])

        # Not evaluated yet, so nothing is published, but the inputs were usable.
        assert result is None
        assert _last_success(THERMAL) == NOW + 1

    def test_missing_threshold_is_missing_metadata(self, watchers: list[dcgm.DCGMWatcher]) -> None:
        watcher, clock = self._thermal_watcher(watchers)
        watcher._metadata_reader.get_slowdown_tlimit_c.side_effect = lambda gpu: None if gpu == 1 else THRESHOLD_C
        watcher._read_thermal_margin_samples.return_value = _fresh({0: 20, 1: 20}, clock)
        before = _failures(THERMAL, "missing_metadata")

        watcher._evaluate_gpu_thermal_margin(MagicMock(), MagicMock(), [0, 1])

        assert _last_success(THERMAL) == 0
        assert _failures(THERMAL, "missing_metadata") == before + 1

    @pytest.mark.parametrize("gpu_ids", [[0, 1], [1, 0]])
    def test_missing_metadata_outranks_invalid_sample_in_either_gpu_order(
        self, watchers: list[dcgm.DCGMWatcher], gpu_ids: list[int]
    ) -> None:
        watcher, clock = self._thermal_watcher(watchers)
        # GPU 0 has a blank sample and GPU 1 has no threshold.
        watcher._metadata_reader.get_slowdown_tlimit_c.side_effect = lambda gpu: None if gpu == 1 else THRESHOLD_C
        watcher._read_thermal_margin_samples.return_value = _fresh({0: dcgmvalue.DCGM_INT64_BLANK, 1: 20}, clock)
        before_metadata = _failures(THERMAL, "missing_metadata")
        before_invalid = _failures(THERMAL, "invalid_sample")

        watcher._evaluate_gpu_thermal_margin(MagicMock(), MagicMock(), gpu_ids)

        # One failed attempt counts once, under the same reason for both orders.
        assert _failures(THERMAL, "missing_metadata") == before_metadata + 1
        assert _failures(THERMAL, "invalid_sample") == before_invalid

    def test_read_error_is_a_dependency_error(self, watchers: list[dcgm.DCGMWatcher]) -> None:
        watcher, _ = self._thermal_watcher(watchers)
        watcher._read_thermal_margin_samples.side_effect = RuntimeError("DCGM read failed")
        before = _failures(THERMAL, "dependency_error")

        assert watcher._evaluate_gpu_thermal_margin(MagicMock(), MagicMock(), [0]) is None

        assert _last_completed(THERMAL) == NOW + 1
        assert _failures(THERMAL, "dependency_error") == before + 1

    def test_no_gpus_is_not_a_success(self, watchers: list[dcgm.DCGMWatcher]) -> None:
        watcher, _ = self._thermal_watcher(watchers)
        watcher._read_thermal_margin_samples.return_value = {}
        before = _failures(THERMAL, "no_gpus")

        watcher._evaluate_gpu_thermal_margin(MagicMock(), MagicMock(), [])

        assert _last_success(THERMAL) == 0
        assert _failures(THERMAL, "no_gpus") == before + 1


class TestStaleFieldSamples:
    """Coverage needs a sample that DCGM took since the previous read; the health evaluation does not."""

    MONITOR = "gputemplimitmonitoringenabled"

    def _watcher(self, watchers: list[dcgm.DCGMWatcher]) -> tuple[dcgm.DCGMWatcher, FakeClock]:
        clock = FakeClock()
        watcher = _watcher(watchers, clock=clock, thermal_margin_enabled=True)
        watcher._field_group = MagicMock()
        return watcher, clock

    def _poll(self, watcher: dcgm.DCGMWatcher, gpu_ids: list[int]) -> dcgm.types.HealthDetails | None:
        return watcher._evaluate_gpu_thermal_margin(MagicMock(), MagicMock(), gpu_ids)

    def test_stale_history_at_startup_is_not_coverage(
        self, watchers: list[dcgm.DCGMWatcher], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        watcher, clock = self._watcher(watchers)
        cache = _install_field_cache(monkeypatch, self.MONITOR)
        # DCGM retained a sample from an hour ago, and the GPU produced nothing since.
        cache.samples[0] = (_usec(NOW - 3600), 20)
        clock.now = NOW + 1
        before = _failures(THERMAL, "stale_sample")

        result = self._poll(watcher, [0])

        assert _last_completed(THERMAL) == NOW + 1
        assert _last_success(THERMAL) == 0
        assert _failures(THERMAL, "stale_sample") == before + 1
        # The health evaluation still uses the sample.
        assert result is not None and result.evaluated_gpu_ids == {0}

    def test_replay_after_reconnect_is_not_coverage(
        self, watchers: list[dcgm.DCGMWatcher], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        watcher, clock = self._watcher(watchers)
        cache = _install_field_cache(monkeypatch, self.MONITOR)
        clock.now = NOW + 10
        cache.samples[0] = (_usec(NOW + 9), 20)
        self._poll(watcher, [0])
        assert _last_success(THERMAL) == NOW + 10

        # A reconnect reads the field from the start again. DCGM returns the same
        # retained sample, which is still within the freshness window.
        _reconnect(watcher, monkeypatch, [0])
        assert watcher._thermal_since_timestamp == 0
        clock.now = NOW + 20
        before = _failures(THERMAL, "stale_sample")

        result = self._poll(watcher, [0])

        assert _last_completed(THERMAL) == NOW + 20
        assert _last_success(THERMAL) == NOW + 10
        assert _failures(THERMAL, "stale_sample") == before + 1
        assert result is not None and result.evaluated_gpu_ids == {0}

    def test_replay_of_a_sample_first_seen_without_a_threshold_is_not_coverage(
        self, watchers: list[dcgm.DCGMWatcher], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        watcher, clock = self._watcher(watchers)
        cache = _install_field_cache(monkeypatch, self.MONITOR)
        threshold: dict[int, int | None] = {0: None}
        watcher._metadata_reader.get_slowdown_tlimit_c.side_effect = threshold.get
        clock.now = NOW + 10
        cache.samples[0] = (_usec(NOW + 9), 20)
        before_metadata = _failures(THERMAL, "missing_metadata")
        self._poll(watcher, [0])
        assert _failures(THERMAL, "missing_metadata") == before_metadata + 1

        # The threshold is known now, but after a reconnect DCGM returns the same
        # retained sample. It is not new, so it does not count.
        threshold[0] = THRESHOLD_C
        _reconnect(watcher, monkeypatch, [0])
        clock.now = NOW + 20
        before_stale = _failures(THERMAL, "stale_sample")

        result = self._poll(watcher, [0])

        assert _last_success(THERMAL) == 0
        assert _failures(THERMAL, "stale_sample") == before_stale + 1
        assert result is not None and result.evaluated_gpu_ids == {0}

    def test_sample_dated_ahead_of_the_clock_is_not_coverage_and_does_not_block_later_samples(
        self, watchers: list[dcgm.DCGMWatcher], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        watcher, clock = self._watcher(watchers)
        cache = _install_field_cache(monkeypatch, self.MONITOR)
        window = dcgm.FIELD_SAMPLE_FRESHNESS_POLL_INTERVALS * POLL_INTERVAL_SECONDS
        clock.now = NOW + 10
        cache.samples[0] = (_usec(clock.now + window + 1), 20)
        before = _failures(THERMAL, "stale_sample")

        result = self._poll(watcher, [0])

        assert _last_success(THERMAL) == 0
        assert _failures(THERMAL, "stale_sample") == before + 1
        assert result is not None and result.evaluated_gpu_ids == {0}

        # The next sample has a correct time. The future sample did not move the
        # boundary, so this sample counts.
        _reconnect(watcher, monkeypatch, [0])
        clock.now = NOW + 20
        cache.samples[0] = (_usec(NOW + 19), 20)
        self._poll(watcher, [0])

        assert _last_success(THERMAL) == NOW + 20

    def test_new_sample_after_reconnect_is_coverage(
        self, watchers: list[dcgm.DCGMWatcher], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        watcher, clock = self._watcher(watchers)
        cache = _install_field_cache(monkeypatch, self.MONITOR)
        clock.now = NOW + 10
        cache.samples[0] = (_usec(NOW + 9), 20)
        self._poll(watcher, [0])

        _reconnect(watcher, monkeypatch, [0])
        clock.now = NOW + 20
        cache.samples[0] = (_usec(NOW + 19), 20)
        self._poll(watcher, [0])

        assert _last_success(THERMAL) == NOW + 20

    def test_fresh_samples_with_unchanged_values_are_coverage(
        self, watchers: list[dcgm.DCGMWatcher], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        watcher, clock = self._watcher(watchers)
        cache = _install_field_cache(monkeypatch, self.MONITOR)
        before = _failures(THERMAL, "stale_sample")

        for poll in (1, 2, 3):
            clock.now = NOW + 10 * poll
            cache.samples[0] = (_usec(clock.now - 1), 20)
            self._poll(watcher, [0])
            assert _last_success(THERMAL) == clock.now

        assert _failures(THERMAL, "stale_sample") == before

    def test_sample_past_the_freshness_window_is_not_coverage(
        self, watchers: list[dcgm.DCGMWatcher], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        watcher, clock = self._watcher(watchers)
        cache = _install_field_cache(monkeypatch, self.MONITOR)
        window = dcgm.FIELD_SAMPLE_FRESHNESS_POLL_INTERVALS * POLL_INTERVAL_SECONDS
        clock.now = NOW + 100
        cache.samples[0] = (_usec(clock.now - window), 20)
        self._poll(watcher, [0])
        assert _last_success(THERMAL) == NOW + 100

        clock.now = NOW + 200
        cache.samples[0] = (_usec(clock.now - window - 1), 20)
        before = _failures(THERMAL, "stale_sample")
        self._poll(watcher, [0])

        assert _last_success(THERMAL) == NOW + 100
        assert _failures(THERMAL, "stale_sample") == before + 1


class TestPowerBrakeCoverage:
    def _brake_watcher(self, watchers: list[dcgm.DCGMWatcher]) -> tuple[dcgm.DCGMWatcher, FakeClock]:
        clock = FakeClock()
        watcher = _watcher(watchers, clock=clock, power_brake_enabled=True)
        watcher._field_group = MagicMock()
        clock.now = NOW + 1
        return watcher, clock

    @pytest.mark.parametrize("gpu1_sample", ["absent", "blank"])
    def test_unusable_sample_on_one_gpu_fails_then_full_coverage_succeeds(
        self, watchers: list[dcgm.DCGMWatcher], gpu1_sample: str
    ) -> None:
        watcher, clock = self._brake_watcher(watchers)
        before = _failures(POWER_BRAKE, "invalid_sample")

        first = {0: 0} if gpu1_sample == "absent" else {0: 0, 1: dcgmvalue.DCGM_INT64_BLANK}
        watcher._read_power_brake_samples = MagicMock(return_value=_fresh(first, clock))
        watcher._evaluate_gpu_power_brake(MagicMock(), MagicMock(), [0, 1])
        assert _last_success(POWER_BRAKE) == 0
        assert _failures(POWER_BRAKE, "invalid_sample") == before + 1

        clock.now = NOW + 11
        watcher._read_power_brake_samples = MagicMock(return_value=_fresh({0: 0, 1: 0}, clock))
        watcher._evaluate_gpu_power_brake(MagicMock(), MagicMock(), [0, 1])
        assert _last_success(POWER_BRAKE) == NOW + 11

    def test_stale_sample_is_not_coverage(self, watchers: list[dcgm.DCGMWatcher]) -> None:
        watcher, clock = self._brake_watcher(watchers)
        before = _failures(POWER_BRAKE, "stale_sample")
        watcher._read_power_brake_samples = MagicMock(
            return_value=field_samples({0: dcgm.HW_POWER_BRAKE_REASON_BIT}, _usec(NOW - 3600))
        )

        result = watcher._evaluate_gpu_power_brake(MagicMock(), MagicMock(), [0])

        assert _last_success(POWER_BRAKE) == 0
        assert _failures(POWER_BRAKE, "stale_sample") == before + 1
        # The health evaluation still uses the sample.
        assert result is not None and result.status == dcgm.types.HealthStatus.FAIL


class TestUptimeLimitCoverage:
    def _uptime_watcher(self, watchers: list[dcgm.DCGMWatcher]) -> dcgm.DCGMWatcher:
        clock = FakeClock()
        watcher = _watcher(
            watchers,
            clock=clock,
            uptime_limit_enabled=True,
            uptime_limit_affected_vbios_versions=frozenset({"97.00.82.00.4B"}),
            uptime_limit_max_uptime_hours=1.0,
            uptime_limit_stagger_hours=0.0,
            node_name="node-a",
        )
        clock.now = NOW + 1
        return watcher

    def test_unknown_vbios_past_the_limit_is_missing_metadata(
        self, watchers: list[dcgm.DCGMWatcher], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(dcgm, "_read_node_uptime_seconds", MagicMock(return_value=2 * 3600.0))
        watcher = self._uptime_watcher(watchers)
        watcher._gpu_vbios = {0: "97.00.90.00.01"}
        before = _failures(UPTIME, "missing_metadata")

        watcher._evaluate_uptime_limit([0, 1])

        assert _last_success(UPTIME) == 0
        assert _failures(UPTIME, "missing_metadata") == before + 1

    def test_unreadable_uptime_is_a_dependency_error(
        self, watchers: list[dcgm.DCGMWatcher], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(dcgm, "_read_node_uptime_seconds", MagicMock(side_effect=OSError("no /proc/uptime")))
        watcher = self._uptime_watcher(watchers)
        before = _failures(UPTIME, "dependency_error")

        assert watcher._evaluate_uptime_limit([0]) is None

        assert _failures(UPTIME, "dependency_error") == before + 1

    def test_within_the_limit_every_gpu_is_covered(
        self, watchers: list[dcgm.DCGMWatcher], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(dcgm, "_read_node_uptime_seconds", MagicMock(return_value=60.0))
        watcher = self._uptime_watcher(watchers)

        watcher._evaluate_uptime_limit([0, 1])

        assert _last_success(UPTIME) == NOW + 1


class TestPollLoopLifecycle:
    """Runs the polling loop of DCGMWatcher.start() through a disconnect and a reconnect."""

    CHECKS = (HEALTH_WATCH, THERMAL, POWER_BRAKE, UPTIME)

    def test_poll_disconnect_reconnect_poll(
        self, watchers: list[dcgm.DCGMWatcher], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(dcgm, "_read_node_uptime_seconds", MagicMock(return_value=60.0))
        clock = FakeClock()
        # (event, time, {check: (last_completed, last_success)}) at each publish and connectivity failure.
        snapshots: list[tuple[str, float, dict[str, tuple[float | None, float | None]]]] = []
        checks = self.CHECKS

        def snapshot(event: str) -> None:
            snapshots.append(
                (event, clock.now, {check: (_last_completed(check), _last_success(check)) for check in checks})
            )

        class Callback:
            def dcgm_connectivity_failed(self) -> bool:
                snapshot("connectivity_failed")
                return True

        watcher = _watcher(
            watchers,
            clock=clock,
            callbacks=[Callback()],
            thermal_margin_enabled=True,
            power_brake_enabled=True,
            uptime_limit_enabled=True,
            uptime_limit_affected_vbios_versions=frozenset({"97.00.82.00.4B"}),
            uptime_limit_max_uptime_hours=1.0,
            uptime_limit_stagger_hours=0.0,
            node_name="node-a",
        )

        def initialize(_handle: object) -> tuple[MagicMock, list[int], list[int], dict[int, str]]:
            watcher._field_group = MagicMock()
            return MagicMock(), [0], [], {}

        watcher._get_dcgm_handle = MagicMock(return_value=MagicMock())
        watcher._initialize_dcgm_monitoring = MagicMock(side_effect=initialize)
        # Polls: connect, healthy poll, connectivity failure, reconnect, healthy poll.
        watcher._perform_health_check = MagicMock(side_effect=[({}, True), ({}, False), ({}, True)])
        watcher._read_thermal_margin_samples = MagicMock(side_effect=lambda *_: _fresh({0: 20}, clock))
        watcher._read_power_brake_samples = MagicMock(side_effect=lambda *_: _fresh({0: 0}, clock))
        watcher._refresh_gpu_vbios = MagicMock()
        watcher._read_gpu_identities = MagicMock()
        watcher._cleanup_dcgm_resources = MagicMock()
        watcher._fire_callback_funcs = MagicMock(side_effect=lambda func_name, _args: snapshot(func_name))

        def wait(_timeout: float) -> bool:
            clock.now += POLL_INTERVAL_SECONDS
            return False

        exit_event = MagicMock(spec=Event)
        exit_event.is_set.side_effect = [False] * 5 + [True]
        exit_event.wait.side_effect = wait
        before = {check: _failures(check, "dependency_error") for check in self.CHECKS}

        watcher.start([], exit_event)

        # The clock advances one poll interval per loop iteration: connect at +10,
        # poll at +20, connectivity failure at +30, reconnect at +40, poll at +50.
        first_poll, failure, last_poll = NOW + 20, NOW + 30, NOW + 50
        assert [(event, at) for event, at, _ in snapshots] == [
            ("health_event_occurred", first_poll),
            ("connectivity_failed", failure),
            ("health_event_occurred", last_poll),
        ]
        for check in self.CHECKS:
            assert snapshots[0][2][check] == (first_poll, first_poll), check
            # The failure advances completion but not success, before the callback runs.
            assert snapshots[1][2][check] == (failure, first_poll), check
            assert snapshots[2][2][check] == (last_poll, last_poll), check
            assert _failures(check, "dependency_error") == before[check] + 1, check
        assert watcher._initialize_dcgm_monitoring.call_count == 2
