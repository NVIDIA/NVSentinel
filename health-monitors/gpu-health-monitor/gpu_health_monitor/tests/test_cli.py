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

"""Tests for the gpu-health-monitor CLI."""

from pathlib import Path
from threading import Event
from unittest.mock import MagicMock, patch

import pytest
from click import Parameter
from click.testing import CliRunner, Result

from gpu_health_monitor import cli as cli_module
import click
import configparser

from gpu_health_monitor.cli import (
    UptimeLimitConfig,
    _parse_min_consecutive_polls,
    _parse_suppressed_error_codes,
    _parse_uptime_limit,
    cli,
)
from gpu_health_monitor.dcgm_watcher.types import HealthStatus

# int.from_bytes(sha256(b"test-node").digest()[:8], "big") / 2**64, the share of
# StaggerHours by which the node "test-node" reboots early.
TEST_NODE_STAGGER_FRACTION = 0.3366570593403023


class TestParseMinConsecutivePolls:
    @pytest.mark.parametrize("raw", ["", "   ", ",", " , "])
    def test_empty_value_yields_no_thresholds(self, raw: str) -> None:
        assert _parse_min_consecutive_polls(raw) == {}

    def test_single_pair(self) -> None:
        assert _parse_min_consecutive_polls("DCGM_FR_NVLINK_DOWN=2") == {"DCGM_FR_NVLINK_DOWN": 2}

    def test_multiple_pairs_with_surrounding_whitespace(self) -> None:
        raw = " DCGM_FR_NVLINK_DOWN = 2 , DCGM_FR_PCI_REPLAY_RATE=3 "

        assert _parse_min_consecutive_polls(raw) == {
            "DCGM_FR_NVLINK_DOWN": 2,
            "DCGM_FR_PCI_REPLAY_RATE": 3,
        }

    @pytest.mark.parametrize(
        "raw",
        [
            "DCGM_FR_NVLINK_DOWN",  # no separator
            "DCGM_FR_NVLINK_DOWN=",  # no value
            "=2",  # no code
            "DCGM_FR_NVLINK_DOWN=two",  # not a number
            "DCGM_FR_NVLINK_DOWN=2.5",  # not an integer
            "DCGM_FR_NVLINK_DOWN=-2",  # negative
        ],
    )
    def test_malformed_entry_is_skipped_rather_than_fatal(self, raw: str) -> None:
        assert _parse_min_consecutive_polls(raw) == {}

    def test_malformed_entry_does_not_discard_the_valid_ones(self) -> None:
        raw = "DCGM_FR_NVLINK_DOWN=2,garbage,DCGM_FR_PCI_REPLAY_RATE=3"

        assert _parse_min_consecutive_polls(raw) == {
            "DCGM_FR_NVLINK_DOWN": 2,
            "DCGM_FR_PCI_REPLAY_RATE": 3,
        }

    def test_last_value_wins_on_a_duplicated_code(self) -> None:
        assert _parse_min_consecutive_polls("DCGM_FR_NVLINK_DOWN=2,DCGM_FR_NVLINK_DOWN=5") == {"DCGM_FR_NVLINK_DOWN": 5}


class TestParseSuppressedErrorCodes:
    @pytest.mark.parametrize("raw", ["", "   ", ",", " , "])
    def test_empty_value_suppresses_nothing(self, raw: str) -> None:
        assert _parse_suppressed_error_codes(raw) == (frozenset(), frozenset())

    def test_plain_entries_keep_their_meaning(self) -> None:
        assert _parse_suppressed_error_codes(" DCGM_FR_CLOCKS_EVENT_POWER , DCGM_FR_CLOCKS_EVENT_THERMAL ") == (
            frozenset({"DCGM_FR_CLOCKS_EVENT_POWER", "DCGM_FR_CLOCKS_EVENT_THERMAL"}),
            frozenset(),
        )

    @pytest.mark.parametrize(
        ("raw", "severity"),
        [
            ("DCGM_FR_NVLINK_ERROR_CRITICAL:WARN", HealthStatus.WARN),
            ("DCGM_FR_NVLINK_ERROR_CRITICAL:FAIL", HealthStatus.FAIL),
            (" DCGM_FR_NVLINK_ERROR_CRITICAL : warn ", HealthStatus.WARN),
        ],
    )
    def test_severity_suffix_yields_a_pair(self, raw: str, severity: HealthStatus) -> None:
        assert _parse_suppressed_error_codes(raw) == (
            frozenset(),
            frozenset({("DCGM_FR_NVLINK_ERROR_CRITICAL", severity)}),
        )

    def test_plain_and_suffixed_entries_mix(self) -> None:
        assert _parse_suppressed_error_codes("DCGM_FR_CLOCKS_EVENT_POWER,DCGM_FR_NVLINK_ERROR_CRITICAL:WARN") == (
            frozenset({"DCGM_FR_CLOCKS_EVENT_POWER"}),
            frozenset({("DCGM_FR_NVLINK_ERROR_CRITICAL", HealthStatus.WARN)}),
        )

    @pytest.mark.parametrize(
        "raw",
        [
            "DCGM_FR_NVLINK_ERROR_CRITICAL:PASS",  # not a suppressible severity
            "DCGM_FR_NVLINK_ERROR_CRITICAL:CRITICAL",  # unknown severity
            "DCGM_FR_NVLINK_ERROR_CRITICAL:",  # empty severity
            ":WARN",  # no code
            "DCGM_FR_CLOCKS_EVENT_POWER,DCGM_FR_NVLINK_ERROR_CRITICAL:WRN",  # one bad entry among good ones
        ],
    )
    def test_bad_suffix_refuses_to_start(self, raw: str) -> None:
        with pytest.raises(click.BadParameter, match="SuppressedErrorCodes|CODE:SEVERITY"):
            _parse_suppressed_error_codes(raw)

    def test_suffixed_entry_shadowed_by_a_plain_entry_is_reported(self, caplog: pytest.LogCaptureFixture) -> None:
        with caplog.at_level("WARNING"):
            result = _parse_suppressed_error_codes("DCGM_FR_NVLINK_ERROR_CRITICAL,DCGM_FR_NVLINK_ERROR_CRITICAL:WARN")

        # Both entries are kept; the plain one already drops the code at every severity.
        assert result == (
            frozenset({"DCGM_FR_NVLINK_ERROR_CRITICAL"}),
            frozenset({("DCGM_FR_NVLINK_ERROR_CRITICAL", HealthStatus.WARN)}),
        )
        warnings = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
        assert len(warnings) == 1
        assert "DCGM_FR_NVLINK_ERROR_CRITICAL:WARN has no effect" in warnings[0]

    def test_distinct_codes_are_not_reported_as_shadowed(self, caplog: pytest.LogCaptureFixture) -> None:
        with caplog.at_level("WARNING"):
            _parse_suppressed_error_codes("DCGM_FR_CLOCKS_EVENT_POWER,DCGM_FR_NVLINK_ERROR_CRITICAL:WARN")

        assert not [r for r in caplog.records if r.levelname == "WARNING"]


@pytest.mark.parametrize("custom_settings", [False, True], ids=["defaults", "configured"])
def test_cli_passes_configuration_to_watcher_and_processor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, custom_settings: bool
) -> None:
    config_file = tmp_path / "monitor.ini"
    mapping_file = tmp_path / "mapping.csv"
    state_file = tmp_path / "state"
    metadata_file = tmp_path / "metadata.json"
    socket_path = str(tmp_path / "connector.sock")
    token_path = str(tmp_path / "token") if custom_settings else ""
    state_file.write_text("test-boot-id")
    mapping_file.write_text("DCGM_FR_NVLINK_DOWN,CONTACT_SUPPORT\n")
    dcgm_options = "ProbeDeadlineSeconds=23\nProbeStoreOnly=false\nNvswitchStoreOnly=false\n" if custom_settings else ""
    config_text = (
        "[logging]\n[dcgm]\nPollIntervalSeconds=17\n"
        f"{dcgm_options}"
        "[cli]\nEnabledEventProcessors=PlatformConnectorEventProcessor\n"
        f"[eventprocessors.platformconnector]\nSocketPath={socket_path}\n"
    )
    if custom_settings:
        config_text += (
            "[dcgmfieldsmonitoring]\n"
            "gputemplimitmonitoringenabled=true\ngputemplimitstoreonly=true\ngputemplimitminconsecutivepolls=5\n"
            "gpupowerbrakemonitoringenabled=true\ngpupowerbrakeminconsecutivepolls=4\n"
            "[dcgmhealthcheck]\nImexMonitoringEnabled=true\n"
            "SuppressedErrorCodes=DCGM_FR_CONTAINED_ERROR,DCGM_FR_NVLINK_ERROR_CRITICAL:WARN\n"
            "MinConsecutivePolls=DCGM_FR_NVLINK_DOWN=3\n"
            "ConnectivityFailureEscalationThreshold=9\n"
            "[dcgmconnectivity]\nFailureThreshold=4\nSuccessThreshold=2\n"
            "[uptimelimit]\nEnabled=true\nAffectedVbiosVersions=97.00.82.00.4B, 96.00.AF.00.01\nMaxUptimeHours=1512\n"
            "StaggerHours=72\n"
        )
    config_file.write_text(config_text)
    started: list[cli_module.dcgm.DCGMWatcher] = []

    def capture_start(watcher: cli_module.dcgm.DCGMWatcher, fields: list[str], exit: Event) -> None:
        assert fields == []
        assert watcher._callbacks[0]._exit is exit
        started.append(watcher)
        watcher._callback_thread_pool.shutdown()

    monkeypatch.setattr(cli_module.dcgm.DCGMWatcher, "start", capture_start)
    monkeypatch.setattr(cli_module, "start_health_server", MagicMock(return_value=(MagicMock(), MagicMock())))
    monkeypatch.setattr(cli_module.signal, "signal", MagicMock())
    monkeypatch.setattr(cli_module, "set_default_structured_logger_with_level", MagicMock())
    monkeypatch.setattr(cli_module, "get_package_version", lambda _: "test")
    result = CliRunner().invoke(
        cli_module.cli,
        [
            "--dcgm-addr",
            "localhost:5555",
            "--dcgm-mode",
            "local-managed" if custom_settings else "remote",
            "--dcgm-error-mapping-config-file",
            str(mapping_file),
            "--config-file",
            str(config_file),
            "--port",
            "8080",
            "--state-file",
            str(state_file),
            "--dcgm-k8s-service-enabled",
            str(custom_settings),
            "--metadata-path",
            str(metadata_file),
            "--processing-strategy",
            "STORE_ONLY" if custom_settings else "EXECUTE_REMEDIATION",
            "--platform-connector-token-path",
            token_path,
            "--suppress-nvlink-down-unbridged-pcie",
            str(custom_settings),
        ],
        env={"NODE_NAME": "test-node"},
    )
    assert result.exit_code == 0, result.output or str(result.exception)
    (watcher,) = started
    assert watcher._addr == "localhost:5555"
    assert watcher._poll_interval_seconds == 17
    assert watcher._dcgm_mode == ("local-managed" if custom_settings else "remote")
    assert watcher._dcgm_k8s_service_enabled is custom_settings
    assert watcher._metadata_reader._path == str(metadata_file)
    assert watcher._thermal_margin_enabled is custom_settings
    assert watcher._thermal_margin_min_consecutive_polls == (5 if custom_settings else 1)
    assert watcher._power_brake_enabled is custom_settings
    assert watcher._power_brake_min_consecutive_polls == (4 if custom_settings else 1)
    assert watcher._imex_monitoring_enabled is custom_settings
    assert watcher._uptime_limit_enabled is custom_settings
    assert watcher._uptime_limit_vbios_versions == (
        frozenset({"97.00.82.00.4b", "96.00.af.00.01"}) if custom_settings else frozenset()
    )
    # The limit of the node comes from NODE_NAME, so the stagger offset is the one of test-node.
    assert watcher._uptime_limit_max_uptime_seconds == pytest.approx(
        (1512 - 72 * TEST_NODE_STAGGER_FRACTION) * 3600 if custom_settings else 0
    )
    assert watcher._suppress_unbridged_pcie_nvlink_down is custom_settings
    assert watcher._suppressed_error_codes == (
        frozenset({"DCGM_FR_CONTAINED_ERROR"}) if custom_settings else frozenset()
    )
    assert watcher._suppressed_error_code_severities == (
        frozenset({("DCGM_FR_NVLINK_ERROR_CRITICAL", HealthStatus.WARN)}) if custom_settings else frozenset()
    )
    assert watcher._health_check_min_consecutive_polls == ({"DCGM_FR_NVLINK_DOWN": 3} if custom_settings else {})
    assert watcher._probe_watchdog._deadline_seconds == (23 if custom_settings else 51)
    (processor,) = watcher._callbacks
    assert processor._node_name == "test-node"
    assert processor._socket_path == socket_path
    assert processor.state_file_path == str(state_file)
    assert processor._metadata_reader._path == str(metadata_file)
    assert processor.dcgm_errors_info_dict == {
        "DCGM_FR_NVLINK_DOWN": "CONTACT_SUPPORT",
        "GPU_FABRIC_RECOVERY_IN_PROGRESS": "NONE",
    }
    assert processor._token_path == (token_path or None)
    assert processor._processing_strategy == (
        cli_module.platformconnector_pb2.STORE_ONLY
        if custom_settings
        else cli_module.platformconnector_pb2.EXECUTE_REMEDIATION
    )
    assert processor._store_only_checks == frozenset(
        {"GpuThermalMarginWatch", "GpuUptimeLimitWatch"} if custom_settings else {"GpuDcgmUnresponsive"}
    )
    assert processor._nvswitch_store_only is (not custom_settings)
    assert processor._connectivity_failure_escalation_threshold == (9 if custom_settings else 0)
    assert processor._connectivity_failure_threshold == (4 if custom_settings else 1)
    assert processor._connectivity_success_threshold == (2 if custom_settings else 1)
    assert processor._connectivity_failure_window_seconds == (4 * 17 if custom_settings else 0)


def _find_option(param_name: str) -> Parameter | None:
    for param in cli.params:
        if param.name == param_name:
            return param
    return None


def test_metrics_addr_option_defaults_to_ipv4() -> None:
    """--metrics-addr exists and defaults to 0.0.0.0 (no behavior change by default)."""
    option = _find_option("metrics_addr")
    assert option is not None
    assert option.default == "0.0.0.0"
    assert option.required is False


def _write_config(tmp_path: Path) -> tuple[Path, Path]:
    config_file = tmp_path / "config.ini"
    config_file.write_text(
        "[logging]\n"
        "[dcgm]\n"
        "PollIntervalSeconds = 60\n"
        "[cli]\n"
        "EnabledEventProcessors = PlatformConnectorEventProcessor\n"
        "[eventprocessors.platformconnector]\n"
        "SocketPath = /tmp/does-not-matter.sock\n"
    )
    mapping_file = tmp_path / "dcgmerrors.csv"
    mapping_file.write_text("0,DCGM_FR_UNKNOWN\n")
    return config_file, mapping_file


def _run_cli(tmp_path: Path, extra_args: list[str]) -> tuple[Result, MagicMock, MagicMock]:
    config_file, mapping_file = _write_config(tmp_path)
    args = [
        "--dcgm-addr",
        "localhost:5555",
        "--dcgm-error-mapping-config-file",
        str(mapping_file),
        "--config-file",
        str(config_file),
        "--port",
        "2112",
        "--state-file",
        str(tmp_path / "statefile"),
        "--dcgm-k8s-service-enabled",
        "false",
        *extra_args,
    ]
    with patch("gpu_health_monitor.cli.start_health_server") as mock_start, patch(
        "gpu_health_monitor.cli._init_event_processor"
    ), patch("gpu_health_monitor.cli.dcgm.DCGMWatcher") as mock_watcher:
        mock_start.return_value = (MagicMock(), MagicMock())
        runner = CliRunner()
        result = runner.invoke(cli, args, env={"NODE_NAME": "test-node"})
    return result, mock_start, mock_watcher


def test_health_server_binds_explicit_metrics_addr(tmp_path: Path) -> None:
    """--metrics-addr :: is passed through to the health server as addr='::'."""
    result, mock_start, _ = _run_cli(tmp_path, ["--metrics-addr", "::"])
    assert result.exit_code == 0, result.output
    mock_start.assert_called_once()
    assert mock_start.call_args.args[0] == 2112
    assert mock_start.call_args.kwargs["addr"] == "::"


def test_dcgm_source_is_the_mode_and_address(tmp_path: Path) -> None:
    """The event processor learns which DCGM it counts failures of."""
    with patch("gpu_health_monitor.cli.platform_connector.PlatformConnectorConfig") as mock_config:
        result, _, _ = _run_cli(tmp_path, ["--dcgm-mode", "local-managed"])
    assert result.exit_code == 0, result.output
    assert mock_config.call_args.kwargs["dcgm_source"] == "local-managed localhost:5555"


def test_health_server_defaults_to_ipv4(tmp_path: Path) -> None:
    """Without --metrics-addr the server still binds 0.0.0.0 (backward compatible)."""
    result, mock_start, _ = _run_cli(tmp_path, [])
    assert result.exit_code == 0, result.output
    mock_start.assert_called_once()
    assert mock_start.call_args.args[0] == 2112
    assert mock_start.call_args.kwargs["addr"] == "0.0.0.0"


@pytest.mark.parametrize("node_name", [None, ""], ids=["unset", "empty"])
def test_cli_exits_when_node_name_missing_or_empty(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, node_name: str | None
) -> None:
    """CLI exits with code 1 when NODE_NAME is unset or empty."""
    monkeypatch.delenv("NODE_NAME", raising=False)
    config_file, mapping_file = _write_config(tmp_path)
    args = [
        "--dcgm-addr",
        "localhost:5555",
        "--dcgm-error-mapping-config-file",
        str(mapping_file),
        "--config-file",
        str(config_file),
        "--port",
        "2112",
        "--state-file",
        str(tmp_path / "statefile"),
        "--dcgm-k8s-service-enabled",
        "false",
    ]
    env = {} if node_name is None else {"NODE_NAME": node_name}
    with patch("gpu_health_monitor.cli.start_health_server") as mock_start, patch(
        "gpu_health_monitor.cli._init_event_processor"
    ), patch("gpu_health_monitor.cli.dcgm.DCGMWatcher") as mock_watcher:
        result = CliRunner().invoke(cli, args, env=env)
    assert result.exit_code == 1
    mock_start.assert_not_called()
    mock_watcher.assert_not_called()


def _uptime_config(body: str) -> configparser.ConfigParser:
    config = configparser.ConfigParser()
    config.optionxform = str
    config.read_string(body)
    return config


class TestParseUptimeLimit:
    def test_missing_section_disables_the_check(self) -> None:
        assert _parse_uptime_limit(_uptime_config("[dcgm]\n")) == UptimeLimitConfig()

    def test_disabled_check_is_not_validated(self) -> None:
        uptime_limit = _parse_uptime_limit(_uptime_config("[uptimelimit]\nEnabled=false\nMaxUptimeHours=0\n"))

        assert uptime_limit.enabled is False

    def test_enabled_check_is_store_only_by_default(self) -> None:
        uptime_limit = _parse_uptime_limit(
            _uptime_config(
                "[uptimelimit]\nEnabled=true\nAffectedVbiosVersions=97.00.82.00.4B,, 96.00.AF.00.01 \nMaxUptimeHours=1512\n"
            )
        )

        assert uptime_limit == UptimeLimitConfig(
            enabled=True,
            store_only=True,
            affected_vbios_versions=frozenset({"97.00.82.00.4B", "96.00.AF.00.01"}),
            max_uptime_hours=1512.0,
        )

    def test_enabled_check_without_versions_refuses_to_start(self) -> None:
        with pytest.raises(click.BadParameter, match="at least one vBIOS version"):
            _parse_uptime_limit(
                _uptime_config("[uptimelimit]\nEnabled=true\nAffectedVbiosVersions= , \nMaxUptimeHours=1512\n")
            )

    @pytest.mark.parametrize("hours", ["0", "-1", "nan", "inf", "-inf"])
    def test_enabled_check_without_finite_positive_limit_refuses_to_start(self, hours: str) -> None:
        with pytest.raises(click.BadParameter, match="finite number greater than 0"):
            _parse_uptime_limit(
                _uptime_config(
                    f"[uptimelimit]\nEnabled=true\nAffectedVbiosVersions=97.00.82.00.4B\nMaxUptimeHours={hours}\n"
                )
            )

    @pytest.mark.parametrize("stagger", ["0", "71.5", "1511.9"])
    def test_enabled_check_accepts_a_stagger_below_the_limit(self, stagger: str) -> None:
        uptime_limit = _parse_uptime_limit(
            _uptime_config(
                "[uptimelimit]\nEnabled=true\nAffectedVbiosVersions=97.00.82.00.4B\nMaxUptimeHours=1512\n"
                f"StaggerHours={stagger}\n"
            )
        )

        assert uptime_limit.stagger_hours == float(stagger)

    def test_stagger_defaults_to_zero(self) -> None:
        uptime_limit = _parse_uptime_limit(
            _uptime_config("[uptimelimit]\nEnabled=true\nAffectedVbiosVersions=97.00.82.00.4B\nMaxUptimeHours=1512\n")
        )

        assert uptime_limit.stagger_hours == 0.0

    @pytest.mark.parametrize("stagger", ["-1", "-0.5", "nan", "inf", "-inf", "1512", "2000"])
    def test_enabled_check_with_an_invalid_stagger_refuses_to_start(self, stagger: str) -> None:
        with pytest.raises(click.BadParameter, match="at least 0 and less than MaxUptimeHours"):
            _parse_uptime_limit(
                _uptime_config(
                    "[uptimelimit]\nEnabled=true\nAffectedVbiosVersions=97.00.82.00.4B\nMaxUptimeHours=1512\n"
                    f"StaggerHours={stagger}\n"
                )
            )

    def test_disabled_check_does_not_validate_the_stagger(self) -> None:
        uptime_limit = _parse_uptime_limit(_uptime_config("[uptimelimit]\nEnabled=false\nStaggerHours=-1\n"))

        assert uptime_limit.enabled is False


def test_enabled_field_watches_name_the_watches_the_platform_connector_holds() -> None:
    from gpu_health_monitor.platform_connector.platform_connector import GPU_ONLY_FIELD_HEALTH_WATCHES

    assert cli_module._enabled_field_watches(True, True, True) == GPU_ONLY_FIELD_HEALTH_WATCHES
    assert cli_module._enabled_field_watches(True, False, False) == {"DCGM_HEALTH_WATCH_THERMAL_MARGIN"}
    assert cli_module._enabled_field_watches(False, False, False) == frozenset()


@pytest.mark.parametrize(
    ("rows", "expected"),
    [
        ("DCGM_FR_FIELD_VIOLATION,RESTART_VM\n", "NONE"),
        ("DCGM_FR_FIELD_VIOLATION,RESTART_VM\nGPU_FABRIC_RECOVERY_IN_PROGRESS,CONTACT_SUPPORT\n", "CONTACT_SUPPORT"),
    ],
    ids=["missing-row-defaults-to-none", "row-wins"],
)
def test_fabric_recovery_code_is_never_left_unmapped(tmp_path: Path, rows: str, expected: str) -> None:
    mapping_file = tmp_path / "mapping.csv"
    mapping_file.write_text(rows)
    mapping = cli_module._load_dcgm_error_mapping(str(mapping_file))
    assert mapping["DCGM_FR_FIELD_VIOLATION"] == "RESTART_VM"
    assert mapping["GPU_FABRIC_RECOVERY_IN_PROGRESS"] == expected


@pytest.mark.parametrize(
    ("section_lines", "expected_enabled"),
    [
        ("", True),
        ("[dcgmhealthcheck]\nHealthWatchesEnabled=true\n", True),
        ("[dcgmhealthcheck]\nHealthWatchesEnabled=false\nImexMonitoringEnabled=true\n", False),
    ],
    ids=["default-enabled", "explicit-true", "explicit-false-overrides-imex"],
)
def test_dcgm_health_watches_enabled_wires_into_watcher_and_processor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, section_lines: str, expected_enabled: bool
) -> None:
    config_file = tmp_path / "config.ini"
    config_file.write_text(
        "[logging]\nLogFormat=%%(message)s\nDateTimeFormat=%%Y\n\n"
        "[dcgm]\nPollIntervalSeconds=15\n\n"
        "[dcgmfieldsmonitoring]\ngputemplimitmonitoringenabled=true\n\n"
        f"{section_lines}\n"
        "[eventprocessors.platformconnector]\nSocketPath=/tmp/nvsentinel.sock\n\n"
        "[cli]\nEnabledEventProcessors=PlatformConnectorEventProcessor\n"
    )
    mapping_file = tmp_path / "mapping.csv"
    mapping_file.write_text("DCGM_FR_UNKNOWN,CONTACT_SUPPORT\n")
    state_file = tmp_path / "state"
    state_file.write_text("boot-1")
    inventory_file = tmp_path / "gpu-inventory.json"
    gpu_entities = (("GPU", "0"), ("PCI", "0000:01:00.0"), ("GPU_UUID", "GPU-old"))
    cli_module.platform_connector.device_inventory.save(
        str(inventory_file),
        {
            "GPU-new": cli_module.platform_connector.device_inventory.GpuRecord(
                uuid="GPU-new", index="0", pci="0000:01:00.0"
            )
        },
        held=[
            cli_module.platform_connector.device_inventory.HeldRecovery(
                watch="DCGM_HEALTH_WATCH_PCIE", gpu_uuid="GPU-new", entities=gpu_entities
            ),
            cli_module.platform_connector.device_inventory.HeldRecovery(
                watch="DCGM_HEALTH_WATCH_THERMAL_MARGIN", gpu_uuid="GPU-new", entities=gpu_entities
            ),
        ],
    )

    started: list[cli_module.dcgm.DCGMWatcher] = []

    def capture_start(watcher: cli_module.dcgm.DCGMWatcher, fields: list[str], exit: Event) -> None:
        started.append(watcher)
        watcher._callback_thread_pool.shutdown()

    monkeypatch.setattr(cli_module.dcgm.DCGMWatcher, "start", capture_start)
    monkeypatch.setattr(cli_module, "start_health_server", MagicMock(return_value=(MagicMock(), MagicMock())))
    monkeypatch.setattr(cli_module.signal, "signal", MagicMock())
    monkeypatch.setattr(cli_module, "set_default_structured_logger_with_level", MagicMock())
    monkeypatch.setattr(cli_module, "get_package_version", lambda _: "test")

    runner = CliRunner()
    result = runner.invoke(
        cli_module.cli,
        [
            "--dcgm-addr",
            "localhost:5555",
            "--dcgm-error-mapping-config-file",
            str(mapping_file),
            "--config-file",
            str(config_file),
            "--port",
            "2112",
            "--verbose",
            "False",
            "--state-file",
            str(state_file),
            "--inventory-file",
            str(inventory_file),
            "--metadata-path",
            str(tmp_path / "metadata.json"),
            "--dcgm-k8s-service-enabled",
            "False",
        ],
        env={"NODE_NAME": "test-node"},
    )
    assert result.exit_code == 0, result.output or str(result.exception)
    (watcher,) = started
    (processor,) = watcher._callbacks
    assert watcher._health_watches_enabled is expected_enabled
    assert bool(watcher._get_health_status_dict()) is expected_enabled
    expected_held = (
        ["DCGM_HEALTH_WATCH_PCIE", "DCGM_HEALTH_WATCH_THERMAL_MARGIN"]
        if expected_enabled
        else ["DCGM_HEALTH_WATCH_THERMAL_MARGIN"]
    )
    assert [h.watch for h in processor._held_recoveries] == expected_held
