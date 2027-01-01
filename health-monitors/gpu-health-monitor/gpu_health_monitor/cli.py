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
import math
import os
import click, configparser, signal, sys
import logging as log
from importlib.metadata import version as get_package_version
from threading import Event, Thread
from gpu_health_monitor.healthz import start_server as start_health_server
import csv
from .dcgm_watcher import dcgm
from .dcgm_watcher.types import DCGMWatcherConfig, HealthStatus, UPTIME_LIMIT_WATCH_NAME
from .platform_connector import platform_connector
from . import metrics
from gpu_health_monitor.metadata import MetadataReader
from gpu_health_monitor.protos import health_event_pb2 as platformconnector_pb2
from gpu_health_monitor.logger import set_default_structured_logger_with_level


def _load_dcgm_error_mapping(path: str) -> dict[str, str]:
    """Read the error code to recommended action map.

    A code missing from the map publishes as CONTACT_SUPPORT, which is fatal. A
    mapping file from before GPU_FABRIC_RECOVERY_IN_PROGRESS existed, such as an
    operator's own copy, would then turn every fabric health recovery in progress
    into a fatal event, so that code defaults to NONE. A row in the file wins.
    """
    mapping: dict[str, str] = {}
    with open(path, mode="r") as file:
        for row in csv.reader(file):
            mapping[row[0]] = row[1]
            log.debug(f"dcgm error {row[0]} dcgm_error_recommended_action {row[1]}")
    if dcgm.FABRIC_RECOVERY_ERROR_CODE not in mapping:
        log.warning(f"{path} has no row for {dcgm.FABRIC_RECOVERY_ERROR_CODE}; mapping it to NONE")
        mapping[dcgm.FABRIC_RECOVERY_ERROR_CODE] = "NONE"
    return mapping


def _parse_min_consecutive_polls(raw: str) -> dict[str, int]:
    """Parse ``CODE=N`` pairs from the INI value into a per-error-code threshold map.

    INI has no nested sections, so the chart renders the values map as a comma
    separated list. A malformed entry is logged and skipped rather than taken as a
    reason to refuse to start, since the fail-open outcome is today's behaviour for
    that one code.
    """
    thresholds: dict[str, int] = {}

    for entry in raw.split(","):
        entry = entry.strip()
        if not entry:
            continue

        code, separator, polls = entry.partition("=")
        code, polls = code.strip(), polls.strip()

        # isascii guards the isdigit/int mismatch: "²".isdigit() is True but int("²")
        # raises, which would crash startup instead of skipping the entry.
        if not separator or not code or not (polls.isascii() and polls.isdigit()):
            log.warning(f"Ignoring malformed MinConsecutivePolls entry {entry!r}; expected CODE=N")
            continue

        thresholds[code] = int(polls)

    return thresholds


SUPPRESSED_ERROR_CODE_SEVERITIES = {
    "WARN": HealthStatus.WARN,
    "FAIL": HealthStatus.FAIL,
}


def _parse_suppressed_error_codes(raw: str) -> tuple[frozenset[str], frozenset[tuple[str, HealthStatus]]]:
    """Parse SuppressedErrorCodes into plain codes and (code, severity) pairs.

    A plain entry such as ``DCGM_FR_CLOCKS_EVENT_POWER`` drops every incident with
    that code. An entry with a severity suffix such as
    ``DCGM_FR_NVLINK_ERROR_CRITICAL:WARN`` drops only the incidents that DCGM
    reports at that severity. An unknown suffix refuses to start: skipping the
    entry would report incidents the operator asked to drop, and treating it as a
    plain code would drop incidents the operator asked to keep.
    """
    codes: set[str] = set()
    severities: set[tuple[str, HealthStatus]] = set()

    for entry in raw.split(","):
        entry = entry.strip()
        if not entry:
            continue

        code, separator, severity_name = entry.partition(":")
        code = code.strip()
        if not separator:
            codes.add(code)
            continue

        severity = SUPPRESSED_ERROR_CODE_SEVERITIES.get(severity_name.strip().upper())
        if not code or severity is None:
            raise click.BadParameter(
                f"invalid entry {entry!r}; expected CODE or CODE:SEVERITY with SEVERITY one of "
                f"{', '.join(SUPPRESSED_ERROR_CODE_SEVERITIES)}",
                param_hint="dcgmhealthcheck.SuppressedErrorCodes",
            )
        severities.add((code, severity))

    # A plain entry already drops the code at every severity, so a suffixed entry
    # for the same code has no effect. Say so instead of accepting it silently.
    for code, severity in sorted(severities, key=lambda pair: (pair[0], pair[1].name)):
        if code in codes:
            log.warning(
                f"SuppressedErrorCodes entry {code}:{severity.name} has no effect because the plain entry "
                f"{code} already suppresses {code} at every severity"
            )

    return frozenset(codes), frozenset(severities)


def _parse_version_list(raw: str) -> frozenset[str]:
    """Parse a comma separated list of versions, dropping blanks."""
    return frozenset(version.strip() for version in raw.split(",") if version.strip())


@dataclasses.dataclass(frozen=True)
class UptimeLimitConfig:
    enabled: bool = False
    store_only: bool = True
    affected_vbios_versions: frozenset[str] = frozenset()
    max_uptime_hours: float = 0.0
    stagger_hours: float = 0.0


def _enabled_field_watches(thermal_margin: bool, power_brake: bool, uptime_limit: bool) -> frozenset[str]:
    """The field-based watches that report health, from their enabled settings."""
    enabled = {
        "DCGM_HEALTH_WATCH_THERMAL_MARGIN": thermal_margin,
        "DCGM_HEALTH_WATCH_POWER_BRAKE": power_brake,
        UPTIME_LIMIT_WATCH_NAME: uptime_limit,
    }
    return frozenset(watch for watch, on in enabled.items() if on)


def _parse_uptime_limit(config: configparser.ConfigParser) -> UptimeLimitConfig:
    """Read the [uptimelimit] section. A missing section disables the check.

    An enabled check without a vBIOS version or a positive limit cannot fire, so the
    monitor refuses to start rather than run without the protection the operator
    asked for.
    """
    if not config.has_section("uptimelimit"):
        return UptimeLimitConfig()

    section = config["uptimelimit"]
    uptime_limit = UptimeLimitConfig(
        enabled=section.getboolean("Enabled", fallback=False),
        store_only=section.getboolean("StoreOnly", fallback=True),
        affected_vbios_versions=_parse_version_list(section.get("AffectedVbiosVersions", fallback="")),
        max_uptime_hours=section.getfloat("MaxUptimeHours", fallback=0.0),
        stagger_hours=section.getfloat("StaggerHours", fallback=0.0),
    )
    if not uptime_limit.enabled:
        return uptime_limit

    if not uptime_limit.affected_vbios_versions:
        raise click.BadParameter(
            "must list at least one vBIOS version when the check is enabled",
            param_hint="uptimelimit.AffectedVbiosVersions",
        )
    # NaN passes a "<= 0" test and never compares greater, so the check would never fire.
    if not math.isfinite(uptime_limit.max_uptime_hours) or uptime_limit.max_uptime_hours <= 0:
        raise click.BadParameter(
            "must be a finite number greater than 0 when the check is enabled",
            param_hint="uptimelimit.MaxUptimeHours",
        )
    # A stagger of maxUptimeHours or more could give a node a limit of 0 or less. NaN
    # fails every comparison, and infinity is not less than the finite limit.
    if not 0 <= uptime_limit.stagger_hours < uptime_limit.max_uptime_hours:
        raise click.BadParameter(
            "must be a finite number of at least 0 and less than MaxUptimeHours when the check is enabled",
            param_hint="uptimelimit.StaggerHours",
        )
    return uptime_limit


def _init_event_processor(
    event_processor_name: str,
    config: platform_connector.PlatformConnectorConfig,
    exit: Event,
) -> platform_connector.PlatformConnectorEventProcessor:
    match event_processor_name:
        case platform_connector.PlatformConnectorEventProcessor.__name__:
            return platform_connector.PlatformConnectorEventProcessor(
                config=config,
                exit=exit,
            )
        case _:
            log.fatal(f"Unknown event processor {event_processor_name}")
            sys.exit(1)


@click.command()
@click.option("--dcgm-addr", type=str, help="Comma-separated host:port list where DCGM may be running", required=True)
@click.option(
    "--dcgm-mode",
    type=click.Choice(["remote", "local-managed"]),
    default="remote",
    show_default=True,
    help="DCGM connection mode. remote connects to a remote hostengine; local-managed runs an in-process embedded hostengine with a loopback listener.",
)
@click.option(
    "--dcgm-error-mapping-config-file", type=click.Path(), help="Path to dcgm errors mapping config file", required=True
)
@click.option("--config-file", type=click.Path(), help="Path to config file", required=True)
@click.option("--port", type=int, help="Port to use for metrics server", required=True)
@click.option(
    "--metrics-addr",
    type=str,
    default="0.0.0.0",
    show_default=True,
    help="Address the metrics server binds to. Use '::' for IPv6 / dual-stack clusters.",
    required=False,
)
@click.option("--verbose", type=bool, default=False, help="Enable debug logging", required=False)
@click.option("--state-file", type=click.Path(), help="gpu health monitor state file path", required=True)
@click.option(
    "--inventory-file",
    type=click.Path(),
    default="",
    help=(
        "File that keeps the GPUs the monitor saw across restarts and reboots, so that the faults of a GPU "
        "that moved or was replaced clear. It must be on storage that survives a reboot. Empty disables it."
    ),
    required=False,
)
@click.option("--dcgm-k8s-service-enabled", type=bool, help="Is DCGM K8s service Enabled", required=True)
@click.option(
    "--metadata-path",
    type=click.Path(),
    default="/var/lib/nvsentinel/gpu_metadata.json",
    help="Path to GPU metadata JSON file",
    required=False,
)
@click.option(
    "--processing-strategy",
    type=str,
    default="EXECUTE_REMEDIATION",
    help="Event processing strategy: EXECUTE_REMEDIATION or STORE_ONLY",
    required=False,
)
@click.option(
    "--platform-connector-token-path",
    type=click.Path(),
    default="",
    envvar="PLATFORM_CONNECTOR_TOKEN_PATH",
    help=(
        "Path to a projected ServiceAccount token presented as a bearer credential "
        "when publishing health events to platform-connector. Defaults to the "
        "PLATFORM_CONNECTOR_TOKEN_PATH environment variable; empty disables it."
    ),
    required=False,
)
@click.option(
    "--suppress-nvlink-down-unbridged-pcie",
    type=bool,
    default=False,
    required=False,
    help=(
        "Operator assertion that bridge-capable PCIe GPUs (A100/H100 PCIe, RTX 3090, RTX 2080 Ti) "
        "in this fleet run without NVLink bridges by design. When true, DCGM_FR_NVLINK_DOWN "
        "is suppressed on such GPUs whose metadata shows zero active NVLink links. Leave false "
        "if any pool uses NVLink bridges: an unbridged card and a card whose bridge was dead "
        "at metadata-collection time are indistinguishable, so enabling this could mask a "
        "bridge failure present at boot. GPUs with no NVLink silicon (L40, A40) always "
        "suppress DCGM_FR_NVLINK_DOWN and DCGM_FR_FABRIC_PROBE_STATE regardless of this flag."
    ),
)
def cli(
    dcgm_addr: str,
    dcgm_mode: str,
    dcgm_error_mapping_config_file: str,
    config_file: str,
    port: int,
    metrics_addr: str,
    verbose: bool,
    state_file: str,
    inventory_file: str,
    dcgm_k8s_service_enabled: bool,
    metadata_path: str,
    processing_strategy: str,
    platform_connector_token_path: str,
    suppress_nvlink_down_unbridged_pcie: bool,
) -> None:
    exit = Event()
    config = configparser.ConfigParser()
    # By default, the Python ConfigParser module reads keys case-insensitively and converts them to lowercase.
    # This is because it's designed to parse Windows INI files, which are typically case-insensitive. To overcome that,
    # added the below optionxform config.This will preserve the case of strings.
    config.optionxform = str
    config.read(config_file)
    logging_config = config["logging"]
    dcgm_config = config["dcgm"]
    cli_config = config["cli"]
    state_file_path = state_file
    node_name = os.getenv("NODE_NAME")
    if not node_name:
        log.fatal("Failed to fetch nodename from environment variable 'NODE_NAME'")
        sys.exit(1)

    # Initialize structured JSON logging
    # Version is read from package metadata (set at build time via poetry version)
    version = get_package_version("gpu-health-monitor")
    log_level = "debug" if verbose else os.getenv("LOG_LEVEL", "info")
    set_default_structured_logger_with_level("gpu-health-monitor", version, log_level)

    dcgm_errors_info_dict = _load_dcgm_error_mapping(dcgm_error_mapping_config_file)

    try:
        processing_strategy_value = platformconnector_pb2.ProcessingStrategy.Value(processing_strategy)
    except ValueError:
        valid_strategies = list(platformconnector_pb2.ProcessingStrategy.keys())
        log.fatal(f"Invalid processing_strategy '{processing_strategy}'. " f"Valid options are: {valid_strategies}")
        sys.exit(1)

    log.info(f"Event handling strategy configured to: {processing_strategy_value}")
    log.info(
        "Platform-connector token auth: %s",
        f"enabled (path={platform_connector_token_path})" if platform_connector_token_path else "disabled",
    )

    metrics.set_flag("store_only_mode", processing_strategy == "STORE_ONLY")
    metrics.set_flag("dcgm_k8s_service_enabled", dcgm_k8s_service_enabled)
    metrics.set_flag("dcgm_local_managed", dcgm_mode == "local-managed")

    log.info("Initialization completed")

    thermal_margin_enabled = False
    thermal_margin_store_only = False
    thermal_margin_min_consecutive_polls = 1
    power_brake_enabled = False
    power_brake_store_only = False
    power_brake_min_consecutive_polls = 1
    if config.has_section("dcgmfieldsmonitoring"):
        fields_monitoring_config = config["dcgmfieldsmonitoring"]
        thermal_margin_enabled = fields_monitoring_config.getboolean("gputemplimitmonitoringenabled", fallback=False)
        thermal_margin_store_only = fields_monitoring_config.getboolean("gputemplimitstoreonly", fallback=False)
        thermal_margin_min_consecutive_polls = fields_monitoring_config.getint(
            "gputemplimitminconsecutivepolls", fallback=1
        )
        log.info(
            "GpuThermalMarginWatch field monitor: enabled=%s store_only=%s min_consecutive_polls=%s",
            thermal_margin_enabled,
            thermal_margin_store_only,
            thermal_margin_min_consecutive_polls,
        )

        power_brake_enabled = fields_monitoring_config.getboolean("gpupowerbrakemonitoringenabled", fallback=False)
        power_brake_store_only = fields_monitoring_config.getboolean("gpupowerbrakestoreonly", fallback=False)
        power_brake_min_consecutive_polls = fields_monitoring_config.getint(
            "gpupowerbrakeminconsecutivepolls", fallback=1
        )
        log.info(
            "GpuPowerBrakeWatch field monitor: enabled=%s store_only=%s min_consecutive_polls=%s",
            power_brake_enabled,
            power_brake_store_only,
            power_brake_min_consecutive_polls,
        )

    # Per-check observe-only set: when store-only is enabled the new
    # GpuThermalMarginWatch emits STORE_ONLY events (persisted + exported as
    # metrics but excluded from the remediation pipeline, so no node condition
    # or cordon) while every other DCGM check keeps the process-wide strategy.
    store_only_checks = set()
    if thermal_margin_store_only:
        store_only_checks.add("GpuThermalMarginWatch")
    if power_brake_store_only:
        store_only_checks.add("GpuPowerBrakeWatch")

    uptime_limit = _parse_uptime_limit(config)
    log.info(
        "GpuUptimeLimitWatch check: enabled=%s store_only=%s",
        uptime_limit.enabled,
        uptime_limit.store_only,
    )
    if uptime_limit.enabled and uptime_limit.store_only:
        store_only_checks.add("GpuUptimeLimitWatch")

    # GpuDcgmUnresponsive recommends a node reboot, so it ships observe-only
    # and has to be turned on deliberately per fleet.
    probe_store_only = dcgm_config.getboolean("ProbeStoreOnly", fallback=True)
    if probe_store_only:
        store_only_checks.add("GpuDcgmUnresponsive")
    log.info("GpuDcgmUnresponsive check: store_only=%s", probe_store_only)

    # NVSwitch events ship observe-only. They are gated by component, not by
    # check name, because any DCGM watch can report an NVSwitch entity.
    nvswitch_store_only = dcgm_config.getboolean("NvswitchStoreOnly", fallback=True)
    log.info("NVSwitch health events: store_only=%s", nvswitch_store_only)

    store_only_checks = frozenset(store_only_checks)

    suppressed_error_codes = frozenset()
    suppressed_error_code_severities: frozenset[tuple[str, HealthStatus]] = frozenset()
    connectivity_failure_escalation_threshold = 0
    health_check_min_consecutive_polls: dict[str, int] = {}
    connectivity_failure_threshold = 1
    connectivity_success_threshold = 1
    health_watches_enabled = config.getboolean("dcgmhealthcheck", "HealthWatchesEnabled", fallback=True)
    imex_monitoring_enabled = config.getboolean("dcgmhealthcheck", "ImexMonitoringEnabled", fallback=False)
    log.info("DCGM passive health watches: enabled=%s", health_watches_enabled)
    if not health_watches_enabled and imex_monitoring_enabled:
        log.warning(
            "ImexMonitoringEnabled is true, but dcgmhealthcheck.HealthWatchesEnabled is false; "
            "all passive DCGM health watches including IMEX are disabled"
        )
    metrics.set_flag("imex_monitoring_enabled", imex_monitoring_enabled)
    if config.has_section("dcgmhealthcheck"):
        health_check_config = config["dcgmhealthcheck"]
        suppressed_error_codes_raw = health_check_config.get("SuppressedErrorCodes", fallback="")
        suppressed_error_codes, suppressed_error_code_severities = _parse_suppressed_error_codes(
            suppressed_error_codes_raw
        )
        if suppressed_error_codes:
            log.info(f"DCGM error codes suppressed via config: {sorted(suppressed_error_codes)}")
        if suppressed_error_code_severities:
            log.info(
                "DCGM error codes suppressed at one severity via config: "
                f"{sorted(f'{code}:{severity.name}' for code, severity in suppressed_error_code_severities)}"
            )

        connectivity_failure_escalation_threshold = health_check_config.getint(
            "ConnectivityFailureEscalationThreshold", fallback=0
        )
        if connectivity_failure_escalation_threshold > 0:
            log.info(
                "DCGM connectivity failures escalate to RESTART_BM after %d consecutive cycles",
                connectivity_failure_escalation_threshold,
            )

        health_check_min_consecutive_polls = _parse_min_consecutive_polls(
            health_check_config.get("MinConsecutivePolls", fallback="")
        )
        if health_check_min_consecutive_polls:
            log.info(f"DCGM incident debounce thresholds: {health_check_min_consecutive_polls}")

    if config.has_section("dcgmconnectivity"):
        connectivity_config = config["dcgmconnectivity"]
        connectivity_failure_threshold = connectivity_config.getint("FailureThreshold", fallback=1)
        connectivity_success_threshold = connectivity_config.getint("SuccessThreshold", fallback=1)
    if connectivity_failure_threshold < 1:
        raise click.BadParameter(
            "must be at least 1",
            param_hint="dcgmconnectivity.FailureThreshold",
        )
    if connectivity_success_threshold < 1:
        raise click.BadParameter(
            "must be at least 1",
            param_hint="dcgmconnectivity.SuccessThreshold",
        )
    log.info(
        "DCGM runtime connectivity debounce: failure_threshold=%d success_threshold=%d",
        connectivity_failure_threshold,
        connectivity_success_threshold,
    )

    # A remote probe hang is debounced on time unreachable, the same span the
    # cycle threshold covers for prompt failures.
    connectivity_failure_window_seconds = (
        connectivity_failure_threshold * int(dcgm_config["PollIntervalSeconds"])
        if connectivity_failure_threshold > 1
        else 0
    )

    event_processor_config = platform_connector.PlatformConnectorConfig(
        socket_path=config["eventprocessors.platformconnector"]["SocketPath"],
        node_name=node_name,
        dcgm_errors_info_dict=dcgm_errors_info_dict,
        state_file_path=state_file_path,
        inventory_file_path=inventory_file,
        metadata_path=metadata_path,
        processing_strategy=processing_strategy_value,
        store_only_checks=store_only_checks,
        nvswitch_store_only=nvswitch_store_only,
        connectivity_failure_escalation_threshold=connectivity_failure_escalation_threshold,
        connectivity_failure_threshold=connectivity_failure_threshold,
        connectivity_success_threshold=connectivity_success_threshold,
        connectivity_failure_window_seconds=connectivity_failure_window_seconds,
        dcgm_source=f"{dcgm_mode} {dcgm_addr}",
        token_path=platform_connector_token_path or None,
        enabled_field_watches=_enabled_field_watches(thermal_margin_enabled, power_brake_enabled, uptime_limit.enabled),
        health_watches_enabled=health_watches_enabled,
    )
    enabled_event_processor_names = cli_config["EnabledEventProcessors"].split(",")
    enabled_event_processors = []
    for event_processor in enabled_event_processor_names:
        enabled_event_processors.append(
            _init_event_processor(
                event_processor,
                event_processor_config,
                exit=exit,
            )
        )

    metadata_reader = MetadataReader(metadata_path)

    poll_interval = int(dcgm_config["PollIntervalSeconds"])
    # Defaults to the /healthz staleness window, so the watchdog reports at the
    # same moment the loop is declared stale. Critical event delivery is bounded
    # separately so it remains inside the liveness restart budget. DCGM does not
    # expose a documented fixed RPC timeout, so fleets should validate this
    # deadline in STORE_ONLY mode before enabling remediation. Set to 0 to disable.
    probe_deadline_seconds = dcgm_config.getfloat("ProbeDeadlineSeconds", fallback=poll_interval * 3)
    prom_server, t = start_health_server(port, staleness_seconds=poll_interval * 3, addr=metrics_addr)

    def shut_down():
        # On its own thread, not in the signal handler: the signal may land
        # while the main thread is inside a publish and holds the publisher's
        # lock, which close() needs (a no-op in socket mode).
        for event_processor in enabled_event_processors:
            event_processor.close()
        prom_server.shutdown()
        t.join()

    def process_exit_signal(signum, frame):
        exit.set()
        # A second signal must not re-enter this handler while the thread is
        # being started: Thread.start() holds a lock this handler would wait on.
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        Thread(target=shut_down, name="shutdown").start()

    signal.signal(signal.SIGTERM, process_exit_signal)
    signal.signal(signal.SIGINT, process_exit_signal)

    watcher_config = DCGMWatcherConfig(
        addr=dcgm_addr,
        poll_interval_seconds=poll_interval,
        dcgm_k8s_service_enabled=dcgm_k8s_service_enabled,
        thermal_margin_enabled=thermal_margin_enabled,
        thermal_margin_min_consecutive_polls=thermal_margin_min_consecutive_polls,
        dcgm_mode=dcgm_mode,
        suppressed_error_codes=suppressed_error_codes,
        suppressed_error_code_severities=suppressed_error_code_severities,
        suppress_unbridged_pcie_nvlink_down=suppress_nvlink_down_unbridged_pcie,
        probe_deadline_seconds=probe_deadline_seconds,
        power_brake_enabled=power_brake_enabled,
        power_brake_min_consecutive_polls=power_brake_min_consecutive_polls,
        health_check_min_consecutive_polls=health_check_min_consecutive_polls,
        imex_monitoring_enabled=imex_monitoring_enabled,
        uptime_limit_enabled=uptime_limit.enabled,
        uptime_limit_affected_vbios_versions=uptime_limit.affected_vbios_versions,
        uptime_limit_max_uptime_hours=uptime_limit.max_uptime_hours,
        uptime_limit_stagger_hours=uptime_limit.stagger_hours,
        node_name=node_name or "",
        health_watches_enabled=health_watches_enabled,
    )
    dcgm_watcher = dcgm.DCGMWatcher(
        config=watcher_config,
        callbacks=enabled_event_processors,
        metadata_reader=metadata_reader,
    )
    dcgm_watcher.start([], exit)


if __name__ == "__main__":
    cli()
