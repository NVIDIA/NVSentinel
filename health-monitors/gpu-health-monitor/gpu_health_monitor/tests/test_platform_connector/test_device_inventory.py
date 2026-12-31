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

import json
import os
import tempfile
import unittest
import unittest.mock
from threading import Event
from typing import Any

from gpu_health_monitor.dcgm_watcher import types as dcgmtypes
from gpu_health_monitor.platform_connector import device_inventory, platform_connector
from gpu_health_monitor.protos import health_event_pb2 as platformconnector_pb2

GpuRecord = device_inventory.GpuRecord
HeldRecovery = device_inventory.HeldRecovery

A0 = GpuRecord(uuid="GPU-aaaa", index="0", pci="0000:17:00.0")
B1 = GpuRecord(uuid="GPU-bbbb", index="1", pci="0000:2a:00.0")


class TestCompare(unittest.TestCase):
    def test_compare(self) -> None:
        cases: list[dict[str, Any]] = [
            {
                "name": "unchanged GPU sends nothing",
                "stored": [A0, B1],
                "current": [A0, B1],
                "recoveries": [],
                "inventory": [A0, B1],
            },
            {
                "name": "moved GPU sends its stored entities",
                "stored": [A0, B1],
                "current": [GpuRecord(uuid="GPU-aaaa", index="1", pci="0000:2a:00.0")],
                # B is missing and only a GPU that was already known took its slot, so B stays.
                "recoveries": [A0.entities()],
                "inventory": [GpuRecord(uuid="GPU-aaaa", index="1", pci="0000:2a:00.0"), B1],
            },
            {
                "name": "index moved after another GPU fell off the bus",
                "stored": [A0, B1],
                "current": [GpuRecord(uuid="GPU-bbbb", index="0", pci="0000:2a:00.0")],
                "recoveries": [B1.entities()],
                # A is missing and no new GPU took its slot, so it stays.
                "inventory": [A0, GpuRecord(uuid="GPU-bbbb", index="0", pci="0000:2a:00.0")],
            },
            {
                "name": "replaced GPU sends the old GPU's stored entities",
                "stored": [A0, B1],
                "current": [GpuRecord(uuid="GPU-cccc", index="0", pci="0000:17:00.0"), B1],
                "recoveries": [A0.entities()],
                "inventory": [GpuRecord(uuid="GPU-cccc", index="0", pci="0000:17:00.0"), B1],
            },
            {
                "name": "missing GPU with an empty slot sends nothing and stays in the inventory",
                "stored": [A0, B1],
                "current": [B1],
                "recoveries": [],
                "inventory": [A0, B1],
            },
            {
                "name": "a new GPU in another slot does not replace a missing GPU",
                "stored": [A0],
                "current": [GpuRecord(uuid="GPU-cccc", index="1", pci="0000:2a:00.0")],
                "recoveries": [],
                "inventory": [A0, GpuRecord(uuid="GPU-cccc", index="1", pci="0000:2a:00.0")],
            },
        ]
        for case in cases:
            with self.subTest(case["name"]):
                result = device_inventory.compare(
                    {gpu.uuid: gpu for gpu in case["stored"]}, {gpu.uuid: gpu for gpu in case["current"]}
                )
                self.assertEqual([r.entities for r in result.recoveries], case["recoveries"])
                self.assertEqual(result.inventory, {gpu.uuid: gpu for gpu in case["inventory"]})

    def test_entities_are_in_reported_order(self) -> None:
        self.assertEqual(A0.entities(), (("GPU", "0"), ("PCI", "0000:17:00.0"), ("GPU_UUID", "GPU-aaaa")))


class TestLoadSave(unittest.TestCase):
    def setUp(self) -> None:
        self.dir = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.dir.name, "gpu-inventory.json")

    def tearDown(self) -> None:
        self.dir.cleanup()

    def test_round_trip(self) -> None:
        self.assertTrue(device_inventory.save(self.path, {A0.uuid: A0, B1.uuid: B1}))
        self.assertEqual(device_inventory.load(self.path).gpus, {A0.uuid: A0, B1.uuid: B1})

    def test_unreadable_inventory_counts_as_none(self) -> None:
        cases = {
            "missing file": None,
            "not json": "{",
            "unknown version": json.dumps({"version": 99, "gpus": []}),
            "gpus not a list": json.dumps({"version": 1, "gpus": {}}),
        }
        for name, content in cases.items():
            with self.subTest(name):
                if content is not None:
                    with open(self.path, "w") as f:
                        f.write(content)
                elif os.path.exists(self.path):
                    os.remove(self.path)
                stored = device_inventory.load(self.path)
                self.assertIsNone(stored.gpus)
                # Only a file in JSON can still hold recoveries.
                self.assertEqual(stored.unreadable, name in ("unknown version", "gpus not a list"))

    def test_round_trip_with_held_recoveries(self) -> None:
        held = [HeldRecovery(watch="DCGM_HEALTH_WATCH_PCIE", gpu_uuid="GPU-cccc", entities=A0.entities())]
        self.assertTrue(device_inventory.save(self.path, {A0.uuid: A0}, held))
        self.assertEqual(device_inventory.load(self.path), device_inventory.Stored(gpus={A0.uuid: A0}, held=held))

    def test_held_recovery_with_a_malformed_entity_is_dropped(self) -> None:
        entry = {"watch": "DCGM_HEALTH_WATCH_PCIE", "gpu_uuid": "GPU-cccc"}
        cases = {
            "entity of three parts": [["GPU", "0"], ["PCI", "0000:17:00.0", "x"]],
            "entity value not a string": [["GPU", "0"], ["PCI", 17]],
            "entity not a list": [["GPU", "0"], "PCI"],
        }
        for name, entities in cases.items():
            with self.subTest(name):
                with open(self.path, "w") as f:
                    json.dump({"version": 1, "gpus": [], "held": [dict(entry, entities=entities)]}, f)
                self.assertEqual(device_inventory.load(self.path).held, [])

    def test_held_recoveries_of_an_unknown_version_are_ignored(self) -> None:
        held = {"watch": "DCGM_HEALTH_WATCH_PCIE", "gpu_uuid": "GPU-cccc", "entities": [["GPU", "0"]]}
        with open(self.path, "w") as f:
            json.dump({"version": 99, "gpus": [], "held": [held]}, f)
        self.assertEqual(device_inventory.load(self.path), device_inventory.Stored(gpus=None, held=[], unreadable=True))

    def test_save_syncs_the_file_before_replacing_it(self) -> None:
        with unittest.mock.patch.object(device_inventory.os, "fsync", wraps=os.fsync) as fsync:
            self.assertTrue(device_inventory.save(self.path, {A0.uuid: A0}))
        fsync.assert_called_once()

    def test_save_to_missing_directory_fails(self) -> None:
        self.assertFalse(device_inventory.save(os.path.join(self.dir.name, "missing", "inventory.json"), {}))


def _metadata(gpus: list[GpuRecord]) -> dict[str, Any]:
    return {
        "version": "1.0",
        "timestamp": "2026-12-01T10:00:00Z",
        "node_name": "test-node",
        "chassis_serial": "CHASSIS-12345",
        "gpus": [
            {
                "gpu_id": int(gpu.index),
                "uuid": gpu.uuid,
                "pci_address": gpu.pci,
                "serial_number": f"SN-{gpu.uuid}",
                "device_name": "NVIDIA A100",
                "nvlinks": [],
            }
            for gpu in gpus
        ],
        "nvswitches": [],
    }


class TestProcessorInventory(unittest.TestCase):
    """The processor compares the stored inventory on its first poll and stores the new one after the send."""

    def setUp(self) -> None:
        patch = unittest.mock.patch.dict(
            os.environ, {k: v for k, v in os.environ.items() if not k.startswith("HEALTH_PUBLISH_")}, clear=True
        )
        patch.start()
        self.addCleanup(patch.stop)
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        self.inventory_path = os.path.join(self.dir.name, "gpu-inventory.json")
        self.metadata_path = os.path.join(self.dir.name, "metadata.json")
        self.sent: list[list[platformconnector_pb2.HealthEvent]] = []
        self.send_result = True

    def _processor(
        self,
        gpus: list[GpuRecord],
        enabled_field_watches: frozenset[str] = platform_connector.GPU_ONLY_FIELD_HEALTH_WATCHES,
    ) -> platform_connector.PlatformConnectorEventProcessor:
        with open(self.metadata_path, "w") as f:
            json.dump(_metadata(gpus), f)
        processor = platform_connector.PlatformConnectorEventProcessor(
            config=platform_connector.PlatformConnectorConfig(
                socket_path="/tmp/nvsentinel-inventory-test.sock",
                node_name="node1",
                dcgm_errors_info_dict={"GPU_ERROR": "COMPONENT_RESET"},
                state_file_path=os.path.join(self.dir.name, "statefile"),
                metadata_path=self.metadata_path,
                processing_strategy=platformconnector_pb2.EXECUTE_REMEDIATION,
                inventory_file_path=self.inventory_path,
                enabled_field_watches=enabled_field_watches,
            ),
            exit=Event(),
        )

        def send(
            events: list[platformconnector_pb2.HealthEvent], delivery_timeout_seconds: float | None = None
        ) -> bool:
            self.sent.append(list(events))
            return self.send_result

        processor.send_health_event_with_retries = send

        # The watcher passes the GPU identities that DCGM reports for the current boot.
        identities = {int(gpu.index): dcgmtypes.GpuIdentity(uuid=gpu.uuid, pci=gpu.pci) for gpu in gpus}
        occurred = processor.health_event_occurred

        def health_event_occurred(
            health_details: dict[str, dcgmtypes.HealthDetails],
            gpu_ids: list[int],
            switch_ids: list[int] | None = None,
            gpu_identities: dict[int, dcgmtypes.GpuIdentity] | None = identities,
        ) -> None:
            occurred(health_details, gpu_ids, switch_ids, gpu_identities)

        processor.health_event_occurred = health_event_occurred
        return processor

    @staticmethod
    def _poll(failing_gpu: int | None = None) -> dict[str, dcgmtypes.HealthDetails]:
        failures = (
            {failing_gpu: [dcgmtypes.ErrorDetails(code="GPU_ERROR", message="GPU failed")]}
            if failing_gpu is not None
            else {}
        )
        return {
            "DCGM_HEALTH_WATCH_PCIE": dcgmtypes.HealthDetails(
                status=dcgmtypes.HealthStatus.FAIL if failures else dcgmtypes.HealthStatus.PASS,
                entity_failures=failures,
            )
        }

    def _gpu_sends(self) -> list[list[platformconnector_pb2.HealthEvent]]:
        """The sends of GPU check events, without the DCGM connectivity events that a poll sends on its own."""
        return [
            [event for event in batch if event.checkName == "GpuPcieWatch"]
            for batch in self.sent
            if any(event.checkName == "GpuPcieWatch" for event in batch)
        ]

    @staticmethod
    def _entities(event: platformconnector_pb2.HealthEvent) -> tuple[tuple[str, str], ...]:
        return tuple((entity.entityType, entity.entityValue) for entity in event.entitiesImpacted)

    def test_replaced_gpu_reports_new_fault_before_clearing_old_entities(self) -> None:
        device_inventory.save(self.inventory_path, {A0.uuid: A0})
        new_gpu = GpuRecord(uuid="GPU-cccc", index="0", pci="0000:17:00.0")
        processor = self._processor([new_gpu])

        processor.health_event_occurred(self._poll(failing_gpu=0), [0])

        events = self._gpu_sends()[0]
        self.assertFalse(events[0].isHealthy)
        self.assertEqual(self._entities(events[0]), new_gpu.entities())
        old = [event for event in events if self._entities(event) == A0.entities()]
        self.assertEqual(len(old), 1)
        self.assertTrue(old[0].isHealthy)
        self.assertEqual(list(old[0].errorCode), [])
        self.assertEqual(old[0].checkName, "GpuPcieWatch")
        self.assertGreater(events.index(old[0]), 0)
        self.assertEqual(device_inventory.load(self.inventory_path).gpus, {new_gpu.uuid: new_gpu})

    def test_replaced_gpu_fault_published_by_index_is_published_again_before_old_entities_clear(self) -> None:
        """B replaces A and fails before its UUID is known, so its fault names only GPU 0. A's recovery names
        GPU 0 too, so it would clear B's fault. B's fault is published again with B's entities before it."""
        device_inventory.save(self.inventory_path, {A0.uuid: A0})
        new_gpu = GpuRecord(uuid="GPU-cccc", index="0", pci="0000:17:00.0")
        processor = self._processor([new_gpu])
        # Neither DCGM nor the metadata file names the GPU yet.
        with open(self.metadata_path, "w") as f:
            json.dump(_metadata([]), f)

        processor.health_event_occurred(self._poll(failing_gpu=0), [0], gpu_identities=None)
        [index_only] = self._gpu_sends()[-1]
        self.assertEqual(self._entities(index_only), (("GPU", "0"),))
        self.assertEqual(index_only.recommendedAction, platformconnector_pb2.RESTART_VM)

        processor.health_event_occurred(self._poll(failing_gpu=0), [0])
        events = self._gpu_sends()[-1]
        self.assertEqual(
            [(e.isHealthy, self._entities(e)) for e in events], [(False, new_gpu.entities()), (True, A0.entities())]
        )
        self.assertEqual(events[0].recommendedAction, platformconnector_pb2.RESTART_VM)
        self.assertEqual(list(events[0].errorCode), ["GPU_ERROR"])

        # The fault is published once with B's entities, and its recovery names both published lists.
        processor.health_event_occurred(self._poll(failing_gpu=0), [0])
        self.assertEqual(len(self._gpu_sends()), 2)
        processor.health_event_occurred(self._poll(), [0])
        recoveries = self._gpu_sends()[-1]
        self.assertTrue(all(e.isHealthy for e in recoveries))
        self.assertEqual({self._entities(e) for e in recoveries}, {(("GPU", "0"),), new_gpu.entities()})

    def test_fault_published_by_index_is_not_published_again_without_a_held_recovery(self) -> None:
        """With no GPU replaced, a fault published before the GPU's UUID was known is not published again when
        the UUID becomes known: another actionable event could start a second remediation of the same fault."""
        device_inventory.save(self.inventory_path, {A0.uuid: A0})
        processor = self._processor([A0])
        with open(self.metadata_path, "w") as f:
            json.dump(_metadata([]), f)

        processor.health_event_occurred(self._poll(failing_gpu=0), [0], gpu_identities=None)
        [index_only] = self._gpu_sends()[-1]
        self.assertEqual(self._entities(index_only), (("GPU", "0"),))

        processor.health_event_occurred(self._poll(failing_gpu=0), [0])
        self.assertEqual(len(self._gpu_sends()), 1)

        processor.health_event_occurred(self._poll(), [0])
        self.assertEqual([self._entities(e) for e in self._gpu_sends()[-1]], [(("GPU", "0"),)])

    THERMAL = "DCGM_HEALTH_WATCH_THERMAL_MARGIN"
    # A moves from index 0 to index 1. B is now at index 0.
    MOVED_A = GpuRecord(uuid=A0.uuid, index="1", pci="0000:2a:00.0")
    B0 = GpuRecord(uuid="GPU-cccc", index="0", pci="0000:17:00.0")

    def _thermal_poll(self, evaluated: set[int], failing: frozenset[int] = frozenset()) -> dict[str, Any]:
        poll = self._poll()
        poll[self.THERMAL] = dcgmtypes.HealthDetails(
            status=dcgmtypes.HealthStatus.FAIL if failing else dcgmtypes.HealthStatus.PASS,
            entity_failures={gpu: [dcgmtypes.ErrorDetails(code="GPU_ERROR", message="GPU too hot")] for gpu in failing},
            evaluated_gpu_ids=evaluated,
        )
        return poll

    def _thermal_events(self, batch: list[platformconnector_pb2.HealthEvent]) -> list[tuple[bool, Any]]:
        """The thermal events, without the healthy event that A's first sample at index 1 sends."""
        return [
            (e.isHealthy, self._entities(e))
            for e in batch
            if e.checkName == "GpuThermalMarginWatch" and self._entities(e) != self.MOVED_A.entities()
        ]

    def _thermal_held(self) -> bool:
        return self.THERMAL in {h.watch for h in device_inventory.load(self.inventory_path).held}

    def _moved_gpu_with_index_only_fault_at_its_old_index(self) -> platform_connector.PlatformConnectorEventProcessor:
        """A moved from index 0 to index 1. B, now at index 0, fails the thermal check before DCGM reports GPU
        identities, so its fault names only GPU 0. A poll then samples A but skips B."""
        device_inventory.save(self.inventory_path, {A0.uuid: A0})
        processor = self._processor([self.B0, self.MOVED_A])
        with open(self.metadata_path, "w") as f:
            json.dump(_metadata([]), f)
        processor.health_event_occurred(self._thermal_poll({0}, failing=frozenset({0})), [0, 1], gpu_identities=None)
        self.assertEqual(self._thermal_events(self.sent[-1]), [(False, (("GPU", "0"),))])

        processor.health_event_occurred(self._thermal_poll({1}), [0, 1])
        return processor

    def test_held_recovery_waits_while_it_would_clear_a_skipped_gpus_index_only_fault(self) -> None:
        """A's recovery names GPU 0, so it would clear B's index-only fault while B can still fail."""
        self._moved_gpu_with_index_only_fault_at_its_old_index()

        self.assertNotIn((True, A0.entities()), self._thermal_events(self.sent[-1]))
        self.assertTrue(self._thermal_held())
        # The PCIe check reported both GPUs and has no fault that A's recovery would clear.
        self.assertIn(A0.entities(), [self._entities(e) for e in self._gpu_sends()[-1] if e.isHealthy])

    def test_held_recovery_goes_out_after_the_skipped_gpus_fault_is_published_with_its_identity(self) -> None:
        processor = self._moved_gpu_with_index_only_fault_at_its_old_index()

        processor.health_event_occurred(self._thermal_poll({0, 1}, failing=frozenset({0})), [0, 1])
        self.assertEqual(self._thermal_events(self.sent[-1]), [(False, self.B0.entities()), (True, A0.entities())])
        self.assertFalse(self._thermal_held())

        processor.health_event_occurred(self._thermal_poll({0}), [0, 1])
        self.assertEqual(self._thermal_events(self.sent[-1]), [(True, (("GPU", "0"),)), (True, self.B0.entities())])

    def test_held_recovery_goes_out_after_the_skipped_gpus_own_recovery(self) -> None:
        b_recovery = (True, (("GPU", "0"),))
        for name, evaluated in (("same poll", {0, 1}), ("later poll", {0})):
            with self.subTest(name):
                self.sent.clear()
                processor = self._moved_gpu_with_index_only_fault_at_its_old_index()

                processor.health_event_occurred(self._thermal_poll(evaluated), [0, 1])
                if evaluated == {0}:
                    # A is not sampled, so its recovery still waits for A, but no fault of B holds it any more.
                    self.assertEqual(self._thermal_events(self.sent[-1]), [b_recovery])
                    self.assertTrue(self._thermal_held())
                    processor.health_event_occurred(self._thermal_poll({1}), [0, 1])
                    self.assertEqual(self._thermal_events(self.sent[-1]), [(True, A0.entities())])
                else:
                    self.assertEqual(self._thermal_events(self.sent[-1]), [b_recovery, (True, A0.entities())])
                self.assertFalse(self._thermal_held())

    def test_held_recovery_without_an_overlapping_fault_goes_out_when_its_gpu_reports(self) -> None:
        device_inventory.save(self.inventory_path, {A0.uuid: A0})
        processor = self._processor([self.B0, self.MOVED_A])
        # B's thermal fault names its PCI address and UUID, so A's recovery does not clear it.
        processor.health_event_occurred(self._thermal_poll({0}, failing=frozenset({0})), [0, 1])
        self.assertIn((False, self.B0.entities()), self._thermal_events(self.sent[-1]))
        self.assertTrue(self._thermal_held())

        processor.health_event_occurred(self._thermal_poll({1}), [0, 1])
        self.assertEqual(self._thermal_events(self.sent[-1]), [(True, A0.entities())])
        self.assertFalse(self._thermal_held())

    def test_held_recovery_and_republished_fault_are_retried_together_after_a_failed_send(self) -> None:
        processor = self._moved_gpu_with_index_only_fault_at_its_old_index()

        self.send_result = False
        processor.health_event_occurred(self._thermal_poll({0, 1}, failing=frozenset({0})), [0, 1])
        failed = self._thermal_events(self.sent[-1])
        self.assertEqual(failed, [(False, self.B0.entities()), (True, A0.entities())])
        self.assertTrue(self._thermal_held())

        # The failed send changed nothing: a poll that skips B still holds the recovery.
        self.send_result = True
        sends = len(self.sent)
        processor.health_event_occurred(self._thermal_poll({1}), [0, 1])
        self.assertEqual(
            [self._thermal_events(batch) for batch in self.sent[sends:] if self._thermal_events(batch)], []
        )
        self.assertTrue(self._thermal_held())

        processor.health_event_occurred(self._thermal_poll({0, 1}, failing=frozenset({0})), [0, 1])
        self.assertEqual(self._thermal_events(self.sent[-1]), failed)
        self.assertFalse(self._thermal_held())

    def _thermal_events_since(self, sends: int) -> list[tuple[bool, Any]]:
        return [event for batch in self.sent[sends:] for event in self._thermal_events(batch)]

    def test_held_recovery_after_a_restart_waits_for_a_poll_that_reports_the_gpu_at_its_index(self) -> None:
        """The fault cache starts empty after a restart, so the monitor no longer knows B's index-only fault.
        A's recovery waits until the watch reports B, so B's state goes out first in the same send."""
        b_fault, b_healthy, a_recovery = (False, self.B0.entities()), (True, self.B0.entities()), (True, A0.entities())
        for name, polls, want in (
            ("B still failing", [({0, 1}, {0})], [b_fault, a_recovery]),
            ("B healthy", [({0, 1}, set())], [b_healthy, a_recovery]),
            ("B healthy in an earlier poll", [({0}, set()), ({1}, set())], [b_healthy, a_recovery]),
        ):
            with self.subTest(name):
                self.sent.clear()
                self._moved_gpu_with_index_only_fault_at_its_old_index()
                self.assertTrue(self._thermal_held())

                processor = self._processor([self.B0, self.MOVED_A])
                sends = len(self.sent)
                processor.health_event_occurred(self._thermal_poll({1}), [0, 1])
                self.assertEqual(self._thermal_events_since(sends), [])
                self.assertTrue(self._thermal_held())

                sends = len(self.sent)
                for evaluated, failing in polls:
                    processor.health_event_occurred(self._thermal_poll(evaluated, frozenset(failing)), [0, 1])
                self.assertEqual(self._thermal_events_since(sends), want)
                self.assertFalse(self._thermal_held())

    def test_held_recovery_for_an_index_that_no_gpu_has_goes_out(self) -> None:
        """B is gone and no GPU is at index 0, so no current fault can be cleared there."""
        for restart in (False, True):
            with self.subTest(restart=restart):
                self.sent.clear()
                processor = self._moved_gpu_with_index_only_fault_at_its_old_index()
                self.assertTrue(self._thermal_held())

                if restart:
                    processor = self._processor([self.MOVED_A])
                sends = len(self.sent)
                processor.health_event_occurred(self._thermal_poll({1}), [1])
                self.assertEqual(self._thermal_events_since(sends), [(True, A0.entities())])
                self.assertFalse(self._thermal_held())

    def test_recovery_waits_until_its_check_reports_the_gpu(self) -> None:
        device_inventory.save(self.inventory_path, {A0.uuid: A0})
        new_gpu = GpuRecord(uuid="GPU-cccc", index="0", pci="0000:17:00.0")
        processor = self._processor([new_gpu])
        thermal = "DCGM_HEALTH_WATCH_THERMAL_MARGIN"
        thermal_check = processor._convert_dcgm_watch_name_to_check_name(thermal)

        def old_gpu_recoveries(batch: list[platformconnector_pb2.HealthEvent]) -> list[str]:
            return [e.checkName for e in batch if e.isHealthy and self._entities(e) == A0.entities()]

        def poll_with_thermal(**details: Any) -> dict[str, dcgmtypes.HealthDetails]:
            poll = self._poll()
            poll[thermal] = dcgmtypes.HealthDetails(status=dcgmtypes.HealthStatus.PASS, entity_failures={}, **details)
            return poll

        # The thermal check has no sample yet: its recovery is held and stored with the inventory.
        processor.health_event_occurred(self._poll(), [0])
        self.assertNotIn(thermal_check, old_gpu_recoveries(self.sent[-1]))
        self.assertEqual(device_inventory.load(self.inventory_path).gpus, {new_gpu.uuid: new_gpu})
        self.assertIn(thermal, {h.watch for h in device_inventory.load(self.inventory_path).held})

        # The check reports, but not for GPU 0, or its result is incomplete: still held.
        for details in ({"evaluated_gpu_ids": {1}}, {"evaluated_gpu_ids": {0}, "is_complete": False}):
            with self.subTest(**{k: str(v) for k, v in details.items()}):
                processor.health_event_occurred(poll_with_thermal(**details), [0])
                self.assertNotIn(thermal_check, old_gpu_recoveries(self.sent[-1]))

        # Another reboot moves the new GPU to index 1. The held recovery follows the GPU, not the index:
        # a sample of the GPU now at index 0 does not release it.
        other_gpu = GpuRecord(uuid="GPU-dddd", index="0", pci="0000:05:00.0")
        moved_new_gpu = GpuRecord(uuid=new_gpu.uuid, index="1", pci="0000:17:00.0")
        processor = self._processor([other_gpu, moved_new_gpu])
        processor.health_event_occurred(poll_with_thermal(evaluated_gpu_ids={0}), [0, 1])
        self.assertNotIn(thermal_check, old_gpu_recoveries(self.sent[-1]))

        processor.health_event_occurred(poll_with_thermal(evaluated_gpu_ids={1}), [0, 1])
        self.assertIn(thermal_check, old_gpu_recoveries(self.sent[-1]))
        self.assertNotIn(thermal, {h.watch for h in device_inventory.load(self.inventory_path).held})

    def test_disabled_field_watch_holds_no_recovery(self) -> None:
        device_inventory.save(self.inventory_path, {A0.uuid: A0})
        new_gpu = GpuRecord(uuid="GPU-cccc", index="0", pci="0000:17:00.0")
        thermal = "DCGM_HEALTH_WATCH_THERMAL_MARGIN"
        processor = self._processor([new_gpu], enabled_field_watches=frozenset({thermal}))

        processor.health_event_occurred(self._poll(), [0])

        self.assertEqual({h.watch for h in device_inventory.load(self.inventory_path).held}, {thermal})

    def test_stored_recovery_of_a_disabled_field_watch_is_dropped(self) -> None:
        power_brake = "DCGM_HEALTH_WATCH_POWER_BRAKE"
        new_gpu = GpuRecord(uuid="GPU-cccc", index="0", pci="0000:17:00.0")
        held = [
            HeldRecovery(watch=power_brake, gpu_uuid=new_gpu.uuid, entities=A0.entities()),
            HeldRecovery(watch=power_brake, gpu_uuid=new_gpu.uuid, entities=A0.entities()),
        ]
        device_inventory.save(self.inventory_path, {new_gpu.uuid: new_gpu}, held)

        self.assertEqual(self._processor([new_gpu], enabled_field_watches=frozenset())._held_recoveries, [])
        self.assertEqual(self._processor([new_gpu])._held_recoveries, held)

    def test_unreadable_inventory_is_not_overwritten(self) -> None:
        held = {"watch": "DCGM_HEALTH_WATCH_PCIE", "gpu_uuid": "GPU-cccc", "entities": [["GPU", "0"]]}
        content = json.dumps({"version": 99, "gpus": [], "held": [held]})
        with open(self.inventory_path, "w") as f:
            f.write(content)
        new_gpu = GpuRecord(uuid="GPU-cccc", index="0", pci="0000:17:00.0")
        processor = self._processor([new_gpu])

        processor.health_event_occurred(self._poll(), [0])

        sent = [event for batch in self.sent for event in batch]
        self.assertFalse(any("moved or was replaced" in event.message for event in sent))
        with open(self.inventory_path) as f:
            self.assertEqual(f.read(), content)

    def test_inventory_that_is_not_json_is_replaced(self) -> None:
        with open(self.inventory_path, "w") as f:
            f.write("")
        processor = self._processor([A0])

        processor.health_event_occurred(self._poll(), [0])

        self.assertEqual(device_inventory.load(self.inventory_path).gpus, {A0.uuid: A0})

    def test_moved_gpu_clears_its_stored_entities(self) -> None:
        device_inventory.save(self.inventory_path, {A0.uuid: A0, B1.uuid: B1})
        moved = GpuRecord(uuid="GPU-bbbb", index="0", pci="0000:2a:00.0")
        processor = self._processor([moved])

        processor.health_event_occurred(self._poll(), [0])

        recovered = [self._entities(event) for event in self._gpu_sends()[0] if event.isHealthy]
        self.assertIn(B1.entities(), recovered)
        self.assertNotIn(A0.entities(), recovered)
        self.assertEqual(device_inventory.load(self.inventory_path).gpus, {A0.uuid: A0, moved.uuid: moved})

    def test_without_stored_inventory_sends_no_old_entities(self) -> None:
        processor = self._processor([A0])

        processor.health_event_occurred(self._poll(), [0])

        self.assertEqual([self._entities(event) for event in self._gpu_sends()[0]], [A0.entities()])
        self.assertEqual(device_inventory.load(self.inventory_path).gpus, {A0.uuid: A0})

    def test_inventory_is_not_written_until_the_events_are_sent(self) -> None:
        device_inventory.save(self.inventory_path, {A0.uuid: A0})
        new_gpu = GpuRecord(uuid="GPU-cccc", index="0", pci="0000:17:00.0")
        processor = self._processor([new_gpu])
        self.send_result = False

        processor.health_event_occurred(self._poll(), [0])

        self.assertEqual(device_inventory.load(self.inventory_path).gpus, {A0.uuid: A0})

        self.send_result = True
        processor.health_event_occurred(self._poll(), [0])

        self.assertIn(A0.entities(), [self._entities(event) for event in self._gpu_sends()[1] if event.isHealthy])
        self.assertEqual(device_inventory.load(self.inventory_path).gpus, {new_gpu.uuid: new_gpu})

    def test_inventory_is_compared_once(self) -> None:
        device_inventory.save(self.inventory_path, {A0.uuid: A0})
        processor = self._processor([GpuRecord(uuid="GPU-cccc", index="0", pci="0000:17:00.0")])

        processor.health_event_occurred(self._poll(), [0])
        processor.health_event_occurred(self._poll(failing_gpu=0), [0])

        self.assertNotIn(A0.entities(), [self._entities(event) for event in self._gpu_sends()[1]])

    def test_dcgm_without_pci_defers_the_comparison(self) -> None:
        device_inventory.save(self.inventory_path, {A0.uuid: A0})
        processor = self._processor([GpuRecord(uuid="GPU-cccc", index="0", pci="")])

        processor.health_event_occurred(self._poll(), [0])

        self.assertNotIn(A0.entities(), [self._entities(event) for event in self._gpu_sends()[0]])
        self.assertEqual(device_inventory.load(self.inventory_path).gpus, {A0.uuid: A0})

    def test_events_and_comparison_use_dcgm_not_the_previous_boots_metadata(self) -> None:
        device_inventory.save(self.inventory_path, {A0.uuid: A0})
        new_gpu = GpuRecord(uuid="GPU-cccc", index="0", pci="0000:17:00.0")
        processor = self._processor([new_gpu])
        # metadata-collector has not written the file since the reboot: it still names A.
        with open(self.metadata_path, "w") as f:
            json.dump(_metadata([A0]), f)

        processor.health_event_occurred(self._poll(failing_gpu=0), [0])

        events = self._gpu_sends()[0]
        self.assertEqual(self._entities(events[0]), new_gpu.entities())
        self.assertIn(A0.entities(), [self._entities(event) for event in events if event.isHealthy])
        self.assertEqual(device_inventory.load(self.inventory_path).gpus, {new_gpu.uuid: new_gpu})

    def test_without_dcgm_identities_events_use_metadata_and_the_comparison_waits(self) -> None:
        device_inventory.save(self.inventory_path, {A0.uuid: A0})
        new_gpu = GpuRecord(uuid="GPU-cccc", index="0", pci="0000:17:00.0")
        processor = self._processor([new_gpu])

        processor.health_event_occurred(self._poll(failing_gpu=0), [0], gpu_identities=None)

        events = self._gpu_sends()[0]
        self.assertEqual(self._entities(events[0]), new_gpu.entities())
        self.assertNotIn(A0.entities(), [self._entities(event) for event in events])
        self.assertEqual(device_inventory.load(self.inventory_path).gpus, {A0.uuid: A0})

    def test_held_recovery_for_a_gpu_back_at_its_stored_entities(self) -> None:
        """A moves to index 1, then a reboot returns it to its stored slot before the thermal check samples it.
        The held recovery now names A's current entities: it must not clear A's current thermal fault."""
        thermal = "DCGM_HEALTH_WATCH_THERMAL_MARGIN"
        moved = GpuRecord(uuid=A0.uuid, index="1", pci="0000:2a:00.0")

        for name, failing, want_recovery in (("still failing", True, False), ("clean", False, True)):
            with self.subTest(name):
                self.sent.clear()
                device_inventory.save(self.inventory_path, {A0.uuid: A0})
                processor = self._processor([moved])
                processor.health_event_occurred(self._poll(), [1])
                self.assertIn(thermal, {h.watch for h in device_inventory.load(self.inventory_path).held})

                processor = self._processor([A0])
                thermal_check = processor._convert_dcgm_watch_name_to_check_name(thermal)
                failures = {0: [dcgmtypes.ErrorDetails(code="GPU_ERROR", message="GPU too hot")]} if failing else {}
                poll = self._poll()
                poll[thermal] = dcgmtypes.HealthDetails(
                    status=dcgmtypes.HealthStatus.FAIL if failing else dcgmtypes.HealthStatus.PASS,
                    entity_failures=failures,
                    evaluated_gpu_ids={0},
                )
                processor.health_event_occurred(poll, [0])

                batch = self.sent[-1]
                recovered = [
                    e
                    for e in batch
                    if e.isHealthy and e.checkName == thermal_check and self._entities(e) == A0.entities()
                ]
                self.assertEqual(bool(recovered), want_recovery)
                if failing:
                    faults = [e for e in batch if not e.isHealthy and e.checkName == thermal_check]
                    self.assertEqual([self._entities(e) for e in faults], [A0.entities()])
                self.assertNotIn(thermal, {h.watch for h in device_inventory.load(self.inventory_path).held})

    def test_held_recovery_for_a_replaced_gpu_that_is_put_back(self) -> None:
        """B replaces A, so A's thermal recovery waits for B. Then A is put back in its old slot and B moves
        to index 1. The held recovery names A's current entities, so A's result decides, not B's."""
        thermal = "DCGM_HEALTH_WATCH_THERMAL_MARGIN"
        replacement = GpuRecord(uuid="GPU-cccc", index="0", pci="0000:17:00.0")
        replacement_moved = GpuRecord(uuid=replacement.uuid, index="1", pci="0000:2a:00.0")

        for name, a_failing, want_recovery in (("A still failing", True, False), ("A clean", False, True)):
            with self.subTest(name):
                self.sent.clear()
                device_inventory.save(self.inventory_path, {A0.uuid: A0})
                processor = self._processor([replacement])
                processor.health_event_occurred(self._poll(), [0])
                self.assertIn(thermal, {h.watch for h in device_inventory.load(self.inventory_path).held})

                processor = self._processor([A0, replacement_moved])
                thermal_check = processor._convert_dcgm_watch_name_to_check_name(thermal)
                failures = {0: [dcgmtypes.ErrorDetails(code="GPU_ERROR", message="GPU too hot")]} if a_failing else {}
                poll = self._poll()
                poll[thermal] = dcgmtypes.HealthDetails(
                    status=dcgmtypes.HealthStatus.FAIL if a_failing else dcgmtypes.HealthStatus.PASS,
                    entity_failures=failures,
                    evaluated_gpu_ids={0, 1},
                )
                processor.health_event_occurred(poll, [0, 1])

                recovered = [
                    e
                    for e in self.sent[-1]
                    if e.isHealthy and e.checkName == thermal_check and self._entities(e) == A0.entities()
                ]
                self.assertEqual(bool(recovered), want_recovery)
                self.assertNotIn(thermal, {h.watch for h in device_inventory.load(self.inventory_path).held})

    def test_disabled_without_a_path(self) -> None:
        with open(self.metadata_path, "w") as f:
            json.dump(_metadata([A0]), f)
        processor = platform_connector.PlatformConnectorEventProcessor(
            config=platform_connector.PlatformConnectorConfig(
                socket_path="/tmp/nvsentinel-inventory-test.sock",
                node_name="node1",
                dcgm_errors_info_dict={},
                state_file_path=os.path.join(self.dir.name, "statefile"),
                metadata_path=self.metadata_path,
                processing_strategy=platformconnector_pb2.EXECUTE_REMEDIATION,
            ),
            exit=Event(),
        )
        processor.send_health_event_with_retries = lambda events, delivery_timeout_seconds=None: True

        processor.health_event_occurred(self._poll(), [0])

        self.assertFalse(os.path.exists(self.inventory_path))


if __name__ == "__main__":
    unittest.main()
