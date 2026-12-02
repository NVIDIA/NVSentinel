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
        self.assertEqual(device_inventory.load(self.path), {A0.uuid: A0, B1.uuid: B1})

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
                self.assertIsNone(device_inventory.load(self.path))

    def test_save_to_missing_directory_fails(self) -> None:
        self.assertFalse(device_inventory.save(os.path.join(self.dir.name, "missing", "inventory.json"), {}))


class TestBootTime(unittest.TestCase):
    def setUp(self) -> None:
        self.dir = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.dir.name, "file")

    def tearDown(self) -> None:
        self.dir.cleanup()

    def test_boot_time(self) -> None:
        cases = {
            "btime line": ("cpu  1 2 3\nbtime 1700000000\nprocesses 5\n", 1700000000.0),
            "no btime line": ("cpu  1 2 3\n", None),
            "bad btime value": ("btime x\n", None),
            "missing file": (None, None),
        }
        for name, (content, want) in cases.items():
            with self.subTest(name):
                if content is not None:
                    with open(self.path, "w") as f:
                        f.write(content)
                elif os.path.exists(self.path):
                    os.remove(self.path)
                self.assertEqual(device_inventory.boot_time(self.path), want)

    def test_written_since_boot(self) -> None:
        cases = {
            "written after boot": (1000.0, 999.0, True),
            "written at boot": (1000.0, 1000.0, True),
            "written before boot": (1000.0, 1001.0, False),
            "unknown boot time": (1000.0, None, False),
            "no parsed copy": (None, 999.0, False),
        }
        for name, (mtime, booted_at, want) in cases.items():
            with self.subTest(name):
                self.assertEqual(device_inventory.written_since_boot(mtime, booted_at), want)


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

    def _processor(self, gpus: list[GpuRecord]) -> platform_connector.PlatformConnectorEventProcessor:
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
            ),
            exit=Event(),
        )

        def send(
            events: list[platformconnector_pb2.HealthEvent], delivery_timeout_seconds: float | None = None
        ) -> bool:
            self.sent.append(list(events))
            return self.send_result

        processor.send_health_event_with_retries = send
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
        self.assertEqual(device_inventory.load(self.inventory_path), {new_gpu.uuid: new_gpu})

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
        self.assertEqual(device_inventory.load(self.inventory_path), {new_gpu.uuid: new_gpu})
        self.assertIn(thermal, {h.watch for h in device_inventory.load_held(self.inventory_path)})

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
        self.assertNotIn(thermal, {h.watch for h in device_inventory.load_held(self.inventory_path)})

    def test_moved_gpu_clears_its_stored_entities(self) -> None:
        device_inventory.save(self.inventory_path, {A0.uuid: A0, B1.uuid: B1})
        moved = GpuRecord(uuid="GPU-bbbb", index="0", pci="0000:2a:00.0")
        processor = self._processor([moved])

        processor.health_event_occurred(self._poll(), [0])

        recovered = [self._entities(event) for event in self._gpu_sends()[0] if event.isHealthy]
        self.assertIn(B1.entities(), recovered)
        self.assertNotIn(A0.entities(), recovered)
        self.assertEqual(device_inventory.load(self.inventory_path), {A0.uuid: A0, moved.uuid: moved})

    def test_without_stored_inventory_sends_no_old_entities(self) -> None:
        processor = self._processor([A0])

        processor.health_event_occurred(self._poll(), [0])

        self.assertEqual([self._entities(event) for event in self._gpu_sends()[0]], [A0.entities()])
        self.assertEqual(device_inventory.load(self.inventory_path), {A0.uuid: A0})

    def test_inventory_is_not_written_until_the_events_are_sent(self) -> None:
        device_inventory.save(self.inventory_path, {A0.uuid: A0})
        new_gpu = GpuRecord(uuid="GPU-cccc", index="0", pci="0000:17:00.0")
        processor = self._processor([new_gpu])
        self.send_result = False

        processor.health_event_occurred(self._poll(), [0])

        self.assertEqual(device_inventory.load(self.inventory_path), {A0.uuid: A0})

        self.send_result = True
        processor.health_event_occurred(self._poll(), [0])

        self.assertIn(A0.entities(), [self._entities(event) for event in self._gpu_sends()[1] if event.isHealthy])
        self.assertEqual(device_inventory.load(self.inventory_path), {new_gpu.uuid: new_gpu})

    def test_inventory_is_compared_once(self) -> None:
        device_inventory.save(self.inventory_path, {A0.uuid: A0})
        processor = self._processor([GpuRecord(uuid="GPU-cccc", index="0", pci="0000:17:00.0")])

        processor.health_event_occurred(self._poll(), [0])
        processor.health_event_occurred(self._poll(failing_gpu=0), [0])

        self.assertNotIn(A0.entities(), [self._entities(event) for event in self._gpu_sends()[1]])

    def test_metadata_without_pci_defers_the_comparison(self) -> None:
        device_inventory.save(self.inventory_path, {A0.uuid: A0})
        processor = self._processor([GpuRecord(uuid="GPU-cccc", index="0", pci="")])

        processor.health_event_occurred(self._poll(), [0])

        self.assertNotIn(A0.entities(), [self._entities(event) for event in self._gpu_sends()[0]])
        self.assertEqual(device_inventory.load(self.inventory_path), {A0.uuid: A0})

    def test_metadata_from_before_the_boot_defers_the_comparison(self) -> None:
        device_inventory.save(self.inventory_path, {A0.uuid: A0})
        new_gpu = GpuRecord(uuid="GPU-cccc", index="0", pci="0000:17:00.0")
        processor = self._processor([A0])
        # The previous boot's file still names A; metadata-collector has not written it since the boot.
        os.utime(self.metadata_path, (0, 0))

        processor.health_event_occurred(self._poll(), [0])

        self.assertEqual(device_inventory.load(self.inventory_path), {A0.uuid: A0})

        with open(self.metadata_path, "w") as f:
            json.dump(_metadata([new_gpu]), f)
        processor.health_event_occurred(self._poll(), [0])

        self.assertIn(A0.entities(), [self._entities(event) for event in self._gpu_sends()[-1] if event.isHealthy])
        self.assertEqual(device_inventory.load(self.inventory_path), {new_gpu.uuid: new_gpu})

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
