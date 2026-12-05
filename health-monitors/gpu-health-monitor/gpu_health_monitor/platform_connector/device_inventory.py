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

"""The GPUs that the monitor saw, kept on the node across restarts and reboots.

Each GPU is tracked by its UUID, which stays with the physical GPU. The GPU
index and PCI address are its slot. On start, the monitor compares the stored
inventory with the GPUs it sees now, to find the GPUs that moved to another
slot and the GPUs that a new GPU replaced in the same slot. For each of them it
sends healthy events with the entities it reported before, so that their old
faults clear. A GPU that is missing, with no new GPU in its slot, gets nothing,
so its fault stays, and it stays in the inventory until a new GPU takes its slot.
"""

import dataclasses
import json
import logging as log
import os

# The (entity type, entity value) pairs that one GPU health event named, in order.
EntityIdentity = tuple[tuple[str, str], ...]

INVENTORY_VERSION = 1


@dataclasses.dataclass(frozen=True)
class GpuRecord:
    uuid: str
    index: str
    pci: str = ""

    def entities(self) -> EntityIdentity:
        """The entities that the monitor reports for this GPU, in the order it reports them."""
        identity: list[tuple[str, str]] = [("GPU", self.index)]
        if self.pci:
            identity.append(("PCI", self.pci))
        identity.append(("GPU_UUID", self.uuid))
        return tuple(identity)

    def same_slot(self, other: "GpuRecord") -> bool:
        """True when other is in the slot of this GPU: the same PCI address, or the same index when either lacks one."""
        if self.pci and other.pci:
            return self.pci == other.pci
        return self.index == other.index


@dataclasses.dataclass(frozen=True)
class Recovery:
    # The stored entities of a GPU that moved or was replaced.
    entities: EntityIdentity
    # The UUID of the GPU that is now there: the moved GPU, or the new GPU in the slot.
    gpu_uuid: str


@dataclasses.dataclass(frozen=True)
class HeldRecovery:
    """A recovery for one check that waits until the check reports the GPU that is now there.

    A check reports a GPU only once it has a sample for it. Until then, a healthy
    event for the old entities could clear an old fault before the current state
    of the GPU is known.
    """

    watch: str
    # The UUID of the GPU whose sample the recovery waits for. Its index can change across a reboot.
    gpu_uuid: str
    entities: EntityIdentity


@dataclasses.dataclass
class Comparison:
    # The recoveries for the GPUs that moved or were replaced, in a fixed order.
    recoveries: list[Recovery]
    # The inventory to store once the recoveries are delivered.
    inventory: dict[str, GpuRecord]


def compare(stored: dict[str, GpuRecord], current: dict[str, GpuRecord]) -> Comparison:
    """Compare the stored inventory with the GPUs seen now.

    | Stored        | Now                       | Result                              |
    |---------------|---------------------------|-------------------------------------|
    | A at slot S   | A at slot S               | nothing                             |
    | A at slot S   | A at another slot         | recovery with A's stored entities   |
    | A at slot S   | new GPU B at S, A absent  | recovery with A's stored entities   |
    | A at slot S   | A absent, no new GPU at S | nothing; A stays in the inventory   |
    """
    recoveries: list[Recovery] = []
    inventory = dict(current)
    new_gpus = [record for uuid, record in current.items() if uuid not in stored]

    for uuid in sorted(stored):
        before = stored[uuid]
        now = current.get(uuid)
        if now is not None:
            if now != before:
                recoveries.append(Recovery(entities=before.entities(), gpu_uuid=now.uuid))
            continue
        replacement = next((new for new in new_gpus if before.same_slot(new)), None)
        if replacement is not None:
            recoveries.append(Recovery(entities=before.entities(), gpu_uuid=replacement.uuid))
            continue
        inventory[uuid] = before

    return Comparison(recoveries=recoveries, inventory=inventory)


@dataclasses.dataclass
class Stored:
    # The stored inventory, or None when there is none or it cannot be read.
    gpus: dict[str, GpuRecord] | None
    # The held recoveries stored with the inventory.
    held: list[HeldRecovery]
    # True when the file exists but cannot be read or has an unknown format. It can
    # still hold recoveries, for example ones that a later release wrote. A file that
    # is not valid JSON holds nothing that can be read, so it counts as no inventory.
    unreadable: bool = False


def load(path: str) -> Stored:
    """The inventory and the held recoveries stored at path."""
    try:
        with open(path, "r") as inventory_file:
            loaded = json.load(inventory_file)
    except FileNotFoundError:
        return Stored(gpus=None, held=[])
    except ValueError as e:
        log.error("The GPU inventory at %s is not valid JSON; it is replaced: %s", path, e)
        return Stored(gpus=None, held=[])
    except OSError as e:
        log.error("Failed to read the GPU inventory at %s: %s", path, e)
        return Stored(gpus=None, held=[], unreadable=True)

    if not isinstance(loaded, dict) or loaded.get("version") != INVENTORY_VERSION:
        log.error("Ignoring the GPU inventory at %s: unknown format", path)
        return Stored(gpus=None, held=[], unreadable=True)
    gpus = loaded.get("gpus")
    if not isinstance(gpus, list):
        log.error("Ignoring the GPU inventory at %s: unknown format", path)
        return Stored(gpus=None, held=[], unreadable=True)

    inventory: dict[str, GpuRecord] = {}
    for gpu in gpus:
        if not isinstance(gpu, dict):
            continue
        uuid, index, pci = gpu.get("uuid"), gpu.get("index"), gpu.get("pci", "")
        if isinstance(uuid, str) and uuid and isinstance(index, str) and index and isinstance(pci, str):
            inventory[uuid] = GpuRecord(uuid=uuid, index=index, pci=pci)
    return Stored(gpus=inventory, held=_load_held(loaded.get("held", [])))


def _load_held(entries: object) -> list[HeldRecovery]:
    """The held recoveries in entries. An entry with any malformed part is dropped whole."""
    held: list[HeldRecovery] = []
    for entry in entries if isinstance(entries, list) else []:
        if not isinstance(entry, dict):
            continue
        watch, gpu_uuid, entities = entry.get("watch"), entry.get("gpu_uuid"), entry.get("entities")
        if not (
            isinstance(watch, str) and watch and isinstance(gpu_uuid, str) and gpu_uuid and isinstance(entities, list)
        ):
            continue
        pairs = [
            (pair[0], pair[1])
            for pair in entities
            if isinstance(pair, list) and len(pair) == 2 and all(isinstance(part, str) for part in pair)
        ]
        if pairs and len(pairs) == len(entities):
            held.append(HeldRecovery(watch=watch, gpu_uuid=gpu_uuid, entities=tuple(pairs)))
    return held


def save(path: str, inventory: dict[str, GpuRecord], held: list[HeldRecovery] | None = None) -> bool:
    """Write the inventory and the held recoveries atomically. Returns False when it could not be written."""
    tmp_path = f"{path}.tmp"
    content = {
        "version": INVENTORY_VERSION,
        "gpus": [dataclasses.asdict(inventory[uuid]) for uuid in sorted(inventory)],
        "held": [
            {"watch": h.watch, "gpu_uuid": h.gpu_uuid, "entities": [list(pair) for pair in h.entities]}
            for h in held or []
        ],
    }
    try:
        with open(tmp_path, "w") as inventory_file:
            json.dump(content, inventory_file, sort_keys=True)
            inventory_file.write("\n")
            # A hard reboot after the rename must not leave an empty or partial file.
            inventory_file.flush()
            os.fsync(inventory_file.fileno())
        os.replace(tmp_path, path)
    except OSError as e:
        log.error("Failed to write the GPU inventory at %s: %s", path, e)
        try:
            os.remove(tmp_path)
        except OSError:
            pass
        return False
    return True
