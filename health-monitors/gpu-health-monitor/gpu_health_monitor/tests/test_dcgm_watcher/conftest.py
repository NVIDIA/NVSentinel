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

"""Fixtures shared by the DCGM watcher tests."""

from collections.abc import Iterator

import pytest

from gpu_health_monitor.dcgm_watcher import dcgm


@pytest.fixture
def watchers() -> Iterator[list[dcgm.DCGMWatcher]]:
    """Collect the watchers that a test creates and shut down their callback pools."""
    created: list[dcgm.DCGMWatcher] = []
    yield created
    for watcher in created:
        watcher._callback_thread_pool.shutdown()
