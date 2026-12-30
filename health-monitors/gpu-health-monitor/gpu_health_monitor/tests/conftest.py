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

"""Test configuration and fixtures for gpu-health-monitor tests."""

import sys
import os
from ctypes import c_void_p
from types import SimpleNamespace
from unittest.mock import MagicMock
import pytest

# Set environment variable to indicate we're in a test
os.environ["PYTEST_CURRENT_TEST"] = "true"


class MockDCGMModule:
    """Mock DCGM module for testing."""

    # Health watch constants
    DCGM_HEALTH_WATCH_PCIE = 1
    DCGM_HEALTH_WATCH_NVLINK = 2
    DCGM_HEALTH_WATCH_PMU = 3
    DCGM_HEALTH_WATCH_MCU = 4
    DCGM_HEALTH_WATCH_MEM = 5
    DCGM_HEALTH_WATCH_SM = 6
    DCGM_HEALTH_WATCH_INFOROM = 7
    DCGM_HEALTH_WATCH_THERMAL = 8
    DCGM_HEALTH_WATCH_POWER = 9
    DCGM_HEALTH_WATCH_DRIVER = 10
    DCGM_HEALTH_WATCH_NVSWITCH = 11
    DCGM_HEALTH_WATCH_CPUSET = 12
    DCGM_HEALTH_WATCH_ALL = 4294967295  # This is 0xFFFFFFFF in hex.
    DCGM_HEALTH_WATCH_MAX_INCIDENTS = 128

    # Health result constants
    DCGM_HEALTH_RESULT_PASS = 0
    DCGM_HEALTH_RESULT_WARN = 1
    DCGM_HEALTH_RESULT_FAIL = 2
    DCGM_ST_OK = 0

    # Diag result constants
    DCGM_DIAG_RESULT_PASS = 0
    DCGM_DIAG_RESULT_WARN = 1
    DCGM_DIAG_RESULT_FAIL = 2

    # Group constants
    DCGM_GROUP_EMPTY = 0
    DCGM_OPERATION_MODE_AUTO = 0

    # Entity constants
    DCGM_FE_NONE = 0
    DCGM_FE_GPU = 1
    DCGM_FE_SWITCH = 3

    # Version constants
    dcgmHealthResponse_version4 = 4

    # Exception classes
    class DCGMError_Timeout(Exception):
        pass

    class DCGMError_FunctionNotFound(Exception):
        pass

    class IncidentArrayType(type):
        """Metaclass to support array creation with * operator."""

        def __mul__(cls, other):
            if isinstance(other, int):

                class IncidentArray:
                    def __init__(self, size=None):
                        if size is None:
                            size = other
                        self.size = size
                        self._items = [cls() for _ in range(size)]

                    def __call__(self):
                        # When called with (), return the array itself for assignment
                        return self

                    def __getitem__(self, index):
                        # First check if we have explicit storage from assignments
                        if hasattr(self, "_storage") and index in self._storage:
                            return self._storage[index]
                        # Fall back to the default items if available
                        elif hasattr(self, "_items") and index < len(self._items):
                            return self._items[index]
                        else:
                            return None

                    def __setitem__(self, index, value):
                        if not hasattr(self, "_storage"):
                            self._storage = {}
                        self._storage[index] = value

                    def __len__(self):
                        return self.size

                return IncidentArray
            return NotImplemented

    class c_dcgmIncidentInfo_t(metaclass=IncidentArrayType):
        def __init__(self):
            self.system = 0
            self.health = 0
            self.error = MockDCGMModule.c_dcgmDiagErrorDetail_t()
            self.entityInfo = MockDCGMModule.c_dcgmGroupEntityPair_t()

    class c_dcgmDiagErrorDetail_t:
        def __init__(self):
            self.msg = ""
            self.code = 0

        def __setattr__(self, name, value):
            # Make sure assignments work properly
            super().__setattr__(name, value)

    class c_dcgmGroupEntityPair_t:
        def __init__(self):
            self.entityGroupId = 0
            self.entityId = 0

    class HealthResponseMeta(type):
        """Metaclass to make c_dcgmHealthResponse_v4 callable and preserve class attributes."""

        def __call__(cls, *args, **kwargs):
            # Create instance with default values
            instance = super().__call__(*args, **kwargs)
            # Copy any attributes that were set on the class
            if hasattr(cls, "version"):
                instance.version = cls.version
            if hasattr(cls, "overallHealth"):
                instance.overallHealth = cls.overallHealth
            if hasattr(cls, "incidentCount"):
                instance.incidentCount = cls.incidentCount
            if hasattr(cls, "incidents"):
                instance.incidents = cls.incidents
            return instance

    class c_dcgmHealthResponse_v4(metaclass=HealthResponseMeta):
        def __init__(self):
            self.version = MockDCGMModule.dcgmHealthResponse_version4
            self.overallHealth = MockDCGMModule.DCGM_HEALTH_RESULT_PASS
            self.incidentCount = 0
            self.incidents = None


class MockDCGMErrors:
    """Mock DCGM errors module for testing."""

    # Sample error codes used in tests
    DCGM_FR_UNKNOWN = 0
    DCGM_FR_PCI_REPLAY_RATE = 1
    DCGM_FR_NVLINK_DOWN = 2
    DCGM_FR_THERMAL_VIOLATIONS = 3
    DCGM_FR_CLOCK_THROTTLE_POWER = 4
    DCGM_FR_NVLINK_ERROR_THRESHOLD = 113
    # Both are raised under the NVLINK watch, which is what makes suppressing one of
    # them able to hide the other. Values match DCGM 4.x.
    DCGM_FR_IMEX_UNHEALTHY = 122
    DCGM_FR_FABRIC_PROBE_STATE = 123

    # Add more error codes as needed by tests (8 manual + 108 generated = 116 total)
    for i in range(5, 113):
        locals()[f"DCGM_FR_ERROR_{i}"] = i
    # Named replacements for generated codes keep the total at 116, which
    # test_get_available_error_codes asserts.
    DCGM_FR_FIELD_VIOLATION = 64
    del DCGM_FR_ERROR_64
    DCGM_FR_FIELD_THRESHOLD = 65
    del DCGM_FR_ERROR_65


class MockDCGMFields:
    """Mock DCGM fields module for testing."""

    # Entity group constants
    DCGM_FE_NONE = 0
    DCGM_FE_GPU = 1
    DCGM_FE_SWITCH = 3
    DCGM_FT_INT64 = "i"

    # Add device field constants as needed
    for i in range(320):  # Mock 320 device fields as expected by tests
        locals()[f"DCGM_FI_DEV_FIELD_{i}"] = i
    DCGM_FI_DEV_GPU_TEMP_TLIMIT = 153
    del DCGM_FI_DEV_FIELD_153
    # Named replacements for a generated field keep the DCGM_FI_DEV_* count at 320,
    # which test_get_available_fields asserts.
    DCGM_FI_DEV_CLOCKS_EVENT_REASONS = 112
    del DCGM_FI_DEV_FIELD_112
    DCGM_FI_DEV_UUID = 54
    del DCGM_FI_DEV_FIELD_54
    DCGM_FI_DEV_PCI_BUSID = 57
    del DCGM_FI_DEV_FIELD_57

    # Clocks-event reason bits. Not DCGM_FI_DEV_*, so they do not affect that count.
    DCGM_CLOCKS_EVENT_REASON_SW_POWER_CAP = 0x0000000000000004
    DCGM_CLOCKS_EVENT_REASON_HW_SLOWDOWN = 0x0000000000000008
    DCGM_CLOCKS_EVENT_REASON_HW_THERMAL = 0x0000000000000040
    DCGM_CLOCKS_EVENT_REASON_HW_POWER_BRAKE = 0x0000000000000080
    DCGM_CLOCKS_EVENT_REASON_DISPLAY_CLOCKS = 0x0000000000000100


class MockDCGMValue:
    """Mock DCGM value module for testing."""

    # DCGM encodes "no data" as int64 sentinels starting at DCGM_INT64_BLANK.
    DCGM_INT64_BLANK = 0x7FFFFFFFFFFFFFF0
    DCGM_INT64_NOT_FOUND = 0x7FFFFFFFFFFFFFF1
    DCGM_INT64_NOT_SUPPORTED = 0x7FFFFFFFFFFFFFF2
    DCGM_INT64_NOT_PERMISSIONED = 0x7FFFFFFFFFFFFFF3

    @staticmethod
    def DCGM_INT64_IS_BLANK(val: int) -> bool:
        return val >= MockDCGMValue.DCGM_INT64_BLANK


class MockDCGMAgent:
    """Mock DCGM agent module for testing."""

    @staticmethod
    def dcgmServerRun(port, bind_address, connection_type):
        return None

    # The hostengine has no groups other than the ones a test creates.
    @staticmethod
    def dcgmGroupGetAllIds(dcgm_handle: object) -> list[int]:
        return []

    @staticmethod
    def dcgmFieldGroupGetAll(dcgm_handle: object) -> SimpleNamespace:
        return SimpleNamespace(numFieldGroups=0, fieldGroups=[])

    @staticmethod
    def dcgmGroupDestroy(dcgm_handle: object, group_id: c_void_p) -> None:
        return None

    @staticmethod
    def dcgmFieldGroupDestroy(dcgm_handle: object, field_group_id: c_void_p) -> None:
        return None


class MockPyDCGM:
    """Mock PyDCGM module for testing."""

    class DcgmHandle:
        def __new__(cls, ipAddress=None, opMode=None):
            instance = super().__new__(cls)
            return instance

        def __init__(self, ipAddress=None, opMode=None):
            self.ipAddress = ipAddress
            self.opMode = opMode

        def GetSystem(self):
            return MagicMock()

    class DcgmFieldGroup:
        def __init__(self, handle=None, name=None, fieldIds=None):
            self.handle = handle
            self.name = name
            self.fieldIds = list(fieldIds or [])
            self.fieldGroupId = 1

        def Delete(self):
            pass

    class DcgmGroup:
        def __new__(cls, handle=None, groupName=None, groupType=None):
            instance = super().__new__(cls)
            return instance

        def __init__(self, handle=None, groupName=None, groupType=None):
            self.handle = handle
            self.groupName = groupName
            self.groupType = groupType
            self.health = MagicMock()
            self.samples = MagicMock()

        def AddEntity(self, entityType, entityId):
            pass

        def GetGpuIds(self):
            return [0, 1, 2, 3]

        def Delete(self):
            pass


# Install mocks immediately when this module is imported
dcgm_structs_mock = MockDCGMModule()
dcgm_errors_mock = MockDCGMErrors()
dcgm_fields_mock = MockDCGMFields()
dcgm_value_mock = MockDCGMValue()
dcgm_agent_mock = MockDCGMAgent()
pydcgm_mock = MockPyDCGM()
dcgm_field_helpers_mock = MagicMock()

sys.modules["dcgm_structs"] = dcgm_structs_mock
sys.modules["dcgm_errors"] = dcgm_errors_mock
sys.modules["dcgm_fields"] = dcgm_fields_mock
sys.modules["dcgmvalue"] = dcgm_value_mock
sys.modules["dcgm_agent"] = dcgm_agent_mock
sys.modules["pydcgm"] = pydcgm_mock
sys.modules["dcgm_field_helpers"] = dcgm_field_helpers_mock


# Mock the DCGM modules before any test imports
@pytest.fixture(scope="session", autouse=True)
def mock_dcgm_modules():
    """Automatically mock DCGM modules for all tests."""
    # Create mock modules
    dcgm_structs_mock = MockDCGMModule()
    dcgm_errors_mock = MockDCGMErrors()
    dcgm_fields_mock = MockDCGMFields()
    dcgm_value_mock = MockDCGMValue()
    dcgm_agent_mock = MockDCGMAgent()
    pydcgm_mock = MockPyDCGM()
    dcgm_field_helpers_mock = MagicMock()

    # Install mocks in sys.modules
    sys.modules["dcgm_structs"] = dcgm_structs_mock
    sys.modules["dcgm_errors"] = dcgm_errors_mock
    sys.modules["dcgm_fields"] = dcgm_fields_mock
    sys.modules["dcgmvalue"] = dcgm_value_mock
    sys.modules["dcgm_agent"] = dcgm_agent_mock
    sys.modules["pydcgm"] = pydcgm_mock
    sys.modules["dcgm_field_helpers"] = dcgm_field_helpers_mock

    yield

    # Clean up (optional, pytest will handle this anyway)
    modules_to_remove = [
        "dcgm_structs",
        "dcgm_errors",
        "dcgm_fields",
        "dcgmvalue",
        "dcgm_agent",
        "pydcgm",
        "dcgm_field_helpers",
    ]
    for module in modules_to_remove:
        if module in sys.modules:
            del sys.modules[module]
