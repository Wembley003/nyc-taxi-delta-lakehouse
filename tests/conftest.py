"""Shared Spark fixture for tests (local[2], tiny shuffle partitions)."""
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))


@pytest.fixture(scope="session")
def spark():
    from taxi_lakehouse.spark import build_spark

    session = build_spark("nyc-taxi-tests")
    yield session
    session.stop()
