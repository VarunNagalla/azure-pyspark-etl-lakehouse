import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from lakehouse.spark import get_spark


@pytest.fixture(scope="session")
def spark():
    s = get_spark("lakehouse-tests")
    yield s
    s.stop()
