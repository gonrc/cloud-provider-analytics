import copy
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))


@pytest.fixture(scope="session")
def spark():
    # La misma configuración que el pipeline (zona UTC, overwrite dinámico, PYTHONPATH de
    # los executors), con menos núcleos y particiones para que los tests sean rápidos.
    from cpa.spark import get_spark

    s = get_spark({"spark": {"app_name": "cpa-tests", "master": "local[2]", "shuffle_partitions": 2, "timezone": "UTC"}})
    yield s
    s.stop()


@pytest.fixture()
def cfg(tmp_path):
    """Configuración real con todas las rutas del lake dentro de un directorio temporal."""
    from cpa.config import load_settings

    c = copy.deepcopy(load_settings())
    for k in ("landing", "bronze", "silver", "gold", "quarantine", "checkpoints", "evidence", "evidence_out"):
        c["paths"][k] = str(tmp_path / k)
    c["spark"]["shuffle_partitions"] = 2
    return c
