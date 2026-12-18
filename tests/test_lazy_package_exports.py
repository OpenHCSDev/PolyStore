"""Package exports must not initialize optional array runtimes eagerly."""

import json
import subprocess
import sys
from pathlib import Path


def _fresh_python(source: str) -> dict:
    result = subprocess.run(
        [sys.executable, "-c", source],
        cwd=Path(__file__).resolve().parents[1],
        check=True,
        capture_output=True,
        text=True,
    )
    return json.loads(result.stdout)


def test_constants_import_does_not_load_disk_or_array_frameworks():
    loaded = _fresh_python(
        "\n".join(
            (
                "import json",
                "import sys",
                "from polystore.constants import Backend",
                "names = ('polystore.disk', 'tensorflow', 'torch', 'cupy', 'jax')",
                "print(json.dumps({name: name in sys.modules for name in names}))",
            )
        )
    )

    assert loaded == {
        "polystore.disk": False,
        "tensorflow": False,
        "torch": False,
        "cupy": False,
        "jax": False,
    }


def test_disk_backend_initialization_does_not_load_optional_array_runtimes():
    loaded = _fresh_python(
        "\n".join(
            (
                "import json",
                "import sys",
                "from polystore.disk import DiskStorageBackend",
                "backend = DiskStorageBackend()",
                "frameworks = ('tensorflow', 'torch', 'cupy', 'jax')",
                "print(json.dumps({name: name in sys.modules for name in frameworks}))",
            )
        )
    )

    assert loaded == {
        "tensorflow": False,
        "torch": False,
        "cupy": False,
        "jax": False,
    }
