"""Make the Lambda layer and function code importable in unit tests."""
import importlib.util
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "functions" / "shared" / "python"))

# boto3 objects may be created at import time; no AWS call is made in unit tests.
os.environ.setdefault("AWS_DEFAULT_REGION", "eu-north-1")


def load_function(name: str):
    """Import functions/<name>/app.py under a unique module name."""
    path = ROOT / "functions" / name / "app.py"
    spec = importlib.util.spec_from_file_location(f"fn_{name}", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module
