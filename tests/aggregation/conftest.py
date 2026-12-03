"""Puts aggregation/ on sys.path so the tests can import service."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "aggregation"))
