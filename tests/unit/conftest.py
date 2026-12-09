import os
import sys
from pathlib import Path

API_PATH = Path(__file__).resolve().parents[2] / "api"
sys.path.insert(0, str(API_PATH))

# the aggregation route tests need the endpoints registered (off by default)
os.environ.setdefault("AGGREGATION", "1")
