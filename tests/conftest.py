import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
os.environ.setdefault("LUMEN_LLM_MODE", "mock")


def pytest_configure(config):
    config.addinivalue_line("markers", "spark: needs a Spark session")
    config.addinivalue_line("markers", "llm: needs langgraph / model endpoints")
