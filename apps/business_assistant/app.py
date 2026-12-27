"""Compatibility entry point for local runs from the original app folder."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from lumen.application.streamlit_ui import run

run()
