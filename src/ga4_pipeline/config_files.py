"""Locate the rule files packaged with the pipeline."""

import os
from pathlib import Path

CONFIG_DIR = Path(__file__).resolve().parents[2] / "config"
if not CONFIG_DIR.exists():
    CONFIG_DIR = Path(__file__).resolve().parent / "config"
DOWNLOAD_EVENTS_PATH = Path(os.getenv("GA4_DOWNLOAD_EVENTS", CONFIG_DIR / "download_events.yaml"))
