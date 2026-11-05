import os
from pathlib import Path

# Tests never read the real, git-ignored config/download_events.yaml.
os.environ["GA4_DOWNLOAD_EVENTS"] = str(
    Path(__file__).resolve().parents[1] / "config" / "download_events.example.yaml"
)
