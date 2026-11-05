from __future__ import annotations

import shutil

import pytest

pytestmark = pytest.mark.cloud

REQUIRED_TOOLS = ("databricks", "bq")


def test_local_cloud_tooling_is_available():
    missing = [tool for tool in REQUIRED_TOOLS if shutil.which(tool) is None]
    if missing:
        pytest.skip(
            "missing local cloud tooling: "
            + ", ".join(missing)
            + "; see README.md setup"
        )