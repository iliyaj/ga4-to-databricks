"""Locate the shared local Superset and run psql against its analytics database."""

import os
import subprocess
from pathlib import Path

SUPERSET_HOME = Path(os.environ.get("SUPERSET_HOME", Path.home() / "local-superset"))
COMPOSE = SUPERSET_HOME / "compose.yaml"
ENV = SUPERSET_HOME / ".env"
ADMIN_PASSWORD = SUPERSET_HOME / "admin-password"
BASE = "http://127.0.0.1:8088"
DATABASE_NAME = "Local analytics"


def psql(database: str, statement: str, data: str | None = None) -> str:
    command = [
        "docker", "compose", "-f", str(COMPOSE), "--env-file", str(ENV),
        "exec", "-T", "db", "psql", "-X", "-A", "-t", "-v", "ON_ERROR_STOP=1",
        "-U", "superset", "-d", database, "-c", statement,
    ]
    result = subprocess.run(command, input=data, text=True, capture_output=True, check=True)
    return result.stdout.strip()
