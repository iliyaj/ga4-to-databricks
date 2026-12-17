# GA4 to Databricks Ingestion Pipeline

GA4 (Google Analytics 4) website traffic and download-click reporting for example.com:
Google BigQuery native export → Azure Databricks (Bronze/Silver/Gold) →
Databricks SQL Warehouse → local Apache Superset. Website events only: no app
telemetry, installs, activation or website-to-app linkage.

The recurring daily load runs SQL and Python on automated serverless job
compute. Its managed Bronze ingestion connector remains in place. The SQL
warehouse serves separate manual and reporting queries; the daily job does
not start or use it.

Agents and contributors: start with [AGENTS.md](AGENTS.md). It covers the rules,
the repository map, BigQuery setup and how to adapt the pipeline for another site.

## Setup

Requires Python 3.11+ and [uv](https://docs.astral.sh/uv/). No cloud
credentials are needed for local validation.

```bash
uv sync --extra dev       # install from the committed uv.lock
cp .env.example .env      # fill in local values; .env is gitignored
set -a; . ./.env; set +a  # load it before running CLIs or Superset scripts
```

Also copy `config/download_events.example.yaml` to `config/download_events.yaml` and list your own hosts and installer file pattern. That file is gitignored.

## Local validation

```bash
uv run pytest             # unit tests and fixture checks; no cloud access
uv run ruff check .       # lint and formatting checks
```

Cloud-only checks are marked `cloud` and excluded from the default run. They
need live Databricks and/or BigQuery access through local CLI profiles or the
local `.env`:

```bash
uv run pytest -m cloud -o addopts=""
```

`tests/integration/` contains those checks; keep them small, read-only
against production sources and safe to rerun. Connection details come from
local CLI profiles or `.env`, never committed files. `tests/fixtures/` holds
synthetic GA4 fixtures and expected outputs.

## Configuration

Runtime values come from `.env`, copied from `.env.example`; `.env` is
gitignored and never committed. Deployment secrets (GCP service accounts,
Databricks tokens, Superset keys) stay in the local environment or a Databricks
secret scope.

## Repository layout

| Path | Contents |
| --- | --- |
| `src/ga4_pipeline/` | Bronze ingestion, Silver and Gold models, and daily orchestration |
| `sql/` | Warehouse and operational SQL |
| `tests/unit/`, `tests/integration/`, `tests/fixtures/` | Credential-free unit tests, cloud-only checks and synthetic fixtures |
| `resources/ingestion/` | Versioned Databricks ingestion definition (`ga4_daily.yaml`), deployed by `src/ga4_pipeline/ingestion` |
| `resources/jobs/`, `scripts/` | Daily job configuration and deployment helper |
| `superset/` | GA4 dashboard refresh and build scripts for a local Superset run outside this repo (`SUPERSET_HOME`) |

## Contribution workflow

1. Pick up an issue or ask the owner what to work on.
2. Keep changes small and focused, and update `README.md` or `AGENTS.md` when
   behaviour changes.
3. Make pure logic testable without cloud access; fixture checks must pass on a
   clean checkout.
4. Run `uv run pytest` and `uv run ruff check .` before handing over.
5. Record validation evidence in the pull request.

Code style: Python 3.11, `ruff` with a 100-character line length, pytest for
tests. New runtime dependencies are pinned in `pyproject.toml` and locked in
`uv.lock`.
