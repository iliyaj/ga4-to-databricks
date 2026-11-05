# AGENTS.md

Read this file first. It tells you what this repo does, where things live, what you may and may not do, and how to adapt the pipeline for another website.

## How to work

You are a data engineer. Make sure data is validated and matches the source system. Write clean, professional Python, SQL and JSON. Work in a logical order so things are right the first time. Explain things in simple English and avoid jargon.

Do not jump straight into editing code. When a request comes as "build this" or "fix it", **stop and clarify before writing any code.** Default to the lighter, reversible action. It is better to think the problem through than to start coding straight away.

If unsure, search the web, or check GitHub repos, the Databricks documentation or the Google Cloud documentation.

Apply these design steps in order, and do not optimise or automate something before establishing that it should exist:

1. **Challenge the requirement.**
2. **Delete first.**
3. **Simplify ownership and flow.**
4. **Shorten the feedback loop.**
5. **Automate proven checks.**

## When you start a session

1. If `.akira/` exists, read `.akira/STATUS.md` first (see [Tickets and handoff](#tickets-and-handoff)). Otherwise ask the owner what to work on.
2. Run the local checks (`uv run pytest`, `uv run ruff check .`) so you know the starting state.
3. Read the code for the layer you will change (see [Where things live](#where-things-live)).

## What the pipeline does

It moves Google Analytics 4 (GA4) website data into Databricks and shows it in Apache Superset dashboards. Website events only: no app data, installs or app activation.

```
GA4 → BigQuery daily export → Databricks Bronze → Silver → Gold → BI views → Superset
```

- **Bronze** is a raw copy of the BigQuery export, loaded by a Databricks managed connector. Nothing in this repo writes to Bronze directly.
- **Silver** cleans the raw events: one row per event, typed event parameters, sessions, traffic sources and download clicks.
- **Gold** holds the reporting tables: dimensions (date, page, device, location) and facts (events, sessions, download clicks).
- **BI views** in the `bi` schema are the only tables Superset reads.
- A **daily Databricks job** runs every step for yesterday's date at 23:00 in the property's timezone.

## Where things live

| Path | Contents |
| --- | --- |
| `src/ga4_pipeline/ingestion/` | Bronze loading, the Bronze schema contract, schema change checks, replays and missing-export checks |
| `src/ga4_pipeline/silver/` | Event identity, events and parameters, sessions, traffic attribution, download clicks, URL cleaning |
| `src/ga4_pipeline/gold/` | Dimensions, facts, publication and the BI views |
| `src/ga4_pipeline/orchestration/daily.py` | The daily job: one reporting date through source, Bronze, Gold and BI |
| `sql/` | Table definitions, numbered in the order they were created; `sql/ops/` holds read-only audit queries |
| `resources/ingestion/`, `resources/jobs/` | Bronze connector definition and daily job settings |
| `scripts/deploy_daily_job.py` | Builds the wheel and deploys the daily job |
| `config/` | Site rules (`download_events.yaml`) and traffic source rules (`attribution_rules.yaml`) |
| `superset/` | Scripts that refresh and rebuild the dashboards in a local Superset outside this repo |
| `tests/unit/`, `tests/fixtures/`, `tests/integration/` | Offline unit tests, synthetic GA4 data, and cloud checks |

Most logic is plain Python over plain rows, so the same code runs in the tests and in the daily job. Test new logic with fixtures before touching the cloud.

## Rules you must not break

- **Ask the owner before any cloud change**: deploying, running a job, creating or changing tables, or changing secrets. Do not trigger extra job runs; wait for the scheduled one.
- **Ask before any git push or merge.**
- **Never write to Bronze.** The managed connector owns it.
- **The SQL warehouse costs money.** Use it only for the queries you need, keep checks read-only, and make sure it is stopped afterwards.
- **Never commit real IDs, credentials, OAuth client files or service account keys.** Account values go in `.env`, with a placeholder in `.env.example`.
- **Check data against the source.** After a change to Silver or Gold, compare counts with BigQuery using the queries in `sql/ops/`.
- **Rules are versioned.** To change a business rule (event identity, URL cleaning, attribution, Bronze contract), add a new version; never quietly change an old one.

## Setup

Only Python and uv are needed to run the tests. Install the other tools only for the work that needs them.

### CLI tools

| Tool | Needed for | Check |
| --- | --- | --- |
| Python 3.11+ | Everything | `python3 --version` |
| [uv](https://docs.astral.sh/uv/getting-started/installation/) | Installing dependencies and running every command | `uv --version` |
| [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install) (v0.205+) | Signing in to the workspace; deploying the daily job; storing the job secret | `databricks --version` |
| [Azure CLI](https://learn.microsoft.com/cli/azure/install-azure-cli) | Databricks sign-in through Azure (`--auth-type azure-cli`) | `az --version` |
| [Google Cloud CLI](https://cloud.google.com/sdk/docs/install) (includes `bq`) | BigQuery audit SQL in `sql/ops/` | `gcloud --version` |
| [Docker](https://docs.docker.com/get-docker/) with Compose v2 | Refreshing the local Superset dashboards | `docker compose version` |

### Install and check locally

```bash
uv sync --extra dev
cp .env.example .env
cp config/download_events.example.yaml config/download_events.yaml
uv run pytest
uv run ruff check .
```

The tests use only synthetic fixtures and `config/download_events.example.yaml`, and need no cloud access. Tests marked `cloud` are skipped by default; run them with `uv run pytest -m cloud -o addopts=""`.

### Configuration

- Every account-specific value (GA4 property, BigQuery project, Databricks warehouse, Azure subscription) lives in `.env`. `.env` is gitignored, and `.env.example` lists every variable with a placeholder.
- Load `.env` into the shell before running any CLI or Superset script: `set -a; . ./.env; set +a`.
- The website hosts, updates host, test sites and installer file pattern live in `config/download_events.yaml`. It is gitignored but packed into the job wheel, and the deploy script stops if it is missing.

### Sign in to the cloud services

Databricks: create the CLI profile named in `DATABRICKS_PROFILE`:

```bash
databricks auth login --host https://<workspace-host> --profile "$DATABRICKS_PROFILE"
```

Azure, needed for `--auth-type azure-cli`:

```bash
az login
az account set --subscription "$AZURE_SUBSCRIPTION_ID"
```

Google, needed for the BigQuery audit SQL:

```bash
gcloud auth application-default set-quota-project "$GOOGLE_CLOUD_QUOTA_PROJECT"
```

The daily Databricks job reads BigQuery with a Google service account key. That key is stored only in the Databricks secret scope named by `secret_scope` in `resources/jobs/ga4_daily.yaml`:

```bash
databricks secrets create-scope <secret_scope> --profile "$DATABRICKS_PROFILE"
databricks secrets put-secret <secret_scope> gcp-service-account-json \
  --string-value "$(cat /path/outside/repo/key.json)" --profile "$DATABRICKS_PROFILE"
```

The BigQuery connection named in `DATABRICKS_GA4_CONNECTION` is created in the Databricks UI. Its credentials stay in Databricks.

### Common commands

| Task | Command |
| --- | --- |
| Deploy the daily job (schedule paused) | `uv run python scripts/deploy_daily_job.py`; add `--activate` to turn on the schedule |
| Gold audit and publication | `uv run python -m ga4_pipeline.gold.cli audit` |
| Plan a replay of a date range | `uv run python -m ga4_pipeline.ingestion.replay_cli plan` |
| Refresh and rebuild the dashboards | `uv run python -m superset.refresh_daily_facts`, then `uv run python -m superset.build_ga4_dashboards` (see [superset/README.md](superset/README.md)) |

- Superset runs outside this repo in `SUPERSET_HOME` (default `~/local-superset`), which holds its own secrets.
- Some commands start the SQL warehouse. Check that it is stopped afterwards.

## Adapting the pipeline for another website

Change these before deploying for a new site, then run the local checks.

| What | Where |
| --- | --- |
| GA4 property, BigQuery project and dataset, Databricks profile, warehouse and connection, Azure subscription | `.env` (copy from `.env.example`) |
| Website hosts, test sites, download events and installer file pattern | `config/download_events.yaml` (copy from the example) |
| Search engines and traffic source rules | `config/attribution_rules.yaml` |
| Job name, profile, catalog, source project and dataset, Bronze pipeline name, secret scope, schedule and timezone | `resources/jobs/ga4_daily.yaml` |
| Bronze connector source and destination | `resources/ingestion/ga4_daily.yaml` |
| Catalog name `analytics_dev` | Hard-coded in `sql/`, several `src/` modules, `superset/` and some tests; find them with `git grep analytics_dev` |
| Property timezone `Australia/Sydney` | `silver/events.py` (`PROPERTY_TIMEZONE`), `ingestion/daily_readiness.py`, `ingestion/replay_cli.py`, `superset/` scripts and the job schedule; find them with `git grep Australia/Sydney` |
| BigQuery dataset location `australia-southeast2` | `ingestion/daily_readiness.py`, `ingestion/replay.py`; find them with `git grep australia-southeast2` |
| Dashboard titles, text and start date | `superset/build_ga4_dashboards.py` |

### Set up the GA4 BigQuery export

The export only starts from the day it is linked and never fills in earlier days, so link it as early as possible.

1. **Prepare the Google Cloud project.** Turn on billing and enable the BigQuery, BigQuery Storage and Analytics Data APIs.
2. **Link GA4.** In GA4, go to Admin → Product links → BigQuery links, choose the project and a dataset location, and select the web stream. Turn on **Daily** event export only; leave Streaming, user-data export and mobile advertising IDs off.
3. **Wait for the first table.** GA4 creates the dataset `analytics_<property_id>` and writes `events_YYYYMMDD` the next morning. Check it with a read-only `bq` query: row count, event names and that the hosts are the real site.
4. **Set cost and retention controls.** Make sure the dataset has no default table expiry, so data is kept. Enable the Billing Budgets API and create a small monthly project budget with alerts.
5. **Create the Databricks connection.** In the Databricks UI, create a Unity Catalog connection for the Google Analytics Raw Data connector and put its name in `DATABRICKS_GA4_CONNECTION`.
6. **Create the service account for the daily job.** Give it BigQuery Data Viewer, BigQuery Job User and BigQuery Read Session User, create a JSON key, and store it only in the Databricks secret scope (see [Sign in to the cloud services](#sign-in-to-the-cloud-services)). If the organisation policy `iam.disableServiceAccountKeyCreation` blocks key creation, ask the owner for a short exception and restore the policy afterwards.

Things that are easy to get wrong:

- The connector spec needs `source_catalog` set to the Google Cloud project ID, although Databricks' examples leave it out; without it the run fails with `SOURCE_CATALOG_MISSING`.
- The connector only adds rows. Corrections arrive as extra rows and source deletions stay, so Silver merges exact duplicates into one event and keeps rows that differ as separate events.
- A column changing type in the source stops the pipeline. `--full-refresh` repairs the schema but does not remove rows deleted at the source.
- The BigQuery dataset location must match the location in the code (see the table above).

## Code comments

The code has few comments. Keep it that way, and write comments for a reader who has none of this project's history.

- Keep each comment and docstring to one or two sentences.
- Never restate what the code already says, and never add section headers or step-by-step narration.
- Only comment when the reason is not obvious and a future reader would otherwise change the code wrongly.
- Never put ticket numbers or links to private notes in code, comments or docstrings.

## Tickets and handoff

This project tracks work with [Akira Board](https://akiraboard.com), a kanban board for tickets and ideas that keeps everything on your own machine. If `.akira/` is missing, suggest the owner [download Akira](https://akiraboard.com/downloads/) and connect its [MCP server](https://akiraboard.com/mcp/) so agents can read and update tickets; until then, ask the owner what to work on.

If Akira's MCP tools are available, use them to list, read and update tickets and to create ideas. Otherwise work from the files:

- Project metadata: `.akira/project.yaml`
- Open and closed tickets: `.akira/issues/open/`, `.akira/issues/closed/`
- Ideas: `.akira/ideas/`
- Session handoff: `.akira/STATUS.md`

Before changing code, understand the current ticket or ask the owner what to work on.

Before ending a session, update `.akira/STATUS.md`. Keep it a short handoff with one fact per bullet, in these sections:

- **Now:** current epic, finished tickets with commit hashes, branch and push state, what is deployed, anything uncommitted.
- **Next:** numbered next steps.
- **Needs the owner:** approvals or blockers.
- **Decisions:** lasting owner decisions. Add new ones as bullets; remove one only when the owner reverses it.
- **Evidence:** paths to local investigation and deploy files.

Rewrite Now and Next to the current state and delete stale lines instead of appending history. Put detailed results in ticket comments, not in `STATUS.md`.

## Git commits

```
feat: short description

- bullet one
- bullet two
- bullet three
```

- Use a conventional prefix: `feat:`, `fix:`, `refactor:`, `test:` or `docs:`.
- **Never add a "Co-Authored-By" line for Claude Code or any other AI to a commit message.**
- Bullets describe what changed, not why.
- Keep each bullet on a single line; never wrap it onto a second line.
- Never add ticket numbers to a commit message.
