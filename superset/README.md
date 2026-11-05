# GA4 dashboards in local Superset

These scripts publish GA4 dashboards into a local Apache Superset 6.0 instance that is set up and run outside this repository. Dashboards read a PostgreSQL snapshot of the Databricks daily BI views and do not query the warehouse while open. A `reporting_reader` login has `SELECT` access only to the snapshot's `reporting` schema.

Scripts find Superset through `SUPERSET_HOME` (default `~/local-superset`): they read its `admin-password` and run `psql` through its `compose.yaml` and `.env`. Charts use the **Local analytics** database connection. Set up that instance first, following its own README.

## GA4 dashboards from 1 October 2026

| Dashboard | Charts |
| --- | --- |
| [Website traffic and download intent](http://127.0.0.1:8088/superset/dashboard/1/) | Daily sessions, daily page views, sessions by source and medium, download intent by day |
| [Download clicks and session entry](http://127.0.0.1:8088/superset/dashboard/3/) | Landing page → installer platform, installer clicks by platform, CTA clicks by origin page, installer file and version |
| [Referrals and landing pages](http://127.0.0.1:8088/superset/dashboard/4/) | Installer-click session rate (10+ sessions), sessions by source / medium, referral sessions by website, referral → landing page, referral detail, referral sessions by day |

Run from the repository root:

```bash
uv run python -m superset.refresh_daily_facts --start-date 2026-09-21
uv run python -m superset.build_ga4_dashboards
```

`refresh_daily_facts.py` copies the validated `analytics_dev.bi` views into `reporting.recent_*` tables and swaps them in one PostgreSQL transaction; it only reads the BI views and stops the warehouse if it started it. Acquisition and click rows whose landing-page host is in `report_excluded_hosts` (`config/download_events.yaml`: `localhost` and the staging site) are left out; Databricks keeps every host. The data stays at the last refresh until the command is run again.

`build_ga4_dashboards.py` updates the existing dashboards and charts in place, keeping chart titles, chart types and any layout or formatting changes made in Superset. Charts read two SQL datasets, `ga4_daily_sessions` and `ga4_daily_clicks`, which start on 1 October 2026 (Australia/Sydney). Definitions:

- Sessions, engaged sessions and page views count on the day the session started; historical GA4 reports counted page views by page-view date.
- Clicks count on the day they happened. CTA clicks (links to `/downloads/`) and installer clicks are separate events and cannot be paired.
- Referral means session medium `referral`. Source and medium follow the pipeline's attribution rules (`config/attribution_rules.yaml`).
- Installer-click session rate is sessions with an installer click divided by sessions, for sources with 10 or more sessions.
- Days with no sessions or clicks show as zero; some may be missing GA4 exports recorded as zero.
- These are website clicks, not completed downloads, installations or unique people.

On 5 November 2026, October totals in the charts matched the BI views with test sites excluded: 74 sessions, 162 page views, 10 referral sessions, 9 CTA clicks and 4 installer clicks.

This is a local preview. The planned direct warehouse deployment still requires a supported long-lived Superset connection identity.
