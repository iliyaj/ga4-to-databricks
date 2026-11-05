"""Rebuild the GA4 traffic, download-click and referral dashboards in place on daily-pipeline data."""

import json

import requests

from superset.local_superset import ADMIN_PASSWORD, BASE, DATABASE_NAME

START = "2026-10-01"
RETIRED_SLUGS = ("ga4-daily-traffic",)

DATASETS = {
    "ga4_daily_sessions": f"""SELECT report_date, session_source, session_medium,
       session_source || ' / ' || session_medium AS source_medium,
       session_default_channel_group, landing_page_host, landing_page_path AS landing_page,
       sessions, engaged_sessions, page_views, installer_click_sessions, cta_click_sessions
FROM reporting.recent_session_acquisition
WHERE report_date >= DATE '{START}'""",
    "ga4_daily_clicks": f"""SELECT report_date, click_type, landing_page_host,
       landing_page_path AS landing_page, click_page_path AS origin_page,
       asset_file, platform, architecture, app_version, clicks AS click_events,
       'Landing: ' || landing_page_path AS source, 'Clicked: ' || platform AS target
FROM reporting.recent_download_clicks
WHERE report_date >= DATE '{START}'""",
}

SESSION_NOTE = (
    "Daily GA4 export through the Databricks pipeline, from 1 October 2026 (Australia/Sydney). "
    "Sessions count on the day they started; localhost and the staging site are excluded."
)
CLICK_NOTE = "Daily GA4 export through the Databricks pipeline, from 1 October 2026. Clicks count on the day they happened."


def simple(column: str, label: str) -> dict:
    return {"expressionType": "SIMPLE", "column": {"column_name": column}, "aggregate": "SUM", "label": label}


def sql_metric(expression: str, label: str) -> dict:
    return {"expressionType": "SQL", "sqlExpression": expression, "label": label}


def where(expression: str, clause: str = "WHERE") -> dict:
    return {"expressionType": "SQL", "clause": clause, "sqlExpression": expression}


SESSIONS = simple("sessions", "Sessions")
ENGAGED = simple("engaged_sessions", "Engaged sessions")
CLICKS = simple("click_events", "Click events")
REFERRAL = where("session_medium = 'referral'")
INSTALLER = where("click_type = 'installer'")
DAILY = {"resample_rule": "1D", "resample_method": "zerofill"}

DASHBOARDS = {
    "ga4-website-traffic": {
        "title": "GA4 website traffic and download intent - from 1 Oct 2026",
        "note": f"**{SESSION_NOTE}** Page views are those in sessions started that day. Download intent "
                "counts website clicks, not completed transfers or installations.",
        "charts": {
            "Daily sessions": ("ga4_daily_sessions", {"metrics": [SESSIONS], **DAILY}, SESSION_NOTE),
            "Daily page views": (
                "ga4_daily_sessions", {"metrics": [simple("page_views", "Page views")], **DAILY},
                "Page views in sessions started that day (previously counted by page-view date).",
            ),
            "Sessions by source and medium": (
                "ga4_daily_sessions", {"metrics": [SESSIONS], "groupby": ["session_source", "session_medium"]},
                SESSION_NOTE,
            ),
            "Website download intent by day": (
                "ga4_daily_clicks",
                {"metrics": [
                    sql_metric("SUM(CASE WHEN click_type = 'cta' THEN click_events ELSE 0 END)",
                               "Downloads page link clicks"),
                    sql_metric("SUM(CASE WHEN click_type = 'installer' THEN click_events ELSE 0 END)",
                               "Installer download events"),
                ], **DAILY},
                CLICK_NOTE,
            ),
        },
    },
    "ga4-download-clicks": {
        "title": "GA4 download clicks and session entry - from 1 Oct 2026",
        "note": "**Daily GA4 export through the Databricks pipeline, from 1 October 2026.** The path connects "
                "the session landing page to the installer platform clicked; it does not show every page "
                "visited. Clicks on links *to* `/downloads/` are separate events. Counts are clicks, not "
                "people or completed downloads; localhost and the staging site are excluded.",
        "charts": {
            "Installer clicks: session entry → target platform": (
                "ga4_daily_clicks", {"metric": CLICKS, "adhoc_filters": [INSTALLER]},
                "Session landing page to installer platform; intermediate pages are not observed.",
            ),
            "Installer clicks by platform": (
                "ga4_daily_clicks", {"metrics": [CLICKS], "adhoc_filters": [INSTALLER]}, CLICK_NOTE,
            ),
            "Clicks to /downloads/ by origin page (separate CTA events)": (
                "ga4_daily_clicks", {"metrics": [CLICKS], "adhoc_filters": [where("click_type = 'cta'")]},
                CLICK_NOTE,
            ),
            "Installer file, version and session entry": (
                "ga4_daily_clicks", {"metrics": [CLICKS], "adhoc_filters": [INSTALLER]}, CLICK_NOTE,
            ),
        },
    },
    "ga4-referrals": {
        "title": "GA4 referrals and landing pages - from 1 Oct 2026",
        "note": f"**{SESSION_NOTE}** Referral means session medium `referral`. Source and medium follow "
                "the pipeline's attribution rules, which can differ from GA4 reports for a few sessions.",
        "charts": {
            "Installer-click session rate by source (10+ sessions)": (
                "ga4_daily_sessions",
                {"metrics": [sql_metric(
                    "100.0 * SUM(installer_click_sessions) / NULLIF(SUM(sessions), 0)",
                    "Click session rate (%)")],
                 "adhoc_filters": [where("SUM(sessions) >= 10", "HAVING")]},
                "Sessions with an installer click divided by sessions, for sources with 10 or more sessions.",
            ),
            "Sessions by source / medium (all traffic)": (
                "ga4_daily_sessions", {"metrics": [SESSIONS]}, SESSION_NOTE,
            ),
            "Referral sessions by website": (
                "ga4_daily_sessions", {"metrics": [SESSIONS], "adhoc_filters": [REFERRAL]}, SESSION_NOTE,
            ),
            "Referral website → landing page (sessions)": (
                "ga4_daily_sessions", {"metric": SESSIONS, "adhoc_filters": [REFERRAL]}, SESSION_NOTE,
            ),
            "Referral landing-page detail": (
                "ga4_daily_sessions", {"metrics": [SESSIONS, ENGAGED], "adhoc_filters": [REFERRAL]},
                SESSION_NOTE,
            ),
            "Referral sessions by day": (
                "ga4_daily_sessions", {"metrics": [SESSIONS], "adhoc_filters": [REFERRAL], **DAILY},
                SESSION_NOTE,
            ),
        },
    },
}


def chart_params(old: dict, dataset_id: int, overrides: dict) -> dict:
    kept_filters = [f for f in old.get("adhoc_filters", []) if f.get("operator") == "TEMPORAL_RANGE"]
    params = {**old, **overrides, "datasource": f"{dataset_id}__table", "time_range": "No filter"}
    params["adhoc_filters"] = kept_filters + overrides.get("adhoc_filters", [])
    return params


def query_context(dataset_id: int, params: dict) -> dict:
    metrics = params.get("metrics") or [params["metric"]]
    if params.get("x_axis") == "report_date":
        columns = [{"columnType": "BASE_AXIS", "sqlExpression": "report_date", "label": "report_date",
                    "expressionType": "SQL"}, *params.get("groupby", [])]
    elif params.get("x_axis"):
        columns = [params["x_axis"], *params.get("groupby", [])]
    elif params.get("source"):
        columns = [params["source"], params["target"]]
    else:
        columns = list(params.get("groupby", []))
    filters = [f for f in params["adhoc_filters"] if f["expressionType"] == "SQL"]
    query = {
        "columns": columns,
        "metrics": metrics,
        "orderby": [[metrics[0], False]],
        "row_limit": params.get("row_limit", 1000),
        "time_range": "No filter",
        "extras": {
            "where": " AND ".join(f"({f['sqlExpression']})" for f in filters if f["clause"] == "WHERE"),
            "having": " AND ".join(f"({f['sqlExpression']})" for f in filters if f["clause"] == "HAVING"),
        },
    }
    return {"datasource": {"id": dataset_id, "type": "table"}, "force": False, "queries": [query],
            "form_data": params, "result_format": "json", "result_type": "full"}


def replace_note(position: dict, title: str, note: str) -> dict:
    notes = [key for key, item in position.items() if isinstance(item, dict) and item.get("type") == "MARKDOWN"]
    if len(notes) > 1:
        raise RuntimeError(f"expected at most one note block, found {len(notes)}")
    for key in notes:
        position[key]["meta"]["code"] = note
    position["HEADER_ID"] = {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": title}}
    return position


def main() -> None:
    password = ADMIN_PASSWORD.read_text().strip()
    session = requests.Session()
    login = session.post(f"{BASE}/api/v1/security/login", timeout=20,
                         json={"username": "admin", "password": password, "provider": "db", "refresh": True})
    login.raise_for_status()
    session.headers["Authorization"] = f"Bearer {login.json()['access_token']}"
    csrf = session.get(f"{BASE}/api/v1/security/csrf_token/", timeout=20)
    csrf.raise_for_status()
    session.headers["X-CSRFToken"] = csrf.json()["result"]

    def call(method: str, path: str, **kwargs) -> dict:
        response = session.request(method, f"{BASE}/api/v1/{path}", timeout=60, **kwargs)
        response.raise_for_status()
        return response.json() if response.content else {}

    database = next(item for item in call("GET", "database/?q=(page_size:1000)")["result"]
                    if item["database_name"] == DATABASE_NAME)
    existing = {item["table_name"]: item["id"] for item in call("GET", "dataset/?q=(page_size:1000)")["result"]}
    datasets = {}
    for name, sql in DATASETS.items():
        if name in existing:
            datasets[name] = existing[name]
            call("PUT", f"dataset/{existing[name]}", json={"sql": sql})
        else:
            datasets[name] = call("POST", "dataset/", json={
                "database": database["id"], "schema": "reporting", "table_name": name, "sql": sql})["id"]
        call("PUT", f"dataset/{datasets[name]}/refresh")
        columns = call("GET", f"dataset/{datasets[name]}")["result"]["columns"]
        call("PUT", f"dataset/{datasets[name]}?override_columns=true", json={"columns": [
            {key: column[key] for key in ("column_name", "type", "groupby", "filterable", "expression")}
            | {"id": column["id"], "is_dttm": column["column_name"] == "report_date"}
            for column in columns]})

    for slug, spec in DASHBOARDS.items():
        dashboard = call("GET", f"dashboard/{slug}")["result"]
        charts = {chart["slice_name"]: chart["id"] for chart in call("GET", f"dashboard/{slug}/charts")["result"]}
        if set(charts) != set(spec["charts"]):
            raise RuntimeError(f"{slug} charts differ from the rebuild list: {sorted(set(charts) ^ set(spec['charts']))}")
        for title, (dataset, overrides, description) in spec["charts"].items():
            chart = call("GET", f"chart/{charts[title]}")["result"]
            params = chart_params(json.loads(chart["params"] or "{}"), datasets[dataset], overrides)
            call("PUT", f"chart/{charts[title]}", json={
                "datasource_id": datasets[dataset], "datasource_type": "table", "description": description,
                "params": json.dumps(params),
                "query_context": json.dumps(query_context(datasets[dataset], params)),
            })
        position = replace_note(json.loads(dashboard["position_json"]), spec["title"], spec["note"])
        call("PUT", f"dashboard/{dashboard['id']}", json={
            "dashboard_title": spec["title"], "position_json": json.dumps(position)})
        print(f"{spec['title']}: {BASE}/superset/dashboard/{dashboard['id']}/")

    for slug in RETIRED_SLUGS:
        found = [item for item in call("GET", "dashboard/?q=(page_size:1000)")["result"] if item["slug"] == slug]
        for item in found:
            chart_ids = [chart["id"] for chart in call("GET", f"dashboard/{item['id']}/charts")["result"]]
            call("DELETE", f"dashboard/{item['id']}")
            for chart_id in chart_ids:
                call("DELETE", f"chart/{chart_id}")
            print(f"deleted dashboard {item['id']} ({slug}) and charts {chart_ids}")


if __name__ == "__main__":
    main()
