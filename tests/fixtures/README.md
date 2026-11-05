# Fixtures

Hand-authored synthetic GA4 BigQuery export rows and the versioned expected
counts that make them checkable (fixture version 3, 2026-09-23). No
real visitor identifiers, secrets or production extracts are present.

Expected outputs and the counting assumptions they rely on:
[`expected/scenarios.json`](expected/scenarios.json). Credential-free
verification:

```bash
uv run pytest tests/unit/test_fixtures.py
```

## Scenarios

| File (`ga4/`) | Covers | Headline expectation |
| --- | --- | --- |
| `daily_modern.jsonl` | Modern schema, 10 eligible sessions, duplicate delivery, duplicate instrumentation, genuine repeated clicks, same-timestamp distinct events, repeated parameter keys, missing identity/session, late arrival, midnight-spanning session, external host and query string | 3 identified clicks in 2 sessions, 1 unidentified click, 20% session download-click rate, 1 midnight-spanning session |
| `schema_historical.jsonl` | Historical schema shape (no `collected_traffic_source`, `session_traffic_source_last_click` or `privacy_info`), complete session spanning the 31 July / 1 August reprocessing boundary, known `.dmg` asset and unknown `latest.zip` asset | 2 sessions, 2 clicks, 1 unknown asset |
| `dst_boundary.jsonl` | Sydney daylight-saving start (4 October 2026, clock jumps forward) and end (5 April 2026, repeated hour) | Start: 20 UTC minutes but 80 local clock minutes; end: 120 UTC minutes but 60 local clock minutes |
| `intraday_handover_intraday.jsonl` | Intraday export shape before daily handover; sanitized URL with encoded spaces and query string | 1 session, 1 click |
| `intraday_handover_daily.jsonl` | Daily file repeating the intraday rows byte-identically plus one later event with optional attribution (`session_traffic_source_last_click`, nested as in the live export: `cross_channel_campaign` google / organic) and user properties | 3 overlap rows, 4 unique events |
| `schema_drift_additive.jsonl` | Additive schema drift: new top-level field `session_default_channel_group`, new nested field `device.web_info.screen_resolution`, batch sequencing fields (`batch_event_index`, `event_bundle_sequence_id`) and a new `scroll_depth` parameter | 1 session, no clicks; new parameter stays inside `event_params` |
| `schema_drift_type_change.jsonl` | Breaking schema drift: one `page_view` carries `event_timestamp` as a string and `geo` as a plain string instead of a struct | 1 session, no clicks; both type changes are incompatible |
| `param_edge_cases.jsonl` | Silver extraction edge cases: eight-parameter event with repeated `page_location`, tracking-parameter URLs to sanitize, `ga_session_id` delivered as `string_value`, null `event_params`, invalid `event_date` (`20260931`), non-numeric `event_timestamp` | 6 canonical events, 17 parameter occurrences, one promoted-type mismatch, one event without params |

## Rules

- No real user identifiers, secrets or production extracts; `user_pseudo_id`
  values use the `fixture_` prefix.
- Every scenario states its expected counts and classifier/key-version
  assumptions next to the data.
- Historical and current schema shapes are kept separately; the drift
  scenarios model additive and breaking schema changes against the Bronze
  contract.
- Counting rules for fixture version 1: byte-identical delivery repeats
  collapse; sessions are `(user_pseudo_id, ga_session_id)` from `session_start`
  rows; download clicks are `file_download` events deduplicated by
  `(event_timestamp, link_url, user_pseudo_id, ga_session_id)`. These are
  fixture contracts only, not the production key, session or classifier rules.

## Optional public-sample import

For extra schema-shape validation only, import Google's obfuscated public GA4
sample (e-commerce, not website downloads) into a local file and inspect it.
This needs BigQuery access and must never be committed:

```bash
bq query --use_legacy_sql=false --format=json \
  'SELECT * FROM `bigquery-public-data.ga4_obfuscated_sample_ecommerce.events_20210131` LIMIT 1000' \
  > data/ga4-public-sample.jsonl
```

Do not derive expected download counts from public e-commerce data; expected
outputs stay in `expected/scenarios.json`.