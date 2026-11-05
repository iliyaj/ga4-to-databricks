"""Record missing exports as assumed zero and resolve later source arrivals."""

import re
from datetime import date

from databricks.sdk import WorkspaceClient

from ga4_pipeline.ingestion.runner import _param, run_sql

ASSUMED_ZERO_STATUS = "ASSUMED_ZERO_MISSING_EXPORT"


class MissingExportCheck:
    def __init__(
        self, w: WorkspaceClient, warehouse_id: str | None, catalog: str,
        property_id: str, source_dataset: str, run_id: str, attempt_id: str,
    ):
        if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]*", catalog):
            raise ValueError("invalid catalog")
        if not re.fullmatch(r"[A-Za-z0-9_.-]{1,100}", attempt_id):
            raise ValueError("invalid source-check attempt ID")
        self.w = w
        self.warehouse_id = warehouse_id
        self.table = f"`{catalog}`.ops.source_missing_checks"
        self.property_id = property_id
        self.source_dataset = source_dataset
        self.run_id = run_id
        self.attempt_id = attempt_id
        self.scope = [_param("property_id", property_id), _param("source_dataset", source_dataset)]
        self._missing = self._read()

    def _read(self) -> dict[date, list[str]]:
        rows = run_sql(
            self.w, self.warehouse_id,
            f"""SELECT CAST(event_date AS STRING), check_id FROM {self.table}
                WHERE property_id = :property_id AND source_dataset = :source_dataset
                  AND status = 'MISSING'
                ORDER BY checked_at_utc, check_id""", self.scope,
        )
        missing = {}
        for day, check_id in rows:
            ids = missing.setdefault(date.fromisoformat(str(day)), [])
            if str(check_id) not in ids:
                ids.append(str(check_id))
        return missing

    def record_missing(self, day: date) -> dict | None:
        ids = self._missing.get(day, [])
        if not ids:
            run_sql(
                self.w, self.warehouse_id,
                f"""MERGE INTO {self.table} target
                    USING (SELECT :property_id AS property_id, :source_dataset AS source_dataset,
                                  CAST(:event_date AS DATE) AS event_date, :check_id AS check_id) source
                    ON target.property_id = source.property_id
                      AND target.source_dataset = source.source_dataset
                      AND target.event_date = source.event_date AND target.check_id = source.check_id
                    WHEN NOT MATCHED THEN INSERT
                        (property_id, source_dataset, event_date, check_id, run_id, status,
                         checked_at_utc, resolved_at_utc)
                    VALUES (source.property_id, source.source_dataset, source.event_date,
                            source.check_id, :run_id, 'MISSING', current_timestamp(), NULL)""",
                [*self.scope, _param("event_date", day), _param("check_id", self.attempt_id),
                 _param("run_id", self.run_id)],
            )
            self._missing = self._read()
            ids = self._missing.get(day, [])
        if not ids:
            return None
        return {"status": ASSUMED_ZERO_STATUS, "property_id": self.property_id,
                "source_dataset": self.source_dataset, "event_date": day.isoformat(),
                "event_count": 0, "missing_checks": len(ids), "attempt_ids": ids}

    def record_present(self, day: date) -> None:
        if not self._missing.get(day):
            return
        run_sql(
            self.w, self.warehouse_id,
            f"""UPDATE {self.table} SET status = 'RESOLVED', resolved_at_utc = current_timestamp()
                WHERE property_id = :property_id AND source_dataset = :source_dataset
                  AND event_date = CAST(:event_date AS DATE) AND status = 'MISSING'""",
            [*self.scope, _param("event_date", day)],
        )
        self._missing.pop(day, None)

    def missing_count(self, day: date) -> int:
        return len(self._missing.get(day, []))
