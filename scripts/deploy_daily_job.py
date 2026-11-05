"""Build and deploy the GA4 daily wheel task to the dev workspace."""

from __future__ import annotations

import argparse
import hashlib
import os
import subprocess
import zipfile
from pathlib import Path

import yaml
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.catalog import EnablePredictiveOptimization
from databricks.sdk.service.compute import Environment
from databricks.sdk.service.jobs import (
    CronSchedule,
    JobEnvironment,
    JobParameterDefinition,
    JobSettings,
    PauseStatus,
    PerformanceTarget,
    PythonWheelTask,
    Task,
)
from databricks.sdk.service.workspace import ImportFormat

ROOT = Path(__file__).resolve().parents[1]
CONFIG = ROOT / "resources" / "jobs" / "ga4_daily.yaml"


def main() -> None:
    parser = argparse.ArgumentParser(description="Deploy the GA4 daily Databricks Job")
    parser.add_argument("--activate", action="store_true")
    parser.add_argument("--auth-type", default=None)
    args = parser.parse_args()
    config = yaml.safe_load(CONFIG.read_text())
    for key, variable in (
        ("profile", "DATABRICKS_PROFILE"),
        ("source_project", "GA4_BIGQUERY_PROJECT"),
        ("source_dataset", "GA4_BIGQUERY_DATASET"),
        ("connection_name", "DATABRICKS_GA4_CONNECTION"),
    ):
        config[key] = os.getenv(variable, config[key])
    dist = ROOT / "dist"
    subprocess.run(["uv", "build", "--wheel", "--out-dir", str(dist)], cwd=ROOT, check=True)
    wheels = sorted(dist.glob("ga4_pipeline-*.whl"), key=lambda path: path.stat().st_mtime)
    if not wheels:
        raise RuntimeError("wheel build produced no artifact")
    wheel = wheels[-1]
    with zipfile.ZipFile(wheel) as archive:
        if "ga4_pipeline/config/download_events.yaml" not in archive.namelist():
            raise RuntimeError("wheel lacks config/download_events.yaml; create it from download_events.example.yaml")
    wheel_bytes = wheel.read_bytes()
    wheel_hash = hashlib.sha256(wheel_bytes).hexdigest()[:12]
    workspace_dir = f"{config['workspace_dist']}/{wheel_hash}"
    workspace_path = f"{workspace_dir}/{wheel.name}"
    w = WorkspaceClient(profile=config["profile"], auth_type=args.auth_type)
    w.catalogs.update(
        config["catalog"],
        enable_predictive_optimization=EnablePredictiveOptimization(
            config["predictive_optimization"]
        ),
    )
    w.workspace.mkdirs(workspace_dir)
    w.workspace.upload(workspace_path, wheel_bytes, format=ImportFormat.RAW, overwrite=True)

    task = Task(
        task_key="daily",
        python_wheel_task=PythonWheelTask(
            package_name="ga4-pipeline",
            entry_point="ga4-daily",
            parameters=[
                "--schedule-date", "{{job.parameters.schedule_date}}",
                "--run-id", "{{job.parameters.run_id}}",
                "--attempt-id", "{{task.run_id}}",
                "--sql-compute", config["sql_compute"],
                "--catalog", config["catalog"],
                "--source-project", config["source_project"],
                "--source-dataset", config["source_dataset"],
                "--pipeline-name", config["pipeline_name"],
                "--connection-name", config["connection_name"],
                "--secret-scope", config["secret_scope"],
                "--secret-key", config["secret_key"],
            ],
        ),
        environment_key="ga4_daily",
        max_retries=config["max_retries"],
        min_retry_interval_millis=3600000,
        retry_on_timeout=config["retry_on_timeout"],
        disable_auto_optimization=config["disable_auto_optimization"],
        timeout_seconds=3600,
    )
    settings = JobSettings(
        name=config["name"],
        description="Sydney 23:00 GA4 source, Bronze, Gold and BI release on automated serverless compute",
        tasks=[task],
        environments=[
            JobEnvironment(
                environment_key="ga4_daily",
                spec=Environment(
                    environment_version=config["environment_version"],
                    dependencies=[workspace_path],
                ),
            )
        ],
        parameters=[
            JobParameterDefinition(name="schedule_date", default="{{job.start_time.iso_date}}"),
            JobParameterDefinition(name="run_id", default="{{job.run_id}}"),
        ],
        schedule=CronSchedule(
            quartz_cron_expression=config["schedule"]["quartz_cron_expression"],
            timezone_id=config["schedule"]["timezone_id"],
            pause_status=PauseStatus.UNPAUSED if args.activate else PauseStatus.PAUSED,
        ),
        max_concurrent_runs=1,
        performance_target=PerformanceTarget(config["performance_target"]),
        timeout_seconds=14400,
    )
    existing = list(w.jobs.list(name=config["name"]))
    if len(existing) > 1:
        raise RuntimeError("multiple jobs have the configured name")
    if existing:
        job_id = existing[0].job_id
        current = w.jobs.get(job_id).settings
        settings.description = current.description
        settings.email_notifications = current.email_notifications
        w.jobs.reset(job_id, settings)
    else:
        job_id = w.jobs.create(
            name=settings.name,
            description=settings.description,
            tasks=settings.tasks,
            environments=settings.environments,
            parameters=settings.parameters,
            schedule=settings.schedule,
            max_concurrent_runs=settings.max_concurrent_runs,
            performance_target=settings.performance_target,
            timeout_seconds=settings.timeout_seconds,
        ).job_id
    print(f"job_id={job_id} wheel={workspace_path} schedule_active={args.activate}")


if __name__ == "__main__":
    main()
