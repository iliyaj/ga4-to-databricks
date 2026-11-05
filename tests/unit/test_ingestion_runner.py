from types import SimpleNamespace
from unittest.mock import Mock

from databricks.sdk.service.pipelines import UpdateInfoState

from ga4_pipeline.ingestion import runner


def test_start_and_wait_recognizes_completed_sdk_update() -> None:
    pipelines = Mock()
    pipelines.start_update.return_value.update_id = "update-1"
    pipelines.get_update.return_value.update.state = UpdateInfoState.COMPLETED
    workspace = SimpleNamespace(pipelines=pipelines)

    assert runner.start_and_wait(workspace, "pipeline-1") == (
        "update-1",
        UpdateInfoState.COMPLETED,
    )
    pipelines.get_update.assert_called_once_with("pipeline-1", "update-1")
