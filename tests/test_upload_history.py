"""Offline tests for how the bulk uploader calls pepdbagent. No database, no network."""

from unittest import mock

from geopephub import metageo_pephub
from geopephub.metageo_pephub import _upload_gse_project


class FakeProject:
    """Stand-in for the project geofetch returns."""

    description = "Data from GEO"


def run_one_upload():
    """Run the uploader over a single GSE with geofetch stubbed out."""
    agent = mock.MagicMock()
    log_connection = mock.MagicMock()
    gse_log = mock.MagicMock()
    log_model_dict = {"GSE100000": gse_log}

    with mock.patch.object(metageo_pephub, "geofetch"), mock.patch.object(
        metageo_pephub, "run_geofetch", return_value={"gse100000_default": FakeProject()}
    ), mock.patch.object(
        metageo_pephub, "add_link_to_description", side_effect=lambda gse, pep: pep
    ):
        status = _upload_gse_project(
            agent, log_connection, log_model_dict, target="geo", tag="default"
        )
    return agent, status


def test_bulk_upload_does_not_record_history():
    """Re-uploading generated GEO projects must not keep a copy of each replaced version."""
    agent, status = run_one_upload()

    agent.project.create.assert_called_once()
    assert agent.project.create.call_args.kwargs["record_history"] is False
    assert status["success"] == 1


def test_bulk_upload_still_overwrites():
    """Opting out of history must not stop the uploader from replacing the project."""
    agent, _ = run_one_upload()

    assert agent.project.create.call_args.kwargs["overwrite"] is True
