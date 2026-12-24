"""Offline tests for how the bulk uploader calls pepdbagent. No database, no network."""

from unittest import mock

import pandas as pd
import peprs
from peprs import peppy

from geopephub import metageo_pephub
from geopephub.metageo_pephub import _upload_gse_project

SAMPLES = [{"sample_name": "gsm1", "code": "007"}, {"sample_name": "gsm2", "code": ""}]


def make_project():
    """A project like the ones geofetch returns."""
    config = {"pep_version": "2.1.0", "description": "Mouse liver"}
    return peppy.Project().from_pandas(pd.DataFrame(SAMPLES), config=config)


def run_one_upload():
    """Run the uploader over a single GSE with geofetch stubbed out."""
    agent = mock.MagicMock()
    log_connection = mock.MagicMock()
    gse_log = mock.MagicMock()
    log_model_dict = {"GSE100000": gse_log}

    with mock.patch.object(metageo_pephub, "geofetch"), mock.patch.object(
        metageo_pephub, "run_geofetch", return_value={"GSE100000_raw": make_project()}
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


def test_bulk_upload_sends_a_project_pepdbagent_accepts():
    """pepdbagent takes only a peprs project, and stores the cells it holds as they are."""
    agent, _ = run_one_upload()

    sent = agent.project.create.call_args.kwargs["project"]
    assert isinstance(sent, peprs.Project)
    raw = sent.to_dict(raw=True, by_sample=True)
    assert raw["samples"] == SAMPLES
    assert raw["config"]["name"] == "gse100000"
    assert raw["config"]["description"].startswith("Data from [GEO GSE100000](https://")
    assert raw["config"]["description"].endswith("\nMouse liver")
