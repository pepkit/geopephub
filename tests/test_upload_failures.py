"""Offline tests for which failures turn an upload job red. Statuses go to SQLite."""

from unittest import mock

import pytest

from geopephub import metageo_pephub
from geopephub.db_utils import BaseEngine
from geopephub.metageo_pephub import (
    UploadsFailedError,
    check_by_date,
    upload_queued_projects,
)
from geopephub.models import CycleModel, StatusModel

PERIOD = {"start_period": "2026/12/23", "end_period": "2026/12/24"}


class Jobs:
    """Upload jobs against a real status database, with GEO and PEPhub stubbed out."""

    def __init__(self):
        self.db = BaseEngine(dsn="sqlite://")
        self.unreadable = set()  # geofetch raises
        self.empty = set()  # geofetch finds no data
        self.refused = set()  # pepdbagent raises
        self.projects = ("raw",)

    def queue(self, *gses, target="geo", **period):
        cycle = self.db.update_upload_cycle(
            CycleModel(target=target, status="queued", **(period or PERIOD))
        )
        project = {"target": target, "status": "queued", "log_stage": 0}
        for gse in gses:
            self.db.upload_project_log(
                StatusModel(gse=gse, upload_cycle_id=cycle.id, **project)
            )

    def statuses(self, cycle_id=1):
        failed = self.db.get_failed_project(cycle_id)
        return {project.gse: project.status for project in failed}

    def fetch(self, gse, _):
        if gse in self.unreadable:
            raise ValueError("cannot read series")
        if gse in self.empty:
            return {}
        return {f"{gse}_{kind}": mock.MagicMock() for kind in self.projects}

    def create(self, name, tag, **_):
        if name in self.refused or f"{name}_{tag}" in self.refused:
            raise ValueError("cannot store project")

    def run(self, job, target="geo", **kwargs):
        agent = mock.MagicMock()
        agent.project.create.side_effect = self.create
        with mock.patch.multiple(
            metageo_pephub,
            get_agent=lambda: agent,
            get_base_db_engine=lambda: self.db,
            run_geofetch=self.fetch,
        ):
            job(target=target, tag="default", **kwargs)


@pytest.fixture
def jobs():
    return Jobs()


def test_refused_uploads_fail_the_job_and_the_checker_retries_them(jobs):
    jobs.queue("GSE1", "GSE2", "GSE3", "GSE4")
    jobs.refused = {"GSE1", "GSE2", "GSE3"}

    with pytest.raises(UploadsFailedError, match="3 of 4 projects failed"):
        jobs.run(upload_queued_projects)
    assert set(jobs.statuses()) == jobs.refused

    with pytest.raises(UploadsFailedError):
        jobs.run(check_by_date, **PERIOD)

    jobs.refused = set()
    jobs.run(check_by_date, **PERIOD)
    assert jobs.statuses() == {}
    cycle = jobs.db.was_run_successful(target="geo", **PERIOD)
    assert (cycle.number_of_successes, cycle.number_of_failures) == (4, 0)


@pytest.mark.parametrize("cause", ["unreadable", "refused"])
def test_checker_ignores_a_few_series_that_always_fail(jobs, cause):
    """They are all a checker retries on a normal day, so all of its retries fail."""
    jobs.queue(*(f"GSE{number}" for number in range(1, 8)))
    failing = {"GSE1", "GSE2", "GSE3"}
    setattr(jobs, cause, failing)

    jobs.run(upload_queued_projects)
    jobs.run(check_by_date, **PERIOD)
    assert set(jobs.statuses()) == failing


def test_one_bad_series_does_not_fail_a_small_cycle(jobs):
    jobs.queue("GSE1", "GSE2")
    jobs.refused = {"GSE1"}

    jobs.run(upload_queued_projects)
    jobs.run(check_by_date, **PERIOD)
    assert jobs.statuses() == {"GSE1": "failure"}


def test_series_without_data_never_fail_a_job(jobs):
    jobs.queue("GSE1", "GSE2")
    jobs.empty = {"GSE1", "GSE2"}

    jobs.run(upload_queued_projects)
    jobs.run(check_by_date, **PERIOD)
    assert jobs.statuses() == {"GSE1": "warning", "GSE2": "warning"}


def test_job_fails_when_geofetch_reads_nothing(jobs):
    """Empty series must not hide that every other series failed."""
    jobs.unreadable = {"GSE1", "GSE2", "GSE3"}
    jobs.empty = {"GSE4", "GSE5", "GSE6", "GSE7"}
    jobs.queue(*jobs.unreadable, *jobs.empty)

    with pytest.raises(UploadsFailedError, match="3 of 3 projects failed"):
        jobs.run(upload_queued_projects)


def test_a_failed_cycle_does_not_stop_the_next_one(jobs):
    jobs.refused = {"GSE1", "GSE2", "GSE3"}
    jobs.queue(*jobs.refused, **PERIOD)
    jobs.queue("GSE4", start_period="2026/12/24", end_period="2026/12/25")

    with pytest.raises(UploadsFailedError):
        jobs.run(upload_queued_projects)
    assert set(jobs.statuses(1)) == jobs.refused
    assert jobs.statuses(2) == {}


def test_failure_of_one_of_two_projects_is_recorded(jobs):
    """BEDbase series have two projects but one status, which the last one must not reset."""
    jobs.queue("GSE1", "GSE2", "GSE3", target="bedbase")
    jobs.projects = ("samples", "series")
    jobs.refused = {"GSE1_samples"}

    jobs.run(upload_queued_projects, target="bedbase")
    assert jobs.statuses() == {"GSE1": "failure"}
