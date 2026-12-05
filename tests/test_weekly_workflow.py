"""Structure of .github/workflows/weekly-extraction.yml for the all-fuel jobs.

The workflow cannot be run in CI; these checks read the YAML and catch wiring
mistakes that only show up on a Sunday (a job missing from the failure issue,
a refresh that never runs after a partial load).
"""

import os
import re
import shutil
import subprocess
import sys
from pathlib import Path
from unittest.mock import patch

import psycopg2
import pytest
import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from local_postgres import local_settings, verify_local_connection  # noqa: E402

WORKFLOW = (
    Path(__file__).resolve().parents[1] / ".github/workflows/weekly-extraction.yml"
)
JOBS = yaml.safe_load(WORKFLOW.read_text())["jobs"]
ALL_FUELS = JOBS["extract-chile-all-fuels"]
OE_ALL_FUELS = JOBS["extract-oe-all-fuels"]
# job, the migration that creates its table, the table
GUARDED = [
    ("extract-chile-all-fuels", "019", "chile_generation_all_fuels"),
    ("extract-oe-all-fuels", "022", "oe_unit_generation_all_fuels"),
]


def test_all_fuels_runs_after_the_coal_job_unless_cancelled():
    assert ALL_FUELS["needs"] == ["extract-chile"]
    assert ALL_FUELS["if"].startswith("${{ !cancelled() && (")
    assert "always()" not in ALL_FUELS["if"]
    assert "'Chile all fuels (Coordinador)'" in ALL_FUELS["if"]


def test_both_chile_jobs_share_one_concurrency_group():
    # One CL_API_KEY: two jobs at once would exceed its 60 requests/hour.
    groups = {
        JOBS[j]["concurrency"]["group"]
        for j in ("extract-chile", "extract-chile-all-fuels")
    }
    assert groups == {"coordinador-api"}


def test_oe_all_fuels_runs_after_the_facility_job_unless_cancelled():
    assert OE_ALL_FUELS["needs"] == ["extract-oe"]
    assert OE_ALL_FUELS["if"].startswith("${{ !cancelled() && (")
    assert "always()" not in OE_ALL_FUELS["if"]
    for source in ("'OE (Australia)'", "'OE all fuels (Australia)'", "'all'"):
        assert source in OE_ALL_FUELS["if"]


def test_every_dispatch_source_an_all_fuel_job_listens_to_is_offered():
    on = yaml.safe_load(WORKFLOW.read_text())[True]  # YAML 1.1 reads "on" as True
    offered = set(on["workflow_dispatch"]["inputs"]["source"]["options"])
    for job, _, _ in GUARDED:
        named = set(re.findall(r"inputs\.source == '([^']+)'", JOBS[job]["if"]))
        assert named <= offered, job


@pytest.mark.parametrize("job,migration,table", GUARDED)
def test_every_step_after_the_guard_needs_its_migration(job, migration, table):
    steps = JOBS[job]["steps"]
    guard = next(i for i, s in enumerate(steps) if s.get("id") == "guard")
    for step in steps[guard + 1 :]:
        assert "steps.guard.outputs.applied == 'true'" in step.get("if", ""), step[
            "name"
        ]


@pytest.mark.parametrize("job,migration,table", GUARDED)
def test_the_views_are_refreshed_before_reconcile(job, migration, table):
    names = [s["name"] for s in JOBS[job]["steps"]]
    refresh = next(i for i, n in enumerate(names) if n.startswith("Refresh the"))
    reconcile = next(i for i, n in enumerate(names) if n.startswith("Reconcile"))
    assert refresh < reconcile


def test_the_australian_views_are_refreshed_after_a_partial_load():
    # The load step fails the job after a bad part, but the parts it stored
    # must still reach the views: refresh-views' all-views refresh skips them.
    step = next(s for s in OE_ALL_FUELS["steps"] if s["name"].startswith("Refresh the"))
    assert step["if"].startswith("${{ !cancelled() && ")
    assert "steps.load.outputs.loaded == 'true'" in step["if"]
    assert "--source oe_all_fuels" in step["run"]


def test_the_australian_reconcile_fails_when_a_grid_wrote_nothing(tmp_path):
    # A local run once wrote the extractor's output outside extracted_data/;
    # the job loaded nothing, reconciled nothing and passed.
    script = next(s for s in OE_ALL_FUELS["steps"] if s["name"].startswith("Reconcile"))["run"]
    (tmp_path / "extracted_data").mkdir()
    rc = subprocess.run(["bash", "-c", script], cwd=tmp_path, capture_output=True, text=True)
    assert rc.returncode == 1 and "NEM: no extraction metadata" in rc.stdout


@pytest.mark.parametrize("job,migration,table", GUARDED)
def test_refresh_views_runs_after_a_partial_all_fuel_load(job, migration, table):
    # Also so check-daily-rollups (after refresh-views) never compares a
    # daily view with a monthly view this job is still refreshing.
    refresh = JOBS["refresh-views"]
    assert job in refresh["needs"]
    assert f"needs.{job}.outputs.loaded == 'true'" in refresh["if"]
    assert JOBS[job]["outputs"]["loaded"] == "${{ steps.load.outputs.loaded }}"


def test_every_job_the_notifier_needs_is_named_in_its_issue():
    notify = JOBS["notify-failure"]
    script = notify["steps"][0]["with"]["script"]
    named = set(re.findall(r"'([a-z-]+)': '\$\{\{ needs\.", script))
    assert set(notify["needs"]) == named


# --- the guard step against a disposable LOCAL PostgreSQL ------------------


def _guard(
    env_db: dict, start_override: str, tmp_path, job: str = "extract-chile-all-fuels"
) -> tuple[int, str]:
    """Run the guard step's script as the runner would; (exit code, outputs)."""
    script = next(s for s in JOBS[job]["steps"] if s.get("id") == "guard")["run"]
    out = tmp_path / "github_output"
    out.write_text("")
    env = {
        **os.environ,
        **env_db,
        "PGSSLMODE": "disable",
        "START_OVERRIDE": start_override,
        "GITHUB_OUTPUT": str(out),
    }
    rc = subprocess.run(["bash", "-c", script], env=env, capture_output=True).returncode
    return rc, out.read_text()


@pytest.fixture
def guard_db():
    dsn = os.getenv("COAL_TEST_PG_DSN")
    if not dsn:
        pytest.skip("Set COAL_TEST_PG_DSN to a disposable local database")
    if not shutil.which("psql"):
        pytest.skip("psql not installed")
    with patch.dict(os.environ):
        parts = local_settings(
            dsn, r"(?:coal_hotfix_tests_[a-z0-9_]+|power_generation_test)"
        )
        conn = psycopg2.connect(**parts, connect_timeout=5)
        conn.autocommit = True
        verify_local_connection(conn, parts["dbname"])
        env_db = {
            "POSTGRES_HOST": parts["host"],
            "POSTGRES_PORT": str(parts.get("port", 5432)),
            "POSTGRES_USER": parts["user"],
            "POSTGRES_DB": parts["dbname"],
            "PGPASSWORD": parts.get("password", ""),
        }
        with conn.cursor() as cur:
            cur.execute("DROP SCHEMA IF EXISTS ingestion CASCADE")
            cur.execute("CREATE SCHEMA ingestion")
        try:
            yield conn.cursor(), env_db
        finally:
            conn.close()


@pytest.mark.parametrize("job,migration,table", GUARDED)
def test_guard_skips_without_the_ledger_or_its_migration_and_fails_on_an_empty_table(
    guard_db, tmp_path, job, migration, table
):
    cur, env_db = guard_db

    def guard(start_override=""):
        return _guard(env_db, start_override, tmp_path, job)

    assert guard() == (0, "applied=false\n")  # no ledger table
    cur.execute(
        "CREATE TABLE ingestion.schema_migrations (version TEXT PRIMARY KEY, notes TEXT)"
    )
    cur.execute("INSERT INTO ingestion.schema_migrations VALUES ('018', '')")
    assert guard() == (0, "applied=false\n")  # ledger without the migration
    cur.execute("INSERT INTO ingestion.schema_migrations VALUES (%s, '')", (migration,))
    cur.execute(f"CREATE TABLE ingestion.{table} (timestamp_ms BIGINT, network_code TEXT)")
    assert guard() == (1, "applied=true\n")  # empty: run the backfill
    assert guard("2026-01-01") == (0, "applied=true\n")  # the backfill itself
    cur.execute(f"INSERT INTO ingestion.{table} VALUES (1, 'NEM'), (1, 'WEM')")
    assert guard() == (0, "applied=true\n")  # a weekly run


def test_the_australian_guard_fails_while_one_grid_has_no_rows(guard_db, tmp_path):
    # The window starts at the stored grid furthest behind: a grid with no rows
    # would start at the other grid's date and never get its history.
    cur, env_db = guard_db
    cur.execute(
        "CREATE TABLE ingestion.schema_migrations (version TEXT PRIMARY KEY, notes TEXT)"
    )
    cur.execute("INSERT INTO ingestion.schema_migrations VALUES ('022', '')")
    cur.execute(
        "CREATE TABLE ingestion.oe_unit_generation_all_fuels (timestamp_ms BIGINT, network_code TEXT)"
    )
    cur.execute("INSERT INTO ingestion.oe_unit_generation_all_fuels VALUES (1, 'NEM')")
    assert _guard(env_db, "", tmp_path, "extract-oe-all-fuels") == (1, "applied=true\n")
    assert _guard(env_db, "2019-01-01", tmp_path, "extract-oe-all-fuels") == (0, "applied=true\n")


@pytest.mark.parametrize("job,migration,table", GUARDED)
def test_a_guard_query_error_fails_instead_of_skipping(
    guard_db, tmp_path, job, migration, table
):
    _, env_db = guard_db
    rc, out = _guard(
        {**env_db, "POSTGRES_DB": "no_such_database"}, "", tmp_path, job
    )
    assert rc != 0 and "applied=false" not in out


@pytest.mark.parametrize(
    "job",
    [
        name
        for name, job in JOBS.items()
        if any("upload-artifact" in s.get("uses", "") for s in job.get("steps", []))
    ],
)
def test_every_artifact_upload_waits_for_the_secret_redaction(job):
    # The repository is public: artifact files must pass src/redact_artifacts.py
    # first (the ENTSO-E key leaked through a failure artifact in November 2026).
    steps = JOBS[job]["steps"]
    redact = next((i for i, s in enumerate(steps) if s.get("id") == "redact"), None)
    assert redact is not None, f"{job}: no redaction step"
    assert "redact_artifacts.py" in steps[redact]["run"]
    for i, step in enumerate(steps):
        if "upload-artifact" in step.get("uses", ""):
            assert i > redact, f"{job}: upload before the redaction"
            assert "steps.redact.outcome == 'success'" in step["if"], (
                f"{job}: upload not gated"
            )
