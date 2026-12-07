"""Migration 028: the tracker may read gem_plant_capacity_yearly (tracker #59)."""

from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_the_tracker_role_is_granted_the_table_and_the_surface_check_expects_it():
    migration = (
        ROOT / "schema/migrations/028_gem_plant_capacity_yearly.sql"
    ).read_text()
    check = (ROOT / "schema/checks/dashboard_ro_surface.sql").read_text()
    assert (
        "GRANT SELECT ON public.gem_plant_capacity_yearly TO dashboard_ro" in migration
    )
    assert "version = '028'" in check and "public.gem_plant_capacity_yearly" in check


def test_the_rollback_keeps_plant_datas_table():
    rollback = (
        ROOT / "schema/migrations/rollback/028_gem_plant_capacity_yearly.sql"
    ).read_text()
    assert (
        "REVOKE SELECT ON public.gem_plant_capacity_yearly FROM dashboard_ro"
        in rollback
    )
    assert "DROP" not in rollback
