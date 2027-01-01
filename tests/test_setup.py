"""The adaptation as a whole: raw DDL from the contract, and the asset graph from the CSV files to the core dbt models."""

from pathlib import Path

import dagster as dg

from olist_core import load_contract
from olist_dagster import verify
from olist_dagster.ch import create_table_sql
from olist_dagster.definitions import build_definitions, stages_in_sync
from olist_dagster.settings import CONFIG, TABLES

ROOT = Path(__file__).resolve().parent.parent
RAW_TYPES = CONFIG["raw_types"]
defs = build_definitions(full=True, dashboard=True)


def test_raw_table_ddl_follows_the_contract():
    tables = {t.name: t for t in load_contract(ROOT / "core" / "contracts" / "olist.odcs.yaml")}
    orders = tables["orders"]
    sql = create_table_sql("raw", orders, RAW_TYPES)
    assert sql.startswith("CREATE OR REPLACE TABLE `raw`.`orders` (`order_id` String, ")
    assert "`order_approved_at` Nullable(DateTime)" in sql  # optional in the contract
    assert sql.endswith("ENGINE = MergeTree ORDER BY (`order_id`)")

    geolocation = create_table_sql("raw", tables["geolocation"], RAW_TYPES)
    assert "`geolocation_lat` Float64" in geolocation
    assert geolocation.endswith("ORDER BY ()")  # the contract gives this table no key


def test_raw_assets_feed_the_core_dbt_models():
    graph = defs.resolve_asset_graph()
    raw_orders = dg.AssetKey(["olist_raw", "orders"])
    assert graph.get(raw_orders).is_materializable
    assert raw_orders in graph.get(dg.AssetKey("core_orders")).parent_keys
    assert dg.AssetKey("core_orders") in graph.get(dg.AssetKey("fct_orders")).parent_keys


def test_batch_path_runs_from_the_csv_files_to_the_models():
    graph = defs.resolve_asset_graph()
    path = [["olist_csv"], ["pg", "orders"], ["olist_raw", "orders"], ["core_orders"]]
    for parent, child in zip(path, path[1:]):
        assert dg.AssetKey(parent) in graph.get(dg.AssetKey(child)).parent_keys


def test_every_contract_table_goes_through_postgres():
    keys = defs.resolve_asset_graph().get_all_asset_keys()
    for prefix in ("pg", "olist_raw"):
        assert {k.path[1] for k in keys if k.path[0] == prefix} == set(TABLES)


def test_simple_mode_goes_from_the_files_to_clickhouse_and_the_dashboard():
    graph = build_definitions(full=False, dashboard=True).resolve_asset_graph()
    keys = graph.get_all_asset_keys()
    assert not any(k.path[0] in ("pg", "cdc_pipeline") for k in keys)
    assert {k.path[1] for k in keys if k.path[0] == "olist_raw"} == set(TABLES)
    assert graph.get(dg.AssetKey(["olist_raw", "orders"])).parent_keys == {dg.AssetKey("olist_csv")}
    assert dg.AssetKey("fct_orders") in graph.get(dg.AssetKey("metabase_dashboard")).parent_keys
    assert not graph.asset_check_keys & {stages_in_sync.check_key}


def test_metabase_is_optional():
    keys = build_definitions(full=False, dashboard=False).resolve_asset_graph().get_all_asset_keys()
    assert dg.AssetKey("metabase_dashboard") not in keys and dg.AssetKey("fct_orders") in keys


def test_cdc_check_waits_for_the_raw_tables():
    graph = defs.resolve_asset_graph()
    pipeline = dg.AssetKey("cdc_pipeline")
    keyed = {dg.AssetKey(["pg", t.name]) for t in TABLES.values() if t.primary_key}
    assert graph.get(pipeline).parent_keys == keyed
    [check] = graph.get_check_keys_for_assets({pipeline})
    raw = {dg.AssetKey(["olist_raw", name]) for name in TABLES}
    assert graph.get(check).parent_entity_keys >= raw | {pipeline}


def test_steps_run_one_at_a_time():
    assert defs.executor is dg.in_process_executor


def test_failed_cdc_check_fails_the_run():
    [spec] = stages_in_sync.check_specs
    assert spec.blocking  # else `make materialize` exits 0 on differences


def test_cdc_check_reports_a_difference(monkeypatch):
    counts = {"orders": {"csv": {"rows": 2}, "postgres": {"rows": 1}, "raw": {"rows": 1}, "cdc": None}}
    monkeypatch.setattr(verify, "wait_in_sync", lambda: (["orders: rows"], counts))
    result = stages_in_sync()
    assert not result.passed
    assert result.metadata["differences"].value == ["orders: rows"]
    assert result.metadata["counts"].value == counts
