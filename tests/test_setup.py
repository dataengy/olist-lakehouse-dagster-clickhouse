"""The ClickHouse side of the adaptation: raw DDL from the contract, and raw assets wired to the core dbt models."""

from pathlib import Path

import dagster as dg

from olist_core import load_contract
from olist_dagster.definitions import RAW_TYPES, create_table_sql, defs

ROOT = Path(__file__).resolve().parent.parent


def test_raw_table_ddl_follows_the_contract():
    orders = load_contract(ROOT / "core" / "contracts" / "olist.odcs.yaml")[0]
    sql = create_table_sql("raw", orders, RAW_TYPES)
    assert sql.startswith("CREATE OR REPLACE TABLE `raw`.`orders` (`order_id` String, ")
    assert "`order_approved_at` Nullable(DateTime)" in sql  # optional in the contract
    assert sql.endswith("ENGINE = MergeTree ORDER BY (`order_id`)")


def test_raw_assets_feed_the_core_dbt_models():
    graph = defs.resolve_asset_graph()
    raw_orders = dg.AssetKey(["olist_raw", "orders"])
    assert graph.get(raw_orders).is_materializable
    assert raw_orders in graph.get(dg.AssetKey("stg_orders")).parent_keys
    assert dg.AssetKey("stg_orders") in graph.get(dg.AssetKey("fct_orders")).parent_keys
