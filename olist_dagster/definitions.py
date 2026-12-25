"""Dagster + ClickHouse adaptation of olist-lakehouse-core.

Raw layer: one asset per contract table, its CSV bulk-loaded into ClickHouse.
Models: the core dbt package, built by dbt-clickhouse from this setup's dbt project.
"""

import os
from pathlib import Path

import clickhouse_connect
import dagster as dg
import yaml
from clickhouse_connect.driver.tools import insert_file
from dagster_dbt import DbtCliResource, DbtProject, dbt_assets, get_asset_keys_by_output_name_for_source

from olist_core import Table, csv_path, load_contract

ROOT = Path(__file__).resolve().parent.parent
RAW_TYPES = yaml.safe_load((ROOT / "config" / "config.yaml").read_text(encoding="utf-8"))["raw_types"]
TABLES = {t.name: t for t in load_contract(ROOT / "core" / "contracts" / "olist.odcs.yaml")}

dbt_project = DbtProject(project_dir=ROOT / "dbt")
dbt_project.prepare_if_dev()


def create_table_sql(database: str, table: Table, types: dict) -> str:
    """DDL of a raw table: contract columns in this stack's types, ordered by the contract's primary key."""
    columns = ", ".join(
        f"`{c.name}` {types[c.type] if c.required else f'Nullable({types[c.type]})'}" for c in table.columns
    )
    order_by = ", ".join(f"`{k}`" for k in table.primary_key)
    return f"CREATE OR REPLACE TABLE `{database}`.`{table.name}` ({columns}) ENGINE = MergeTree ORDER BY ({order_by})"


@dbt_assets(manifest=dbt_project.manifest_path)
def olist_dbt(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()


def raw_asset(key: dg.AssetKey) -> dg.AssetsDefinition:
    table = TABLES[key.path[-1]]  # a dbt source table that is not in the contract fails here, at load time

    @dg.asset(key=key, group_name="raw", kinds={"clickhouse"})
    def load() -> dg.MaterializeResult:
        database = os.environ["OLIST_RAW_SCHEMA"]
        path = csv_path(os.environ["OLIST_DATA_DIR"], table)
        client = clickhouse_connect.get_client(
            host=os.environ["CLICKHOUSE_HOST"],
            port=int(os.environ["CLICKHOUSE_HTTP_PORT"]),
            username=os.environ["CLICKHOUSE_USER"],
            password=os.environ["CLICKHOUSE_PASSWORD"],
        )
        client.command(f"CREATE DATABASE IF NOT EXISTS `{database}`")
        client.command(create_table_sql(database, table, RAW_TYPES))  # full reload: the asset is idempotent
        # As landed: ClickHouse would otherwise trim unquoted fields, turning a blank-only value into NULL.
        settings = {"input_format_csv_trim_whitespaces": 0}
        summary = insert_file(client, table.name, str(path), database=database, settings=settings)
        return dg.MaterializeResult(metadata={"rows": summary.written_rows})

    return load


# Raw assets take the keys dagster-dbt gives to the tables of the core's `olist_raw` source, so lineage connects.
raw_assets = [raw_asset(key) for key in get_asset_keys_by_output_name_for_source([olist_dbt], "olist_raw").values()]

defs = dg.Definitions(
    assets=[*raw_assets, olist_dbt],
    resources={"dbt": DbtCliResource(project_dir=dbt_project)},
)
