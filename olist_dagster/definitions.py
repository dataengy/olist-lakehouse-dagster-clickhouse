"""Dagster + ClickHouse adaptation of olist-lakehouse-core.

Batch: Kaggle CSV files -> Postgres, the source database -> ClickHouse raw tables, one asset per contract table each.
Models: the core dbt package, built by dbt-clickhouse from this setup's dbt project.
CDC: the changes of Postgres streamed into ClickHouse, with a check that every stage holds the same data.
BI: a Metabase dashboard on the marts.
Without `cdc` in COMPOSE_PROFILES the CSV files go straight to ClickHouse: no Postgres, no stream.
"""

import sys
from pathlib import Path

import dagster as dg
from dagster_dbt import DbtCliResource, DbtProject, dbt_assets, get_asset_keys_by_output_name_for_source

from olist_core import Table, csv_path
from olist_dagster import bi, cdc, ch, kaggle_loader, pg, verify
from olist_dagster.settings import CONFIG, ROOT, TABLES, env, through_postgres, uses

dbt_project = DbtProject(project_dir=ROOT / "dbt")
dbt_project.prepare_if_dev()


@dbt_assets(manifest=dbt_project.manifest_path)
def olist_dbt(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()


@dg.asset(group_name="source", kinds={"kaggle", "csv"})
def olist_csv() -> dg.MaterializeResult:
    """CSV files of the dataset in OLIST_DATA_DIR; nothing is downloaded when they are already there."""
    files = kaggle_loader.download(
        CONFIG["dataset"]["kaggle_slug"], Path(env("OLIST_DATA_DIR")).expanduser(), [t.file for t in TABLES.values()]
    )
    return dg.MaterializeResult(metadata={"files": len(files), "bytes": sum(f.stat().st_size for f in files)})


def pg_asset(table: Table) -> dg.AssetsDefinition:
    @dg.asset(key=["pg", table.name], deps=[olist_csv], group_name="postgres", kinds={"postgres"})
    def load() -> dg.MaterializeResult:
        return dg.MaterializeResult(metadata=pg.load_table(table, csv_path(env("OLIST_DATA_DIR"), table)))

    return load


def raw_asset(key: dg.AssetKey, from_postgres: bool) -> dg.AssetsDefinition:
    table = TABLES[key.path[-1]]  # a dbt source table that is not in the contract fails here, at load time
    source = dg.AssetKey(["pg", table.name]) if from_postgres else olist_csv

    @dg.asset(key=key, deps=[source], group_name="raw", kinds={"clickhouse"})
    def load() -> dg.MaterializeResult:
        rows = ch.raw_load(table) if from_postgres else ch.csv_load(table, csv_path(env("OLIST_DATA_DIR"), table))
        return dg.MaterializeResult(metadata={"rows": rows})

    return load


def raw_assets(from_postgres: bool) -> list[dg.AssetsDefinition]:
    """They take the keys dagster-dbt gives to the tables of the core's `olist_raw` source, so lineage connects."""
    keys = get_asset_keys_by_output_name_for_source([olist_dbt], "olist_raw").values()
    return [raw_asset(key, from_postgres) for key in keys]


@dg.asset(deps=[["pg", t.name] for t in cdc.keyed_tables()], group_name="cdc", kinds={"kafka", "clickhouse"})
def cdc_pipeline() -> dg.MaterializeResult:
    """Debezium connector on Postgres and the ClickHouse tables that its topics fill."""
    return dg.MaterializeResult(metadata=cdc.setup())


# The check reads the raw tables too, so in a run that loads them it has to wait for them.
# blocking: without it a failed check leaves the run successful, and `make materialize` exits 0.
@dg.asset_check(
    asset=cdc_pipeline, additional_deps=[dg.AssetKey(["olist_raw", name]) for name in TABLES], blocking=True
)
def stages_in_sync() -> dg.AssetCheckResult:
    """CSV files, Postgres, raw tables and the state from CDC hold the same data."""
    differences, counts = verify.wait_in_sync()
    return dg.AssetCheckResult(passed=not differences, metadata={"differences": differences, "counts": counts})


@dg.asset(deps=list(olist_dbt.keys), group_name="bi", kinds={"metabase"})
def metabase_dashboard() -> dg.MaterializeResult:
    """Metabase dashboard on the marts; fails when one of its cards has no data."""
    links = bi.provision()
    urls = {name: dg.MetadataValue.url(links[name]) for name in ("dashboard", "metabase")}
    return dg.MaterializeResult(metadata={**urls, "cards": links["cards"]})


def build_definitions(full: bool, dashboard: bool) -> dg.Definitions:
    """`full`: through Postgres, with the CDC stream. Otherwise the CSV files go straight to the raw tables."""
    bi_assets = [metabase_dashboard] if dashboard else []
    source_db = [*(pg_asset(table) for table in TABLES.values()), cdc_pipeline] if full else []
    return dg.Definitions(
        assets=[olist_csv, *source_db, *raw_assets(from_postgres=full), olist_dbt, *bi_assets],
        asset_checks=[stages_in_sync] if full else [],
        resources={"dbt": DbtCliResource(project_dir=dbt_project)},
        executor=dg.in_process_executor,  # one step at a time: Postgres and ClickHouse have tight memory limits
    )


defs = build_definitions(through_postgres(), dashboard=uses("bi"))


if __name__ == "__main__":
    # Not `dg launch`: it puts .env over the environment, so `make simple` would silently run the mode of .env.
    result = defs.resolve_implicit_global_asset_job_def().execute_in_process(raise_on_error=False)
    if not result.success:
        sys.exit("Конвейер завершился с ошибкой: см. STEP_FAILURE выше")
    if uses("bi"):
        [event] = result.asset_materializations_for_node("metabase_dashboard")
        bi.show({name: event.metadata[name].value for name in ("dashboard", "metabase")})
