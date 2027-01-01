"""ClickHouse side of the ingest: load of the raw tables from Postgres or from the CSV files, and the tables fed by CDC."""

from pathlib import Path

import clickhouse_connect
from clickhouse_connect.driver.client import Client
from clickhouse_connect.driver.tools import insert_file

from olist_core import Table
from olist_dagster.settings import CONFIG, env


def client() -> Client:
    return clickhouse_connect.get_client(
        host=env("CLICKHOUSE_HOST"),
        port=int(env("CLICKHOUSE_HTTP_PORT")),
        username=env("CLICKHOUSE_USER"),
        password=env("CLICKHOUSE_PASSWORD"),
        form_encode_query_params=True,  # see raw_load
    )


def create_table_sql(database: str, table: Table, types: dict) -> str:
    """DDL of a raw table: contract columns in this stack's types, ordered by the contract's primary key."""
    columns = ", ".join(
        f"`{c.name}` {types[c.type] if c.required else f'Nullable({types[c.type]})'}" for c in table.columns
    )
    order_by = ", ".join(f"`{k}`" for k in table.primary_key)
    return f"CREATE OR REPLACE TABLE `{database}`.`{table.name}` ({columns}) ENGINE = MergeTree ORDER BY ({order_by})"


def raw_load(table: Table) -> int:
    """Full reload of a raw table from Postgres, swapped in atomically; returns its row count."""
    database = env("OLIST_RAW_SCHEMA")
    columns = ", ".join(f"`{c.name}`" for c in table.columns)
    ch = client()
    ch.command(f"CREATE DATABASE IF NOT EXISTS `{database}`")
    # raw_query, not command: command() puts parameters into the URL, and connection errors print the URL with the password.
    ch.raw_query(
        f"{create_table_sql(database, table, CONFIG['raw_types'])} AS SELECT {columns} FROM postgresql("
        "{address:String}, {database:String}, {table:String}, {user:String}, {password:String}, {schema:String})",
        parameters={
            "address": f"{env('POSTGRES_INTERNAL_HOST')}:{env('POSTGRES_INTERNAL_PORT')}",
            "database": env("POSTGRES_DB"),
            "table": table.name,
            "user": env("POSTGRES_USER"),
            "password": env("POSTGRES_PASSWORD"),
            "schema": CONFIG["postgres"]["schema"],
        },
    )
    return int(ch.command(f"SELECT count() FROM `{database}`.`{table.name}`"))


def csv_load(table: Table, path: Path) -> int:
    """Full reload of a raw table straight from its CSV file; returns its row count."""
    database = env("OLIST_RAW_SCHEMA")
    ch = client()
    ch.command(f"CREATE DATABASE IF NOT EXISTS `{database}`")
    ch.command(create_table_sql(database, table, CONFIG["raw_types"]))
    # As landed: ClickHouse would otherwise trim unquoted fields, turning a blank-only value into NULL.
    settings = {"input_format_csv_trim_whitespaces": 0}
    insert_file(ch, table.name, str(path), database=database, settings=settings)
    return int(ch.command(f"SELECT count() FROM `{database}`.`{table.name}`"))


def cdc_name(kind: str, table: str) -> str:
    """Quoted full name of a CDC object; kind: cdc | kafka | mv."""
    return f"`{env('OLIST_CDC_SCHEMA')}`.`{CONFIG['clickhouse'][f'{kind}_prefix']}{table}`"


def _broker() -> str:
    return f"{env('REDPANDA_HOST')}:{env('REDPANDA_KAFKA_PORT')}"


def _source(broker: str, topic: str) -> str:
    """Where a Kafka table reads from; ClickHouse keeps these settings in its DDL as they are written here."""
    return f"kafka_broker_list = '{broker}', kafka_topic_list = '{topic}'"


def cdc_ddl(table: Table, types: dict, broker: str, topic: str) -> list[str]:
    """DDL that turns the topic into a table: read it with FINAL to get the current rows without the deleted ones.

    The Postgres LSN is the row version, so reading a message twice changes nothing.
    """
    names = ", ".join(f"`{c.name}`" for c in table.columns)
    columns = ", ".join(
        f"`{c.name}` {types[c.type] if c.required else f'Nullable({types[c.type]})'}" for c in table.columns
    )
    order_by = ", ".join(f"`{k}`" for k in table.primary_key)
    kafka, target, view = (cdc_name(kind, table.name) for kind in ("kafka", "cdc", "mv"))
    group = CONFIG["clickhouse"]["consumer_group_prefix"] + table.name
    comment = f"COMMENT '{CONFIG['cdc']['owner_mark']}'"
    return [
        f"CREATE TABLE IF NOT EXISTS {kafka} ({columns}, `__deleted` String, `__lsn` UInt64) ENGINE = Kafka"
        f" SETTINGS {_source(broker, topic)}, kafka_group_name = '{group}',"
        # best_effort: ClickHouse 25.8 does not read Debezium's ISO time (2017-10-02T10:56:33.000000Z) by default
        f" kafka_format = 'JSONEachRow', date_time_input_format = 'best_effort' {comment}",
        f"CREATE TABLE IF NOT EXISTS {target} ({columns}, `_lsn` UInt64, `_deleted` UInt8)"
        f" ENGINE = ReplacingMergeTree(_lsn, _deleted) ORDER BY ({order_by}) {comment}",
        # Last: the view starts the reading of the topic, so its target must exist.
        f"CREATE MATERIALIZED VIEW IF NOT EXISTS {view} TO {target} {comment} AS"
        f" SELECT {names}, `__lsn` AS `_lsn`, `__deleted` = 'true' AS `_deleted` FROM {kafka}",
    ]


def create_cdc_objects(tables: list[Table], topics: dict[str, str]) -> None:
    """`topics`: table name → its topic."""
    ch = client()
    ch.command(f"CREATE DATABASE IF NOT EXISTS `{env('OLIST_CDC_SCHEMA')}`")
    broker = _broker()
    for table in tables:
        for statement in cdc_ddl(table, CONFIG["raw_types"], broker, topics[table.name]):
            ch.command(statement)


def _cdc_found(tables: list[Table]) -> dict[str, tuple[str, str]]:
    """Quoted name → DDL and comment of the CDC objects that exist."""
    names = [cdc_name(kind, table.name) for table in tables for kind in ("cdc", "kafka", "mv")]
    rows = client().query(
        "SELECT concat('`', database, '`.`', name, '`') AS full_name, create_table_query, comment FROM system.tables"
        " WHERE database = {database:String} AND full_name IN {names:Array(String)}",
        parameters={"database": env("OLIST_CDC_SCHEMA"), "names": names},
    )
    return {name: (ddl, comment) for name, ddl, comment in rows.result_rows}


def cdc_objects_exist(tables: list[Table], topics: dict[str, str]) -> bool:
    """Whether every object is there and reads these topics of the current broker, not those of an earlier stream."""
    found = _cdc_found(tables)
    return len(found) == 3 * len(tables) and all(
        _source(_broker(), topics[table.name]) in found[cdc_name("kafka", table.name)][0] for table in tables
    )


def check_cdc_objects_are_ours(tables: list[Table]) -> None:
    """Raise when a CDC name is taken by something without our mark."""
    foreign = [name for name, (_, comment) in _cdc_found(tables).items() if comment != CONFIG["cdc"]["owner_mark"]]
    if foreign:
        raise RuntimeError(
            f"ClickHouse: {', '.join(foreign)} создал не этот проект (нет его метки);"
            " удалите их сами или задайте другую базу в OLIST_CDC_SCHEMA"
        )


def drop_cdc_objects(tables: list[Table]) -> None:
    ch = client()
    for table in tables:
        for kind in ("mv", "kafka", "cdc"):  # the view first: it stops the reading
            ch.command(f"DROP TABLE IF EXISTS {cdc_name(kind, table.name)}")
