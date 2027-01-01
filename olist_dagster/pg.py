"""Postgres, the source database: its tables from the contract, and an idempotent load of the CSV files."""

from collections.abc import Sequence
from pathlib import Path

import psycopg

from olist_core import Table
from olist_dagster.settings import CONFIG, env


def connect() -> psycopg.Connection:
    """Connection whose search_path is the project's schema, so table names need no prefix."""
    return psycopg.connect(
        host=env("POSTGRES_HOST"),
        port=env("POSTGRES_PORT"),
        dbname=env("POSTGRES_DB"),
        user=env("POSTGRES_USER"),
        password=env("POSTGRES_PASSWORD"),
        options=f"-c search_path={q(CONFIG['postgres']['schema'])}",
    )


def q(name: str) -> str:
    """Quoted SQL identifier."""
    return '"' + name.replace('"', '""') + '"'


def _list(names: Sequence[str]) -> str:
    return ", ".join(q(n) for n in names)


def table_sql(table: Table, types: dict) -> str:
    """DDL of a source table: contract columns in Postgres types, with the contract's required columns and key."""
    parts = [f"{q(c.name)} {types[c.type]}{' NOT NULL' if c.required else ''}" for c in table.columns]
    if table.primary_key:
        parts.append(f"PRIMARY KEY ({_list(table.primary_key)})")
    return f"CREATE TABLE IF NOT EXISTS {q(table.name)} ({', '.join(parts)})"


def upsert_sql(table: str, columns: Sequence[str], key: Sequence[str], source: str) -> str:
    """INSERT from `source` into `table` that touches only new and changed rows; without a key, a plain INSERT."""
    cols = _list(columns)
    insert = f"INSERT INTO {q(table)} ({cols}) SELECT {cols} FROM {q(source)}"
    if not key:
        return insert
    sets = ", ".join(f"{q(c)} = EXCLUDED.{q(c)}" for c in columns if c not in key)
    # EXCEPT, not DO UPDATE ... WHERE: ON CONFLICT locks every conflicting row, which writes to the table and the WAL
    # even when the WHERE then skips the update.
    return (
        f"{insert} EXCEPT SELECT {cols} FROM {q(table)}"
        f" ON CONFLICT ({_list(key)}) DO {f'UPDATE SET {sets}' if sets else 'NOTHING'}"
    )


def load_table(table: Table, path: Path) -> dict[str, int]:
    """Load the CSV at `path`, as returned by `olist_core.csv_path`, in one transaction.

    With a key: new rows are inserted, changed ones updated, the rest is not touched. Rows that are no longer in the
    file stay: spec 002 does not ask to delete them, and the dataset is a fixed snapshot. Without a key the table is
    replaced, so every row counts as changed.
    """
    schema = CONFIG["postgres"]["schema"]
    with connect() as conn:
        # IF NOT EXISTS is not safe against a concurrent CREATE of the same name (unique violation in the catalog).
        # ponytail: held until commit, so loads into one schema run one after another; commit the DDL first if that is slow
        conn.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", [schema])
        conn.execute(f"CREATE SCHEMA IF NOT EXISTS {q(schema)}")
        conn.execute(table_sql(table, CONFIG["pg_types"]))
        # INCLUDING INDEXES: a key that occurs twice in the file fails the COPY instead of losing a row
        conn.execute(f"CREATE TEMP TABLE stage (LIKE {q(table.name)} INCLUDING INDEXES) ON COMMIT DROP")
        # CSV format: an unquoted empty field is NULL, and spaces are data. utf-8-sig: one file starts with a BOM.
        with (
            path.open(newline="", encoding="utf-8-sig") as f,
            conn.cursor().copy("COPY stage FROM STDIN (FORMAT csv, HEADER)") as copy,
        ):
            while chunk := f.read(1 << 20):
                copy.write(chunk)
        if not table.primary_key:
            conn.execute(f"TRUNCATE {q(table.name)}")
        columns = [c.name for c in table.columns]
        changed = conn.execute(upsert_sql(table.name, columns, table.primary_key, "stage")).rowcount
        total = conn.execute(f"SELECT count(*) FROM {q(table.name)}").fetchone()[0]
    return {"rows_changed": changed, "rows_total": total}
