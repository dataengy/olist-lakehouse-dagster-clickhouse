"""SQL of the source database, built from the contract; no database needed."""

from olist_dagster.pg import table_sql, upsert_sql
from olist_dagster.settings import CONFIG, TABLES


def test_table_ddl_follows_the_contract():
    orders = table_sql(TABLES["orders"], CONFIG["pg_types"])
    assert orders.startswith('CREATE TABLE IF NOT EXISTS "orders" ("order_id" text NOT NULL, ')
    assert '"order_approved_at" timestamp, ' in orders  # optional in the contract
    assert orders.endswith('PRIMARY KEY ("order_id"))')

    geolocation = table_sql(TABLES["geolocation"], CONFIG["pg_types"])
    assert '"geolocation_lat" double precision NOT NULL' in geolocation
    assert "PRIMARY KEY" not in geolocation


def test_upsert_writes_only_new_and_changed_rows():
    assert upsert_sql("t", ["a", "b", "c"], ["a", "b"], "stage") == (
        'INSERT INTO "t" ("a", "b", "c") SELECT "a", "b", "c" FROM "stage" EXCEPT SELECT "a", "b", "c" FROM "t"'
        ' ON CONFLICT ("a", "b") DO UPDATE SET "c" = EXCLUDED."c"'
    )


def test_upsert_of_a_table_with_only_key_columns_updates_nothing():
    assert upsert_sql("t", ["a"], ["a"], "stage").endswith(' ON CONFLICT ("a") DO NOTHING')


def test_upsert_without_a_key_is_a_plain_insert():
    assert upsert_sql("t", ["a", "b"], [], "stage") == 'INSERT INTO "t" ("a", "b") SELECT "a", "b" FROM "stage"'
