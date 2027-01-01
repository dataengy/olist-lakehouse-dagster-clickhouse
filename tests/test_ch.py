"""ClickHouse statements built from the contract; no database needed."""

import pytest

from olist_dagster import ch
from olist_dagster.settings import CONFIG, TABLES


@pytest.fixture(autouse=True)
def cdc_schema(monkeypatch):
    monkeypatch.setenv("OLIST_CDC_SCHEMA", "db")


def test_cdc_ddl_of_orders():
    kafka, target, view = ch.cdc_ddl(TABLES["orders"], CONFIG["raw_types"], "broker:9092", "olist.olist.orders")

    assert kafka.startswith("CREATE TABLE IF NOT EXISTS `db`.`kafka_orders` (`order_id` String, ")
    assert "`order_approved_at` Nullable(DateTime)" in kafka  # optional in the contract
    assert "`__deleted` String, `__lsn` UInt64) ENGINE = Kafka" in kafka
    assert "kafka_broker_list = 'broker:9092', kafka_topic_list = 'olist.olist.orders'" in kafka
    assert "kafka_group_name = 'clickhouse_olist_orders'" in kafka
    assert "date_time_input_format = 'best_effort'" in kafka  # else 25.8 rejects Debezium's timestamps

    assert target.startswith("CREATE TABLE IF NOT EXISTS `db`.`cdc_orders` (`order_id` String, ")
    assert "`order_approved_at` Nullable(DateTime)" in target
    assert "ENGINE = ReplacingMergeTree(_lsn, _deleted) ORDER BY (`order_id`) " in target

    assert view.startswith("CREATE MATERIALIZED VIEW IF NOT EXISTS `db`.`mv_cdc_orders` TO `db`.`cdc_orders` COMMENT '")
    assert all(f"COMMENT '{CONFIG['cdc']['owner_mark']}'" in ddl for ddl in (kafka, target, view))
    assert view.endswith("`__lsn` AS `_lsn`, `__deleted` = 'true' AS `_deleted` FROM `db`.`kafka_orders`")


def test_cdc_ddl_of_order_items_has_a_composite_key_and_exact_amounts():
    kafka, target, _ = ch.cdc_ddl(TABLES["order_items"], CONFIG["raw_types"], "broker:9092", "olist.olist.order_items")

    assert "ORDER BY (`order_id`, `order_item_id`) " in target
    for ddl in (kafka, target):
        assert "`order_item_id` Int64" in ddl
        assert "`price` Decimal(18, 2)" in ddl
        assert "Nullable" not in ddl  # every column is required in the contract


def test_raw_load_keeps_the_password_out_of_the_sql_and_the_url(monkeypatch):
    class FakeClient:
        def raw_query(self, sql, parameters):  # with form_encode_query_params the parameters travel in the body
            self.sql, self.parameters = sql, parameters

        def command(self, sql, parameters=None):
            assert parameters is None  # command() would put them into the URL
            return 7

    fake = FakeClient()
    monkeypatch.setattr(ch, "client", lambda: fake)
    for key in ("OLIST_RAW_SCHEMA", "POSTGRES_INTERNAL_HOST", "POSTGRES_INTERNAL_PORT", "POSTGRES_DB", "POSTGRES_USER"):
        monkeypatch.setenv(key, key.lower())
    monkeypatch.setenv("POSTGRES_PASSWORD", "s3cret")

    assert ch.raw_load(TABLES["sellers"]) == 7
    assert "s3cret" not in fake.sql
    assert fake.parameters["password"] == "s3cret"
    assert "AS SELECT `seller_id`, `seller_zip_code_prefix`, `seller_city`, `seller_state` FROM postgresql(" in fake.sql
