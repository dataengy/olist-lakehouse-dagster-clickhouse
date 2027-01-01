"""Comparison of the ingest stages: counting in a CSV file and the pure comparison."""

import pytest

from olist_core import Column, Table
from olist_dagster import verify

TABLE = Table(
    name="reviews",
    file="reviews.csv",
    columns=(Column("id", "string", True), Column("title", "string", False), Column("score", "integer", False)),
    primary_key=("id",),
)


def test_csv_counts(tmp_path, monkeypatch):
    text = (
        "\ufeffid,title,score\r\n"
        "1,ok,5\r\n"
        '2,"two\r\nlines",5\r\n'  # one row, not blank
        "3,,\r\n"  # no title; the missing score is not a text column
        "4,  ,1\r\n"
        '5," \t\r\n",1\r\n'
        "6,\u00a0,1\r\n"  # NBSP is text
        '7,"",1\r\n'  # so is a quoted empty field
        '8,"a,"",b",1\r\n'  # and a doubled quote is not one
    )
    (tmp_path / TABLE.file).write_bytes(text.encode())
    monkeypatch.setenv("OLIST_DATA_DIR", str(tmp_path))
    assert verify.csv_counts(TABLE) == {"rows": 8, "title:null": 1, "title:blank": 2}


def stages(**changed):
    same = {"rows": 6, "title:null": 1, "title:blank": 2}
    return {"reviews": {s: same | changed.get(s, {}) for s in ("csv", "postgres", "raw", "cdc")}}


def test_equal_stages_have_no_differences():
    assert verify.differences(stages()) == []


@pytest.mark.parametrize(
    ("metric", "label"), [("rows", "строк"), ("title:null", "title, нет"), ("title:blank", "title, только пробелы")]
)
def test_difference_names_table_and_stage_values(metric, label):
    [message] = verify.differences(stages(raw={metric: 0}))
    assert message.startswith(f"reviews: {label}")
    assert "raw 0" in message and "postgres " in message
    assert ";" not in message  # only the metric that differs


def test_table_without_cdc_is_compared_by_the_other_stages():
    result = stages()
    result["reviews"]["cdc"] = None
    assert verify.differences(result) == []
    result["reviews"]["raw"] = {"rows": 5, "title:null": 1, "title:blank": 2}
    assert len(verify.differences(result)) == 1


@pytest.fixture
def pipeline(monkeypatch):
    """wait_in_sync() with ready-made stages: `cdc_rows` is what each poll sees."""

    def run(batch, cdc_rows, profiles="cdc"):
        monkeypatch.setenv("COMPOSE_PROFILES", profiles)
        reads = iter(cdc_rows)
        batch_reads = []
        monkeypatch.setattr(verify.ch, "client", lambda: None)
        monkeypatch.setattr(verify, "_batch_stages", lambda client: batch_reads.append(1) or batch)
        monkeypatch.setattr(verify, "_add_cdc", lambda c, r: r["reviews"].update(cdc={"rows": next(reads)}))
        monkeypatch.setitem(verify.CONFIG, "cdc", {"ready_timeout_s": 60, "poll_interval_s": 0})
        return verify.wait_in_sync(), len(batch_reads), list(reads)

    return run


def batch(raw):
    return {"reviews": {"csv": {"rows": 6}, "postgres": {"rows": 6}, "raw": {"rows": raw}, "cdc": None}}


def test_waits_for_cdc_and_reads_the_batch_stages_once(pipeline):
    (found, result), batch_reads, _ = pipeline(batch(6), [0, 4, 6])
    assert found == [] and result["reviews"]["cdc"] == {"rows": 6} and batch_reads == 1


def test_batch_difference_is_not_waited_for_and_does_not_hide_cdc(pipeline):
    (found, result), _, unread = pipeline(batch(5), [4, 6, 6])
    assert len(found) == 1 and "raw 5" in found[0]
    assert result["reviews"]["cdc"] == {"rows": 6} and unread == [6]  # waits for the stream only


def test_simple_mode_compares_the_files_with_the_raw_tables_only(pipeline):
    simple = batch(6)
    simple["reviews"]["postgres"] = None
    (found, result), _, unread = pipeline(simple, [0], profiles="ch,bi")
    assert found == [] and result["reviews"]["cdc"] is None and unread == [0]
    simple["reviews"]["raw"] = {"rows": 5}
    (found, _), _, _ = pipeline(simple, [0], profiles="ch,bi")
    assert len(found) == 1
