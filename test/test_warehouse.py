"""Unit test offline cho warehouse.py (Task 2.2)."""

from datetime import date, datetime, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from google.api_core.exceptions import GoogleAPICallError
from google.cloud import bigquery

from youtube_etl import warehouse


def test_render_sql_substitutes_datasets_and_retention(monkeypatch):
    monkeypatch.setattr(warehouse.settings, "BQ_RAW_DATASET", "raw_ds")
    monkeypatch.setattr(warehouse.settings, "BQ_CLEAN_DATASET", "clean_ds")
    monkeypatch.setattr(warehouse.settings, "RAW_RETENTION_DAYS", 30)

    rendered = warehouse.render_sql(
        "SELECT * FROM `${RAW}.t` JOIN `${CLEAN}.u` -- exp=${RAW_RETENTION_DAYS}"
    )
    assert rendered == "SELECT * FROM `raw_ds.t` JOIN `clean_ds.u` -- exp=30"


def test_build_transaction_wraps_statements_and_strips_semicolons():
    script = warehouse.build_transaction(["MERGE A;", "   ", "MERGE B\n"])
    assert "BEGIN TRANSACTION;" in script
    assert "MERGE A;\n\nMERGE B;" in script
    assert "COMMIT TRANSACTION;" in script
    assert "EXCEPTION WHEN ERROR THEN" in script
    assert "ROLLBACK TRANSACTION;" in script
    assert "RAISE USING MESSAGE = @@error.message;" in script


@pytest.mark.parametrize(
    "value, expected_cls, expected_type",
    [
        (["a", "b"], bigquery.ArrayQueryParameter, "STRING"),
        (("a",), bigquery.ArrayQueryParameter, "STRING"),
        (True, bigquery.ScalarQueryParameter, "BOOL"),
        (42, bigquery.ScalarQueryParameter, "INT64"),
        (3.5, bigquery.ScalarQueryParameter, "FLOAT64"),
        (datetime(2026, 12, 1, tzinfo=timezone.utc), bigquery.ScalarQueryParameter, "TIMESTAMP"),
        (date(2026, 12, 1), bigquery.ScalarQueryParameter, "DATE"),
        ("hello", bigquery.ScalarQueryParameter, "STRING"),
        (None, bigquery.ScalarQueryParameter, "STRING"),
    ],
)
def test_param_type_inference(value, expected_cls, expected_type):
    p = warehouse._param("p", value)
    assert isinstance(p, expected_cls)
    if expected_cls is bigquery.ArrayQueryParameter:
        assert p.array_type == expected_type
    else:
        assert p.type_ == expected_type


def test_load_rows_empty_returns_zero_without_client(monkeypatch):
    called = False

    def fail_client():
        nonlocal called
        called = True
        raise AssertionError("không được gọi BigQuery client khi rows rỗng")

    monkeypatch.setattr(warehouse, "get_client", fail_client)
    assert warehouse.load_rows("${RAW}.staging_videos", []) == 0
    assert not called


def test_load_rows_stamps_ids_and_uses_strict_load_config(monkeypatch):
    schema = [bigquery.SchemaField("video_id", "STRING")]
    target = SimpleNamespace(schema=schema, reference="proj.raw.staging_videos")
    job = MagicMock(job_id="job-1", output_rows=2, errors=None)
    client = MagicMock()
    client.get_table.return_value = target
    client.load_table_from_json.return_value = job
    monkeypatch.setattr(warehouse, "get_client", lambda: client)
    monkeypatch.setattr(warehouse.settings, "BQ_RAW_DATASET", "yt_uk_ci_raw")

    src_rows = [{"video_id": "v1"}, {"video_id": "v2"}]
    n = warehouse.load_rows(
        "${RAW}.staging_videos", src_rows, run_id="run-1", batch_id="batch-1"
    )

    assert n == 2
    # Không làm biến đổi dict đầu vào
    assert "run_id" not in src_rows[0] and "batch_id" not in src_rows[0]

    client.get_table.assert_called_once_with("yt_uk_ci_raw.staging_videos")
    sent_rows, sent_ref = client.load_table_from_json.call_args.args
    cfg = client.load_table_from_json.call_args.kwargs["job_config"]
    assert sent_ref == target.reference
    assert sent_rows == [
        {"video_id": "v1", "run_id": "run-1", "batch_id": "batch-1"},
        {"video_id": "v2", "run_id": "run-1", "batch_id": "batch-1"},
    ]
    assert cfg.schema == schema
    assert cfg.write_disposition == bigquery.WriteDisposition.WRITE_APPEND
    assert cfg.create_disposition == bigquery.CreateDisposition.CREATE_NEVER
    assert cfg.ignore_unknown_values is False
    assert cfg.max_bad_records == 0


def test_load_rows_raises_on_row_count_mismatch(monkeypatch):
    target = SimpleNamespace(schema=[], reference="ref")
    job = MagicMock(job_id="job-2", output_rows=1, errors=None)
    client = MagicMock()
    client.get_table.return_value = target
    client.load_table_from_json.return_value = job
    monkeypatch.setattr(warehouse, "get_client", lambda: client)

    with pytest.raises(RuntimeError, match="1/2"):
        warehouse.load_rows("${RAW}.staging_videos", [{"a": 1}, {"a": 2}])


def test_load_rows_raises_on_api_error(monkeypatch):
    target = SimpleNamespace(schema=[], reference="ref")
    job = MagicMock(job_id="job-3", errors=[{"message": "bad schema"}])
    job.result.side_effect = GoogleAPICallError("boom")
    client = MagicMock()
    client.get_table.return_value = target
    client.load_table_from_json.return_value = job
    monkeypatch.setattr(warehouse, "get_client", lambda: client)

    with pytest.raises(RuntimeError, match="job-3"):
        warehouse.load_rows("${RAW}.staging_videos", [{"a": 1}])


def test_schema_is_read_once_per_table(monkeypatch):
    client = MagicMock()
    client.get_table.return_value = SimpleNamespace(schema=[], reference="ref")
    client.load_table_from_json.return_value = MagicMock(output_rows=1)
    monkeypatch.setattr(warehouse, "get_client", lambda: client)

    for _ in range(3):
        warehouse.load_rows("${RAW}.staging_videos", [{"a": 1}])
    assert client.get_table.call_count == 1


def test_load_many_starts_every_job_before_waiting(monkeypatch):
    events = []

    def start(rows, ref, job_config):
        events.append("start")
        job = MagicMock(output_rows=len(rows))
        job.result.side_effect = lambda: events.append("wait")
        return job

    client = MagicMock()
    client.get_table.return_value = SimpleNamespace(schema=[], reference="ref")
    client.load_table_from_json.side_effect = start
    monkeypatch.setattr(warehouse, "get_client", lambda: client)

    warehouse.load_many({"${RAW}.a": [{"x": 1}], "${RAW}.empty": [], "${RAW}.b": [{"x": 1}, {"x": 2}]})

    assert events == ["start", "start", "wait", "wait"]


def test_load_many_fails_when_any_table_fails(monkeypatch):
    client = MagicMock()
    client.get_table.return_value = SimpleNamespace(schema=[], reference="ref")
    client.load_table_from_json.side_effect = lambda rows, ref, job_config: MagicMock(output_rows=1)
    monkeypatch.setattr(warehouse, "get_client", lambda: client)
    with pytest.raises(RuntimeError, match="1/2"):
        warehouse.load_many({"${RAW}.a": [{"x": 1}], "${RAW}.b": [{"x": 1}, {"x": 2}]})


def test_commit_batch_returns_rows_of_each_statement_in_order(monkeypatch):
    parent_job = MagicMock(job_id="parent-1")
    # list_jobs trả job mới nhất trước; BEGIN/COMMIT không phải DML nên num_dml_affected_rows là None
    children = [
        SimpleNamespace(created=4, num_dml_affected_rows=None),
        SimpleNamespace(created=3, num_dml_affected_rows=0),
        SimpleNamespace(created=2, num_dml_affected_rows=5),
        SimpleNamespace(created=1, num_dml_affected_rows=None),
    ]
    client = MagicMock()
    client.query.return_value = parent_job
    client.list_jobs.return_value = children
    monkeypatch.setattr(warehouse, "get_client", lambda: client)
    monkeypatch.setattr(warehouse.settings, "BQ_CLEAN_DATASET", "clean_ds")
    monkeypatch.setattr(warehouse.settings, "BQ_RAW_DATASET", "raw_ds")

    affected = warehouse.commit_batch(
        ["MERGE `${CLEAN}.videos` ...", "MERGE `${RAW}.pipeline_checkpoints` ..."],
        params={"run_id": "r1", "batch_id": "b1"},
    )

    assert affected == [5, 0]
    sql_sent = client.query.call_args.args[0]
    cfg = client.query.call_args.kwargs["job_config"]
    assert "BEGIN TRANSACTION;" in sql_sent
    assert "MERGE `clean_ds.videos` ..." in sql_sent
    assert "MERGE `raw_ds.pipeline_checkpoints` ..." in sql_sent
    assert {p.name: p.value for p in cfg.query_parameters} == {
        "run_id": "r1",
        "batch_id": "b1",
    }
    client.list_jobs.assert_called_once_with(parent_job="parent-1")


def test_commit_batch_raises_runtime_error_on_rollback(monkeypatch):
    job = MagicMock(job_id="parent-err")
    job.result.side_effect = GoogleAPICallError("second merge failed")
    client = MagicMock()
    client.query.return_value = job
    monkeypatch.setattr(warehouse, "get_client", lambda: client)

    with pytest.raises(RuntimeError, match="ROLLBACK"):
        warehouse.commit_batch(["MERGE A", "MERGE B"], params={"run_id": "r1"})


def test_to_api_response_row_fields():
    row = warehouse.to_api_response_row(
        "run-9",
        "videos.list",
        {"id": "v1,v2"},
        {"items": [{"id": "v1"}, {"id": "v2"}]},
        units=1,
    )
    assert row["run_id"] == "run-9"
    assert row["endpoint"] == "videos.list"
    assert row["item_count"] == 2
    assert row["quota_units"] == 1
    assert row["page_token"] is None
    assert row["fetched_at"] == row["load_timestamp"]


def test_author_fields_are_stripped_before_storing_raw():
    comment = {"id": "c1", "snippet": {
        "textOriginal": "hay quá", "likeCount": 3, "authorDisplayName": "@ten-that",
        "authorProfileImageUrl": "https://yt3.example/a.jpg", "authorChannelUrl": "http://youtube.com/@ten-that",
        "authorChannelId": {"value": "UCnguoibinhluan"}}}
    response = {"items": [{"id": "c1", "snippet": {"topLevelComment": comment, "totalReplyCount": 1},
                           "replies": {"comments": [comment]}}]}

    row = warehouse.to_api_response_row("run-9", "commentThreads.list", {"videoId": "v"}, response)

    clean = {"id": "c1", "snippet": {"textOriginal": "hay quá", "likeCount": 3}}
    assert row["response_json"] == {"items": [{
        "id": "c1", "snippet": {"topLevelComment": clean, "totalReplyCount": 1}, "replies": {"comments": [clean]}}]}
    # Bản gốc còn nguyên để băm author_hash sau đó
    assert comment["snippet"]["authorChannelId"] == {"value": "UCnguoibinhluan"}
