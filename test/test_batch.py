"""Unit test offline cho batch.py, checkpoint.py và ErrorGuard."""

import json

import pytest

from youtube_etl import batch as batch_module
from youtube_etl import checkpoint
from youtube_etl.api import ApiResult, BudgetExhausted, QuotaExceeded
from youtube_etl.batch import API_RESPONSES_TABLE, Batch, Step
from youtube_etl.runs import MAX_ERROR_STREAK, ErrorGuard, TooManyErrors, WriteError

STEPS = [
    Step("clean.a", "${RAW}.staging_a", "MERGE A"),
    Step("marked", "missing_ids", "UPDATE B"),
    Step("clean.c", "${RAW}.staging_c", "MERGE C"),
]
RES = ApiResult({"items": [1, 2]}, "videos.list", 3, "req", 3, 5)


@pytest.fixture
def written(monkeypatch):
    """Ghi lại từng lần load_many / commit_batch."""
    log = []
    monkeypatch.setattr(batch_module, "load_many", lambda tables: log.append(("load", tables)))
    monkeypatch.setattr(batch_module, "commit_batch",
                        lambda sqls, params: log.append(("commit", sqls, params)) or [7] * len(sqls))
    return log


def test_flush_writes_once_for_many_calls(world, written):
    ctx = world.ctx()
    b = Batch(ctx, STEPS, min_calls=3)
    for i in range(3):
        b.add_response(RES, {"id": str(i)})
        b.add("${RAW}.staging_a", [{"x": i}])
        b.flush_if_full()

    (_, tables), (_, sqls, params) = written
    assert len(tables[API_RESPONSES_TABLE]) == 3
    assert [r["quota_units"] for r in tables[API_RESPONSES_TABLE]] == [3, 3, 3]
    assert [r["x"] for r in tables["${RAW}.staging_a"]] == [0, 1, 2]
    # Mọi dòng staging của một lần ghi mang chung run_id, batch_id; MERGE chỉ đọc đúng các dòng đó
    stamps = {(r["run_id"], r["batch_id"]) for r in tables["${RAW}.staging_a"]}
    assert stamps == {(ctx.run_id, params["batch_id"])}
    assert sqls == ["MERGE A"]
    assert ctx.rows_by_table == {"clean.a": 7}


def test_steps_without_data_are_skipped_and_order_is_kept(world, written):
    ctx = world.ctx()
    b = Batch(ctx, STEPS)
    b.add("${RAW}.staging_c", [{"x": 1}])
    b.add("missing_ids", ["v1"])
    b.add("${RAW}.staging_a", [])
    b.add_checkpoint("stats", "UCa", {"d": 1})
    b.flush()

    (_, tables), (_, sqls, params) = written
    assert "missing_ids" not in tables      # tham số mảng, không phải bảng
    assert sqls == ["UPDATE B", "MERGE C", checkpoint.MERGE_CHECKPOINT]
    assert params["missing_ids"] == ["v1"] and params["snapshot_date"] == ctx.snapshot_date
    assert ctx.rows_by_table == {"marked": 7, "clean.c": 7}     # không đếm dòng checkpoint


def test_raw_only_batch_has_no_transaction(world, written):
    b = Batch(world.ctx(), STEPS)
    b.add_response(RES, {})
    b.flush()
    assert [w[0] for w in written] == ["load"]


def test_last_checkpoint_of_an_entity_wins(world, written):
    b = Batch(world.ctx(), STEPS)
    b.add_checkpoint("videos_backlog", "UCa", {"n": 1}, "tok1", "IN_PROCESS")
    b.add_checkpoint("videos_backlog", "UCb", {"n": 2})
    b.add_checkpoint("videos_backlog", "UCa", {"n": 3})
    b.flush()
    assert json.loads(written[1][2]["checkpoints"]) == [
        {"task_type": "videos_backlog", "entity_id": "UCa", "watermark": {"n": 3}, "page_token": None, "status": "DONE"},
        {"task_type": "videos_backlog", "entity_id": "UCb", "watermark": {"n": 2}, "page_token": None, "status": "DONE"},
    ]


def test_failed_write_is_not_repeated_by_the_final_flush(world, monkeypatch):
    loads = []
    monkeypatch.setattr(batch_module, "load_many", loads.append)
    monkeypatch.setattr(batch_module, "commit_batch", lambda *a: (_ for _ in ()).throw(RuntimeError("ROLLBACK")))
    b = Batch(world.ctx(), STEPS)
    b.add_response(RES, {})
    b.add("${RAW}.staging_a", [{"x": 1}])
    with pytest.raises(RuntimeError, match="ROLLBACK"):
        b.flush()
    b.flush()   # như khối finally của pipeline
    assert [len(t[API_RESPONSES_TABLE]) for t in loads] == [1, 0]


def test_checkpoints_read_in_one_query(monkeypatch):
    asked = []
    rows = [{"entity_id": "UCa", "watermark": '{"backlog_done": true}', "page_token": None, "status": "DONE"},
            {"entity_id": "UCb", "watermark": None, "page_token": "t", "status": "IN_PROCESS"}]
    monkeypatch.setattr(checkpoint, "query_rows", lambda sql, params: asked.append(params) or rows)
    got = checkpoint.get_many("videos_backlog", ["UCa", "UCb", "UCnew"])
    assert got == {"UCa": {"watermark": {"backlog_done": True}, "page_token": None, "status": "DONE"},
                   "UCb": {"watermark": {}, "page_token": "t", "status": "IN_PROCESS"}}
    assert asked == [{"task_type": "videos_backlog", "entity_ids": ["UCa", "UCb", "UCnew"]}]


# ---------- ErrorGuard ----------


def fail(guard, exc=ValueError("hỏng")):
    with guard.item(video_id="v"):
        raise exc


def test_guard_counts_errors_and_carries_on(world, capsys):
    ctx = world.ctx()
    guard = ErrorGuard(ctx, "comments_a")
    fail(guard)
    with guard.item():
        pass
    guard.finish()
    assert ctx.errors_by_type == {"ValueError": 1}
    out = json.loads(capsys.readouterr().out)
    assert (out["event"], out["video_id"], out["task"]) == ("item_error", "v", "comments_a")


@pytest.mark.parametrize("exc", [BudgetExhausted("x"), QuotaExceeded("x"), WriteError("x")])
def test_guard_lets_quota_and_write_errors_through(world, exc):
    ctx = world.ctx()
    with pytest.raises(type(exc)):
        fail(ErrorGuard(ctx, "t"), exc)
    assert not ctx.errors_by_type


def test_guard_stops_after_a_streak_but_success_resets_it(world):
    guard = ErrorGuard(world.ctx(), "t")
    for _ in range(3):
        for _ in range(MAX_ERROR_STREAK - 1):
            fail(guard)
        with guard.item():
            pass
    for _ in range(MAX_ERROR_STREAK - 1):
        fail(guard)
    with pytest.raises(TooManyErrors):
        fail(guard)


def test_guard_fails_when_every_item_failed(world):
    guard = ErrorGuard(world.ctx(), "t")
    fail(guard)
    with pytest.raises(TooManyErrors):
        guard.finish()
    ErrorGuard(world.ctx(), "t").finish()       # không có mục nào thì không phải lỗi
