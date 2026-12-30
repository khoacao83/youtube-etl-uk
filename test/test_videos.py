"""Unit test offline cho pipelines/videos.py (Task 2.5)."""

from collections import Counter
from dataclasses import dataclass, field
from datetime import date
import json

import pytest

from youtube_etl.api import ApiResult
from youtube_etl.pipelines import videos
from youtube_etl.quota import QuotaBudget


@dataclass
class FakeCtx:
    run_id: str = "20261230T000000Z-abc123"
    snapshot_date: date = date(2026, 12, 30)
    quota_day: date = date(2026, 12, 29)
    budget: QuotaBudget = field(
        default_factory=lambda: QuotaBudget(daily_limit=10_000, used_today=0)
    )
    max_backlog_pages: int = 5
    rows_by_table: Counter = field(default_factory=Counter)
    errors_by_type: Counter = field(default_factory=Counter)
    backlog: dict = field(default_factory=dict)


CHANNEL = {
    "artist_id": "uk-20261119-001-eminem",
    "channel_id": "UCfM3zsQsOnfWNUppiycmBuw",
    "uploads_playlist_id": "UUfM3zsQsOnfWNUppiycmBuw",
}


def make_video_item(
    vid: str,
    *,
    duration: str = "PT4M10S",
    live: dict | None = None,
    stats: dict | None = None,
) -> dict:
    item = {
        "id": vid,
        "snippet": {
            "title": f"Video {vid}",
            "publishedAt": "2026-12-20T12:00:00Z",
            "liveBroadcastContent": "none",
        },
        "contentDetails": {"duration": duration},
        "statistics": {"viewCount": "1000", "likeCount": "50", "commentCount": "10"}
        if stats is None
        else stats,
    }
    if live is not None:
        item["liveStreamingDetails"] = live
    return item


# ---------- parse_duration & classify_video_type ----------


@pytest.mark.parametrize(
    "iso, expected",
    [
        ("PT3M45S", 225),
        ("PT1H2M3S", 3723),
        ("P1DT2H", 93600),
        ("PT59S", 59),
        ("PT3M", 180),
        ("P0D", 0),
        (None, None),
        ("", None),
        ("INVALID", None),
    ],
)
def test_parse_duration(iso, expected):
    assert videos.parse_duration(iso) == expected


def test_classify_video_type():
    assert videos.classify_video_type(make_video_item("v1", duration="PT4M10S")) == "REGULAR"
    assert videos.classify_video_type(make_video_item("v2", duration="PT3M")) == "SHORT_CANDIDATE"
    assert videos.classify_video_type(make_video_item("v3", duration="PT3M1S")) == "REGULAR"
    assert videos.classify_video_type(make_video_item("v4", duration="P0D")) == "REGULAR"

    premiere = make_video_item(
        "v5",
        duration="PT3M20S",
        live={
            "actualStartTime": "2026-12-20T10:00:00+00:00",
            "actualEndTime": "2026-12-20T10:05:20+00:00",  # 320s vs 200s -> chênh 120s <= 300s
        },
    )
    assert videos.classify_video_type(premiere) == "PREMIERE"

    live_long = make_video_item(
        "v6",
        duration="PT3M20S",
        live={
            "actualStartTime": "2026-12-20T10:00:00+00:00",
            "actualEndTime": "2026-12-20T11:30:00+00:00",
        },
    )
    assert videos.classify_video_type(live_long) == "LIVE"
    assert (
        videos.classify_video_type(
            make_video_item("v7", duration="PT0S", live={"actualStartTime": "2026-12-20T10:00:00Z"})
        )
        == "LIVE"
    )


# ---------- to_video_row & to_stats_row ----------


def test_to_video_row_and_to_stats_row():
    ctx = FakeCtx()
    now = "2026-12-30T06:00:00+00:00"
    item = make_video_item("v1", duration="PT1M30S", stats={"viewCount": "500"})

    vrow = videos.to_video_row(item, CHANNEL, now)
    assert vrow == {
        "video_id": "v1",
        "artist_id": CHANNEL["artist_id"],
        "channel_id": CHANNEL["channel_id"],
        "title": "Video v1",
        "published_at": "2026-12-20T12:00:00Z",
        "duration_seconds": 90,
        "video_type": "SHORT_CANDIDATE",
        "live_broadcast_content": "none",
        "is_available": True,
        "last_checked_at": now,
        "removed_at": None,
        "fetched_at": now,
        "load_timestamp": now,
    }

    srow = videos.to_stats_row(item, CHANNEL, ctx, now)
    assert srow == {
        "video_id": "v1",
        "artist_id": CHANNEL["artist_id"],
        "snapshot_date": "2026-12-30",
        "snapshot_ts": now,
        "view_count": 500,
        "like_count": None,
        "comment_count": None,
        "load_timestamp": now,
    }


# ---------- process_batch, scan_new, scan_backlog, run_videos ----------


def _patch_io(monkeypatch, api_handler):
    """Mock api.call, warehouse.load_rows, warehouse.commit_batch và runs.log_event."""
    loaded, committed, events = [], [], []

    def fake_call(endpoint, *, budget, task=None, **params):
        data = api_handler(endpoint, params)
        return ApiResult(data=data, endpoint=endpoint, units=1, request_id="req", attempts=1, elapsed_ms=1)

    def fake_load(table, rows, run_id=None, batch_id=None):
        loaded.append((table, list(rows), run_id, batch_id))
        return len(rows)

    def fake_commit(stmts, params=None):
        committed.append((list(stmts), dict(params or {})))
        return len(stmts)

    def fake_log(ctx, event, **kw):
        events.append((event, kw))

    monkeypatch.setattr(videos, "call", fake_call)
    monkeypatch.setattr(videos, "load_rows", fake_load)
    monkeypatch.setattr(videos, "commit_batch", fake_commit)
    monkeypatch.setattr(videos, "log_event", fake_log)
    return loaded, committed, events


def test_process_batch_loads_videos_stats_and_logs_missing(monkeypatch):
    ctx = FakeCtx()
    loaded, committed, events = _patch_io(
        monkeypatch,
        lambda ep, p: {"items": [make_video_item("v1")]},
    )

    raw_rows = [{"endpoint": "playlistItems.list"}]
    cp = {
        "task_type": "videos_backlog",
        "entity_id": CHANNEL["channel_id"],
        "watermark": json.dumps({"backlog_done": True}),
        "page_token": None,
        "cp_status": "DONE",
    }
    videos.process_batch(ctx, CHANNEL, ["v1", "v_missing"], raw_rows, checkpoint=cp)

    assert raw_rows == []
    assert ctx.rows_by_table["clean.videos"] == 1
    assert any(ev == "video_missing" and kw["missing"] == 1 for ev, kw in events)

    tables = [t for t, _, _, _ in loaded]
    assert tables == [
        videos.API_RESPONSES_TABLE,
        "${RAW}.staging_videos",
        "${RAW}.staging_video_stats",
    ]
    assert len(committed) == 1
    stmts, params = committed[0]
    assert stmts == [videos.MERGE_VIDEOS, videos.MERGE_STATS, videos.MERGE_CHECKPOINT]
    assert params["task_type"] == "videos_backlog"
    assert params["cp_status"] == "DONE"


def test_process_batch_empty_ids_skips_videos_api(monkeypatch):
    ctx = FakeCtx()
    api_calls = []

    def handler(ep, p):
        api_calls.append(ep)
        return {}

    loaded, committed, _ = _patch_io(monkeypatch, handler)
    videos.process_batch(ctx, CHANNEL, [], [{"endpoint": "playlistItems.list"}], checkpoint=None)

    assert api_calls == []
    assert ctx.rows_by_table["clean.videos"] == 0
    assert committed[0][0] == [videos.MERGE_VIDEOS, videos.MERGE_STATS]


def test_scan_new_skips_when_known_empty(monkeypatch):
    ctx = FakeCtx()
    called = []
    _patch_io(monkeypatch, lambda ep, p: called.append(ep) or {})
    videos.scan_new(ctx, CHANNEL, set())
    assert called == []


def test_scan_new_stops_at_known_id_and_updates_checkpoint(monkeypatch):
    ctx = FakeCtx()
    pages = {
        None: {
            "items": [
                {"contentDetails": {"videoId": "v_new_1"}},
                {"contentDetails": {"videoId": "v_new_2"}},
            ],
            "nextPageToken": "p2",
        },
        "p2": {
            "items": [
                {"contentDetails": {"videoId": "v_new_3"}},
                {"contentDetails": {"videoId": "v_old"}},
                {"contentDetails": {"videoId": "v_older"}},
            ],
            "nextPageToken": "p3",
        },
    }
    videos_calls = []

    def handler(ep, p):
        if ep == "playlistItems.list":
            return pages[p.get("pageToken")]
        assert ep == "videos.list"
        ids = p["id"].split(",")
        videos_calls.append(ids)
        return {"items": [make_video_item(v) for v in ids]}

    _, committed, _ = _patch_io(monkeypatch, handler)
    known = {"v_old"}
    videos.scan_new(ctx, CHANNEL, known)

    # Dừng ngay khi gặp v_old (không gọi p3), xử lý theo thứ tự đảo ngược (cũ -> mới)
    assert videos_calls == [["v_new_3", "v_new_2", "v_new_1"]]
    assert known == {"v_old", "v_new_1", "v_new_2", "v_new_3"}
    assert len(committed) == 1
    stmts, params = committed[0]
    assert videos.MERGE_CHECKPOINT in stmts
    assert params["task_type"] == "videos_new"
    assert json.loads(params["watermark"]) == {"newest_video_id": "v_new_1"}
    assert params["cp_status"] == "DONE"


def test_scan_new_no_fresh_still_records_raw_response(monkeypatch):
    ctx = FakeCtx()
    loaded, committed, _ = _patch_io(
        monkeypatch,
        lambda ep, p: {"items": [{"contentDetails": {"videoId": "v_old"}}]},
    )

    videos.scan_new(ctx, CHANNEL, {"v_old"})

    assert len(loaded) == 1 and loaded[0][0] == videos.API_RESPONSES_TABLE
    assert committed == []


def test_scan_backlog_skips_when_already_done(monkeypatch):
    ctx = FakeCtx()
    called = []
    _patch_io(monkeypatch, lambda ep, p: called.append(ep) or {})

    videos.scan_backlog(ctx, CHANNEL, set(), {"watermark": {"backlog_done": True}, "page_token": None})
    assert called == []


def test_scan_backlog_resumes_from_token_and_respects_page_cap(monkeypatch):
    ctx = FakeCtx(max_backlog_pages=2)
    pages = {
        "tok1": {
            "items": [
                {"contentDetails": {"videoId": "v_known"}},
                {"contentDetails": {"videoId": "v2"}},
            ],
            "nextPageToken": "tok2",
        },
        "tok2": {
            "items": [{"contentDetails": {"videoId": "v3"}}],
            "nextPageToken": "tok3",
        },
    }
    videos_calls = []

    def handler(ep, p):
        if ep == "playlistItems.list":
            return pages[p.get("pageToken")]
        ids = p["id"].split(",")
        videos_calls.append(ids)
        return {"items": [make_video_item(v) for v in ids]}

    _, committed, _ = _patch_io(monkeypatch, handler)
    known = {"v_known"}
    videos.scan_backlog(ctx, CHANNEL, known, {"watermark": {"backlog_done": False}, "page_token": "tok1"})

    assert videos_calls == [["v2"], ["v3"]]
    assert known == {"v_known", "v2", "v3"}
    assert len(committed) == 2
    # Trang cuối trong cap 2 vẫn còn tok3 -> IN_PROCESS
    last_params = committed[-1][1]
    assert json.loads(last_params["watermark"]) == {"backlog_done": False}
    assert last_params["page_token"] == "tok3"
    assert last_params["cp_status"] == "IN_PROCESS"


def test_scan_backlog_marks_done_when_no_next_token(monkeypatch):
    ctx = FakeCtx(max_backlog_pages=5)

    def handler(ep, p):
        if ep == "playlistItems.list":
            return {"items": [{"contentDetails": {"videoId": "v_last"}}]}
        return {"items": [make_video_item("v_last")]}

    _, committed, _ = _patch_io(monkeypatch, handler)
    known = set()
    videos.scan_backlog(ctx, CHANNEL, known, None)

    assert known == {"v_last"}
    assert len(committed) == 1
    params = committed[0][1]
    assert json.loads(params["watermark"]) == {"backlog_done": True}
    assert params["page_token"] is None
    assert params["cp_status"] == "DONE"


def test_run_videos_calls_scan_new_then_scan_backlog(monkeypatch):
    ctx = FakeCtx()
    order = []

    monkeypatch.setattr(
        videos,
        "query_rows",
        lambda sql, params: [{"video_id": "v1"}],
    )
    monkeypatch.setattr(
        videos,
        "read_checkpoint",
        lambda task_type, entity_id: {"watermark": {"backlog_done": False}, "page_token": "t1"},
    )
    monkeypatch.setattr(
        videos,
        "scan_new",
        lambda c, ch, known: order.append(("new", ch["channel_id"], set(known))),
    )
    monkeypatch.setattr(
        videos,
        "scan_backlog",
        lambda c, ch, known, cp: order.append(("backlog", ch["channel_id"], cp["page_token"])),
    )

    videos.run_videos(ctx, [CHANNEL])

    assert order == [
        ("new", CHANNEL["channel_id"], {"v1"}),
        ("backlog", CHANNEL["channel_id"], "t1"),
    ]
