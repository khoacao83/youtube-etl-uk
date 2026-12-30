"""Unit test offline cho pipelines/stats.py (Task 2.6) và pipelines/comments.py (Task 2.7)."""

from collections import Counter
from dataclasses import dataclass, field
from datetime import date
import json

from youtube_etl.api import ApiResult, BudgetExhausted, CommentsDisabled
from youtube_etl.pipelines import comments, stats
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
    "channel_id": "UC20vb-R_px4CguHzzBPhoyQ",
    "uploads_playlist_id": "UU20vb-R_px4CguHzzBPhoyQ",
}


def test_run_stats_zero_units_when_no_missing(monkeypatch):
    ctx = FakeCtx()
    called = []
    monkeypatch.setattr(stats, "query_rows", lambda sql, params: [])
    monkeypatch.setattr(stats, "call", lambda *a, **kw: called.append(a))

    stats.run_stats(ctx, [CHANNEL])

    assert called == []
    assert ctx.backlog["stats_missing_at_start"] == 0


def test_stats_batch_marks_missing_videos_unavailable(monkeypatch):
    ctx = FakeCtx()
    loaded, committed = [], []

    monkeypatch.setattr(
        stats,
        "call",
        lambda ep, **kw: ApiResult(
            data={"items": [{"id": "v1", "statistics": {"viewCount": "100"}}]},
            endpoint=ep,
            units=1,
            request_id="req1",
            attempts=1,
            elapsed_ms=5,
        ),
    )
    monkeypatch.setattr(stats, "load_rows", lambda t, r, **kw: loaded.append((t, r)) or len(r))
    monkeypatch.setattr(stats, "commit_batch", lambda s, p: committed.append((s, p)) or 1)

    stats.stats_batch(ctx, CHANNEL, ["v1", "v_removed"], checkpoint=None)

    assert ctx.rows_by_table["clean.video_stats_history"] == 1
    assert ctx.rows_by_table["videos_marked_unavailable"] == 1
    assert committed[0][1]["missing_ids"] == ["v_removed"]


def test_hash_author_uses_salt_and_handles_none(monkeypatch):
    monkeypatch.setattr(comments.settings, "AUTHOR_HASH_SALT", type("S", (), {"get_secret_value": lambda self: "s3cr3t"})())
    assert comments.hash_author(None) is None
    h1 = comments.hash_author("UCabc")
    h2 = comments.hash_author("UCabc")
    assert h1 == h2 and len(h1) == 64 and "UCabc" not in h1


def test_fetch_video_comments_disabled_does_not_fail(monkeypatch):
    ctx = FakeCtx()
    committed = []
    video = {
        "video_id": "v_dis",
        "artist_id": CHANNEL["artist_id"],
        "channel_id": CHANNEL["channel_id"],
        "watermark": None,
        "page_token": None,
        "comment_count_at_fetch": 0,
    }

    def raise_disabled(*a, **kw):
        raise CommentsDisabled("commentsDisabled")

    monkeypatch.setattr(comments, "call", raise_disabled)
    monkeypatch.setattr(comments, "load_rows", lambda t, r, **kw: len(r))
    monkeypatch.setattr(comments, "commit_batch", lambda s, p: committed.append((s, p)) or 1)

    comments.fetch_video_comments(ctx, video)

    assert len(committed) == 1
    assert committed[0][1]["cp_status"] == "DONE"
    assert ctx.errors_by_type == Counter()


def test_fetch_video_comments_replies_link_to_parent(monkeypatch):
    ctx = FakeCtx()
    staged_comments = []
    video = {
        "video_id": "v1",
        "artist_id": CHANNEL["artist_id"],
        "channel_id": CHANNEL["channel_id"],
        "watermark": None,
        "page_token": None,
        "comment_count_at_fetch": 2,
    }
    thread_resp = {
        "items": [
            {
                "snippet": {
                    "topLevelComment": {
                        "id": "c_parent",
                        "snippet": {
                            "textOriginal": "Great song",
                            "authorChannelId": {"value": "UCauthor1"},
                            "likeCount": 5,
                            "publishedAt": "2026-12-29T10:00:00Z",
                            "updatedAt": "2026-12-29T10:00:00Z",
                        },
                    },
                    "totalReplyCount": 1,
                },
                "replies": {
                    "comments": [
                        {
                            "id": "c_reply",
                            "snippet": {
                                "textOriginal": "Agree!",
                                "authorChannelId": {"value": "UCauthor2"},
                                "likeCount": 1,
                                "publishedAt": "2026-12-29T11:00:00Z",
                                "updatedAt": "2026-12-29T11:00:00Z",
                            },
                        }
                    ]
                },
            }
        ]
    }

    monkeypatch.setattr(
        comments,
        "call",
        lambda ep, **kw: ApiResult(thread_resp, ep, 1, "req2", 1, 5),
    )

    def fake_load(table, rows, **kw):
        if table == "${RAW}.staging_comments":
            staged_comments.extend(rows)
        return len(rows)

    monkeypatch.setattr(comments, "load_rows", fake_load)
    monkeypatch.setattr(comments, "commit_batch", lambda s, p: 2)

    comments.fetch_video_comments(ctx, video)

    by_id = {r["comment_id"]: r for r in staged_comments}
    assert set(by_id) == {"c_parent", "c_reply"}
    assert by_id["c_parent"]["is_reply"] is False
    assert by_id["c_parent"]["parent_comment_id"] is None
    assert by_id["c_reply"]["is_reply"] is True
    assert by_id["c_reply"]["parent_comment_id"] == "c_parent"


def test_fetch_video_comments_deferred_quota_keeps_old_watermark(monkeypatch):
    ctx = FakeCtx()
    committed = []
    old_wm = {"published_at": "2026-12-20T00:00:00Z"}
    video = {
        "video_id": "v_quota",
        "artist_id": CHANNEL["artist_id"],
        "channel_id": CHANNEL["channel_id"],
        "watermark": json.dumps(old_wm),
        "page_token": "tok_old",
        "comment_count_at_fetch": 50,
    }

    def raise_budget(*a, **kw):
        raise BudgetExhausted("out")

    monkeypatch.setattr(comments, "call", raise_budget)
    monkeypatch.setattr(comments, "load_rows", lambda t, r, **kw: len(r))
    monkeypatch.setattr(comments, "commit_batch", lambda s, p: committed.append((s, p)) or 1)

    try:
        comments.fetch_video_comments(ctx, video)
        assert False, "expected BudgetExhausted"
    except BudgetExhausted:
        pass

    assert len(committed) == 1
    assert committed[0][1]["cp_status"] == "DEFERRED_QUOTA"
    assert json.loads(committed[0][1]["watermark"]) == old_wm
    assert committed[0][1]["page_token"] == "tok_old"
