"""Unit test offline cho pipelines/stats.py (Task 2.6) và pipelines/comments.py (Task 2.7)."""

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from conftest import http_error
from pydantic import SecretStr

from youtube_etl.api import BudgetExhausted
from youtube_etl.pipelines import comments, stats
from youtube_etl.runs import TooManyErrors


def ids(prefix, n):
    return [f"{prefix}{i:04d}" for i in range(n)]


# ---------- stats ----------


def add_videos(world, name, n):
    for vid in ids(f"{name}_", n):
        world.add_video(vid, name=name)
    return world.channel(name)


def run_stats(world, *channels, **kw):
    ctx = world.ctx(**kw)
    stats.run_stats(ctx, list(channels))
    return ctx


def test_run_stats_zero_units_when_no_missing(world):
    ch = add_videos(world, "a", 3)
    run_stats(world, ch)
    commits = len(world.bq.commits)

    ctx = run_stats(world, ch)

    assert ctx.budget.spent_total == 0
    assert ctx.backlog["stats_missing_at_start"] == 0
    assert len(world.bq.commits) == commits


def test_stats_marks_missing_videos_unavailable(world):
    for vid in ("v1", "v_removed"):
        world.add_video(vid)
    world.yt.gone = {"v_removed"}

    ctx = run_stats(world, world.channel("a"))

    assert ctx.rows_by_table == {"clean.video_stats_history": 1, "videos_marked_unavailable": 1}
    assert world.bq.commits[0]["missing_ids"] == ["v_removed"]
    assert {v: r["is_available"] for v, r in world.bq.videos.items()} == {"v1": True, "v_removed": False}


def test_stats_calls_are_filled_across_channels(world):
    """89 kênh x 3 video = 267 video phải tốn 6 lệnh, không phải 89."""
    chans = [add_videos(world, f"c{i:02d}", 3) for i in range(89)]
    ctx = run_stats(world, *chans)

    assert ctx.budget.spent_total == 6
    assert len(world.bq.stats) == 267
    assert {r["artist_id"] for r in world.bq.stats.values()} == {c["artist_id"] for c in chans}
    assert len([k for k in world.bq.checkpoints if k[0] == "stats"]) == 89
    assert world.bq.loads["${RAW}.api_responses"] == 1


def test_stats_budget_out_keeps_paid_rows_and_resumes(world):
    a, b = add_videos(world, "a", 70), add_videos(world, "b", 50)
    with pytest.raises(BudgetExhausted):
        run_stats(world, a, b, units=2)
    assert len(world.bq.stats) == 100
    # Kênh a đủ 70 video nên có checkpoint, kênh b mới được 30/50 nên chưa
    assert list(world.bq.checkpoints) == [("stats", "UCa")]

    assert run_stats(world, a, b).budget.spent_total == 1
    assert len(world.bq.stats) == 120
    assert ("stats", "UCb") in world.bq.checkpoints


def test_stats_api_error_keeps_rows_already_fetched(world, monkeypatch):
    ch = add_videos(world, "a", 100)
    real, calls = stats.call, []

    def flaky(*a, **kw):
        calls.append(a)
        if len(calls) == 2:
            raise http_error(400, "badRequest")
        return real(*a, **kw)

    monkeypatch.setattr(stats, "call", flaky)
    with pytest.raises(Exception, match="400"):
        run_stats(world, ch)
    assert len(world.bq.stats) == 50


# ---------- salt và ẩn danh ----------


def test_hash_author_uses_salt_and_handles_none(monkeypatch):
    monkeypatch.setattr(comments.settings, "AUTHOR_HASH_SALT", SecretStr("s3cr3t"))
    assert comments.hash_author(None) is None
    h1 = comments.hash_author("UCabc")
    h2 = comments.hash_author("UCabc")
    assert h1 == h2 and len(h1) == 64 and "UCabc" not in h1

    monkeypatch.setattr(comments.settings, "AUTHOR_HASH_SALT", SecretStr("other"))
    assert comments.hash_author("UCabc") != h1


@pytest.mark.parametrize("salt", ["", "   ", "short", "your_random_secret_salt_here", " " * 40])
def test_weak_or_sample_salt_is_refused(monkeypatch, salt):
    monkeypatch.setattr(comments.settings, "AUTHOR_HASH_SALT", SecretStr(salt))
    with pytest.raises(RuntimeError, match="AUTHOR_HASH_SALT") as e:
        comments.require_salt()
    assert not salt.strip() or salt not in str(e.value)     # không in salt ra log


def test_strong_salt_is_accepted(monkeypatch):
    monkeypatch.setattr(comments.settings, "AUTHOR_HASH_SALT", SecretStr("0123456789abcdef" * 4))
    comments.require_salt()


def test_env_example_has_no_usable_salt():
    """Repo công khai: salt có sẵn trong file mẫu thì ai cũng dò ngược được author_hash."""
    lines = (Path(__file__).resolve().parents[1] / ".env.example").read_text(encoding="utf-8").splitlines()
    assert "AUTHOR_HASH_SALT=" in lines


# ---------- comments ----------

NEWEST = datetime(2026, 12, 29, 12, tzinfo=timezone.utc)


def threads(n, prefix="c", start=NEWEST, replies=0):
    """n thread, mới nhất trước, cách nhau 1 phút."""
    return [(f"{prefix}{i:04d}", f"{start - timedelta(minutes=i):%Y-%m-%dT%H:%M:%SZ}", replies) for i in range(n)]


def run_comments(world, *names, **kw):
    ctx = world.ctx(**kw)
    comments.run_comments(ctx, [world.channel(n) for n in names or "a"])
    return ctx


def checkpoint_of(world, vid="v1"):
    return world.bq.checkpoints["comments_a", vid]


def test_replies_link_to_parent(world):
    world.add_video("v1", [("c_parent", "2026-12-29T10:00:00Z", 1)])
    ctx = run_comments(world)

    by_id = world.bq.comments
    assert set(by_id) == {"c_parent", "c_parent.r0"}
    assert by_id["c_parent"]["is_reply"] is False
    assert by_id["c_parent"]["parent_comment_id"] is None
    assert by_id["c_parent.r0"]["is_reply"] is True
    assert by_id["c_parent.r0"]["parent_comment_id"] == "c_parent"
    assert ctx.rows_by_table == {"clean.comments": 2, "clean.video_comment_status": 1}
    st = world.bq.status["v1"]
    assert (st["comment_fetch_status"], st["threads_fetched"], st["replies_fetched"]) == ("OK", 1, 1)


def test_commenter_identity_never_reaches_bigquery(world):
    world.add_video("v1", [("c1", "2026-12-29T10:00:00Z", 30)])
    run_comments(world)

    assert world.yt.count("comments.list") == 1     # cả hai loại response đều được kiểm
    stored = json.dumps([world.bq.raw, list(world.bq.comments.values())])
    for secret in ("ten-that", "yt3.example", "UCnguoibinhluan"):
        assert secret not in stored
    assert all(c["author_hash"] for c in world.bq.comments.values())


def test_disabled_comments_are_not_an_error_and_not_asked_again(world):
    world.add_video("v_dis")
    world.yt.errors["v_dis"] = http_error(403, "commentsDisabled")

    ctx = run_comments(world)

    assert world.bq.status["v_dis"]["comment_fetch_status"] == "DISABLED"
    assert checkpoint_of(world, "v_dis")["status"] == "DONE"
    assert not ctx.errors_by_type
    assert run_comments(world).budget.spent_total == 0


def test_rerun_reads_one_page_and_writes_no_comment(world):
    world.add_video("v1", threads(250))
    run_comments(world)
    ctx = run_comments(world)
    assert ctx.budget.spent_total == 1
    assert ctx.rows_by_table == {"clean.video_comment_status": 1}


def test_next_run_collects_only_new_comments(world):
    world.add_video("v1", threads(250))
    run_comments(world)
    world.yt.threads["v1"][:0] = threads(3, "new", NEWEST + timedelta(hours=1))

    ctx = run_comments(world)

    assert ctx.rows_by_table["clean.comments"] == 3
    assert ctx.budget.spent_total == 1
    assert len(world.bq.comments) == 253
    assert checkpoint_of(world)["watermark"] == {"published_at": "2026-12-29T13:00:00Z"}


def test_no_comments_then_first_comment(world):
    world.add_video("v1")
    run_comments(world)
    assert world.bq.status["v1"]["comment_fetch_status"] == "NO_COMMENTS"

    world.yt.threads["v1"] = threads(1)
    run_comments(world)
    assert world.bq.status["v1"]["comment_fetch_status"] == "OK"
    assert len(world.bq.comments) == 1


def test_quota_out_before_first_page_keeps_old_checkpoint(world):
    world.add_video("v1", threads(10))
    old = {"task_type": "comments_a", "entity_id": "v1", "watermark": {"published_at": "2026-12-20T00:00:00Z"},
           "page_token": "tok_old", "status": "PARTIAL_CAPPED"}
    world.bq.checkpoints["comments_a", "v1"] = old
    with pytest.raises(BudgetExhausted):
        run_comments(world, units=0)
    assert checkpoint_of(world) == {**old, "status": "DEFERRED_QUOTA"}


def test_quota_out_mid_video_keeps_pages_and_loses_nothing(world):
    world.add_video("v1", threads(500))
    with pytest.raises(BudgetExhausted):
        run_comments(world, units=3)

    assert len(world.bq.comments) == 300
    cp = checkpoint_of(world)
    # Chưa đọc hết thì chưa được đẩy published_at, nếu không 200 comment bên dưới sẽ mất vĩnh viễn
    assert cp["watermark"] == {"pending_newest": "2026-12-29T12:00:00Z"}
    assert (cp["page_token"], cp["status"]) == ("300", "DEFERRED_QUOTA")
    assert world.bq.status["v1"]["comment_fetch_status"] == "DEFERRED_QUOTA"

    assert run_comments(world).budget.spent_total == 2
    assert len(world.bq.comments) == 500
    cp = checkpoint_of(world)
    assert cp["watermark"] == {"published_at": "2026-12-29T12:00:00Z"}
    assert (cp["page_token"], cp["status"]) == (None, "DONE")


def test_comments_posted_during_an_interrupted_scan_are_collected(world):
    world.add_video("v1", threads(500))
    with pytest.raises(BudgetExhausted):
        run_comments(world, units=3)
    world.yt.threads["v1"][:0] = threads(5, "new", NEWEST + timedelta(hours=1))
    for _ in range(2):      # run 1 đọc nốt phần dở, run 2 thu phần mới đăng
        run_comments(world)
    assert len(world.bq.comments) == 505


def test_interrupted_update_does_not_skip_the_gap(world):
    """Đã có mốc cũ, có 350 comment mới, hết quota giữa chừng: mốc chỉ được đẩy khi đọc chạm mốc cũ."""
    world.add_video("v1", threads(50))
    run_comments(world)
    world.yt.threads["v1"][:0] = threads(350, "new", NEWEST + timedelta(days=1))
    with pytest.raises(BudgetExhausted):
        run_comments(world, units=2)
    assert checkpoint_of(world)["watermark"] == {
        "published_at": "2026-12-29T12:00:00Z", "pending_newest": "2026-12-30T12:00:00Z"}
    run_comments(world)
    assert len(world.bq.comments) == 400
    assert checkpoint_of(world)["watermark"] == {"published_at": "2026-12-30T12:00:00Z"}


def test_page_cap_then_resume_collects_everything(world):
    world.add_video("v1", threads(2_500))
    assert run_comments(world).budget.spent_total == comments.MAX_THREAD_PAGES
    assert world.bq.status["v1"]["comment_fetch_status"] == "PARTIAL_CAPPED"
    assert len(world.bq.comments) == 2_000

    assert run_comments(world).budget.spent_total == 5
    assert world.bq.status["v1"]["comment_fetch_status"] == "OK"
    assert len(world.bq.comments) == 2_500


def test_expired_token_rescans_from_top_and_finishes(world):
    world.add_video("v1", threads(500))
    with pytest.raises(BudgetExhausted):
        run_comments(world, units=3)
    world.yt.bad_tokens = {"300"}
    ctx = run_comments(world)
    assert not world.yt.bad_tokens      # token hỏng đã thật sự được thử
    assert len(world.bq.comments) == 500
    assert checkpoint_of(world)["status"] == "DONE"
    assert not ctx.errors_by_type


def test_reply_cost_is_capped_per_video(world):
    """300 thread, mỗi thread 250 reply: trước đây tốn khoảng 600 unit cho một video."""
    world.add_video("v1", threads(300, replies=250))
    ctx = run_comments(world)
    assert ctx.budget.spent_by_endpoint == {
        "commentThreads.list": 3, "comments.list": comments.MAX_REPLY_CALLS}
    assert checkpoint_of(world)["status"] == "DONE"


def test_threads_lacking_most_replies_come_first(world):
    world.add_video("v1", [("few", "2026-12-29T12:00:00Z", 6), ("many", "2026-12-29T11:00:00Z", 90),
                           ("full", "2026-12-29T10:00:00Z", 5)])
    run_comments(world)
    asked = [p["parentId"] for e, p in world.yt.calls if e == "comments.list"]
    assert asked == ["many", "few"]
    assert len(world.bq.comments) == 3 + 6 + 90 + 5


def test_deleted_parent_comment_keeps_the_rest_of_the_video(world):
    world.add_video("v1", [("gone", "2026-12-29T12:00:00Z", 90), ("kept", "2026-12-29T11:00:00Z", 20)])
    world.yt.errors["gone"] = http_error(404, "commentNotFound")
    ctx = run_comments(world)
    assert len([c for c in world.bq.comments.values() if c["parent_comment_id"] == "kept"]) == 20
    assert world.bq.status["v1"]["comment_fetch_status"] == "OK"
    assert not ctx.errors_by_type


def test_one_bad_video_does_not_stop_the_others(world):
    for v in ("v1", "v2", "v3"):
        world.add_video(v, threads(2, v))
    world.yt.errors["v2"] = http_error(400, "processingFailure")
    ctx = run_comments(world)
    assert {v: s["comment_fetch_status"] for v, s in world.bq.status.items()} == {"v1": "OK", "v2": "ERROR", "v3": "OK"}
    assert ctx.errors_by_type == {"HttpError": 1}
    assert len(world.bq.comments) == 4


def test_every_video_failing_is_not_success(world):
    for v in ids("v", 3):
        world.add_video(v)
        world.yt.errors[v] = http_error(403, "forbidden")
    with pytest.raises(TooManyErrors):
        run_comments(world)


def test_error_streak_stops_before_burning_quota(world):
    for v in ids("v", 200):
        world.add_video(v)
        world.yt.errors[v] = http_error(403, "forbidden")
    with pytest.raises(TooManyErrors, match="10 lỗi liên tiếp"):
        run_comments(world)
    assert len(world.yt.calls) == 10


def test_quiet_videos_share_load_jobs(world):
    for v in ids("v", 89):
        world.add_video(v, threads(1, v))
    run_comments(world)
    assert len(world.bq.comments) == 89
    assert world.bq.loads["${RAW}.api_responses"] == 9      # trước đây là 89
