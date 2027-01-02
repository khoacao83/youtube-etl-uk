"""Unit test offline cho pipelines/videos.py (Task 2.5)."""

from types import SimpleNamespace

import pytest
from conftest import TODAY, http_error

from youtube_etl.api import BudgetExhausted
from youtube_etl.batch import Batch
from youtube_etl.pipelines import videos
from youtube_etl.runs import TooManyErrors, WriteError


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
    ctx = SimpleNamespace(snapshot_date=TODAY)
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


# ---------- fetch_videos, scan_new, scan_backlog ----------


def ids(prefix, n):
    return [f"{prefix}{i:03d}" for i in range(n)]


def test_fetch_videos_stages_videos_and_stats_and_logs_missing(world, capsys):
    world.yt.gone = {"v_missing"}
    ctx = world.ctx()
    batch = Batch(ctx, videos.STEPS)
    videos.fetch_videos(ctx, world.channel("a"), ["v1", "v_missing"], batch)
    batch.flush()

    assert set(world.bq.videos) == {"v1"}
    assert set(world.bq.stats) == {("v1", "2026-12-30")}
    # Đếm theo số dòng MERGE thật sự ghi, gồm cả stats, để đối chiếu khớp với BigQuery
    assert ctx.rows_by_table == {"clean.videos": 1, "clean.video_stats_history": 1}
    assert '"event": "video_missing", "missing": 1' in capsys.readouterr().out


def test_scan_new_reads_until_stored_region_and_saves_checkpoint(world):
    ch = world.add_channel("a", ids("new", 53) + ids("old", 100))
    known = dict.fromkeys(ids("old", 100), "UCa")
    ctx = world.ctx()
    batch = Batch(ctx, videos.STEPS)

    assert videos.scan_new(ctx, ch, known, batch) is None
    batch.flush()

    assert world.yt.count("playlistItems.list") == 2       # không đọc trang 3
    assert set(world.bq.videos) == set(ids("new", 53))
    # Lưu từ cũ đến mới
    assert [p["id"].split(",")[0] for e, p in world.yt.calls if e == "videos.list"] == ["new052", "new002"]
    cp = world.bq.checkpoints["videos_new", "UCa"]
    assert cp["watermark"] == {"newest_video_id": "new000"} and cp["status"] == "DONE"


def test_scan_new_without_new_video_still_records_raw_response(world):
    ch = world.add_channel("a", ["v_old"])
    ctx = world.ctx()
    batch = Batch(ctx, videos.STEPS)
    videos.scan_new(ctx, ch, {"v_old": "UCa"}, batch)
    batch.flush()

    assert [r["endpoint"] for r in world.bq.raw] == ["playlistItems.list"]
    assert world.bq.commits == []


def test_scan_backlog_skips_when_already_done(world):
    videos.scan_backlog(world.ctx(), world.channel("a"), {}, {"watermark": {"backlog_done": True}}, None)
    assert world.yt.calls == []


def test_scan_backlog_resumes_from_token_and_respects_page_cap(world):
    ch = world.add_channel("a", ids("v", 300))
    ctx = world.ctx(max_backlog_pages=2)
    batch = Batch(ctx, videos.STEPS)
    videos.scan_backlog(ctx, ch, {}, {"watermark": {"backlog_done": False}, "page_token": "50"}, batch)
    batch.flush()

    assert set(world.bq.videos) == set(ids("v", 150)[50:])
    cp = world.bq.checkpoints["videos_backlog", "UCa"]
    assert cp["watermark"] == {"backlog_done": False}
    assert cp["page_token"] == "100" and cp["status"] == "IN_PROCESS"   # trang vừa đọc, để run sau đọc chồng 1 trang


def test_scan_backlog_marks_done_when_no_next_token(world):
    ch = world.add_channel("a", ["v_last"])
    videos.run_videos(world.ctx(), [ch])
    cp = world.bq.checkpoints["videos_backlog", "UCa"]
    assert cp["watermark"] == {"backlog_done": True}
    assert cp["page_token"] is None and cp["status"] == "DONE"


# ---------- run_videos qua nhiều run ----------


def run(world, *channels, **kw):
    ctx = world.ctx(**kw)
    videos.run_videos(ctx, list(channels))
    return ctx


def test_backlog_completes_over_several_runs(world):
    ch = world.add_channel("a", ids("v", 620))
    for expected in (250, 500, 620):
        run(world, ch)
        assert len(world.bq.videos) == expected


def test_videos_removed_between_runs_do_not_hide_others(world):
    """Token của playlist là số thứ tự: gỡ 30 video thì 30 video bên dưới trôi lên trang đã đọc."""
    ch = world.add_channel("a", ids("v", 620))
    run(world, ch)
    del world.yt.playlists["UUa"][:30]
    for _ in range(2):
        run(world, ch)
    assert set(world.yt.playlists["UUa"]) <= set(world.bq.videos)


def test_rerun_without_changes_costs_one_unit_and_no_commit(world):
    ch = world.add_channel("a", ids("v", 120))
    run(world, ch)
    commits = len(world.bq.commits)
    assert run(world, ch).budget.spent_total == 1
    assert len(world.bq.commits) == commits


def test_zero_backlog_pages_means_no_backlog(world):
    ch = world.add_channel("a", ids("v", 10))
    assert run(world, ch, max_backlog_pages=0).budget.spent_total == 0


def test_new_videos_while_backlog_unfinished(world):
    ch = world.add_channel("a", ids("v", 620))
    run(world, ch)
    world.yt.playlists["UUa"][:0] = ids("new", 70)
    for _ in range(2):
        run(world, ch)
    assert len(world.bq.videos) == 690


def test_more_than_five_pages_of_new_videos_leaves_no_gap(world):
    ch = world.add_channel("a", ids("v", 60))
    run(world, ch)
    world.yt.playlists["UUa"][:0] = ids("new", 700)
    for _ in range(3):
        run(world, ch)
    assert len(world.bq.videos) == 760
    assert world.bq.checkpoints["videos_backlog", "UCa"]["watermark"] == {"backlog_done": True}


def test_gap_survives_budget_running_out(world):
    """Hết quota ngay sau khi lưu vài lô video mới thì đoạn chưa đọc bên dưới vẫn không bị quên."""
    ch = world.add_channel("a", ids("v", 60))
    run(world, ch)
    world.yt.playlists["UUa"][:0] = ids("new", 700)
    with pytest.raises(BudgetExhausted):
        run(world, ch, units=7)     # 5 trang playlist + 2 lô videos.list
    assert len(world.bq.videos) == 160
    for _ in range(4):
        run(world, ch)
    assert len(world.bq.videos) == 760


def test_videos_removed_before_the_gap_is_read_do_not_hide_others(world):
    ch = world.add_channel("a", ids("v", 60))
    run(world, ch)
    world.yt.playlists["UUa"][:0] = ids("new", 700)
    with pytest.raises(BudgetExhausted):
        run(world, ch, units=7)
    del world.yt.playlists["UUa"][:30]
    for _ in range(4):
        run(world, ch)
    assert set(world.yt.playlists["UUa"]) <= set(world.bq.videos)


def test_new_video_listed_below_a_stored_one_is_not_missed(world):
    """Có thật ở playlist Michael Jackson: video đăng 24/04 nằm dưới video đăng 17/04."""
    ch = world.add_channel("a", ids("v", 60))
    run(world, ch)
    world.yt.playlists["UUa"].insert(2, "late")
    run(world, ch)
    assert "late" in world.bq.videos


def test_first_video_of_an_empty_channel_is_collected(world):
    ch = world.add_channel("a", [])
    run(world, ch)
    world.yt.playlists["UUa"] = ["first"]
    run(world, ch)
    assert set(world.bq.videos) == {"first"}


def test_dead_playlist_does_not_block_other_channels(world):
    dead, ok = world.add_channel("dead", []), world.add_channel("ok", ids("v", 3))
    world.yt.errors["UUdead"] = http_error(404, "playlistNotFound")
    ctx = run(world, dead, ok)
    assert len(world.bq.videos) == 3
    assert ctx.errors_by_type == {"NotFound": 1}


def test_all_channels_failing_is_not_success(world):
    chans = [world.add_channel(n, ["v"]) for n in "ab"]
    for c in chans:
        world.yt.errors[c["uploads_playlist_id"]] = http_error(400, "badRequest")
    with pytest.raises(TooManyErrors):
        run(world, *chans)


def test_error_streak_stops_before_burning_quota(world):
    chans = [world.add_channel(str(i), ["v"]) for i in range(40)]
    for c in chans:
        world.yt.errors[c["uploads_playlist_id"]] = http_error(400, "badRequest")
    with pytest.raises(TooManyErrors, match="10 lỗi liên tiếp"):
        run(world, *chans)
    assert len(world.yt.calls) == 10


def test_expired_token_rescans_and_every_run_still_progresses(world):
    """Token hết hạn ở mọi run vẫn phải xong, không kẹt mãi ở 5 trang đầu."""
    ch = world.add_channel("a", ids("v", 620))
    for expected in (250, 500, 620):
        cp = world.bq.checkpoints.get(("videos_backlog", "UCa"))
        world.yt.bad_tokens = {cp["page_token"]} if cp else set()
        ctx = run(world, ch)
        assert not world.yt.bad_tokens      # token hỏng đã thật sự được thử
        assert len(world.bq.videos) == expected
        assert not ctx.errors_by_type


def test_shared_video_keeps_first_owner_and_is_fetched_once(world):
    a, b = world.add_channel("a", ["shared", "a1"]), world.add_channel("b", ["shared", "b1"])
    for _ in range(2):
        run(world, a, b)
    assert {v: r["channel_id"] for v, r in world.bq.videos.items()} == {"shared": "UCa", "a1": "UCa", "b1": "UCb"}
    fetched = [v for e, p in world.yt.calls if e == "videos.list" for v in p["id"].split(",")]
    assert sorted(fetched) == ["a1", "b1", "shared"]


def test_channel_sharing_every_video_finishes_and_stays_cheap(world):
    """Kênh VEVO có toàn bộ video trùng với kênh chính."""
    a, vevo = world.add_channel("a", ids("v", 120)), world.add_channel("vevo", ids("v", 120))
    run(world, a, vevo)
    assert world.bq.checkpoints["videos_backlog", "UCvevo"]["watermark"] == {"backlog_done": True}
    assert run(world, a, vevo).budget.spent_total == 2


def test_videos_of_replaced_channel_move_to_the_new_one(world):
    old, new = world.add_channel("old", ids("v", 3)), world.add_channel("new", ids("v", 3))
    run(world, old)
    world.bq.unverified = {"UCold"}
    run(world, new)
    assert {r["channel_id"] for r in world.bq.videos.values()} == {"UCnew"}


def test_budget_exhausted_keeps_everything_already_paid_for(world):
    chans = [world.add_channel(n, ids(n, 50)) for n in "abc"]
    with pytest.raises(BudgetExhausted):
        run(world, *chans, units=5)     # a và b xong (4 unit), c mới đọc được playlist
    assert len(world.bq.videos) == 100
    assert sum(r["quota_units"] for r in world.bq.raw) == 5
    run(world, *chans)
    assert len(world.bq.videos) == 150


def test_many_quiet_channels_share_load_jobs(world):
    chans = [world.add_channel(str(i), [f"v{i}"]) for i in range(89)]
    run(world, *chans)
    world.bq.loads.clear()
    assert run(world, *chans).budget.spent_total == 89
    assert world.bq.loads["${RAW}.api_responses"] == 9      # trước đây là 89


def test_long_backlog_is_written_along_the_way(world):
    """Kênh 6.000 video chạy một lượt phải ghi dần: tiến trình bị kill thì chỉ mất lô đang dở."""
    ch = world.add_channel("a", ids("v", 6000))
    run(world, ch, max_backlog_pages=200)
    assert len(world.bq.videos) == 6000
    assert len(world.bq.commits) == 240 // 10
    # Mỗi lần ghi đều kèm checkpoint đúng bằng phần dữ liệu đã lưu
    assert all("checkpoints" in params for params in world.bq.commits)


def test_commit_failure_is_not_swallowed_and_raw_is_not_loaded_twice(world):
    ch = world.add_channel("a", ids("v", 10))
    world.bq.fail_next_commit = True
    with pytest.raises(WriteError, match="ROLLBACK"):
        run(world, ch)
    assert len(world.bq.raw) == 2


def test_commit_failure_inside_a_channel_stops_the_run(world):
    """Lỗi ghi xảy ra giữa một kênh không được đếm là lỗi riêng của kênh đó rồi báo SUCCESS."""
    a, b = world.add_channel("a", ids("a", 500)), world.add_channel("b", ids("b", 500))
    world.bq.fail_next_commit = True
    with pytest.raises(WriteError, match="ROLLBACK"):
        run(world, a, b)
    assert not world.bq.videos and not world.bq.checkpoints
    for _ in range(2):
        run(world, a, b)
    assert len(world.bq.videos) == 1000
