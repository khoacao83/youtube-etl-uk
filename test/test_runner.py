"""Unit test offline cho runner.py và cờ dòng lệnh: run chọn đúng nghệ sĩ và báo đúng trạng thái."""

from types import SimpleNamespace

import pytest
from pydantic import SecretStr

from youtube_etl import cli, runner
from youtube_etl.api import BudgetExhausted, QuotaExceeded
from youtube_etl.runs import TooManyErrors

CHANNELS = [{"artist_id": "uk-001", "channel_id": "UCa", "uploads_playlist_id": "UUa"},
            {"artist_id": "uk-002", "channel_id": "UCb", "uploads_playlist_id": "UUb"}]


@pytest.fixture
def env(monkeypatch):
    """BigQuery giả: 2 kênh VERIFIED. env.ran là các task đã chạy, env.finished là trạng thái ghi vào pipeline_runs."""
    e = SimpleNamespace(ran=[], finished=[], channels=CHANNELS, fail={})

    def query_rows(sql, params):
        if sql == runner.SELECT_ARTISTS_BY_ID:
            return [c for c in e.channels if c["artist_id"] in params["artist_id"]]
        return e.channels[:params["limit"]]

    def task(name):
        def go(ctx, artists):
            e.ran.append((name, [a["artist_id"] for a in artists]))
            if name in e.fail:
                raise e.fail[name]
        return go

    def execute(sql, params):
        if sql == runner.FINISH_RUN:
            e.finished.append(params["status"])

    monkeypatch.setattr(runner, "query_rows", query_rows)
    monkeypatch.setattr(runner, "execute", execute)
    monkeypatch.setattr(runner, "read_used_units", lambda day: (0, 0))
    monkeypatch.setattr(runner, "TASKS", {n: task(n) for n in ("videos", "stats", "comments")})
    monkeypatch.setattr(runner.settings, "AUTHOR_HASH_SALT", SecretStr("0123456789abcdef" * 4))
    return e


def test_tasks_run_in_fixed_order(env):
    assert runner.run(["comments", "videos", "stats"]) == "SUCCESS"
    assert [n for n, _ in env.ran] == ["stats", "videos", "comments"]
    assert env.finished == ["SUCCESS"]


def test_artist_ids_select_only_those_artists(env):
    runner.run(["videos"], artist_ids=["uk-002"])
    assert env.ran == [("videos", ["uk-002"])]


@pytest.mark.parametrize("artist_ids", [["uk-999"], ["uk-001", "uk-999"], []])
def test_unknown_artist_id_fails_instead_of_success(env, artist_ids):
    with pytest.raises(ValueError, match="artist_id"):
        runner.run(["videos"], artist_ids=artist_ids)
    assert env.ran == [] and env.finished == ["FAILED"]


def test_no_verified_channel_is_not_success(env):
    env.channels = []
    with pytest.raises(ValueError, match="VERIFIED"):
        runner.run(["videos"])
    assert env.finished == ["FAILED"]


def test_max_artists_zero_is_an_allowed_empty_run(env):
    assert runner.run(["stats"], max_artists=0) == "SUCCESS"
    assert env.ran == [("stats", [])]


@pytest.mark.parametrize("exc", [BudgetExhausted("x"), QuotaExceeded("x")])
def test_out_of_quota_is_deferred_and_skips_later_tasks(env, exc):
    env.fail["videos"] = exc
    assert runner.run(["stats", "videos", "comments"]) == "DEFERRED"
    assert [n for n, _ in env.ran] == ["stats", "videos"]
    assert env.finished == ["DEFERRED"]


def test_mass_failure_is_failed(env):
    env.fail["comments"] = TooManyErrors("x")
    with pytest.raises(TooManyErrors):
        runner.run(["comments"])
    assert env.finished == ["FAILED"]


def test_weak_salt_stops_the_run_before_any_quota_is_spent(env, monkeypatch):
    monkeypatch.setattr(runner.settings, "AUTHOR_HASH_SALT", SecretStr("your_random_secret_salt_here"))
    with pytest.raises(RuntimeError, match="AUTHOR_HASH_SALT"):
        runner.run(["stats", "videos", "comments"])
    assert env.ran == [] and env.finished == ["FAILED"]
    assert runner.run(["stats", "videos"]) == "SUCCESS"     # không lấy comment thì không cần salt


# ---------- dòng lệnh ----------


@pytest.mark.parametrize("value", ["", ",", " , ", "   "])
def test_blank_artist_id_is_refused(value, capsys):
    """--artist-id "$BIEN_RONG" từng bị hiểu thành chạy tất cả nghệ sĩ."""
    with pytest.raises(SystemExit) as e:
        cli.build_parser().parse_args(["run", "--artist-id", value])
    assert e.value.code == 2
    assert "artist_id" in capsys.readouterr().err


def test_artist_id_list_is_split_and_deduplicated():
    parse = cli.build_parser().parse_args
    assert parse(["run", "--artist-id", "a, b,,a"]).artist_id == ["a", "b"]
    assert parse(["run"]).artist_id is None

@pytest.mark.parametrize("max_units, cap", [(None, 4500), (100, 100), (9999, 4500)])
def test_max_units_only_lowers_the_cap(env, max_units, cap):
    assert runner.start_run("manual", max_units).budget.run_cap == cap


def test_task_all_runs_every_task(env):
    args = cli.build_parser().parse_args(["run", "--task", "all", "--max-units", "100"])
    args.func(args)
    assert [n for n, _ in env.ran] == ["stats", "videos", "comments"]