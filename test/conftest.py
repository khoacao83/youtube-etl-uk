"""Đồ giả dùng chung: YouTube và BigQuery trong bộ nhớ, giữ trạng thái qua nhiều run."""

import json
from collections import Counter
from datetime import date
from types import SimpleNamespace

import httplib2
import pytest
from googleapiclient.errors import HttpError
from tenacity import wait_none

from youtube_etl import api, batch, checkpoint
from youtube_etl.pipelines import comments, stats, videos
from youtube_etl.quota import QuotaBudget

TODAY = date(2026, 12, 30)


def http_error(status, reason=""):
    body = {"error": {"code": status, "errors": [{"reason": reason}] if reason else []}}
    return HttpError(httplib2.Response({"status": status}), json.dumps(body).encode())


class FakeYouTube:
    """Thay cho api.get_youtube_client(): api.call() thật vẫn chạy (ngân sách, phân loại lỗi, retry)."""

    def __init__(self):
        self.playlists = {}      # playlist_id -> [video_id], vị trí đầu là trang đầu
        self.gone = set()        # video_id mà videos.list không trả về
        self.threads = {}        # video_id -> [(comment_id, publishedAt, tổng số reply)], mới nhất trước
        self.errors = {}         # khóa (playlistId / videoId / parentId) -> lỗi phải raise
        self.bad_tokens = set()  # page token đã hết hạn; token cấp lại cho cùng trang đó thì dùng được
        self.calls = []          # [(endpoint, params)]

    def __getattr__(self, resource):
        def make(**params):
            return SimpleNamespace(execute=lambda num_retries=0: self._run(f"{resource}.list", params))
        return lambda: SimpleNamespace(list=make)

    def count(self, endpoint):
        return sum(e == endpoint for e, _ in self.calls)

    def _run(self, endpoint, p):
        self.calls.append((endpoint, p))
        key = p.get("playlistId") or p.get("videoId") or p.get("parentId")
        if key in self.errors:
            raise self.errors[key]
        if p.get("pageToken") in self.bad_tokens:
            self.bad_tokens.remove(p["pageToken"])
            raise http_error(400, "invalidPageToken")
        if endpoint == "videos.list":
            return {"items": [self._video(v) for v in p["id"].split(",") if v not in self.gone]}
        if endpoint == "playlistItems.list":
            return self._page([{"contentDetails": {"videoId": v}} for v in self.playlists[key]], p)
        if endpoint == "commentThreads.list":
            return self._page([self._thread(*t) for t in self.threads.get(key, [])], p)
        total = next(n for ts in self.threads.values() for cid, _, n in ts if cid == key)
        return self._page([self._comment(f"{key}.r{i}") for i in range(total)], p)

    @staticmethod
    def _page(items, p):
        start, size = int(p.get("pageToken") or 0), p["maxResults"]
        page = {"items": items[start:start + size]}
        if start + size < len(items):
            page["nextPageToken"] = str(start + size)
        return page

    @staticmethod
    def _video(vid):
        return {
            "id": vid,
            "snippet": {"title": f"Video {vid}", "publishedAt": "2026-12-20T12:00:00Z", "liveBroadcastContent": "none"},
            "contentDetails": {"duration": "PT4M10S"},
            "statistics": {"viewCount": "1000", "likeCount": "50", "commentCount": "10"},
        }

    @staticmethod
    def _comment(cid, published="2026-12-29T00:00:00Z"):
        return {"id": cid, "snippet": {
            "textOriginal": f"text {cid}", "publishedAt": published, "updatedAt": published, "likeCount": 1,
            "authorDisplayName": "@ten-that", "authorProfileImageUrl": "https://yt3.example/a.jpg",
            "authorChannelUrl": "http://youtube.com/@ten-that", "authorChannelId": {"value": "UCnguoibinhluan"},
        }}

    def _thread(self, cid, published, total_replies=0):
        thread = {"id": cid, "snippet": {
            "topLevelComment": self._comment(cid, published), "totalReplyCount": total_replies}}
        if total_replies:
            thread["replies"] = {"comments": [self._comment(f"{cid}.r{i}") for i in range(min(5, total_replies))]}
        return thread


class FakeBigQuery:
    """Thay cho load_many/commit_batch/query_rows, mô phỏng đúng ý nghĩa từng câu MERGE."""

    def __init__(self):
        self.videos, self.stats, self.comments, self.status, self.checkpoints = {}, {}, {}, {}, {}
        self.raw = []               # raw.api_responses
        self.loads = Counter()      # số load job theo bảng
        self.commits = []           # params của từng transaction
        self.unverified = set()     # channel_id không còn VERIFIED
        self.fail_next_commit = False
        self._staged = {}

    def load_many(self, tables):
        self._staged = {t: rows for t, rows in tables.items() if rows}
        self.loads.update(list(self._staged))
        self.raw += self._staged.get(batch.API_RESPONSES_TABLE, [])

    def commit_batch(self, statements, params):
        if self.fail_next_commit:
            self.fail_next_commit = False
            raise RuntimeError("commit_batch đã ROLLBACK")
        self.commits.append(params)
        return [self._apply(sql, params) for sql in statements]

    def _apply(self, sql, params):
        rows = lambda name: self._staged.get("${RAW}." + name, [])
        if sql == videos.MERGE_VIDEOS:
            self.videos.update({r["video_id"]: r for r in rows("staging_videos")})
            return len({r["video_id"] for r in rows("staging_videos")})
        if sql == videos.MERGE_STATS:
            new = {(r["video_id"], r["snapshot_date"]): r for r in rows("staging_video_stats")}
            new = {k: r for k, r in new.items() if k not in self.stats}
            self.stats.update(new)
            return len(new)
        if sql == stats.MARK_UNAVAILABLE:
            for v in params["missing_ids"]:
                self.videos[v]["is_available"] = False
            return len(params["missing_ids"])
        if sql == comments.MERGE_COMMENT:
            self.comments.update({r["comment_id"]: r for r in rows("staging_comments")})
            return len(rows("staging_comments"))
        if sql == comments.MERGE_STATUS:
            for r in rows("staging_video_comment_status"):
                old = self.status.get(r["video_id"], {"threads_fetched": 0, "replies_fetched": 0})
                self.status[r["video_id"]] = {**r, **{k: old[k] + r[k] for k in ("threads_fetched", "replies_fetched")}}
            return len(rows("staging_video_comment_status"))
        assert sql == checkpoint.MERGE_CHECKPOINT
        new = json.loads(params["checkpoints"])
        keys = [(c["task_type"], c["entity_id"]) for c in new]
        assert len(keys) == len(set(keys)), "MERGE thật sẽ lỗi khi hai dòng nguồn khớp một dòng đích"
        self.checkpoints.update(zip(keys, new))
        return len(new)

    def query_rows(self, sql, params=None):
        if sql == videos.SELECT_KNOWN:
            return [v for v in self.videos.values() if v["channel_id"] not in self.unverified]
        if sql == checkpoint.SELECT_MANY:
            return [c for (task, e), c in self.checkpoints.items()
                    if task == params["task_type"] and e in params["entity_ids"]]
        mine = [v for v in self.videos.values() if v["is_available"] and v["channel_id"] in params["channel_ids"]]
        if sql == stats.SELECT_MISSING:
            day = params["snapshot_date"].isoformat()
            return sorted((v for v in mine if (v["video_id"], day) not in self.stats), key=lambda v: v["channel_id"])
        assert sql == comments.SELECT_TIER_A_VIDEOS
        out = []
        for v in mine:
            cp = self.checkpoints.get(("comments_a", v["video_id"]), {})
            if self.status.get(v["video_id"], {}).get("comment_fetch_status") != "DISABLED":
                out.append({**v, "watermark": cp.get("watermark"), "page_token": cp.get("page_token"),
                            "comment_count_at_fetch": 10})
        return out


class World:
    def __init__(self):
        self.yt, self.bq = FakeYouTube(), FakeBigQuery()

    @staticmethod
    def ctx(units=None, **kw):
        """Ngữ cảnh của một run mới. units: số unit tối đa run được dùng."""
        budget = QuotaBudget(daily_limit=10_000, used_today=0)
        if units is not None:
            budget.run_cap = units
        return SimpleNamespace(**{
            "run_id": "20261230T000000Z-abc123", "snapshot_date": TODAY, "quota_day": TODAY, "budget": budget,
            "max_backlog_pages": 5, "rows_by_table": Counter(), "errors_by_type": Counter(), "backlog": {}, **kw})

    @staticmethod
    def channel(name):
        return {"artist_id": f"artist-{name}", "channel_id": f"UC{name}", "uploads_playlist_id": f"UU{name}"}

    def add_channel(self, name, video_ids):
        self.yt.playlists[f"UU{name}"] = list(video_ids)
        return self.channel(name)

    def add_video(self, vid, threads=(), name="a"):
        """Video đã có sẵn trong clean.videos, kèm thread comment trên YouTube."""
        self.bq.videos[vid] = {"video_id": vid, "artist_id": f"artist-{name}", "channel_id": f"UC{name}",
                               "is_available": True}
        self.yt.threads[vid] = list(threads)


@pytest.fixture
def world(monkeypatch):
    w = World()
    monkeypatch.setattr(api, "get_youtube_client", lambda: w.yt)
    monkeypatch.setattr(api, "_WAIT", wait_none())
    monkeypatch.setattr(batch, "load_many", w.bq.load_many)
    monkeypatch.setattr(batch, "commit_batch", w.bq.commit_batch)
    for module in (videos, stats, comments, checkpoint):
        monkeypatch.setattr(module, "query_rows", w.bq.query_rows)
    monkeypatch.setattr(comments, "require_salt", lambda: None)
    return w
