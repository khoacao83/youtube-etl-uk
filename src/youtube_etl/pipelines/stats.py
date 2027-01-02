
from collections import Counter
from datetime import datetime, timezone

from youtube_etl.api import call, chunked
from youtube_etl.batch import Batch, Step
from youtube_etl.pipelines.videos import MERGE_STATS, SQL_DIR, to_stats_row
from youtube_etl.runs import log_api_call, log_event
from youtube_etl.warehouse import query_rows

MARK_UNAVAILABLE =(SQL_DIR/"mark_video_unavailable.sql").read_text(encoding="utf-8")

STEPS=[
    Step("clean.video_stats_history", "${RAW}.staging_video_stats", MERGE_STATS),
    Step("videos_marked_unavailable", "missing_ids", MARK_UNAVAILABLE),
]

SELECT_MISSING ="""
select v.artist_id, v.channel_id, v.video_id
from `${CLEAN}.videos` v
left join `${CLEAN}.video_stats_history` s
on s.video_id=v.video_id and  s.snapshot_date=@snapshot_date
where v.is_available 
and s.video_id is null
and v.channel_id in unnest(@channel_ids)
order by v.channel_id
"""

def fetch_stats(ctx, videos, batch):
    """videos.list cho tối đa 50 video, có thể thuộc nhiều kênh. videos: video_id -> dòng của SELECT_MISSING."""
    params={"part":"statistics", "id":",".join(videos)}
    res = call("videos.list", budget=ctx.budget, task="stats",**params)
    log_api_call(ctx, res, "stats")
    batch.add_response(res, params)
    now = datetime.now(timezone.utc).isoformat()
    items= res.data.get("items",[])
    batch.add("${RAW}.staging_video_stats", [to_stats_row(i, videos[i["id"]], ctx, now) for i in items])

    returned = {it["id"] for it in items}
    missing = [v for v in videos if v not in returned]
    if missing:
        batch.add("missing_ids", missing)
        log_event(ctx, "video_unavailable", task="stats", video_ids=missing)

def run_stats(ctx, channels):
    rows=query_rows(SELECT_MISSING, {"snapshot_date":ctx.snapshot_date, 
                                    "channel_ids":[c["channel_id"] for c in channels]})
    ctx.backlog["stats_missing_at_start"]=len(rows)
    if not rows:
        log_event(ctx,"stats_all_done", task="stats")
        return
    left=Counter(r["channel_id"] for r in rows)     # số video còn thiếu của từng kênh
    batch=Batch(ctx, STEPS)
    try:
        # Lô 50 video lấy xuyên qua các kênh, để không tốn lệnh cho lô lẻ cuối mỗi kênh
        for chunk in chunked(rows, 50):
            fetch_stats(ctx, {r["video_id"]: r for r in chunk}, batch)
            for channel_id, n in Counter(r["channel_id"] for r in chunk).items():
                left[channel_id]-=n
                if not left[channel_id]:
                    batch.add_checkpoint("stats", channel_id, {"last_snapshot_date":ctx.snapshot_date.isoformat()})
            batch.flush_if_full()
    finally:
        batch.flush()   # hết quota hoặc lỗi thì vẫn lưu phần đã trả tiền
