import json, uuid
from collections import defaultdict
from datetime import datetime, timezone

from youtube_etl.api import call, chunked
from youtube_etl.runs import log_event
from youtube_etl.warehouse import commit_batch, load_rows, query_rows, to_api_response_row
from youtube_etl.pipelines.videos import (
    API_RESPONSES_TABLE, MERGE_CHECKPOINT, MERGE_STATS, SQL_DIR, to_stats_row)

MARK_UNAVAILABLE =(SQL_DIR/"mark_video_unavailable.sql").read_text(encoding="utf-8")

SELECT_MISSING ="""
select v.channel_id, v.video_id
from `${CLEAN}.videos` v
left join `${CLEAN}.video_stats_history` s
on s.video_id=v.video_id and  s.snapshot_date=@snapshot_date
where v.is_available 
and s.video_id is null
and v.channel_id in unnest(@channel_ids)
"""

def stats_batch(ctx, ch, video_ids, checkpoint=None):
    batch_id = uuid.uuid4().hex[:12]
    now = datetime.now(timezone.utc).isoformat()
    params={"part":"statistics", "id":",".join(video_ids)}
    res = call("videos.list", budget=ctx.budget, task="stats",**params)
    log_event(ctx, "api_call", task="stats", artist_id=ch["artist_id"],
              endpoint=res.endpoint, request_id=res.request_id, units=res.units, attempts=res.attempts)
    items= res.data.get("items",[])

    returned = {it["id"] for it in items}
    missing = [v for v in video_ids if v not in returned]

    load_rows(API_RESPONSES_TABLE,
                [to_api_response_row(ctx.run_id,"videos.list", params, res.data, res.units)])
    load_rows("${RAW}.staging_video_stats",[to_stats_row(i,ch, ctx, now) for i in items],
                run_id=ctx.run_id, batch_id=batch_id)
    
    stmts=[MERGE_STATS, MARK_UNAVAILABLE]+([MERGE_CHECKPOINT] if checkpoint else [])
    commit_batch(stmts,{"run_id": ctx.run_id, "batch_id": batch_id, "snapshot_date": ctx.snapshot_date, 
                        "missing_ids":missing, **(checkpoint or {})})
    ctx.rows_by_table["clean.video_stats_history"]+=len(items)
    if missing:
        ctx.rows_by_table["videos_marked_unavailable"]+=len(missing)
        log_event(ctx, "video_unavailable", task="stats", artist_id=ch["artist_id"], video_ids=missing)

def run_stats(ctx, channels):
    rows=query_rows(SELECT_MISSING, {"snapshot_date":ctx.snapshot_date, 
                                    "channel_ids":[c["channel_id"] for c in channels]})
    ctx.backlog["stats_missing_at_start"]=len(rows)
    if not rows:
        log_event(ctx,"stats_all_done", task="stats")
        return
    by_channel=defaultdict(list)
    for r in rows:
        by_channel[r["channel_id"]].append(r["video_id"])
    info={c["channel_id"]: c for c in channels}

    for channel_id, ids in by_channel.items():
        batches=list(chunked(ids,50))
        for i,b in enumerate(batches):
            cp={"task_type":"stats", "entity_id": channel_id,
            "watermark":json.dumps({"last_snapshot_date":ctx.snapshot_date.isoformat()}),
            "page_token":None, "cp_status":"DONE"} if i ==len(batches)-1 else None
            stats_batch(ctx, info[channel_id], b, cp)
        