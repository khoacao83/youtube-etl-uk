import re, json
from datetime import datetime, date, timezone
import uuid
from itertools import takewhile
from pathlib import Path

from youtube_etl.api import call, chunked
from youtube_etl.warehouse import commit_batch, load_rows, query_rows, to_api_response_row
from  youtube_etl.runs import log_event

SQL_DIR=Path(__file__).resolve().parents[3]/"sql"
API_RESPONSES_TABLE="${RAW}.api_responses"
MERGE_VIDEOS=(SQL_DIR/"merge_videos.sql").read_text(encoding="utf-8")
MERGE_STATS=(SQL_DIR/"merge_video_stats.sql").read_text(encoding="utf-8")
MERGE_CHECKPOINT=(SQL_DIR/"merge_checkpoint.sql").read_text(encoding="utf-8")


_DUR = re.compile(r"P(?:(\d+)D)?(?:T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?)?$")

def parse_duration(s: str | None) -> int | None:
    """'PT3M45S' → 225, 'P0D' → 0."""
    m = _DUR.match(s or "")
    if not m:
        return None
    d, h, mi, se = (int(x or 0) for x in m.groups())
    return d * 86400 + h * 3600 + mi * 60 + se

def classify_video_type(item: dict) -> str:
    dur = parse_duration(item.get("contentDetails", {}).get("duration"))
    live = item.get("liveStreamingDetails")
    if live:
        start, end = live.get("actualStartTime"), live.get("actualEndTime")
        if start and end and dur:
            aired = (datetime.fromisoformat(end) - datetime.fromisoformat(start)).total_seconds()
            if abs(aired - dur) <= 300:      # premiere = phát đúng 1 lần video (+ đếm ngược)
                return "PREMIERE"
        return "LIVE"
    if dur is not None and 0 < dur <= 180:
        return "SHORT_CANDIDATE"
    return "REGULAR"

def to_video_row(item, ch, now): #API_RESOURCES_TABLE
    sn, cd =  item["snippet"], item["contentDetails"]
    return {"video_id":item["id"], "artist_id":ch["artist_id"], "channel_id":ch["channel_id"],
            "title":sn.get("title"), "published_at":sn.get("publishedAt"),
            "duration_seconds":parse_duration(cd.get("duration")),
            "video_type": classify_video_type(item),
            "live_broadcast_content":sn.get("liveBroadcastContent"),
            "is_available":True, "last_checked_at": now, "removed_at": None,
            "fetched_at":now, "load_timestamp": now}

def to_stats_row(item, ch, ctx, now):
    st=item.get("statistics",{})
    num=lambda k:int(st[k]) if k in st else None
    return {"video_id": item["id"], "artist_id": ch["artist_id"],
            "snapshot_date": ctx.snapshot_date.isoformat(), "snapshot_ts": now,
            "view_count": num("viewCount"), "like_count": num("likeCount"),
            "comment_count": num("commentCount"), "load_timestamp": now}

PARTS = "snippet,contentDetails,statistics,liveStreamingDetails"

def process_batch(ctx, ch, video_ids, raw_rows, checkpoint=None):
    batch_id=uuid.uuid4().hex[:12]
    now=datetime.now(timezone.utc).isoformat()
    items=[]
    if video_ids:
        params={"part": PARTS, "id":",".join(video_ids)}
        res= call("videos.list", budget=ctx.budget, task="videos", **params)
        log_event(ctx, "api_call", task="videos", artist_id=ch["artist_id"],
                  endpoint=res.endpoint, request_id=res.request_id, units=res.units, attempts=res.attempts)
        items=res.data.get("items",[])
        raw_rows.append(to_api_response_row(ctx.run_id, "videos.list", params, res.data, res.units))
        if len(items)<len(video_ids):
            log_event(ctx, "video_missing", task="videos", artist_id=ch["artist_id"], missing=len(video_ids) - len(items))

    load_rows(API_RESPONSES_TABLE, raw_rows); raw_rows.clear()
    load_rows("${RAW}.staging_videos",[to_video_row(i, ch, now) for i in items],
                run_id=ctx.run_id, batch_id=batch_id)
    load_rows("${RAW}.staging_video_stats", [to_stats_row(i, ch, ctx, now) for i in items],
              run_id=ctx.run_id, batch_id=batch_id)
    stmts=[MERGE_VIDEOS, MERGE_STATS] + ([MERGE_CHECKPOINT] if checkpoint else [])
    commit_batch(stmts, {"run_id": ctx.run_id, "batch_id":batch_id,
                        "snapshot_date": ctx.snapshot_date, **(checkpoint or {})})
    ctx.rows_by_table["clean.videos"] +=len(items)

def list_page(ctx, ch, token, raw_rows):
    params={"part":"contentDetails", "playlistId":ch["uploads_playlist_id"], "maxResults":50}
    if token:
        params["pageToken"]=token
    res = call("playlistItems.list", budget=ctx.budget, task="videos", **params)
    log_event(ctx, "api_call", task="videos", artist_id=ch["artist_id"],
              endpoint=res.endpoint, request_id=res.request_id, units=res.units, attempts=res.attempts)
    raw_rows.append(to_api_response_row(ctx.run_id, "playlistItems.list", params, res.data, res.units))
    ids= [it["contentDetails"]["videoId"] for it in res.data.get("items",[])]
    return ids, res.data.get("nextPageToken")

MAX_NEW_PAGE=5
def scan_new(ctx, ch, known):
    if not known:
        return
    fresh, token, raw = [], None, []
    for _ in range(MAX_NEW_PAGE):
        ids, token =list_page(ctx, ch, token, raw)
        new_here = list(takewhile(lambda v : v not in known, ids))
        fresh +=new_here
        if len(new_here)< len(ids) or not token:
            break
    if not fresh:
        load_rows(API_RESPONSES_TABLE, raw)   # không có video mới vẫn lưu response để đối soát
        return
    batches = list(chunked(fresh[::-1], 50))
    for i,b in enumerate(batches):
        last= i ==len(batches)-1
        cp={"task_type":"videos_new", "entity_id":ch["channel_id"],
            "watermark":json.dumps({"newest_video_id":fresh[0]}),
            "page_token":None, "cp_status":"DONE"} if last else None
        process_batch(ctx, ch, b, raw, cp)
        known.update(b)

def scan_backlog(ctx, ch, know, cp):
    if (cp or {}).get("watermark", {}).get("backlog_done"):
        return
    token, raw= (cp or {}).get("page_token"),[]
    for _ in range(ctx.max_backlog_pages):
        ids, next_token = list_page(ctx, ch, token, raw)
        done=next_token is None
        todo = [v for v in ids if v not in know]
        process_batch(ctx, ch, todo, raw,{
            "task_type":"videos_backlog", "entity_id":ch["channel_id"],
            "watermark":json.dumps({"backlog_done":done}), "page_token":next_token,
            "cp_status":"DONE" if done else "IN_PROCESS"})
        know.update(todo)
        if done:
            break
        token = next_token
def read_checkpoint(task_type, entity_id):
    rows = query_rows(
        "SELECT watermark, page_token FROM `${RAW}.pipeline_checkpoints` "
        "WHERE task_type = @t AND entity_id = @e", {"t": task_type, "e": entity_id})
    return rows[0] if rows else None
    
def run_videos(ctx, channels):
    known={ch["channel_id"]:set(r["video_id"] for r in query_rows(
        "select video_id from `${CLEAN}.videos` where channel_id = @ch",
        {"ch":ch["channel_id"]})) for ch in channels}
    for ch in channels:
        scan_new(ctx, ch, known[ch["channel_id"]])
    for ch in channels:
        cp=read_checkpoint("videos_backlog", ch["channel_id"])
        scan_backlog(ctx, ch, known[ch["channel_id"]], cp)