import hashlib, json, uuid
from datetime import datetime, timezone

from youtube_etl.api import BudgetExhausted, CommentsDisabled, NotFound, call, QuotaExceeded
from youtube_etl.config import settings
from youtube_etl.pipelines.videos import API_RESPONSES_TABLE, MERGE_CHECKPOINT, SQL_DIR
from youtube_etl.runs import log_event
from youtube_etl.warehouse import commit_batch, load_rows, query_rows, to_api_response_row

MERGE_COMMENT=(SQL_DIR/"merge_comments.sql").read_text(encoding="utf-8")
MERGE_STATUS=(SQL_DIR/"merge_video_comment_status.sql").read_text(encoding="utf-8")

MAX_THREAD_PAGES=20
MAX_REPLY_PAGES=2
SAMLE_MODE_A="TIER_A_RECENT"

SELECT_TIER_A_VIDEOS="""
with latest_stats as(
    select video_id, comment_count
    from `${CLEAN}.video_stats_history`
    qualify row_number() over (partition by video_id order by snapshot_date DESC)=1
)
select v.video_id, v.artist_id, v.channel_id, cp.watermark, cp.page_token, s.comment_count as comment_count_at_fetch
from `${CLEAN}.videos` v
left join `${RAW}.pipeline_checkpoints` cp
    on cp.task_type = "comments_a" and cp.entity_id = v.video_id
left join `${CLEAN}.video_comment_status` st 
    on st.video_id = v.video_id
left join latest_stats s
    on s.video_id = v.video_id
where v.is_available = TRUE
    and v.published_at >= timestamp_sub(current_timestamp(), interval 30 day)
    and v.channel_id in unnest(@channel_ids)
    and coalesce(st.comment_fetch_status, "") != "DISABLED"
order by v.published_at desc
"""

def hash_author(author_channel_id:str|None)-> str |None:
    if not author_channel_id:
        return None
    salt=settings.AUTHOR_HASH_SALT.get_secret_value()
    return hashlib.sha256(f"{salt}{author_channel_id}".encode("utf-8")).hexdigest()

def parse_watermark(raw_wm)-> dict:
    if isinstance(raw_wm, dict):
        return raw_wm
    if isinstance(raw_wm, str) and raw_wm.strip():
        return json.loads(raw_wm)
    return {}

def to_comment_row(commnent_obj: dict, video:dict, now:str ,*, parent_comment_id: str|None, is_reply: bool) -> dict:
    sn=commnent_obj["snippet"]
    author_id = (sn.get("authorChannelId") or {}).get("value")
    return {
        "comment_id": commnent_obj["id"],
        "video_id":video["video_id"],
        "artist_id":video["artist_id"],
        "parent_comment_id": parent_comment_id,
        "is_reply":is_reply,
        "text_original": sn.get("textOriginal"),
        "author_hash": hash_author(author_id),
        "like_count":sn.get("likeCount"),
        "published_at": sn["publishedAt"],
        "updated_at": sn.get("updatedAt"),
        "sample_mode": SAMLE_MODE_A,
        "fetched_at": now,
        "load_timestamp":now,
    }

def to_status_row(video:dict, status: str, threads_fetched:int, replies_fetched:int, now:int)-> dict:
    return {
        "video_id": video["video_id"],
        "comment_fetch_status": status,
        "threads_fetched": threads_fetched,
        "replies_fetched": replies_fetched,
        "comment_count_at_fetch": video.get("comment_count_at_fetch"),
        "last_fetched_at":now,
        "load_timestamp":now,
    }

def fetch_replies(ctx, thread:dict, video:dict, now:str, raw_rows: list)->dict[str, dict]:
    parent_id=thread["snippet"]["topLevelComment"]["id"]
    total_replies=thread["snippet"].get("totalReplyCount",0)
    inline=(thread.get("replies") or {}).get("comments",[]) 

    replies_by_id: dict[str, dict]={}
    for r in inline:
        replies_by_id[r["id"]]= to_comment_row(r, video,now, parent_comment_id=parent_id, is_reply=True)
    if total_replies > len(inline):
        token =None
        for _ in range (MAX_REPLY_PAGES):
            params ={
                "part":"snippet",
                "parentId":parent_id,
                "maxResults":100,
                "textFormat":"plainText",
            }
            if token:
                params["pageToken"]=token
            res=call("comments.list", budget=ctx.budget, task="comments_a", **params)
            log_event(ctx, "api_call", task="comments_a", artist_id=video["artist_id"], video_id=video["video_id"],
                      endpoint=res.endpoint, request_id=res.request_id, units=res.units, attempts=res.attempts)
            raw_rows.append(to_api_response_row(ctx.run_id, "comments.list", params, res.data, res.units))
            for r in res.data.get("items",[]):
                replies_by_id[r["id"]]=to_comment_row(r, video, now, parent_comment_id=parent_id, is_reply=True)
            token = res.data.get("nextPageToken")
            if not token:
                break
    return replies_by_id 

def commit_video_batch(
    ctx, video: dict,
    comments_by_id: dict[str, dict],
    raw_rows: list, *,
    fetch_status: str,
    threads_fetched: int,
    replies_fetched: int,
    watermark_dict: dict,
    page_token:str| None,
    cp_status: str ) -> None:

    batch_id=uuid.uuid4().hex[:12]
    now=datetime.now(timezone.utc).isoformat()
    load_rows(API_RESPONSES_TABLE, raw_rows)
    raw_rows.clear()
    
    comment_rows=list(comments_by_id.values())
    if comment_rows:
        load_rows(
            "${RAW}.staging_comments",
            comment_rows,
            run_id=ctx.run_id,
            batch_id=batch_id,
        )
    status_row=to_status_row(video, fetch_status, threads_fetched, replies_fetched,now)
    load_rows(
        "${RAW}.staging_video_comment_status",
        [status_row], run_id=ctx.run_id, batch_id=batch_id,
    )
    stmts=([MERGE_COMMENT] if comment_rows else []) + [MERGE_STATUS, MERGE_CHECKPOINT]
    commit_batch(
        stmts,{
            "run_id": ctx.run_id,
            "batch_id":batch_id,
            "task_type": "comments_a",
            "entity_id":video["video_id"],
            "watermark": json.dumps(watermark_dict),
            "page_token":page_token,
            "cp_status": cp_status,
        }
    )
    ctx.rows_by_table["clean.comments"]+=len(comment_rows)

"""logic ở đây là quét trả về mới nhất -> cũ dần về sau:
-   khi quét bình thường thì page_token =None, và dừng khi gặp thread thỏa đk: (publishedAt<old_wm)
-   Khi  quét chạm ngưỡng 20 pages -> lưu vào page_token và break để tiếp tục ở lần sau quét từ page 21+
-   :Lần sau chạy lại bằng page_token so sánh với prev_watermark chứ khoogn phải max_ts -> xóa prev_watermark và page_token=None
"""
def fetch_video_comments(ctx, video: dict)-> None:
    vid = video["video_id"]
    wm = parse_watermark(video.get("watermark"))
    old_page_token=video.get("page_token")

    stop_before = wm.get("prev_watermark") if old_page_token else wm.get("published_at")
    max_ts=wm.get("published_at")

    comment_by_id: dict[str, dict]={}
    raw_rows: list[dict]=[]
    threads_fetched=0
    replies_fetched=0
    token=old_page_token
    hit_watermark=False
    now=datetime.now(timezone.utc).isoformat()

    try:
        for page_idx in range(MAX_THREAD_PAGES):
            params = {
                "part": "snippet,replies",
                "videoId": vid,
                "order":"time",
                "maxResults":100,
                "textFormat":"plainText",
            }
            if token:
                params["pageToken"]=token
            res = call("commentThreads.list", budget=ctx.budget, task="comments_a", **params)
            log_event(ctx, "api_call", task="comments_a", artist_id=video["artist_id"], video_id=vid,
                      endpoint=res.endpoint, request_id=res.request_id, units=res.units, attempts=res.attempts)
            raw_rows.append(
                to_api_response_row(ctx.run_id, "commentThreads.list", params, res.data, res.units)

            )
            items=res.data.get("items",[])

            if page_idx==0 and not old_page_token and not items:
                commit_video_batch(
                    ctx, video, {}, raw_rows,
                    fetch_status="NO_COMMENTS", threads_fetched=0, replies_fetched=0,
                    watermark_dict=wm, page_token=None, cp_status="DONE",
                )
                return
            for thread in items:
                top = thread["snippet"]["topLevelComment"]
                pub = top["snippet"]["publishedAt"]
                if stop_before and pub<= stop_before:
                    hit_watermark=True
                    break
                if max_ts is None or pub>max_ts:
                    max_ts=pub
                comment_by_id[top["id"]] = to_comment_row(
                    top, video, now, parent_comment_id=None, is_reply=False
                )
                threads_fetched+=1

                replies = fetch_replies(ctx, thread, video, now, raw_rows)
                comment_by_id.update(replies)
                replies_fetched+=len(replies)

            next_token = res.data.get("nextPageToken")
            if hit_watermark or not next_token:
                commit_video_batch(
                    ctx, video, comment_by_id, raw_rows,
                    fetch_status="OK", threads_fetched=threads_fetched,
                    replies_fetched=replies_fetched,
                    watermark_dict={"published_at":max_ts} if max_ts else wm,
                    page_token=None, cp_status="DONE",
                )
                return
            token = next_token
        capped_wm ={"published_at": max_ts, "prev_watermark": stop_before}
        commit_video_batch(
            ctx, video, comment_by_id, raw_rows,
            fetch_status="PARTIAL_CAPPED", threads_fetched= threads_fetched,
            replies_fetched=replies_fetched,
            watermark_dict=capped_wm, page_token=token, cp_status="PARTIAL_CAPPED",
        )
    except CommentsDisabled:
        log_event(ctx, "comments_disabled", task="comments_a", artist_id=video["artist_id"], video_id=vid)
        commit_video_batch(
            ctx, video, {}, raw_rows,
            fetch_status="DISABLED", threads_fetched=0, replies_fetched=0,
            watermark_dict=wm, page_token=None, cp_status="DONE",
        )
    except NotFound:
        log_event(ctx, "comment_video_not_found", task="comments_a", artist_id=video["artist_id"], video_id=vid)
        commit_video_batch(
            ctx, video, {}, raw_rows,
            fetch_status="NOT_FOUND", threads_fetched=0, replies_fetched=0,
            watermark_dict=wm, page_token=None, cp_status="DONE",
        )
    except (BudgetExhausted,QuotaExceeded):
        # hiển thị defered_wquota và giữ nguyên checkpoint/watermark cũ(wm, old_page_token), rồi raise để runner dừng deferred
        commit_video_batch(
            ctx, video, {}, raw_rows,
            fetch_status="DEFERRED_QUOTA", threads_fetched=0, replies_fetched=0,
            watermark_dict=wm, page_token= old_page_token, cp_status="DEFERRED_QUOTA",
        )
        raise
    except Exception as e:
        ctx.errors_by_type[type(e).__name__]+=1
        log_event(ctx, "comments_error", task="comments_a", artist_id=video["artist_id"], video_id=vid, error = repr(e))
        commit_video_batch(
            ctx, video, {}, raw_rows,
            fetch_status="ERROR", threads_fetched=0, replies_fetched=0,
            watermark_dict=wm, page_token=old_page_token, cp_status="ERROR",
        )


def run_comments(ctx, channels: list[dict]) -> None:
    if not channels:
        return
    videos = query_rows(
        SELECT_TIER_A_VIDEOS,
        {"channel_ids": [c["channel_id"] for c in channels]},
    )
    ctx.backlog["comments_a_videos"] = len(videos)
    if not videos:
        log_event(ctx, "comments_a_no_videos", task="comments_a")
        return

    for v in videos:
        fetch_video_comments(ctx, v)