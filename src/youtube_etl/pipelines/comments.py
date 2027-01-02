import hashlib
from dataclasses import dataclass, field
from datetime import datetime, timezone

from youtube_etl.api import BudgetExhausted, CommentsDisabled, InvalidPageToken, NotFound, QuotaExceeded, call
from youtube_etl.batch import Batch, Step
from youtube_etl.checkpoint import SQL_DIR, parse_watermark
from youtube_etl.config import settings
from youtube_etl.runs import ErrorGuard, log_api_call, log_event
from youtube_etl.warehouse import query_rows

MERGE_COMMENT=(SQL_DIR/"merge_comments.sql").read_text(encoding="utf-8")
MERGE_STATUS=(SQL_DIR/"merge_video_comment_status.sql").read_text(encoding="utf-8")

STEPS=[
    Step("clean.comments", "${RAW}.staging_comments", MERGE_COMMENT),
    Step("clean.video_comment_status", "${RAW}.staging_video_comment_status", MERGE_STATUS),
]

MAX_THREAD_PAGES=20     # mỗi video, mỗi run
MAX_REPLY_PAGES=2       # mỗi thread
MAX_REPLY_CALLS=10      # lệnh comments.list mỗi video, mỗi run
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

MIN_SALT_LENGTH=32

def require_salt()-> None:
    """Salt rỗng, ngắn hoặc là giá trị mẫu trong repo thì ai cũng dò ngược được author_hash: từ chối chạy."""
    if len(settings.AUTHOR_HASH_SALT.get_secret_value().strip()) < MIN_SALT_LENGTH:
        raise RuntimeError(
            f"AUTHOR_HASH_SALT phải là chuỗi bí mật dài ít nhất {MIN_SALT_LENGTH} ký tự. Tạo bằng: "
            'python -c "import secrets; print(secrets.token_hex(32))"'
        )

def hash_author(author_channel_id:str|None)-> str |None:
    if not author_channel_id:
        return None
    salt=settings.AUTHOR_HASH_SALT.get_secret_value()
    return hashlib.sha256(f"{salt}{author_channel_id}".encode("utf-8")).hexdigest()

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

@dataclass
class Scan:
    """Phần đã đọc được của một video. Lúc nào cũng ghi được, kể cả khi bị ngắt giữa chừng."""
    watermark: dict
    page_token: str | None
    comments: dict[str, dict]=field(default_factory=dict)
    status: str="OK"
    cp_status: str="DONE"

def to_status_row(video:dict, scan: Scan, now:str)-> dict:
    replies=sum(c["is_reply"] for c in scan.comments.values())
    return {
        "video_id": video["video_id"],
        "comment_fetch_status": scan.status,
        "threads_fetched": len(scan.comments)-replies,
        "replies_fetched": replies,
        "comment_count_at_fetch": video.get("comment_count_at_fetch"),
        "last_fetched_at":now,
        "load_timestamp":now,
    }

def get_page(ctx, video:dict, batch: Batch, endpoint:str, params:dict)-> dict:
    res=call(endpoint, budget=ctx.budget, task="comments_a", **params)
    log_api_call(ctx, res, "comments_a", video["artist_id"], video_id=video["video_id"])
    batch.add_response(res, params)
    return res.data

"""logic ở đây là quét trả về mới nhất -> cũ dần về sau:
-   watermark["published_at"] là mốc đã lấy đủ: mọi comment cũ hơn hoặc bằng mốc này đều đã có. Chỉ đẩy mốc lên khi
    đã đọc chạm mốc cũ hoặc hết trang.
-   Dừng giữa chừng (đủ 20 trang, hết quota, lỗi) thì giữ mốc cũ, lưu page_token của trang chưa đọc và ghi comment mới
    nhất đã thấy vào "pending_newest". Run sau đọc tiếp từ page_token, xong thì pending_newest thành published_at.
"""
def fetch_threads(ctx, video:dict, scan: Scan, batch: Batch)-> list[tuple[int, str]]:
    """Đọc thread vào scan. Trả (số reply còn thiếu, parent_id) của các thread chưa đủ reply."""
    floor=scan.watermark.get("published_at")
    newest=scan.watermark.get("pending_newest") or floor
    resuming=scan.page_token is not None
    lacking: list[tuple[int, str]]=[]
    pages=0
    while pages < MAX_THREAD_PAGES:
        params = {
            "part": "snippet,replies",
            "videoId": video["video_id"],
            "order":"time",
            "maxResults":100,
            "textFormat":"plainText",
        }
        if scan.page_token:
            params["pageToken"]=scan.page_token
        try:
            data=get_page(ctx, video, batch, "commentThreads.list", params)
        except InvalidPageToken:
            if not resuming:
                raise
            # Token lưu từ run trước đã hỏng: quét lại từ đầu, vẫn dừng ở mốc published_at cũ
            log_event(ctx, "page_token_expired", task="comments_a", artist_id=video["artist_id"], video_id=video["video_id"])
            scan.page_token, resuming = None, False
            continue
        resuming=False
        pages+=1

        now=datetime.now(timezone.utc).isoformat()
        items=data.get("items",[])
        for thread in items:
            top = thread["snippet"]["topLevelComment"]
            pub = top["snippet"]["publishedAt"]
            if floor and pub<=floor:
                continue
            newest=max(newest or pub, pub)
            scan.comments[top["id"]]=to_comment_row(top, video, now, parent_comment_id=None, is_reply=False)
            inline=(thread.get("replies") or {}).get("comments",[])
            for r in inline:
                scan.comments[r["id"]]=to_comment_row(r, video, now, parent_comment_id=top["id"], is_reply=True)
            lack=thread["snippet"].get("totalReplyCount",0)-len(inline)
            if lack>0:
                lacking.append((lack, top["id"]))

        next_token=data.get("nextPageToken")
        reached_floor=bool(floor and items) and items[-1]["snippet"]["topLevelComment"]["snippet"]["publishedAt"]<=floor
        if reached_floor or not next_token:
            if not items and not scan.page_token:
                scan.status="NO_COMMENTS"
            scan.watermark={"published_at":newest} if newest else {}
            scan.page_token=None
            return lacking
        scan.watermark={k:v for k,v in (("published_at",floor),("pending_newest",newest)) if v}
        scan.page_token=next_token
    scan.status=scan.cp_status="PARTIAL_CAPPED"
    return lacking

def fetch_replies(ctx, video:dict, scan: Scan, lacking: list[tuple[int, str]], batch: Batch)-> None:
    """Lấy thêm reply cho thread thiếu nhiều nhất trước, tối đa MAX_REPLY_CALLS lệnh cho cả video."""
    calls=0
    for _, parent_id in sorted(lacking, reverse=True):
        token=None
        for _ in range(MAX_REPLY_PAGES):
            if calls==MAX_REPLY_CALLS:
                log_event(ctx, "replies_capped", task="comments_a", artist_id=video["artist_id"],
                          video_id=video["video_id"], threads_lacking=len(lacking))
                return
            params ={
                "part":"snippet",
                "parentId":parent_id,
                "maxResults":100,
                "textFormat":"plainText",
            }
            if token:
                params["pageToken"]=token
            calls+=1
            try:
                data=get_page(ctx, video, batch, "comments.list", params)
            except NotFound:    # comment cha vừa bị xóa: bỏ qua thread này, giữ phần còn lại của video
                break
            now=datetime.now(timezone.utc).isoformat()
            for r in data.get("items",[]):
                scan.comments[r["id"]]=to_comment_row(r, video, now, parent_comment_id=parent_id, is_reply=True)
            token=data.get("nextPageToken")
            if not token:
                break

def fetch_video_comments(ctx, video: dict, batch: Batch)-> None:
    """Đọc comment của một video vào batch. Bị ngắt giữa chừng thì vẫn đưa phần đã đọc vào batch rồi mới raise."""
    watermark=parse_watermark(video.get("watermark"))
    scan=Scan(watermark, video.get("page_token"))
    try:
        lacking=fetch_threads(ctx, video, scan, batch)
        fetch_replies(ctx, video, scan, lacking, batch)
    except (CommentsDisabled, NotFound) as e:
        # Comment không còn công khai: không lưu phần vừa đọc
        scan=Scan(watermark, None, status="DISABLED" if isinstance(e, CommentsDisabled) else "NOT_FOUND")
        log_event(ctx, "comments_unavailable", task="comments_a", artist_id=video["artist_id"],
                  video_id=video["video_id"], status=scan.status)
    except (BudgetExhausted, QuotaExceeded):
        scan.status=scan.cp_status="DEFERRED_QUOTA"
        raise
    except Exception:
        scan.status=scan.cp_status="ERROR"
        raise
    finally:
        now=datetime.now(timezone.utc).isoformat()
        batch.add("${RAW}.staging_comments", list(scan.comments.values()))
        batch.add("${RAW}.staging_video_comment_status", [to_status_row(video, scan, now)])
        batch.add_checkpoint("comments_a", video["video_id"], scan.watermark, scan.page_token, scan.cp_status)

def run_comments(ctx, channels: list[dict]) -> None:
    if not channels:
        return
    require_salt()
    videos = query_rows(
        SELECT_TIER_A_VIDEOS,
        {"channel_ids": [c["channel_id"] for c in channels]},
    )
    ctx.backlog["comments_a_videos"] = len(videos)
    if not videos:
        log_event(ctx, "comments_a_no_videos", task="comments_a")
        return

    batch, guard = Batch(ctx, STEPS), ErrorGuard(ctx, "comments_a")
    try:
        for v in videos:
            with guard.item(artist_id=v["artist_id"], video_id=v["video_id"]):
                fetch_video_comments(ctx, v, batch)
            batch.flush_if_full()
        guard.finish()
    finally:
        batch.flush()   # hết quota hoặc lỗi thì vẫn lưu phần đã trả tiền
