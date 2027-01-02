import re
from datetime import datetime, timezone

from youtube_etl import checkpoint
from youtube_etl.api import InvalidPageToken, call, chunked
from youtube_etl.batch import Batch, Step
from youtube_etl.checkpoint import SQL_DIR
from youtube_etl.runs import ErrorGuard, log_api_call, log_event
from youtube_etl.warehouse import query_rows

MERGE_VIDEOS=(SQL_DIR/"merge_videos.sql").read_text(encoding="utf-8")
MERGE_STATS=(SQL_DIR/"merge_video_stats.sql").read_text(encoding="utf-8")

STEPS=[
    Step("clean.videos", "${RAW}.staging_videos", MERGE_VIDEOS),
    Step("clean.video_stats_history", "${RAW}.staging_video_stats", MERGE_STATS),
]

# Chỉ tính video của kênh còn VERIFIED: video của kênh đã bị thay thì kênh mới được thu lại và nhận làm chủ
SELECT_KNOWN="""
select v.video_id, v.channel_id
from `${CLEAN}.videos` v
join `${CLEAN}.artist_channels` c using (artist_id, channel_id)
where c.status = "VERIFIED"
"""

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

def fetch_videos(ctx, ch, video_ids, batch):
    """videos.list cho tối đa 50 ID, đưa metadata và stats vào batch."""
    params={"part": PARTS, "id":",".join(video_ids)}
    res= call("videos.list", budget=ctx.budget, task="videos", **params)
    log_api_call(ctx, res, "videos", ch["artist_id"])
    batch.add_response(res, params)
    now=datetime.now(timezone.utc).isoformat()
    items=res.data.get("items",[])
    batch.add("${RAW}.staging_videos", [to_video_row(i, ch, now) for i in items])
    batch.add("${RAW}.staging_video_stats", [to_stats_row(i, ch, ctx, now) for i in items])
    if len(items)<len(video_ids):
        log_event(ctx, "video_missing", task="videos", artist_id=ch["artist_id"], missing=len(video_ids) - len(items))

def list_page(ctx, ch, token, batch):
    params={"part":"contentDetails", "playlistId":ch["uploads_playlist_id"], "maxResults":50}
    if token:
        params["pageToken"]=token
    res = call("playlistItems.list", budget=ctx.budget, task="videos", **params)
    log_api_call(ctx, res, "videos", ch["artist_id"])
    batch.add_response(res, params)
    ids= [it["contentDetails"]["videoId"] for it in res.data.get("items",[])]
    return ids, res.data.get("nextPageToken")

MAX_NEW_PAGE=5
def scan_new(ctx, ch, known, batch):
    """Thu video mới ở đầu playlist. known: video_id -> channel_id của mọi video đã lưu.

    Trả checkpoint backlog mới nếu đọc hết MAX_NEW_PAGE trang mà vẫn chưa tới vùng đã lưu, ngược lại trả None.
    """
    fresh, token, gap = [], None, None
    for _ in range(MAX_NEW_PAGE):
        page_token=token
        ids, token =list_page(ctx, ch, token, batch)
        # Playlist không luôn đúng thứ tự thời gian (kênh OAC có video mới nằm dưới video cũ hơn),
        # nên lấy mọi video chưa biết trong trang thay vì dừng ở video đã biết đầu tiên.
        new_here = [v for v in ids if v not in known]
        fresh +=new_here
        if not token or not new_here or known.get(ids[-1]) == ch["channel_id"]:
            break
    else:
        # Còn video mới bên dưới. Mở lại backlog từ trang vừa đọc, nếu không run sau sẽ dừng ở
        # phần vừa lưu và bỏ sót đoạn này vĩnh viễn.
        gap={"watermark":{"backlog_done":False}, "page_token":page_token, "status":"IN_PROCESS"}
        batch.add_checkpoint("videos_backlog", ch["channel_id"], **gap)
        log_event(ctx, "videos_gap", task="videos", artist_id=ch["artist_id"], channel_id=ch["channel_id"])

    fresh=list(dict.fromkeys(fresh))    # kênh đăng thêm trong lúc quét làm trang bị trôi, ID có thể lặp
    # Lưu từ cũ đến mới: bị ngắt giữa chừng thì phần còn lại vẫn nằm phía trên vùng đã lưu
    for ids in chunked(fresh[::-1], 50):
        fetch_videos(ctx, ch, ids, batch)
        known.update(dict.fromkeys(ids, ch["channel_id"]))
    if fresh:
        batch.add_checkpoint("videos_new", ch["channel_id"], {"newest_video_id":fresh[0]})
    return gap

MAX_PLAYLIST_PAGES=400  # uploads playlist tối đa 20.000 video
def scan_backlog(ctx, ch, known, cp, batch):
    """Đọc tiếp playlist từ page_token trong checkpoint, tối đa max_backlog_pages trang có video mới.

    page_token là của trang đọc cuối cùng, không phải trang kế tiếp. Token của playlist chỉ là số thứ tự, nên khi có
    video bị gỡ giữa hai run thì các video bên dưới trôi lên trang đã đọc. Đọc lại trang đó tốn 1 unit và không bỏ sót.
    """
    if is_backlog_done(cp):
        return
    token, resuming, pages = (cp or {}).get("page_token"), True, 0
    for _ in range(MAX_PLAYLIST_PAGES):
        if pages >= ctx.max_backlog_pages:
            return
        try:
            ids, next_token = list_page(ctx, ch, token, batch)
        except InvalidPageToken:
            if not resuming:
                raise
            log_event(ctx, "page_token_expired", task="videos", artist_id=ch["artist_id"], channel_id=ch["channel_id"])
            token, resuming = None, False
            continue
        resuming=False
        todo = [v for v in dict.fromkeys(ids) if v not in known]
        if todo:
            fetch_videos(ctx, ch, todo, batch)
            known.update(dict.fromkeys(todo, ch["channel_id"]))
            pages+=1    # trang toàn video đã lưu không tính vào trần, để quét lại từ đầu vẫn tiến được
        done=next_token is None
        batch.add_checkpoint("videos_backlog", ch["channel_id"], {"backlog_done":done}, None if done else token,
                             "DONE" if done else "IN_PROCESS")
        batch.flush_if_full()   # ghi dần: --max-backlog-pages lớn thì một kênh có thể tới hàng trăm lệnh
        if done:
            return
        token = next_token

def is_backlog_done(cp):
    return bool((cp or {}).get("watermark", {}).get("backlog_done"))

def run_videos(ctx, channels):
    known={r["video_id"]: r["channel_id"] for r in query_rows(SELECT_KNOWN)}
    backlog=checkpoint.get_many("videos_backlog", [ch["channel_id"] for ch in channels])
    batch, guard = Batch(ctx, STEPS), ErrorGuard(ctx, "videos")
    try:
        alive=[]
        for ch in channels:
            cid=ch["channel_id"]
            if cid not in backlog:      # kênh chưa quét lần nào: backlog bắt đầu từ đầu playlist nên bao cả video mới
                alive.append(ch)
                continue
            with guard.item(artist_id=ch["artist_id"], channel_id=cid):
                backlog[cid]=scan_new(ctx, ch, known, batch) or backlog[cid]
                alive.append(ch)
            batch.flush_if_full()
        for ch in alive:
            cp=backlog.get(ch["channel_id"])
            if is_backlog_done(cp):
                continue
            with guard.item(artist_id=ch["artist_id"], channel_id=ch["channel_id"]):
                scan_backlog(ctx, ch, known, cp, batch)
        guard.finish()
    finally:
        batch.flush()   # hết quota hoặc lỗi thì vẫn lưu phần đã trả tiền
