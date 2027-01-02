import json, subprocess
from collections import Counter
from dataclasses import dataclass, field
from datetime import date, datetime, timezone

from youtube_etl.api import BudgetExhausted, QuotaExceeded
from youtube_etl.config import settings
from youtube_etl.quota import QuotaBudget, quota_day, read_used_units
from youtube_etl.pipelines.videos import run_videos
from youtube_etl.runs import log_event, new_run_id
from youtube_etl.warehouse import execute, query_rows
from youtube_etl.pipelines.stats import run_stats
from youtube_etl.pipelines.comments import require_salt, run_comments

@dataclass
class RunContext:
    run_id: str
    snapshot_date: date
    quota_day: date
    budget: QuotaBudget
    max_backlog_pages: int = 5
    rows_by_table: Counter=field(default_factory=Counter)
    errors_by_type: Counter=field(default_factory=Counter)
    backlog: dict= field(default_factory=dict)



INSERT_RUN="""
insert into `${RAW}.pipeline_runs`(
    run_id, env, trigger, started_at, status, quota_day, snapshot_date, units_total, git_commit)
    values (@run_id, @env, @trigger, @started_at, "RUNNING", @quota_day, @snapshot_date, 0, @git_commit)
"""
def git_commit()-> str:
    try:
        return subprocess.run(["git","rev-parse","HEAD"], capture_output=True, text=True, check=True).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return "Unknown"

def start_run(trigger: str, max_units: int | None=None)-> RunContext:
    now=datetime.now(timezone.utc)  #phòng trường hợp chạy vào 23h59 và nếu now() đc gọi lại lần nữa thì rơi vào khả năng tính cho ngày hôm sau.
    qday=quota_day(now)
    used, search_used = read_used_units(qday)
    ctx=RunContext(run_id=new_run_id(), snapshot_date=now.date(), quota_day=qday, budget=QuotaBudget.from_settings(used, search_used))
    if max_units is not None:
        ctx.budget.run_cap = min(ctx.budget.run_cap, max_units)
    execute(INSERT_RUN, {"run_id":ctx.run_id, "env":settings.ENV,"trigger": trigger,"started_at":now, 
                        "quota_day":qday, "snapshot_date": ctx.snapshot_date, "git_commit": git_commit()})
    log_event(ctx, "run_started", quota_day=qday, run_cap=ctx.budget.run_cap)
    return ctx

FINISH_RUN="""
update `${RAW}.pipeline_runs`
set ended_at = CURRENT_TIMESTAMP(),
    status = @status,
    units_total= @unit_total,
    units_by_endpoint=PARSE_JSON(@unit_by_endpoint),
    rows_by_table = PARSE_JSON(@rows_by_table),
    errors_by_type = PARSE_JSON(@errors_by_type),
    backlog=PARSE_JSON(@backlog)
where run_id=@run_id
"""

def finish_run(ctx, status:str)-> None:
    execute(FINISH_RUN, {
        "run_id":ctx.run_id, "status": status,
        "unit_total":ctx.budget.spent_total,
        "unit_by_endpoint":json.dumps(ctx.budget.spent_by_endpoint),
        "rows_by_table": json.dumps(ctx.rows_by_table),
        "errors_by_type": json.dumps(ctx.errors_by_type),
        "backlog": json.dumps(ctx.backlog),
    })
    log_event(
        ctx,
        "run_finished",
        status=status,
        units=ctx.budget.spent_total,
        units_by_endpoint=dict(ctx.budget.spent_by_endpoint),
        rows_by_table=dict(ctx.rows_by_table),
        errors_by_type=dict(ctx.errors_by_type),
        backlog=ctx.backlog,
    )

SELECT_ARTISTS = """
WITH top AS(
    select artist_id, rank from `${CLEAN}.artists`
    where chart_week_start = (select max(chart_week_start) from `${CLEAN}.artists`)
    order by rank limit @limit
)
select c.artist_id, c.channel_id, c.uploads_playlist_id
from top join `${CLEAN}.artist_channels` c using (artist_id)
where c.status = "VERIFIED" AND c.uploads_playlist_id is not null
order by top.rank
"""

SELECT_ARTISTS_BY_ID="""
select c.artist_id, c.channel_id, c.uploads_playlist_id
from  `${CLEAN}.artist_channels` c
where c.artist_id in unnest(@artist_id)
    and c.status = "VERIFIED"
    and c.uploads_playlist_id is not null
order by c.artist_id
"""
def select_artists(max_artists: int | None, artist_ids: list[str] | None=None)-> list[dict]:
    """Kênh VERIFIED của các nghệ sĩ cần chạy. Không tìm ra kênh nào là lỗi, để run không báo SUCCESS với 0 unit."""
    if artist_ids is not None:
        rows = query_rows(SELECT_ARTISTS_BY_ID, {"artist_id": artist_ids})
        missing = sorted(set(artist_ids) - {r["artist_id"] for r in rows})
        if missing or not rows:
            raise ValueError(f"artist_id gõ sai hoặc chưa có kênh VERIFIED: {missing}")
        return rows
    if max_artists ==0:
        return []
    rows = query_rows(SELECT_ARTISTS, {"limit":max_artists or 1000})
    if not rows:
        raise ValueError("Không có kênh VERIFIED nào. Đã chạy load-catalogue và load-channels chưa?")
    return rows

TASKS ={"videos": run_videos, "stats": run_stats, "comments": run_comments}

def run(tasks: list[str],max_artists: int | None = None,trigger: str = "manual",
        max_backlog_pages: int = 5,artist_ids: list[str] | None = None, max_units:int | None=None) -> str:
    ctx = start_run(trigger, max_units)
    ctx.max_backlog_pages = max_backlog_pages
    status = "FAILED"
    try:
        if "comments" in tasks:
            require_salt()  # sai cấu hình thì dừng ngay, trước khi stats và videos tốn quota
        artists = select_artists(max_artists, artist_ids)
        ORDER = ["stats", "videos", "comments"]
        for t in sorted(tasks, key=ORDER.index):
            log_event(ctx, "task_started", task=t, artist=len(artists))
            TASKS[t](ctx, artists)
        status = "SUCCESS"
    except (BudgetExhausted, QuotaExceeded) as e:
        status= "DEFERRED"
        ctx.errors_by_type[type(e).__name__]+=1
        log_event(ctx,"deferred", reason=str(e))
    except Exception as e:
        ctx.errors_by_type[type(e).__name__]+=1
        log_event(ctx,"failed", error=repr(e))
        raise
    finally:
        finish_run(ctx, status)
    return status