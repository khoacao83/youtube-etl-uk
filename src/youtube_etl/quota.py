from collections import defaultdict
from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo

from youtube_etl.api import UNIT_COST, BudgetExhausted

PACIFIC = ZoneInfo("America/Los_Angeles")

def quota_day(now_utc: datetime | None = None)-> date:
    now_utc= now_utc or datetime.now(timezone.utc)
    if now_utc.tzinfo is None:
        raise ValueError("now_utc must have tzinfo")
    return now_utc.astimezone(PACIFIC).date()

class QuotaBudget:
    def __init__(self,*, daily_limit:int, used_today:int, search_used_today:int =0,
                run_cap_pct:int = 45, reserve_pct:int =10, search_daily_cap:int = 1_000,
                task_shares:dict[str, float] | None=None):
        used_today=max(0,used_today)
        #min của limit trên 45% và 90% - used.
        self.run_cap=max(0,min(daily_limit*run_cap_pct//100, daily_limit*(100-reserve_pct)//100-used_today)) 
        self.search_cap=max(0, min(search_daily_cap - search_used_today, self.run_cap))
        self.task_caps={ t: int(self.run_cap*s) for t,s in (task_shares  or {}).items()}
        self.spent_total=0
        self.spent_search=0
        self.spent_by_task: dict[str, int] = defaultdict(int)
        self.spent_by_endpoint:  dict[str, int] = defaultdict(int)

    @property
    def remaining(self) -> int:
        return self.run_cap - self.spent_total
    
    def can_spend(self, endpoint: str, task: str | None = None) -> bool:
        cost = UNIT_COST[endpoint]
        if self.spent_total + cost > self.run_cap:
            return False
        if endpoint == "search.list" and self.spent_search + cost > self.search_cap:
            return False
        if task in self.task_caps and self.spent_by_task[task] + cost > self.task_caps[task]:
            return False
        return True
    
    def spend(self, endpoint: str, task: str | None=None)-> None:
        if not self.can_spend(endpoint, task):
            raise BudgetExhausted(endpoint)
        cost = UNIT_COST[endpoint]
        self.spent_total += cost
        self.spent_by_endpoint[endpoint] += cost
        if endpoint == "search.list":
            self.spent_search += cost
        if task:
            self.spent_by_task[task] += cost

    @classmethod
    def from_settings(cls, used_today: int, search_used_today: int = 0, task_shares=None):
        from youtube_etl.config import settings as s
        return cls(daily_limit=s.QUOTA_DAILY_LIMIT, used_today=used_today,
                   search_used_today=search_used_today, run_cap_pct=s.QUOTA_RUN_CAP_PCT,
                   reserve_pct=s.QUOTA_RESERVE_PCT, search_daily_cap=s.SEARCH_DAILY_UNIT_CAP,
                   task_shares=task_shares)

def read_used_units(qday: date) -> tuple[int, int]:
    from google.cloud import bigquery
    from youtube_etl.warehouse import get_client, render_sql
    sql = render_sql("""
        SELECT COALESCE(SUM(units_total), 0) AS total,
               COALESCE(SUM(SAFE_CAST(JSON_VALUE(units_by_endpoint, '$$."search.list"') AS INT64)), 0) AS search
        FROM `${RAW}.pipeline_runs`
        WHERE quota_day = @quota_day
    """)
    cfg = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("quota_day", "DATE", qday)])
    row = next(iter(get_client().query(sql, job_config=cfg).result()))
    return row.total, row.search