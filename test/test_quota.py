from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo
import pytest
from youtube_etl.api import BudgetExhausted
from youtube_etl.quota import QuotaBudget, quota_day

VN = ZoneInfo("Asia/Ho_Chi_Minh")

def utc(*args, tz=VN):
    return datetime(*args, tzinfo=tz).astimezone(timezone.utc)

@pytest.mark.parametrize("now, expected", [
    (utc(2026, 11, 20, 14, 59), date(2026, 11, 19)),   # 23:59 PST hôm trước
    (utc(2026, 11, 20, 15, 1),  date(2026, 11, 20)),   # 00:01 PST
])
def test_quota_day_november_vn(now, expected):
    assert quota_day(now) == expected

def test_quota_day_summer_pdt():
    assert quota_day(utc(2026, 7, 1, 13, 59)) == date(2026, 6, 30)
    assert quota_day(utc(2026, 7, 1, 14, 1)) == date(2026, 7, 1)

def test_quota_day_rejects_naive():
    with pytest.raises(ValueError):
        quota_day(datetime(2026, 11, 20, 8, 0))

def make(used=0, **kw):
    return QuotaBudget(daily_limit=10_000, used_today=used, **kw)

@pytest.mark.parametrize("used, cap", [(0, 4500), (6000, 3000), (9000, 0), (9500, 0)])
def test_run_cap(used, cap):
    assert make(used).run_cap == cap

def test_budget_never_negative():
    b = make(9500)
    assert b.remaining == 0
    assert not b.can_spend("videos.list")
    with pytest.raises(BudgetExhausted):
        b.spend("videos.list")

def test_search_cap():
    b = make(search_used_today=900)
    b.spend("search.list")
    assert not b.can_spend("search.list")       # đã đủ 1000/ngày
    assert b.can_spend("videos.list")           # endpoint khác vẫn được

def test_task_sub_budget():
    b = make(task_shares={"stats": 0.001})      # int(4500*0.001) = 4 unit
    for _ in range(4):
        b.spend("videos.list", "stats")
    assert not b.can_spend("videos.list", "stats")
    assert b.can_spend("videos.list", "comments")
    assert b.spent_by_endpoint["videos.list"] == 4