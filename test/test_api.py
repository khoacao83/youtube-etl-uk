import json
import httplib2
import pytest
from googleapiclient.errors import HttpError
from tenacity import wait_none
from youtube_etl import api
from youtube_etl.quota import QuotaBudget

def http_error(status, reason=""):
    body = {"error": {"code": status, "errors": [{"reason": reason}] if reason else []}}
    return HttpError(httplib2.Response({"status": status}), json.dumps(body).encode())

class FakeYouTube:
    """youtube.<resource>().list(**p).execute() lần lượt trả/raise theo outcomes."""
    def __init__(self, outcomes):
        self.outcomes, self.calls = list(outcomes), 0
    def __getattr__(self, resource):
        return lambda: self
    def list(self, **params):
        return self
    def execute(self, num_retries=0):
        self.calls += 1
        out = self.outcomes.pop(0)
        if isinstance(out, BaseException):
            raise out
        return out

@pytest.fixture(autouse=True)
def no_wait(monkeypatch):
    monkeypatch.setattr(api, "_WAIT", wait_none())

@pytest.fixture
def budget():
    return QuotaBudget(daily_limit=10_000, used_today=0)

def fake(monkeypatch, *outcomes):
    f = FakeYouTube(outcomes)
    monkeypatch.setattr(api, "get_youtube_client", lambda: f)
    return f

def test_success_records_units_and_request_id(monkeypatch, budget):
    fake(monkeypatch, {"items": [1]})
    r = api.call("videos.list", budget=budget, id="x")
    assert r.data == {"items": [1]} and r.units == 1 and len(r.request_id) == 32
    assert budget.spent_total == 1

def test_search_costs_100(monkeypatch, budget):
    fake(monkeypatch, {})
    assert api.call("search.list", budget=budget, q="x").units == 100

@pytest.mark.parametrize("status, reason, exc", [
    (403, "quotaExceeded", api.QuotaExceeded),
    (403, "dailyLimitExceeded", api.QuotaExceeded),
    (403, "commentsDisabled", api.CommentsDisabled),
    (404, "videoNotFound", api.NotFound),
    (404, "", api.NotFound),
])
def test_error_mapping_no_retry(monkeypatch, budget, status, reason, exc):
    f = fake(monkeypatch, http_error(status, reason))
    with pytest.raises(exc):
        api.call("commentThreads.list", budget=budget, videoId="v")
    assert f.calls == 1

def test_retry_5xx_then_success(monkeypatch, budget):
    f = fake(monkeypatch, http_error(503), http_error(429), TimeoutError(), {"ok": 1})
    r = api.call("videos.list", budget=budget, id="x")
    assert f.calls == 4 and r.attempts == 4 and r.units == 4

def test_retry_gives_up_after_5_retries(monkeypatch, budget):
    f = fake(monkeypatch, *[http_error(500)] * 10)
    with pytest.raises(HttpError):
        api.call("videos.list", budget=budget, id="x")
    assert f.calls == 6

def test_400_not_retried(monkeypatch, budget):
    f = fake(monkeypatch, http_error(400, "badRequest"))
    with pytest.raises(HttpError):
        api.call("videos.list", budget=budget, id="x")
    assert f.calls == 1

def test_budget_exhausted_blocks_call(monkeypatch):
    f = fake(monkeypatch, {})
    with pytest.raises(api.BudgetExhausted):
        api.call("videos.list", budget=QuotaBudget(daily_limit=10_000, used_today=9000), id="x")
    assert f.calls == 0

def test_unknown_endpoint(monkeypatch, budget):
    fake(monkeypatch)
    with pytest.raises(ValueError):
        api.call("foo.list", budget=budget)