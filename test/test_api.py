import http.client
import ssl
import traceback
import httplib2
import pytest
from conftest import http_error
from googleapiclient.errors import HttpError
from tenacity import wait_none
from youtube_etl import api
from youtube_etl.quota import QuotaBudget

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

@pytest.mark.parametrize("error", [
    http_error(403, "rateLimitExceeded"),
    http_error(403, "userRateLimitExceeded"),
    httplib2.ServerNotFoundError("Unable to find the server at youtube.googleapis.com"),
    ssl.SSLEOFError(8, "EOF occurred in violation of protocol"),
    ConnectionResetError(104, "Connection reset by peer"),
    OSError(101, "Network is unreachable"),
    http.client.RemoteDisconnected("closed"),
    http.client.IncompleteRead(b""),
], ids=lambda e: type(e).__name__)
def test_temporary_errors_are_retried(monkeypatch, budget, error):
    f = fake(monkeypatch, error, {"ok": 1})
    assert api.call("videos.list", budget=budget, id="x").attempts == 2
    assert f.calls == 2

@pytest.mark.parametrize("error", [
    http_error(403, "forbidden"),
    ssl.SSLCertVerificationError(1, "certificate verify failed"),
], ids=lambda e: type(e).__name__)
def test_permanent_errors_are_not_retried(monkeypatch, budget, error):
    f = fake(monkeypatch, error)
    with pytest.raises(type(error)):
        api.call("videos.list", budget=budget, id="x")
    assert f.calls == 1

@pytest.mark.parametrize("reason", ["invalidPageToken", "processingFailure"])
def test_bad_page_token_has_its_own_error(monkeypatch, budget, reason):
    fake(monkeypatch, http_error(400, reason), http_error(400, reason))
    with pytest.raises(api.InvalidPageToken):
        api.call("commentThreads.list", budget=budget, videoId="v", pageToken="old")
    with pytest.raises(HttpError):      # không gửi token thì 400 là lỗi khác
        api.call("commentThreads.list", budget=budget, videoId="v")

def test_api_key_is_sent_in_header_and_never_shown_in_errors(monkeypatch, budget):
    """HttpError luôn in kèm URL, mà log được chép vào docs/evidence của repo công khai."""
    sent = []

    def request(self, uri, method="GET", body=None, headers=None, **kw):
        sent.append((uri, headers))
        return httplib2.Response({"status": 403}), http_error(403, "forbidden").content

    monkeypatch.setattr(api, "get_api_key", lambda: "KEY-BI-MAT")
    monkeypatch.setattr(httplib2.Http, "request", request)
    client = api.get_youtube_client.__wrapped__()
    monkeypatch.setattr(api, "get_youtube_client", lambda: client)

    with pytest.raises(HttpError) as e:
        api.call("videos.list", budget=budget, id="x", part="id")

    uri, headers = sent[-1]
    assert headers["x-goog-api-key"] == "KEY-BI-MAT"
    shown = uri + repr(e.value) + str(e.value) + "".join(traceback.format_exception(e.value))
    assert "KEY-BI-MAT" not in shown
