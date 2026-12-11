"""
-   lru_cache: chỉ đọc secret và tạo client một lần cho mỗi lần chạy. Mỗi lần đọc Secret Manager đều tốn một request có tính phí.
-   Thứ tự ưu tiên: đọc Secret Manager trước, sau đó mới tới .env. Trên prod sẽ không có key nằm trong file.
                    Không log key: chỉ ghi ra key lấy từ nguồn nào.
-   developerKey: API key chỉ đọc được dữ liệu public (videos, channels, playlistItems, commentThreads), đủ cho bài toán Top 100 UK. Không cần OAuth.
"""
from __future__ import annotations

import logging
from functools import lru_cache

from google.cloud import secretmanager 
from googleapiclient.discovery import Resource, build

from youtube_etl.config import settings

import json, time, uuid
from dataclasses import dataclass
from typing import TYPE_CHECKING
import httplib2
from googleapiclient.errors import HttpError

from collections.abc import Iterator, Iterable

from tenacity import Retrying, retry_if_exception, stop_after_attempt, wait_random_exponential

logger = logging.getLogger(__name__)

if TYPE_CHECKING:
    from youtube_etl.quota import QuotaBudget

UNIT_COST: dict[str, int]={
    "channels.list":1,
    "playlistItems.list": 1,
    "videos.list":1,
    "commentThreads.list":1,
    "comments.list":1,
    "search.list":100,
}
class YouTubeApiError(Exception): ...
class BudgetExhausted(YouTubeApiError):...
class QuotaExceeded(YouTubeApiError):...
class CommentsDisabled(YouTubeApiError):...
class NotFound(YouTubeApiError):...

NOT_FOUND_REASON={"videoNotFound", "channelNotFound", "playlistNotFound", "commentThreadNotFound"}

def _reason(err: HttpError)-> str:
    try:
        return json.loads(err.content)["error"]["errors"][0]["reason"]
    except (ValueError, KeyError, IndexError, TypeError):
        return ""
def _classify(err: HttpError) -> YouTubeApiError | None:
    status, reason= int(err.resp.status), _reason(err)
    if reason in {"quotaExceeded","dailyLimitExceeded"}:
        return QuotaExceeded(reason)
    if reason == "commentsDisabled":
        return CommentsDisabled(reason)
    if status == 404 or reason in NOT_FOUND_REASON:
        return NotFound(reason or "404")
    return None


def read_secret(secret_name: str)-> str:
    client=secretmanager.SecretManagerServiceClient()
    respone= client.access_secret_version(request={"name": secret_name})
    return respone.payload.data.decode("utf-8").strip()

@lru_cache(maxsize=1)
def get_api_key()-> str:
    if settings.YOUTUBE_API_KEY_SECRET:
        logger.info("Read youtube api key from secret setting")
        return read_secret(settings.YOUTUBE_API_KEY_SECRET)

    local_key=settings.YOUTUBE_API_KEY.get_secret_value()
    if local_key:
        logger.warning("Use api key from .env (just use in dev)")
        return local_key
    
    raise RuntimeError(
        "Need API key: add YOUTUBE_API_KEY(recommend) or YOUTUBE_API_KEY"
    )

@lru_cache(maxsize=1)
#tham số được truyền vào build() và retry khi tải dsicovery docs
def get_youtube_client() -> Resource:
    return build(
        "youtube","v3",
        developerKey=get_api_key(),
        http=httplib2.Http(timeout=settings.API_TIMEOUT_SEC),
        cache_discovery=False,
        num_retries=3,  # auto retry when get errors 5xx or 429
    )

MAX_IDS_REQUESTS=50
DEFAULT_CHANNEL_PARTS= "snippet,statistics,contentDetails"

def chunked(items: list[str], size:int)->Iterator[list[str]]:
    """Chia list thành các lô nhỏ, mỗi lô tối đa `size` phần tử."""
    for i in range(0, len(items), size):
        yield items[i : i + size]
    
def channels_list(
    ids: Iterable[str] | None =None,
    handle:str | None= None,
    part: str = DEFAULT_CHANNEL_PARTS,
)-> list[dict]:
    """Gọi YouTube channels.list theo channel ID hoặc theo handle.

    Truyền đúng một trong hai: `ids` hoặc `handle`.
    Quota: 1 unit / request (mỗi lô 50 ID hoặc 1 handle).

    Returns:
        Danh sách resource channel (dict). Kênh không tồn tại sẽ bị bỏ qua.
    """
        # 1. Validate: chỉ được truyền đúng một bộ lọc
    if (ids is None)==(handle is None):
        raise ValueError("Connect true ids or handle !!!")
    youtube = get_youtube_client()

        # 2. Tra theo handle
    if handle is not None:
        handle=handle.strip()
        if not handle:
            raise ValueError("handle empty")
        resp = (
            youtube.channels().list(part=part, forHandle= handle).execute(num_retries=3)
        )
        items = resp.get("items",[])
        if not items:
            logger.warning("Not found info for handle %s", handle)
        return items

        # 3. Tra theo IDs: bỏ rỗng và trùng, giữ nguyên thứ tự
    unique_ids= list(dict.fromkeys(i.strip() for i in ids if i and i.strip()))
    if not unique_ids:
        return []
    
    results: list[dict]=[]
    for batch in chunked(unique_ids, MAX_IDS_REQUESTS):
        resp=(
            youtube.channels()
            .list(part=part, id=",".join(batch), maxResults=MAX_IDS_REQUESTS)
            .execute(num_retries=3)
        )
        results.extend(resp.get("items",[]))

        # 4. Cảnh báo ID không trả về (kênh bị xoá, ẩn hoặc sai ID)
    found= {c["id"] for c in results}
    missing = [i for i in unique_ids if i not in found]
    if missing:
        logger.warning("%d not found channel ID: %s", len(missing), missing)

    logger.info(
        "channel.list: %d channel, %d request",
        len(results),
        -(-len(unique_ids) // MAX_IDS_REQUESTS)
    )
    return results

MAX_RETRIED=5
RETRYABLE_STATUS={429, 500, 502, 503, 504}
_WAIT = wait_random_exponential(multiplier=1, max=20) # backoff mũ + jitter; test sẽ thay bằng wait_none()

def _is_retryable(exc: BaseException)-> bool:
    if isinstance(exc, HttpError):
        return int(exc.resp.status) in RETRYABLE_STATUS
    return isinstance(exc, (TimeoutError, ConnectionError))

@dataclass(frozen=True)
class ApiResult:
    data:dict
    endpoint: str
    units: int
    request_id: str
    attempts: int
    elapsed_ms: int

def call(endpoint: str, *, budget: "QuotaBudget", task: str | None=None, **params) -> ApiResult:
    if endpoint not in UNIT_COST:
        raise ValueError(f"Endpoint not declaration UNIT_COST: {endpoint}")
    resource, method = endpoint.split(".")
    youtube = get_youtube_client()
    request_id =uuid.uuid4().hex
    started = time.monotonic()
    attempts =0

    def _once()-> dict:
        nonlocal attempts
        if not budget.can_spend(endpoint, task):
            raise BudgetExhausted(f"{endpoint} (task={task}) out budget")
        attempts +=1
        budget.spend(endpoint, task)
        request = getattr(getattr(youtube, resource)(), method)(**params)
        try:
            return request.execute(num_retries=0)
        except HttpError as e:
            mapped = _classify(e)
            if mapped:
                raise mapped from e
            raise
    data=Retrying(
        retry=retry_if_exception(_is_retryable),
        stop=stop_after_attempt(MAX_RETRIED+1),
        wait=_WAIT,
        reraise=True,
    )(_once)
    units = UNIT_COST[endpoint] * attempts
    logger.info("api_call endpoint=%s request_id=%s units=%d attempts=%d",
                endpoint, request_id, units, attempts)
    return ApiResult(data, endpoint, units, request_id, attempts,
                     int((time.monotonic() - started) * 1000))