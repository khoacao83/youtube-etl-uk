import json
import secrets
from contextlib import contextmanager
from datetime import datetime, timezone

from youtube_etl.api import BudgetExhausted, QuotaExceeded

def new_run_id() ->str:
    now=datetime.now(timezone.utc)
    return f"{now:%Y%m%dT%H%M%SZ}-{secrets.token_hex(3)}"

def log_event(ctx, event, task=None, artist_id=None, **extra):
    print(json.dumps({"ts":datetime.now(timezone.utc).isoformat(), "run_id": ctx.run_id,
                    "task": task, "artist_id": artist_id, "event":event, **extra},
                    ensure_ascii=False, default=str), flush=True)

def log_api_call(ctx, res, task, artist_id=None, **extra):
    log_event(ctx, "api_call", task=task, artist_id=artist_id, **extra, endpoint=res.endpoint,
              request_id=res.request_id, units=res.units, attempts=res.attempts, ms=res.elapsed_ms)

MAX_ERROR_STREAK = 10

class TooManyErrors(RuntimeError):
    """Lỗi hàng loạt (API key hỏng, mất mạng...): run phải là FAILED, không được báo SUCCESS."""

class WriteError(RuntimeError):
    """Ghi BigQuery lỗi: phải dừng run, không được tính là lỗi riêng của một kênh hay video."""

class ErrorGuard:
    """Lỗi của một kênh hoặc video không chặn các mục còn lại, nhưng lỗi hàng loạt thì dừng run."""

    def __init__(self, ctx, task):
        self.ctx, self.task = ctx, task
        self.ok = self.failed = self.streak = 0

    @contextmanager
    def item(self, **ids):
        try:
            yield
        except (BudgetExhausted, QuotaExceeded, WriteError):
            raise
        except Exception as e:
            self.failed += 1
            self.streak += 1
            self.ctx.errors_by_type[type(e).__name__] += 1
            log_event(self.ctx, "item_error", task=self.task, error=repr(e), **ids)
            if self.streak >= MAX_ERROR_STREAK:
                raise TooManyErrors(f"{self.task}: {self.streak} lỗi liên tiếp, lỗi cuối {e!r}") from e
        else:
            self.ok += 1
            self.streak = 0

    def finish(self):
        if self.failed and not self.ok:
            raise TooManyErrors(f"{self.task}: cả {self.failed} mục đều lỗi")
