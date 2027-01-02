"""Gom kết quả của nhiều lệnh API rồi ghi BigQuery một lần.

Một lần ghi mất khoảng 5-10 giây và tốn một load job cho mỗi bảng, dù có 1 hay 1.000 dòng.
BigQuery chỉ cho 1.500 load job/bảng/ngày, nên không thể ghi sau từng lệnh API.

Quy ước cho nơi gọi: dữ liệu trong batch phải ghi được ở bất kỳ thời điểm nào. Checkpoint chỉ
được thêm sau dữ liệu mà nó đại diện, để hết quota hay lỗi giữa chừng vẫn flush() an toàn.
"""
import time
import uuid
from collections import defaultdict
from typing import NamedTuple

from youtube_etl import checkpoint
from youtube_etl.runs import WriteError, log_event
from youtube_etl.warehouse import commit_batch, load_many, to_api_response_row

API_RESPONSES_TABLE = "${RAW}.api_responses"
MIN_CALLS = 10

class Step(NamedTuple):
    label: str      # tên ghi vào rows_by_table
    source: str     # bảng staging "${RAW}.…", hoặc tên tham số mảng dùng trong sql
    sql: str

class Batch:
    def __init__(self, ctx, steps: list[Step], min_calls: int = MIN_CALLS):
        """steps: các câu DML, chạy đúng thứ tự khai báo; câu nào không có dữ liệu thì bỏ qua."""
        self.ctx, self.steps, self.min_calls = ctx, steps, min_calls
        self._clear()

    def _clear(self) -> None:
        self.raw: list[dict] = []
        self.rows: dict[str, list] = defaultdict(list)
        self.checkpoints: dict[tuple[str, str], dict] = {}

    def add_response(self, res, params: dict) -> None:
        self.raw.append(to_api_response_row(self.ctx.run_id, res.endpoint, params, res.data, res.units))

    def add(self, source: str, rows: list) -> None:
        self.rows[source].extend(rows)

    def add_checkpoint(self, task_type: str, entity_id: str, watermark: dict,
                       page_token: str | None = None, status: str = "DONE") -> None:
        # Trùng entity thì giữ bản mới nhất: MERGE không cho hai dòng nguồn khớp một dòng đích
        self.checkpoints[task_type, entity_id] = {
            "task_type": task_type, "entity_id": entity_id,
            "watermark": watermark, "page_token": page_token, "status": status,
        }

    def flush_if_full(self) -> None:
        if len(self.raw) >= self.min_calls:
            self.flush()

    def flush(self) -> None:
        raw, rows, checkpoints = self.raw, self.rows, list(self.checkpoints.values())
        # Xóa trước khi ghi: nếu ghi lỗi thì flush() lần sau không nạp lại raw thành hai bản
        self._clear()
        try:
            self._write(raw, rows, checkpoints)
        except Exception as e:
            raise WriteError(str(e)) from e

    def _write(self, raw: list[dict], rows: dict[str, list], checkpoints: list[dict]) -> None:
        started = time.monotonic()
        stamp = {"run_id": self.ctx.run_id, "batch_id": uuid.uuid4().hex[:12]}
        staging = {s: [{**r, **stamp} for r in rs] for s, rs in rows.items() if s.startswith("${")}
        arrays = {s: rs for s, rs in rows.items() if not s.startswith("${")}
        load_many({API_RESPONSES_TABLE: raw, **staging})

        steps = [s for s in self.steps if rows.get(s.source)]
        statements, params = [s.sql for s in steps], {**stamp, "snapshot_date": self.ctx.snapshot_date, **arrays}
        if checkpoints:
            merge_sql, merge_params = checkpoint.build_merge(checkpoints)
            statements.append(merge_sql)
            params.update(merge_params)
        if not statements:
            return
        written = dict(zip([s.label for s in steps], commit_batch(statements, params)))
        self.ctx.rows_by_table.update(written)
        log_event(self.ctx, "batch_committed", batch_id=stamp["batch_id"], api_calls=len(raw), rows=written,
                  checkpoints=len(checkpoints), ms=int((time.monotonic() - started) * 1000))
