"""Đọc và ghi raw.pipeline_checkpoints.

Không có hàm nào tự ghi: checkpoint chỉ được ghi trong transaction của commit_batch,
cùng lúc với dữ liệu mà nó đại diện.
"""
import json
from pathlib import Path

from youtube_etl.warehouse import query_rows

SQL_DIR = Path(__file__).resolve().parents[2]/"sql"
MERGE_CHECKPOINT = (SQL_DIR/"merge_checkpoint.sql").read_text(encoding="utf-8")

SELECT_MANY = """
select entity_id, watermark, page_token, status
from `${RAW}.pipeline_checkpoints`
where task_type = @task_type and entity_id in unnest(@entity_ids)
"""

def build_merge(checkpoints: list[dict]) -> tuple[str, dict]:
    """Trả (câu MERGE, tham số) để đưa vào commit_batch. Không tự chạy SQL.

    Mỗi checkpoint gồm task_type, entity_id, watermark (dict), page_token, status.
    """
    return MERGE_CHECKPOINT, {"checkpoints": json.dumps(checkpoints, ensure_ascii=False)}

def parse_watermark(raw_wm) -> dict:
    if isinstance(raw_wm, dict):
        return raw_wm
    if isinstance(raw_wm, str) and raw_wm.strip():
        return json.loads(raw_wm)
    return {}

def get_many(task_type: str, entity_ids: list[str]) -> dict[str, dict]:
    """Đọc checkpoint của nhiều entity bằng một truy vấn. Entity chưa có checkpoint thì không có trong kết quả."""
    rows = query_rows(SELECT_MANY, {"task_type": task_type, "entity_ids": entity_ids})
    return {
        r["entity_id"]: {
            "watermark": parse_watermark(r["watermark"]),
            "page_token": r["page_token"],
            "status": r["status"],
        }
        for r in rows
    }
