"""Integration test rollback BigQuery cho warehouse.commit_batch (Task 2.2).

Chạy tay trên dataset dev:
    venv/bin/pytest test/test_warehouse_integration.py -m integration -v
"""

from datetime import datetime, timezone
from pathlib import Path
import uuid

import pytest

from youtube_etl.config import settings
from youtube_etl.warehouse import commit_batch, execute, load_rows, query_rows

SQL_DIR = Path(__file__).resolve().parents[1] / "sql"
MERGE_VIDEOS = (SQL_DIR / "merge_videos.sql").read_text(encoding="utf-8")
MERGE_CHECKPOINT = (SQL_DIR / "merge_checkpoint.sql").read_text(encoding="utf-8")


@pytest.mark.integration
def test_commit_batch_rolls_back_first_merge_when_second_fails():
    assert settings.ENV == "dev", "Chỉ chạy integration test trên dataset dev"

    suffix = uuid.uuid4().hex[:10]
    run_id = f"test-rollback-{suffix}"
    batch_id = f"b-{suffix}"
    video_id = f"__test_rollback_{suffix}__"
    entity_id = f"__test_cp_{suffix}__"
    now = datetime.now(timezone.utc).isoformat()

    staging_row = {
        "video_id": video_id,
        "artist_id": "test-artist",
        "channel_id": "test-channel",
        "title": "Rollback Test Video",
        "published_at": now,
        "duration_seconds": 120,
        "video_type": "SHORT_CANDIDATE",
        "live_broadcast_content": "none",
        "is_available": True,
        "last_checked_at": now,
        "removed_at": None,
        "fetched_at": now,
        "load_timestamp": now,
    }

    try:
        loaded = load_rows(
            "${RAW}.staging_videos",
            [staging_row],
            run_id=run_id,
            batch_id=batch_id,
        )
        assert loaded == 1

        # Câu 1 (MERGE_VIDEOS) hợp lệ; câu 2 (MERGE_CHECKPOINT) cố tình truyền
        # JSON lỗi cho PARSE_JSON(@watermark) để lỗi runtime sau khi câu 1 đã chạy.
        with pytest.raises(RuntimeError, match="ROLLBACK"):
            commit_batch(
                [MERGE_VIDEOS, MERGE_CHECKPOINT],
                {
                    "run_id": run_id,
                    "batch_id": batch_id,
                    "task_type": "videos_backlog",
                    "entity_id": entity_id,
                    "watermark": "{invalid-json",
                    "page_token": None,
                    "cp_status": "IN_PROCESS",
                },
            )

        # Xác nhận câu MERGE thứ nhất đã được rollback: clean.videos không có dòng nào
        clean_rows = query_rows(
            "SELECT video_id FROM `${CLEAN}.videos` WHERE video_id = @vid",
            {"vid": video_id},
        )
        assert clean_rows == []

        cp_rows = query_rows(
            "SELECT entity_id FROM `${RAW}.pipeline_checkpoints` WHERE entity_id = @e",
            {"e": entity_id},
        )
        assert cp_rows == []
    finally:
        execute("DELETE FROM `${CLEAN}.videos` WHERE video_id = @vid", {"vid": video_id})
        execute(
            "DELETE FROM `${RAW}.pipeline_checkpoints` WHERE entity_id = @e",
            {"e": entity_id},
        )
        execute(
            "DELETE FROM `${RAW}.staging_videos` WHERE run_id = @run_id AND batch_id = @batch_id",
            {"run_id": run_id, "batch_id": batch_id},
        )
