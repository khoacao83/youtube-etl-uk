"""Pipeline danh mục kênh: xác minh T2 qua channels.list và nạp clean.artist_channels.

Luồng:
    data/artist_channels.csv (T1, sửa tay) -> verify_channels (T2, API) -> ghi lại CSV
    -> load_channels: staging_artist_channels -> MERGE clean.artist_channels

Không dùng search.list: chỉ channels.list theo id (batch 50) hoặc forHandle, 1 unit/request.
"""
from __future__ import annotations

import csv
import logging
import re
import unicodedata
from datetime import datetime, timezone
from pathlib import Path

logger = logging.getLogger(__name__)

CSV_COLUMNS = [
    "artist_id", "channel_id", "channel_title", "uploads_playlist_id", "channel_role",
    "verification_method", "evidence_url", "verified_at", "status", "notes",
]
ROLES = {"PRIMARY", "VEVO", "SECONDARY"}
METHODS = {"T1_OFFICIAL_LINK", "T2_API", "T3_SEARCH_REVIEWED"}
STATUSES = {"VERIFIED", "PENDING_REVIEW", "NEEDS_DISCOVERY", "REJECTED", "UNAVAILABLE"}
EVIDENCE_METHODS = {"T1_OFFICIAL_LINK", "T3_SEARCH_REVIEWED"}

MAX_IDS = 50
PARTS = "snippet,contentDetails,statistics"
STAGING_TABLE = "${RAW}.staging_artist_channels"
API_RESPONSES_TABLE = "${RAW}.api_responses"

_NAME_NOISE = re.compile(r"(vevo|official|music|channel|tv)$")


# ---------- CSV ----------

def read_channels_csv(path: str | Path) -> list[dict]:
    with open(path, encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        if reader.fieldnames != CSV_COLUMNS:
            raise ValueError(f"Header CSV phải đúng mục 3.2: {CSV_COLUMNS}, đang là {reader.fieldnames}")
        return [{k: (v or "").strip() for k, v in r.items()} for r in reader]


def write_channels_csv(path: str | Path, rows: list[dict]) -> None:
    with open(path, "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, CSV_COLUMNS, lineterminator="\n")
        w.writeheader()
        w.writerows({k: r.get(k, "") for k in CSV_COLUMNS} for r in rows)


def validate_channels(rows: list[dict], artist_ids: set[str]) -> list[str]:
    """Trả về danh sách lỗi; rỗng nghĩa là hợp lệ."""
    errors, seen = [], set()
    for i, r in enumerate(rows, start=2):
        where = f"dòng {i} ({r['artist_id']})"
        if r["artist_id"] not in artist_ids:
            errors.append(f"{where}: artist_id không có trong artists.csv")
        if r["status"] not in STATUSES:
            errors.append(f"{where}: status '{r['status']}' không hợp lệ")
        if r["channel_role"] and r["channel_role"] not in ROLES:
            errors.append(f"{where}: channel_role '{r['channel_role']}' không hợp lệ")
        if r["verification_method"] and r["verification_method"] not in METHODS:
            errors.append(f"{where}: verification_method '{r['verification_method']}' không hợp lệ")
        if r["channel_id"]:
            key = (r["artist_id"], r["channel_id"])
            if key in seen:
                errors.append(f"{where}: trùng artist_id + channel_id")
            seen.add(key)
        elif r["status"] != "NEEDS_DISCOVERY":
            errors.append(f"{where}: thiếu channel_id thì status phải là NEEDS_DISCOVERY")
        if r["status"] == "VERIFIED":
            for col in ("evidence_url", "uploads_playlist_id", "verified_at", "channel_role"):
                if not r[col]:
                    errors.append(f"{where}: VERIFIED nhưng thiếu {col}")
    return errors


def require_valid(rows: list[dict], artist_ids: set[str]) -> None:
    errors = validate_channels(rows, artist_ids)
    if errors:
        raise ValueError("CSV không hợp lệ:\n  " + "\n  ".join(errors))


def has_channel(row: dict) -> bool:
    """Có channel_id thật (UC...). Handle @... chưa tra được hoặc dòng NEEDS_DISCOVERY chỉ nằm trong CSV."""
    return row["channel_id"].startswith("UC")


# ---------- So khớp tên ----------

def normalize_name(text: str) -> str:
    text = unicodedata.normalize("NFKD", text or "").encode("ascii", "ignore").decode()
    return re.sub(r"[^a-z0-9]", "", text.lower())


def name_matches(artist_name: str, channel_title: str) -> bool:
    """Tên kênh khớp tên nghệ sĩ, bỏ qua dấu, khoảng trắng, hậu tố VEVO/Official/Music."""
    a, t = normalize_name(artist_name), normalize_name(channel_title)
    if not a or not t:
        return False
    if a in t:
        return True
    stripped = t
    while True:
        s = _NAME_NOISE.sub("", stripped)
        if s == stripped:
            break
        stripped = s
    return bool(stripped) and stripped in a and len(stripped) >= max(3, len(a) // 2)


def _set_t2_note(notes: str, msg: str) -> str:
    parts = [p.strip() for p in notes.split(";") if p.strip() and not p.strip().startswith("T2:")]
    return "; ".join(parts + [f"T2: {msg}"])


# ---------- T2: áp kết quả API vào một dòng ----------

def apply_api_result(row: dict, item: dict | None, artist_name: str, now: str) -> dict:
    """Cập nhật một dòng CSV theo resource channel trả về từ channels.list (None = không tìm thấy)."""
    r = dict(row)
    if item is None:
        if r["status"] in ("VERIFIED", "UNAVAILABLE"):
            r["status"] = "UNAVAILABLE"
            r["notes"] = _set_t2_note(r["notes"], "channels.list trả rỗng, kênh không còn khả dụng")
        else:
            r["status"] = "REJECTED"
            r["notes"] = _set_t2_note(r["notes"], "channels.list không trả kênh này")
        return r

    title = item["snippet"]["title"].strip()
    uploads = item.get("contentDetails", {}).get("relatedPlaylists", {}).get("uploads", "")
    r["channel_title"] = title
    r["uploads_playlist_id"] = uploads

    if title.endswith("- Topic"):
        r["status"] = "REJECTED"
        r["notes"] = _set_t2_note(r["notes"], "kênh Topic tự sinh, ngoài phạm vi")
        return r
    if "vevo" in normalize_name(title):
        r["channel_role"] = "VEVO"
    elif not r["channel_role"]:
        r["channel_role"] = "PRIMARY"

    problems = []
    if not name_matches(artist_name, title):
        problems.append(f"tên kênh '{title}' không khớp '{artist_name}'")
    if not uploads.startswith("UU"):
        problems.append("không có uploads playlist")
    has_evidence = bool(r["evidence_url"]) and r["verification_method"] in EVIDENCE_METHODS
    if not has_evidence:
        problems.append("chưa có evidence_url chính thức")

    if problems:
        r["status"] = "PENDING_REVIEW"
        r["verified_at"] = ""
        r["notes"] = _set_t2_note(r["notes"], "; ".join(problems))
    else:
        if r["status"] != "VERIFIED" or not r["verified_at"]:
            r["verified_at"] = now
        r["status"] = "VERIFIED"
        r["notes"] = _set_t2_note(r["notes"], "khớp tên, có uploads playlist")
    return r


# ---------- Gọi API ----------

def _fetch_channels(ids: list[str], handles: list[str], run_id: str) -> tuple[dict, dict, int]:
    """Gọi channels.list, ghi raw response vào raw.api_responses.

    Returns: (items theo channel_id, channel_id theo handle, số unit đã dùng)
    """
    from youtube_etl.api import chunked, get_youtube_client
    from youtube_etl.warehouse import load_rows, to_api_response_row

    yt = get_youtube_client()
    by_id, by_handle, raw_rows = {}, {}, []

    for h in handles:
        params = {"part": PARTS, "forHandle": h}
        resp = yt.channels().list(**params).execute(num_retries=3)
        raw_rows.append(to_api_response_row(run_id, "channels.list", params, resp))
        for it in resp.get("items", []):
            by_handle[h] = it["id"]
            by_id[it["id"]] = it

    pending = [i for i in dict.fromkeys(ids) if i not in by_id]
    for batch in chunked(pending, MAX_IDS):
        params = {"part": PARTS, "id": ",".join(batch), "maxResults": MAX_IDS}
        resp = yt.channels().list(**params).execute(num_retries=3)
        raw_rows.append(to_api_response_row(run_id, "channels.list", params, resp))
        for it in resp.get("items", []):
            by_id[it["id"]] = it

    load_rows(API_RESPONSES_TABLE, raw_rows)
    return by_id, by_handle, len(raw_rows)


def verify_channels(csv_path: str | Path, artists_csv: str | Path, run_id: str,
                    write: bool = True) -> dict:
    """T2: xác minh mọi dòng có channel_id (hoặc handle @...) bằng channels.list."""
    rows = read_channels_csv(csv_path)
    artists = {r["artist_id"]: r["artist_name"]
               for r in csv.DictReader(open(artists_csv, encoding="utf-8"))}
    unknown = sorted({r["artist_id"] for r in rows} - set(artists))
    if unknown:  # kiểm trước khi gọi API để khỏi tốn quota
        raise ValueError(f"artist_id không có trong artists.csv: {unknown}")

    targets = [r for r in rows if r["channel_id"] and r["status"] != "REJECTED"]
    handles = [r["channel_id"] for r in targets if r["channel_id"].startswith("@")]
    ids = [r["channel_id"] for r in targets if r["channel_id"].startswith("UC")]

    by_id, by_handle, units = _fetch_channels(ids, handles, run_id)
    now = datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")

    target_ids = {id(r) for r in targets}
    out = []
    for r in rows:
        if id(r) in target_ids:
            cid = by_handle.get(r["channel_id"], r["channel_id"])
            r = apply_api_result({**r, "channel_id": cid}, by_id.get(cid), artists[r["artist_id"]], now)
        out.append(r)

    # Kiểm trước khi ghi: handle và ID có thể cùng trỏ về một kênh, tạo ra dòng trùng
    require_valid(out, set(artists))
    if write:
        write_channels_csv(csv_path, out)

    stats = {
        cid: {"video_count": int(it["statistics"].get("videoCount", 0)),
              "subscriber_count": (None if it["statistics"].get("hiddenSubscriberCount")
                                   else int(it["statistics"].get("subscriberCount", 0)))}
        for cid, it in by_id.items()
    }
    return {"rows": out, "stats": stats, "checked": len(targets), "units": units, "fetched_at": now}


# ---------- Nạp BigQuery ----------

def prepare_staging_rows(rows: list[dict], run_id: str, load_timestamp: str,
                         stats: dict | None = None, fetched_at: str | None = None) -> list[dict]:
    stats = stats or {}
    fetched_at = fetched_at or load_timestamp
    out = []
    for r in rows:
        if not has_channel(r):
            continue
        s = stats.get(r["channel_id"], {})
        out.append({
            "artist_id": r["artist_id"],
            "channel_id": r["channel_id"],
            "channel_title": r["channel_title"] or None,
            "channel_role": r["channel_role"] or None,
            "status": r["status"],
            "verification_method": r["verification_method"] or None,
            "evidence_url": r["evidence_url"] or None,
            "uploads_playlist_id": r["uploads_playlist_id"] or None,
            "video_count": s.get("video_count"),
            "subscriber_count": s.get("subscriber_count"),
            "verified_at": r["verified_at"] or None,
            "notes": r["notes"] or None,
            "batch_id": None,
            "run_id": run_id,
            "fetched_at": fetched_at,
            "load_timestamp": load_timestamp,
        })
    return out


def load_channels(rows: list[dict], artists_csv: str | Path, merge_sql_path: str | Path,
                  run_id: str, stats: dict | None = None, fetched_at: str | None = None) -> dict:
    from youtube_etl.warehouse import load_rows, merge

    artist_ids = {r["artist_id"] for r in csv.DictReader(open(artists_csv, encoding="utf-8"))}
    require_valid(rows, artist_ids)

    load_ts = datetime.now(timezone.utc).isoformat()
    staging = prepare_staging_rows(rows, run_id, load_ts, stats, fetched_at)
    staged = load_rows(STAGING_TABLE, staging)
    if staged != len(staging):
        raise RuntimeError(f"staging chỉ nhận {staged}/{len(staging)} dòng, dừng trước MERGE")
    merged = merge(Path(merge_sql_path).read_text(encoding="utf-8"), {"run_id": run_id})
    return {"run_id": run_id, "staged_rows": staged, "merged_rows": merged,
            "skipped_no_channel": len(rows) - len(staging)}


COUNT_SQL = "SELECT status, COUNT(*) AS n FROM `${CLEAN}.artist_channels` GROUP BY status"


def compare_status_counts(rows: list[dict]) -> tuple[dict, dict]:
    """Đếm theo status: CSV (chỉ dòng có channel_id) và clean.artist_channels."""
    from collections import Counter

    from youtube_etl.warehouse import get_client, render_sql

    csv_counts = dict(Counter(r["status"] for r in rows if has_channel(r)))
    bq_counts = {row["status"]: row["n"] for row in get_client().query(render_sql(COUNT_SQL)).result()}
    return csv_counts, bq_counts
