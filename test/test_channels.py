import csv
from pathlib import Path

import pytest

from youtube_etl.pipelines.channels import (
    CSV_COLUMNS, apply_api_result, name_matches, prepare_staging_rows, validate_channels,
)

NOW = "2026-12-10T12:00:00Z"


def row(**kw):
    base = dict.fromkeys(CSV_COLUMNS, "")
    base.update(artist_id="uk-20261119-001-eminem", channel_id="UCaaaaaaaaaaaaaaaaaaaaaa",
                status="PENDING_REVIEW")
    base.update(kw)
    return base


def item(title, uploads="UUaaaaaaaaaaaaaaaaaaaaaa"):
    return {"id": "UCaaaaaaaaaaaaaaaaaaaaaa", "snippet": {"title": title},
            "contentDetails": {"relatedPlaylists": {"uploads": uploads}},
            "statistics": {"videoCount": "10", "subscriberCount": "100"}}


@pytest.mark.parametrize("artist,title", [
    ("Eminem", "EminemVEVO"), ("Imagine Dragons", "ImagineDragons"), ("P!NK", "P!NK"),
    ("Beyoncé", "Beyoncé"), ("Shreya Ghoshal", "Shreya Ghoshal Official"),
    ("Arctic Monkeys", "Official Arctic Monkeys"), ("Burna Boy", "burnaboy"),
])
def test_name_matches(artist, title):
    assert name_matches(artist, title)


@pytest.mark.parametrize("artist,title", [
    ("Tate McRae", "t8hq"), ("Juice WRLD", "ChrisLongFilms"), ("Queen", "Q"),
])
def test_name_not_matches(artist, title):
    assert not name_matches(artist, title)


def test_verified_needs_t1_evidence():
    r = apply_api_result(row(verification_method="T1_OFFICIAL_LINK", evidence_url="https://eminem.com"),
                         item("Eminem"), "Eminem", NOW)
    assert r["status"] == "VERIFIED"
    assert r["verified_at"] == NOW
    assert r["uploads_playlist_id"].startswith("UU")
    assert r["channel_role"] == "PRIMARY"


def test_no_evidence_stays_pending():
    r = apply_api_result(row(), item("Eminem"), "Eminem", NOW)
    assert r["status"] == "PENDING_REVIEW"
    assert "evidence_url" in r["notes"]


def test_vevo_role_and_topic_rejected():
    assert apply_api_result(row(), item("EminemVEVO"), "Eminem", NOW)["channel_role"] == "VEVO"
    assert apply_api_result(row(), item("Eminem - Topic"), "Eminem", NOW)["status"] == "REJECTED"


def test_missing_channel():
    assert apply_api_result(row(status="VERIFIED"), None, "Eminem", NOW)["status"] == "UNAVAILABLE"
    assert apply_api_result(row(), None, "Eminem", NOW)["status"] == "REJECTED"


def test_t2_note_replaced_not_appended():
    r = row(verification_method="T1_OFFICIAL_LINK", evidence_url="https://x", notes="nguồn website")
    r = apply_api_result(r, item("Eminem"), "Eminem", NOW)
    r = apply_api_result(r, item("Eminem"), "Eminem", NOW)
    assert r["notes"].count("T2:") == 1
    assert r["notes"].startswith("nguồn website")


def test_validate_rules():
    ids = {"uk-20261119-001-eminem"}
    assert validate_channels([row()], ids) == []
    assert validate_channels([row(status="VERIFIED")], ids)          # thiếu evidence/uploads
    assert validate_channels([row(channel_id="")], ids)             # thiếu kênh mà không phải NEEDS_DISCOVERY
    assert validate_channels([row(), row()], ids)                   # trùng khóa
    assert validate_channels([row(status="OK")], ids)


def test_staging_skips_rows_without_channel():
    rows = [row(), row(channel_id="", status="NEEDS_DISCOVERY")]
    staged = prepare_staging_rows(rows, "run", NOW, {"UCaaaaaaaaaaaaaaaaaaaaaa": {"video_count": 10}})
    assert len(staged) == 1 and staged[0]["video_count"] == 10 and staged[0]["evidence_url"] is None


def test_csv_file_is_valid():
    path = Path("data/artist_channels.csv")
    if not path.exists():
        pytest.skip("chưa có data/artist_channels.csv")
    with open(path, encoding="utf-8") as f:
        reader = csv.DictReader(f)
        assert reader.fieldnames == CSV_COLUMNS
        rows = list(reader)
    with open("data/artists.csv", encoding="utf-8") as f:
        artist_ids = {r["artist_id"] for r in csv.DictReader(f)}
    assert validate_channels(rows, artist_ids) == []
    assert {r["artist_id"] for r in rows} == artist_ids
