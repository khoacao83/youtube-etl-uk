## Youtube ETL Top 100 UK

Hệ thống ETL thu thập video, bình luận công khai và lịch sử chỉ số của 100 nghệ sĩ phổ biến tại thị trường UK, lưu vào BigQuery.

> Top 100 artists popular in the United Kingdom market, selected from YouTube Charts for one fixed weekly period.

## Mục tiêu
- Danh mục cố định 100 nghệ sĩ từ YouTube Charts UK Weekly Top Artists, mỗi nghệ sĩ map tới kênh YouTube chính thức đã xác minh.
- Thu thập video từ uploads playlist, metadata và chỉ số qua `videos.list`, comment công khai theo chính sách lấy mẫu.
- Lưu snapshot chỉ số video mỗi ngày UTC; chạy lại an toàn, không trùng bản ghi.
- Chạy tự động 07:00 và 23:00 giờ Việt Nam, không vượt ngân sách quota ngày.

## Phạm vi
- **Trong phạm vi**: 100 nghệ sĩ của một tuần chart cố định; video, comment công khai và thống kê của các kênh đã xác minh.
- **Ngoài phạm vi**: toàn bộ comment của mọi video lịch sử; dữ liệu ngoài video, comment công khai và thống kê; video của kênh không thuộc danh mục đã xác minh; kênh "- Topic" (xem Channel Scope).
- "UK" là thị trường bảng xếp hạng, không phải quốc tịch nghệ sĩ.

## Data Source
- **Chart**: [YouTube Charts UK Weekly Top Artists](https://charts.youtube.com/charts/TopArtists/gb/weekly)
- **Week**: 2026-11-13 đến 2026-11-19 (cố định trong suốt project)
- **source_method**: manual_copy
- **Evidence**: `docs/evidence/chart_20262412.png`
- **Danh mục**: `data/artists.csv` (100 dòng) → `clean.artists`; `data/artist_channels.csv` → `clean.artist_channels`
- YouTube Data API v3 chỉ dùng để xác minh kênh và đọc video, comment, thống kê; API không có endpoint trả Top 100.

## Channel Scope
- **Quyết định**: không đưa kênh tự sinh "Artist - Topic" vào phạm vi mặc định (theo mục 3.2 kế hoạch v2).
- **Lý do**: kênh Topic do YouTube tự tạo, chứa audio tự động của toàn bộ catalogue nên số video phình mạnh, tốn quota mà không phản ánh kênh do nghệ sĩ vận hành.
- **Kênh được đưa vào**: `PRIMARY` (Official Artist Channel hoặc kênh được link từ trang chính thức), `VEVO` (nếu là nơi đăng MV chính thức), `SECONDARY`.
- **Thực thi**: `verify-channels` gán `REJECTED` cho mọi kênh có tên kết thúc bằng "- Topic"; danh mục nằm ở `data/artist_channels.csv`.

## Data Retention
Chi tiết và căn cứ chính sách: `docs/data_retention.md`.

| Bảng | Thời hạn |
|---|---|
| `clean.artists`, `clean.artist_channels` | Không giới hạn (danh mục) |
| `clean.videos` | Làm mới mỗi 25 ngày (tối đa 30 ngày) |
| `clean.comments` | 30 ngày theo `fetched_at`, xóa khi bản gốc bị gỡ; `author_hash` băm SHA-256 kèm salt; lọc PII trước khi lưu `raw.api_responses` |
| `clean.video_stats_history` | 30 ngày (partition expiration theo `snapshot_date`), một snapshot mỗi ngày UTC |
| `raw.api_responses` | 30 ngày (partition expiration) |
| `raw.staging_*` | 7 ngày |

## Setup
Yêu cầu: Python ≥ 3.11, `gcloud`, `bq`, quyền vào GCP project của dự án.

```bash
# 1. Môi trường Python
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
pip install -e .

# 2. Cấu hình: sao chép rồi điền GCP_PROJECT, YOUTUBE_API_KEY_SECRET và AUTHOR_HASH_SALT (ít nhất 32 ký tự)
cp .env.example .env

# 3. Xác thực Google Cloud cho máy local
gcloud auth application-default login

# 4. Kiểm tra
pytest test
python -m youtube_etl --help
```

API key nằm trong Secret Manager (`youtube-api-key`), không đặt trong repo hay `.env` trên môi trường prod.

## Commands
| Lệnh | Việc làm |
|---|---|
| `python -m youtube_etl init-schema` | Tạo hoặc cập nhật bảng BigQuery từ `sql/0*.sql` |
| `python -m youtube_etl load-catalogue` | `data/artists.csv` → staging → MERGE `clean.artists` |
| `python -m youtube_etl smoke-channel --handle @eminem` | Gọi thử `channels.list`, ghi `raw.api_responses` |
| `python -m youtube_etl verify-channels` | T2: `channels.list` theo batch 50, cập nhật `artist_channels.csv`, MERGE `clean.artist_channels` |
| `python -m youtube_etl load-channels` | Nạp lại `artist_channels.csv` không gọi API |
| `python -m youtube_etl check-channels` | So số đếm theo `status` giữa CSV và BigQuery |
| `python -m youtube_etl run --env dev --artist-id <ids>` | Chạy các pipeline `stats`, `videos`, `comments` theo ngân sách quota và ghi `raw.pipeline_runs` |
