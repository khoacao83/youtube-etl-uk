# Big Project — YouTube ETL cho Top 100 nghệ sĩ tại thị trường UK (v2)

> Phiên bản 2 bổ sung: ngân sách quota, chính sách lấy mẫu comment, kênh phụ `search.list` có kiểm soát, checkpoint theo transaction, quy tắc snapshot cho hai lượt chạy, refresh/xóa dữ liệu theo chính sách và các cải tiến vận hành.

## 1. Mục tiêu và phạm vi chốt

Xây mới hoàn toàn một hệ thống ETL YouTube độc lập, không dùng mã nguồn, dữ liệu, Google Cloud project hay hạ tầng của repository cũ.

Đầu ra chính là dữ liệu video, bình luận công khai và lịch sử chỉ số của **100 nghệ sĩ phổ biến tại thị trường United Kingdom trong một kỳ bảng xếp hạng cố định**. Nghệ sĩ có thể thuộc bất kỳ quốc gia nào. “UK” mô tả thị trường bảng xếp hạng, không phải quốc tịch nghệ sĩ.

Nguồn xếp hạng là [YouTube Charts UK Weekly Top Artists](https://charts.youtube.com/charts/TopArtists/gb/weekly). Trang này dùng để chốt danh sách 100 nghệ sĩ, thứ hạng và tuần xếp hạng. YouTube Data API v3 dùng để xác minh kênh, đọc video, bình luận và thống kê; API v3 không có endpoint trả trực tiếp Top 100 nghệ sĩ.

Quy ước phạm vi ghi nhất quán trong README và báo cáo: `Top 100 artists popular in the United Kingdom market, selected from YouTube Charts for one fixed weekly period`.

**Ngoài phạm vi (ghi rõ để tránh phình việc):** thu thập toàn bộ comment của mọi video lịch sử; dữ liệu ngoài video, comment công khai và thống kê; video của kênh không thuộc danh mục đã xác minh.

## 2. Tiêu chí hoàn thành

- Có đúng 100 nghệ sĩ, một tuần xếp hạng, thứ hạng, URL nguồn và thời điểm lấy danh mục.
- Mỗi nghệ sĩ có ít nhất một kênh `VERIFIED`, hoặc nằm trong backlog `PENDING_REVIEW` có lý do và ứng viên được ghi nhận.
- Thu thập video từ uploads playlist của kênh, bổ sung metadata và chỉ số qua `videos.list`, có phân loại video thường / Shorts / livestream.
- Thu thập comment threads và replies công khai **theo chính sách lấy mẫu ở mục 4.4**, ghi nhận rõ video tắt comment, không có comment, bị hoãn do quota hay lỗi kỹ thuật.
- Lưu snapshot chỉ số video, một bản ghi mỗi video mỗi ngày UTC, theo quy tắc ở mục 9.2.
- Chạy lại an toàn: không trùng bản ghi; dữ liệu và checkpoint được commit nguyên tử trong cùng transaction.
- Có hai lượt tự động lúc 07:00 và 23:00 giờ Việt Nam cùng log, `run_id`, số unit quota đã dùng và kết quả BigQuery đối chiếu được.
- Không vượt ngân sách quota ngày; khi chạm ngưỡng thì run kết thúc ở trạng thái `DEFERRED`, không phải `FAILED`.
- Có README, hướng dẫn triển khai, SQL kiểm tra chất lượng, ảnh hoặc log làm bằng chứng.

Trong 4 ngày đầu, hệ thống phải vận hành trên toàn bộ danh mục 100 nghệ sĩ và có dữ liệu thật. Lượng video lịch sử và comment có thể còn chờ do quota hoặc phân trang. Báo cáo phải nêu số thực tế đã hoàn thành, không thay bằng ước lượng.

## 3. Nguồn dữ liệu, danh mục và xác minh kênh

### 3.1. Chốt Top 100

1. Mở trang YouTube Charts UK Weekly Top Artists.
2. Chọn một tuần đã kết thúc và không thay đổi trong suốt project.
3. Dùng nút tải xuống của chart hoặc nhập bản xuất hợp lệ vào `data/artists.csv`. Chụp ảnh trang chart làm bằng chứng.
4. Chuẩn hóa các cột `artist_id`, `rank`, `artist_name`, `chart_week_start`, `chart_week_end`, `source_url`, `fetched_at`, và nếu có thì `chart_artist_url` (link trang nghệ sĩ trên Charts).
5. Kiểm tra: đúng 100 dòng, rank 1–100 không trùng, không trùng `artist_id`, cảnh báo khi trùng hoặc gần trùng tên.

`artist_id` là slug ổn định do project sinh ra (ví dụ `uk-2026w46-007-ed-sheeran`) và không đổi trong suốt project.

### 3.2. Xác minh kênh: ba tầng

Việc xác minh đi theo ba tầng từ rẻ đến đắt. Tầng sau chỉ được dùng khi tầng trước không cho kết quả.

| Tầng | Cách làm | Chi phí quota | Kết quả được phép ghi |
|---|---|---|---|
| T1 — Bằng chứng chính thức | Link kênh từ trang nghệ sĩ trên YouTube Charts, website chính thức hoặc mạng xã hội chính thức của nghệ sĩ | 0 | Ứng viên kèm URL bằng chứng |
| T2 — Xác minh qua API | `channels.list` theo `id` hoặc `forHandle` cho ứng viên T1 hoặc handle đã biết | 1 unit/lệnh | `VERIFIED` nếu khớp tên, mô tả và có uploads playlist |
| T3 — Kênh phụ `search.list` | Chỉ chạy khi T1/T2 thất bại, xem mục 3.3 | 100 unit/lệnh | Chỉ `PENDING_REVIEW`, không bao giờ tự `VERIFIED` |

Lưu kết quả vào `data/artist_channels.csv` gồm `artist_id`, `channel_id`, `channel_title`, `uploads_playlist_id`, `channel_role` (`PRIMARY`, `VEVO`, `SECONDARY`), `verification_method` (`T1_OFFICIAL_LINK`, `T2_API`, `T3_SEARCH_REVIEWED`), `evidence_url`, `verified_at`, `status` (`VERIFIED`, `PENDING_REVIEW`, `NEEDS_DISCOVERY`, `REJECTED`, `UNAVAILABLE`), `notes`.

Quy tắc chọn kênh:

- Ưu tiên Official Artist Channel hoặc kênh được liên kết từ trang chính thức. Ghi lý do chọn vào `notes`.
- Kênh VEVO đưa vào với `channel_role = VEVO` nếu đó là nơi đăng MV chính thức của nghệ sĩ.
- Kênh tự sinh “Artist - Topic” **không đưa vào** phạm vi mặc định, vì chứa audio tự động và có thể làm số video phình mạnh. Ghi quyết định này trong README.
- Kết quả tìm kiếm đơn thuần không phải bằng chứng cuối cùng. Khi mơ hồ, để `PENDING_REVIEW`.

### 3.3. Kênh phụ `search.list`: triển khai sẵn, chỉ hoạt động khi cần

`search.list` được code, test và triển khai cùng hệ thống như một **đường dự phòng**, nhưng mặc định không tiêu quota. Nó chỉ chạy khi có điều kiện kích hoạt và còn ngân sách riêng.

**Điều kiện kích hoạt.** Phải có ít nhất một điều kiện:

1. Nghệ sĩ ở trạng thái `NEEDS_DISCOVERY`: T1 không tìm được link chính thức và T2 không xác minh được ứng viên nào.
2. Kênh đang `VERIFIED` bị `channels.list` trả rỗng (kênh bị xóa, đổi hoặc chấm dứt). Kênh chuyển sang `UNAVAILABLE`, nghệ sĩ chuyển sang `NEEDS_DISCOVERY`.
3. Người vận hành gọi thủ công: `python -m youtube_etl run --task discovery --artist-id <id>`.

**Giới hạn cứng** (đặt trong biến môi trường):

| Biến | Mặc định | Ý nghĩa |
|---|---|---|
| `SEARCH_FALLBACK_ENABLED` | `true` | Tắt hẳn kênh phụ khi cần (`false`) |
| `SEARCH_DAILY_UNIT_CAP` | `1000` | Tối đa 10 lệnh `search.list` mỗi ngày quota |
| `SEARCH_MAX_CALLS_PER_ARTIST` | `2` | Mỗi nghệ sĩ tối đa 2 lệnh trong một chu kỳ discovery |
| `SEARCH_COOLDOWN_DAYS` | `7` | Không tìm lại cùng một nghệ sĩ trong 7 ngày nếu đã có ứng viên chờ duyệt |

**Cách chạy:**

1. Gọi `search.list` với `part=snippet`, `type=channel`, `q=<artist_name>`, `maxResults=10`. Nếu chưa ra ứng viên hợp lý, lệnh thứ hai dùng biến thể tên (bỏ dấu, thêm “official” hoặc “VEVO”).
2. Gom `channel_id` ứng viên rồi gọi `channels.list` một lần theo batch (1 unit) để lấy `snippet`, `statistics`, `contentDetails`, handle.
3. Chấm điểm ứng viên theo độ khớp tên/handle, số subscriber, số video và mô tả có nhắc tên nghệ sĩ. Ghi điểm và lý do.
4. Ghi toàn bộ ứng viên vào `raw.channel_candidates`, trạng thái `PENDING_REVIEW`.
5. Người duyệt xác nhận, cập nhật `artist_channels.csv` với `verification_method = T3_SEARCH_REVIEWED` và `evidence_url`, rồi nạp lại danh mục.

**Vị trí trong thứ tự ưu tiên quota:** discovery chạy sau stats và video mới, trước backlog comment. Ngân sách search tách riêng và không được mượn phần của stats. Khi không có nghệ sĩ nào cần discovery, task này kết thúc ngay với 0 unit và ghi log `SKIPPED_NOT_NEEDED`.

## 4. Ngân sách quota

### 4.1. Chi phí theo endpoint

Số liệu theo tài liệu quota hiện hành. Kiểm tra lại trên Google Cloud Console khi tạo project.

| Endpoint | Unit/lệnh | Kết quả tối đa/lệnh | Dùng cho |
|---|---|---|---|
| `channels.list` | 1 | 50 ID | Xác minh kênh, lấy uploads playlist |
| `playlistItems.list` | 1 | 50 item | Liệt kê video của kênh |
| `videos.list` | 1 | 50 ID | Metadata và statistics |
| `commentThreads.list` | 1 | 100 thread | Comment cấp đầu và vài reply đính kèm |
| `comments.list` | 1 | 100 reply | Reply còn thiếu |
| `search.list` | 100 | 50 kết quả | Chỉ kênh phụ discovery |

### 4.2. Ngày quota và hai lượt chạy

- Quota mặc định 10.000 unit/ngày, reset lúc 00:00 giờ Pacific, tức khoảng 15:00 giờ Việt Nam vào mùa đông (PST) và 14:00 vào mùa hè (PDT).
- Lượt 23:00 và lượt 07:00 sáng hôm sau **cùng nằm trong một ngày quota**. Ngân sách được chia như sau:

| Hạng mục | Tỷ lệ ngày quota |
|---|---|
| Dự phòng an toàn (không bao giờ dùng) | 10% |
| Lượt 23:00 — trần tối đa | 45% |
| Lượt 07:00 — phần còn lại đến trần 90% | ~45% |
| Trong đó search.list (khi được kích hoạt) | ≤ 10%, nằm trong phần của lượt chạy |

- Module `quota.py` tính `quota_day` theo giờ Pacific, đọc tổng unit đã dùng trong `raw.pipeline_runs` cùng `quota_day`, rồi cấp ngân sách cho run.
- Gặp lỗi 403 `quotaExceeded` thì dừng mọi task gọi API, commit phần đã xong và kết thúc `DEFERRED`.

### 4.3. Thứ tự ưu tiên trong một run

1. **Stats snapshot** cho mọi video đã biết (rẻ, nhạy thời gian). Chỉ chạy nếu ngày UTC hiện tại chưa có snapshot (mục 9.2).
2. **Video mới**: quét đầu uploads playlist của mọi kênh `VERIFIED`, dừng khi gặp video đã biết.
3. **Discovery** (`search.list`) nếu có nghệ sĩ `NEEDS_DISCOVERY`.
4. **Comment tầng A**: video đăng trong 30 ngày gần nhất.
5. **Backlog video lịch sử**: tiếp tục phân trang uploads playlist bằng page token trong checkpoint.
6. **Comment tầng B**: mẫu trên video lịch sử.
7. **Refresh/kiểm tra khả dụng** cho video cũ (mục 14).

Bước 2 đến 6 phân bổ **xoay vòng theo nghệ sĩ** (round-robin, bắt đầu từ nghệ sĩ bị dừng ở run trước). Như vậy quota không bị dồn hết vào nghệ sĩ hạng đầu.

### 4.4. Chính sách lấy mẫu comment

Thu toàn bộ comment là không khả thi: một MV lớn có thể có hàng triệu comment, tức hàng nghìn unit cho một video. Chính sách:

| Tầng | Phạm vi video | Cách lấy | Trần mỗi run |
|---|---|---|---|
| A — Đầy đủ có giới hạn | Video đăng ≤ 30 ngày | `order=time`, incremental, dừng khi gặp `published_at` ≤ watermark | 20 trang/video |
| B — Mẫu | Top 5 video theo view mỗi nghệ sĩ, ngoài tầng A | `order=relevance`, lấy một lần | 3 trang/video |

- Mỗi comment ghi `sample_mode` (`FULL_RECENT` hoặc `RELEVANCE_SAMPLE`) để báo cáo không hiểu nhầm là độ phủ đầy đủ.
- Reply: `commentThreads` chỉ đính kèm vài reply. Chỉ gọi `comments.list?parentId=` ở **tầng A** khi `totalReplyCount` lớn hơn số reply đã nhận, tối đa 2 trang mỗi thread và **trần 10 lệnh `comments.list` mỗi video**; **tầng B đặt 0 lệnh `comments.list`** (chỉ giữ reply đính kèm sẵn).
- Lọc bỏ tên, ảnh đại diện, URL và ID kênh của tác giả trước khi nạp `raw.api_responses`; từ chối lấy comment nếu `AUTHOR_HASH_SALT` rỗng.
- Ghi `comment_fetch_status` theo video: `COMPLETE`, `PARTIAL_CAPPED`, `DISABLED`, `NO_COMMENTS`, `DEFERRED_QUOTA`, `ERROR`.

### 4.5. Ước lượng để kiểm tra trên D3

Gọi `V` là tổng số video của các kênh đã xác minh.

| Việc | Công thức | Ví dụ V = 30.000 |
|---|---|---|
| Quét uploads lần đầu | V / 50 | ~600 unit |
| Metadata lần đầu | V / 50 | ~600 unit |
| Stats mỗi ngày | V / 50 | ~600 unit |
| Comment tầng B một lượt | 100 nghệ sĩ × 5 video × 3 trang | ~1.500 unit |

Trên D3, thay `V` bằng số thật sau khi test 10 nghệ sĩ và cập nhật bảng này trong báo cáo.

## 5. Kiến trúc mục tiêu

```mermaid
flowchart LR
    CH["YouTube Charts UK\nChốt một tuần Top 100"] --> CAT["Danh mục nghệ sĩ\nvà kênh đã xác minh"]
    GIT["Repository GitHub mới\nPython, SQL, tests, systemd"] --> VM
    subgraph VM["Compute Engine mới"]
        T["systemd timer\n07:00 và 23:00 ICT"] --> ETL["ETL runner\nQuota budget → Stats → Video → Discovery → Comment → Refresh"]
        SM["Secret Manager\nAPI key"] -.-> ETL
    end
    CAT --> ETL
    YT["YouTube Data API v3\nlist endpoints"] <-->|"1 unit/lệnh"| ETL
    YS["search.list\nkênh phụ, có trần riêng"] -.->|"Chỉ khi NEEDS_DISCOVERY"| ETL
    subgraph BQ["BigQuery trong GCP project mới"]
        R["Raw và staging\nload job, partition có hạn"]
        C["Clean\nnghệ sĩ, kênh, video, comment, stats"]
        S["Checkpoint, ứng viên kênh\nvà nhật ký lượt chạy"]
    end
    ETL -->|"Load job"| R
    ETL -->|"Transaction: MERGE clean + checkpoint"| C
    ETL <-->|"Đọc tiến độ, quota đã dùng"| S
    C --> QA["SQL kiểm tra và báo cáo"]
    S --> QA
    ETL -->|"journald → Cloud Logging"| MON["Cảnh báo khi FAILED"]
```

Môi trường gồm một GCP project mới, BigQuery, Compute Engine, YouTube Data API v3, Secret Manager, service account gắn VM và API key cho YouTube. Không đưa secret vào Git. Tham khảo [Compute Engine service accounts](https://docs.cloud.google.com/compute/docs/access/service-accounts).

**Quyền service account tối thiểu:** `roles/bigquery.jobUser` ở cấp project; `roles/bigquery.dataEditor` ở cấp hai dataset của project; `roles/secretmanager.secretAccessor` trên đúng secret API key; `roles/logging.logWriter`.

## 6. Cấu trúc repository

```text
youtube-etl-uk/
├── README.md
├── pyproject.toml
├── requirements.txt
├── .env.example
├── .gitignore
├── data/
│   ├── artists.csv
│   └── artist_channels.csv
├── src/youtube_etl/
│   ├── __main__.py
│   ├── config.py
│   ├── api.py            # client, retry/backoff, đếm unit theo endpoint
│   ├── quota.py          # quota_day theo giờ Pacific, cấp ngân sách cho run và task
│   ├── warehouse.py      # load job, transaction MERGE + checkpoint
│   ├── checkpoint.py
│   ├── runner.py         # run lock, run_id, thứ tự ưu tiên, round-robin
│   └── pipelines/
│       ├── catalogue.py
│       ├── discovery.py  # kênh phụ search.list
│       ├── videos.py
│       ├── comments.py
│       ├── stats.py
│       └── refresh.py    # kiểm tra khả dụng, xóa theo chính sách
├── sql/
│   ├── 001_schema.sql
│   ├── 002_video_comments_stats.sql
│   ├── 003_runs_checkpoints_candidates.sql
│   └── quality_checks.sql
├── deploy/systemd/
│   ├── youtube-etl.service
│   └── youtube-etl.timer
└── test/
    ├── fixtures/         # response API ghi sẵn, không tốn quota
    └── ...
```

Lệnh vận hành: `python -m youtube_etl run`. Các cờ:

- `--env dev|prod`
- `--task all|stats|videos|discovery|comments|refresh`
- `--artist-id`, `--max-artists`, `--max-videos`
- `--max-units`: trần quota cho lần chạy
- `--dry-run`: gọi API nhưng không ghi BigQuery
- `--offline`: dùng fixture, không gọi API

Local và VM chạy cùng codebase, chỉ khác biến môi trường.

## 7. Thiết kế dữ liệu

| Bảng | Khóa duy nhất | Partition / cluster | Mục đích |
|---|---|---|---|
| `clean.artists` | `artist_id + chart_week_start` | cluster `artist_id` | Top 100, thứ hạng, kỳ chart, nguồn, thời điểm lấy |
| `clean.artist_channels` | `artist_id + channel_id` | — | Kênh, vai trò, uploads playlist, trạng thái, căn cứ xác minh |
| `clean.videos` | `video_id` | cluster `artist_id, channel_id` | Metadata, `video_type`, `is_available`, `removed_at` |
| `clean.comments` | `comment_id` | partition `DATE(published_at)`, cluster `video_id` | Comment, reply, `parent_comment_id`, `sample_mode` |
| `clean.video_comment_status` | `video_id` | — | `comment_fetch_status`, số đã thu so với `commentCount` |
| `clean.video_stats_history` | `video_id + snapshot_date` | partition `snapshot_date` (hết hạn 30 ngày), cluster `artist_id, video_id` | View, like, comment count theo ngày UTC kèm `snapshot_ts` |
| `raw.api_responses` | `run_id + request_id` | partition `DATE(fetched_at)`, hết hạn 30 ngày | Response để đối soát, gồm `endpoint`, `units` |
| `raw.staging_*` | `run_id + batch_id` | partition theo ngày, hết hạn 7 ngày | Dữ liệu tạm trước MERGE |
| `raw.channel_candidates` | `artist_id + channel_id + discovered_run_id` | — | Ứng viên từ search.list, điểm, lý do, trạng thái duyệt |
| `raw.pipeline_checkpoints` | `task_type + entity_id` | — | Watermark, page token, trạng thái, lỗi gần nhất, `updated_run_id` |
| `raw.pipeline_runs` | `run_id` | partition `DATE(started_at)` | Thời gian, trạng thái, `quota_day`, unit theo endpoint & theo task (`units_by_task`), dòng xử lý, backlog |

**Cột bổ sung trong `clean.videos`:**
- `video_type`: `REGULAR`, `SHORT`, `LIVE`, `PREMIERE`, dựa trên `duration` và `liveBroadcastContent`.
- `is_available`, `last_checked_at`, `removed_at`.

**Trường audit cho mọi bảng clean:** `run_id`, `fetched_at`, `source_updated_at`, `load_timestamp`.

**Hạn chế đã biết.** Video gắn với nghệ sĩ qua kênh, nên collab/featuring chỉ quy về nghệ sĩ sở hữu kênh. Nếu cần quan hệ nhiều-nhiều, bổ sung bảng `clean.video_artists` ở giai đoạn sau.

**Khóa `artists`.** Có `chart_week_start` để mở rộng sang tuần khác mà không phải đổi schema. Trong project này chỉ có một tuần.

## 8. Quy tắc ghi và transaction

1. Gọi API và lưu response vào bộ nhớ của batch (gói **≥ 10 lệnh API/batch**, ví dụ 250–500 video hoặc 5 trang backlog, để tránh chạm trần 1.500 BigQuery load job/bảng/ngày).
2. Nạp `raw.api_responses` và `raw.staging_*` bằng **load job**, không dùng streaming insert. Load job không tốn phí, không vướng giới hạn DML với streaming buffer và có trần khoảng 1.500 lần nạp/bảng/ngày, nên batch phải đủ lớn.
3. Chạy một **multi-statement transaction**:

```sql
BEGIN TRANSACTION;
  MERGE clean.videos T USING raw.staging_videos S ON ... ;   -- lọc theo run_id + batch_id
  MERGE raw.pipeline_checkpoints T USING (...) S ON ... ;
COMMIT TRANSACTION;
```

4. Nếu transaction lỗi thì rollback toàn bộ. Checkpoint không thể tiến khi dữ liệu chưa ghi.
5. Chỉ một runner ghi tại một thời điểm (mục 9.1), nên không có transaction tranh chấp.

## 9. Lịch chạy và luồng xử lý

### 9.1. systemd

`youtube-etl.timer`:

```ini
[Timer]
OnCalendar=*-*-* 07,23:00:00 Asia/Ho_Chi_Minh
AccuracySec=1s
Persistent=true
Unit=youtube-etl.service
```

`youtube-etl.service`:

```ini
[Service]
Type=oneshot
User=etl
WorkingDirectory=/opt/youtube-etl-uk
EnvironmentFile=/etc/youtube-etl/env
ExecStart=/opt/youtube-etl-uk/.venv/bin/python -m youtube_etl run --task all --trigger timer $ETL_EXTRA_ARGS
TimeoutStartSec=6h
TimeoutStopSec=5min
SuccessExitStatus=75
```

- `Type=oneshot` ngăn hai instance chạy chồng nhau. Runner vẫn dùng thêm `flock` cho trường hợp chạy tay.
- Runner tự dừng mềm khi còn khoảng 15 phút trước `TimeoutStartSec`: commit batch hiện tại rồi ghi `DEFERRED`.
- `Persistent=true` chạy bù lượt bị lỡ khi VM khởi động lại.
- Cần kiểm tra `systemd --version`, vì cú pháp timezone trong `OnCalendar` phụ thuộc phiên bản. Nếu không hỗ trợ, đặt múi giờ VM là `Asia/Ho_Chi_Minh`.

### 9.2. Quy tắc snapshot theo ngày UTC

07:00 ICT là 00:00 UTC và 23:00 ICT là 16:00 UTC, nên **cả hai lượt cùng nằm trong một ngày UTC**.

- `snapshot_date` được tính **một lần** từ `run_started_at` (UTC) và truyền xuống mọi batch. Không tính lại theo giờ từng batch.
- Quy tắc là ghi lần đầu thắng (first-write-wins): MERGE chỉ `INSERT WHEN NOT MATCHED` theo `video_id + snapshot_date`.
- Lượt 07:00 là lượt sở hữu snapshot của ngày UTC mới. Lượt 23:00 chỉ bù cho video còn thiếu snapshot trong ngày đó, ví dụ video mới phát hiện hoặc video bị hoãn do quota.
- Nếu lượt 07:00 khởi động sớm vài giây (còn thuộc ngày UTC cũ), MERGE sẽ bỏ qua vì ngày cũ đã có snapshot. Lượt 23:00 sẽ bù cho ngày mới. Mọi trường hợp đều ghi `snapshot_ts` thật.

### 9.3. Luồng mỗi run

```mermaid
sequenceDiagram
    participant T as systemd timer
    participant E as ETL runner
    participant Y as YouTube API v3
    participant B as BigQuery
    T->>E: Kích hoạt lúc 07:00 hoặc 23:00
    E->>E: flock, sinh run_id, tính snapshot_date và quota_day
    E->>B: Ghi RUNNING, đọc checkpoint và unit đã dùng trong quota_day
    E->>E: Cấp ngân sách theo thứ tự ưu tiên
    loop Task: stats → video mới → discovery (nếu cần) → comment A → backlog → comment B → refresh
        E->>Y: Gọi API trong ngân sách task
        alt Response hợp lệ
            Y-->>E: Dữ liệu và page token
            E->>B: Load job raw và staging
            E->>B: Transaction MERGE clean + checkpoint
        else Hết ngân sách hoặc quotaExceeded hoặc gần timeout
            E->>B: Ghi DEFERRED, giữ phần đã commit
        else commentsDisabled hoặc không có dữ liệu
            E->>B: Ghi trạng thái nguyên nhân, không coi là lỗi
        else Lỗi tạm thời 429 hoặc 5xx
            E->>E: Retry tối đa 5 lần, exponential backoff có jitter
        end
    end
    E->>B: Chạy quality checks nhanh, ghi tổng unit, dòng, backlog
    E->>B: Hoàn tất SUCCESS, DEFERRED hoặc FAILED
```

## 10. Logic incremental theo pipeline

| Pipeline | Lần đầu | Lần sau | Checkpoint |
|---|---|---|---|
| Videos | Phân trang toàn bộ uploads playlist, chia qua nhiều run | Đọc từ đầu playlist, dừng khi gặp `video_id` đã biết | `newest_video_id`, `backlog_page_token`, `backlog_done` |
| Stats | Batch `videos.list` 50 ID | Như lần đầu, mỗi ngày UTC một lần | `last_snapshot_date` theo kênh |
| Comments A | `order=time` từ mới đến cũ | Dừng khi `published_at` ≤ watermark | `published_at` (chỉ đẩy khi chạm mốc cũ hoặc hết trang), `pending_newest`, `page_token` |
| Comments B | `order=relevance`, tối đa 3 trang | Không lấy lại, trừ khi được yêu cầu | `sample_done` |
| Discovery | Theo điều kiện ở mục 3.3 | Tuân thủ cooldown | `last_search_at`, `calls_used` |
| Refresh | — | Kiểm tra lại video có `last_checked_at` > 25 ngày | `last_checked_at` |

Ghi chú:

- Page token có thể hết hạn. Nếu token lỗi, quay lại từ đầu playlist và bỏ qua video đã có. Cách này tốn thêm vài unit nhưng không mất dữ liệu.
- Comment bị sửa (`updatedAt`) không phát hiện được với chi phí thấp. Đây là hạn chế đã biết.
- Video bị `videos.list` trả rỗng được đánh dấu `is_available = false` và ghi `removed_at`.

## 11. Kế hoạch triển khai 4 ngày

| Ngày | Việc làm | Điều kiện kết thúc |
|---|---|---|
| D1 | Repo, GCP project, API, Secret Manager, service account, BigQuery. Chốt chart, nhập Top 100. **Bắt đầu map kênh T1/T2 song song.** Tạo schema. | 100 nghệ sĩ trong BigQuery. Ít nhất 30 kênh `VERIFIED`. API và BigQuery kết nối được. |
| D2 | `config`, `api` (đếm unit), `quota`, `warehouse` (load job + transaction). Pipeline video, stats, comment tầng A. Test 1 rồi 3 nghệ sĩ. Hoàn tất map T1/T2 và đánh dấu `NEEDS_DISCOVERY`. | 3 nghệ sĩ có dữ liệu thật. Chạy lại không nhân bản. Danh mục kênh đã phân loại đủ 100. |
| D3 | Checkpoint, run lock, retry, round-robin, comment tầng B, **discovery (search.list)**, refresh, tests với fixture. Test 10 nghệ sĩ, đo unit thật. Dựng VM và timer trước 21:00. | Chạy tay thành công trên VM. Discovery xử lý được nghệ sĩ `NEEDS_DISCOVERY`. Có lượt 23:00 tự động. |
| D4 | Kiểm chứng 07:00, quality checks, duyệt ứng viên kênh, sửa lỗi, README, báo cáo, minh chứng. | Bằng chứng hai khung giờ, độ phủ thật, bảng quota thật, hồ sơ nộp bài. |

### Day 1 — nền móng và danh mục

- Khởi tạo Git repo, môi trường Python, `.gitignore`, `.env.example`, dependency, cấu trúc thư mục, CI chạy test offline.
- Tạo GCP project mới. Bật YouTube Data API v3, BigQuery API và Secret Manager API.
- Tạo API key giới hạn đúng YouTube Data API v3 và lưu vào Secret Manager.
- Tạo service account theo mục 5, cùng dataset `yt_uk_dev_raw`, `yt_uk_dev_clean` (và `yt_uk_prod_*` nếu tách môi trường).
- Tải chart, chuẩn hóa `artists.csv`, chạy kiểm tra số dòng, rank và trùng tên.
- Tạo `001_schema.sql`, nạp `clean.artists`.
- Map kênh T1 (link chính thức) và T2 (`channels.list`). Đây là việc thủ công, làm xen kẽ trong D1–D2.
- Xác nhận một API request và một BigQuery load + MERGE thành công.

### Day 2 — luồng thu thập cốt lõi

- Hoàn thiện `config.py`, `api.py` (timeout, retry, đếm unit theo endpoint), `quota.py`, `warehouse.py`, `runner.py`, structured log JSON.
- Tạo `002_video_comments_stats.sql` và `003_runs_checkpoints_candidates.sql`.
- `videos.py`: uploads playlist, phân trang, batch `videos.list`, `video_type`, transaction MERGE.
- `stats.py`: snapshot theo quy tắc mục 9.2.
- `comments.py`: tầng A, replies có điều kiện, `comment_fetch_status`.
- Test 1 rồi 3 nghệ sĩ. Chạy lại cùng input để chứng minh không nhân bản, rồi chạy SQL kiểm tra liên kết.
- Chốt danh mục kênh: mọi nghệ sĩ ở `VERIFIED`, `PENDING_REVIEW` hoặc `NEEDS_DISCOVERY`.

### Day 3 — độ bền, kênh phụ và triển khai

- Checkpoint theo kênh và video, run lock, trạng thái `RUNNING` / `SUCCESS` / `FAILED` / `DEFERRED`, backoff có jitter, dừng mềm trước timeout.
- Round-robin theo nghệ sĩ, comment tầng B.
- `discovery.py`: điều kiện kích hoạt, trần unit, cooldown, chấm điểm ứng viên, ghi `raw.channel_candidates`. Test trên 1–2 nghệ sĩ `NEEDS_DISCOVERY` thật, hoặc một nghệ sĩ giả lập bằng fixture nếu không có.
- `refresh.py`: kiểm tra khả dụng, đánh dấu video bị gỡ.
- Test ngắt giữa chừng (kill process giữa batch) rồi chạy lại: dữ liệu đã commit giữ nguyên, checkpoint không vượt dữ liệu chưa lưu.
- Test 10 nghệ sĩ: đo unit theo endpoint, tốc độ, tỷ lệ video tắt comment. Cập nhật bảng mục 4.5.
- Tạo VM, gắn service account, clone đúng commit, cấu hình `/etc/youtube-etl/env`, chạy tay.
- Cài service và timer, bật trước 21:00 giờ Việt Nam. Cấu hình log-based alert khi run `FAILED`.

### Day 4 — nghiệm thu và hồ sơ

- Kiểm tra log và BigQuery của lượt 23:00 hôm trước và lượt 07:00 cùng ngày, đối chiếu theo `run_id`. Xác nhận tổng unit của hai lượt không vượt 90% ngày quota.
- Chạy `quality_checks.sql`.
- Duyệt `raw.channel_candidates`, cập nhật các kênh `T3_SEARCH_REVIEWED`.
- Sửa lỗi còn lại. Nếu đổi logic thì test lại trên dataset dev rồi triển khai commit đã kiểm thử.
- Hoàn chỉnh README và thu minh chứng (mục 16).

## 12. Kiểm tra chất lượng bắt buộc

**Danh mục**
- `artists` có 100 dòng cho tuần đã chốt, rank 1–100 không trùng.
- Mọi nghệ sĩ có ít nhất một kênh `VERIFIED` hoặc nằm trong backlog có lý do.
- Không có kênh nào `VERIFIED` với `verification_method = T3_*` mà thiếu `evidence_url`.

**Toàn vẹn**
- Mọi video có `artist_id` và `channel_id` tồn tại trong bảng tương ứng.
- `video_id`, `comment_id`, `video_id + snapshot_date` không trùng.
- Reply có `parent_comment_id` tồn tại. Comment cấp đầu có `parent_comment_id` null.

**Checkpoint và run**
- Checkpoint không trỏ tới dữ liệu chưa có trong clean (đối chiếu `updated_run_id`).
- `pipeline_runs` kết thúc có tổng dòng, request, unit theo endpoint, lỗi và backlog hợp lý.
- Tổng unit theo `quota_day` ≤ 90% quota. Unit của search.list ≤ `SEARCH_DAILY_UNIT_CAP`.
- Chạy lại một batch không làm tăng số bản ghi unique ngoài dữ liệu mới thực sự.

**Độ phủ và độ tươi**
- Tỷ lệ video `is_available = true` có snapshot của ngày UTC gần nhất.
- Số giờ kể từ snapshot gần nhất (freshness).
- Tỷ lệ comment đã thu so với `commentCount` theo tầng A/B.
- Phân loại video không lấy được comment: `DISABLED`, `NO_COMMENTS`, `DEFERRED_QUOTA`, `ERROR`, `PARTIAL_CAPPED`.
- Độ phủ theo nghệ sĩ, để phát hiện nghệ sĩ bị bỏ đói quota.

## 13. Bảo mật

- Secret chỉ nằm trong Secret Manager hoặc file env trên VM với quyền `600`. Git chỉ chứa `.env.example`.
- API key giới hạn YouTube Data API v3. Nếu hạn chế theo IP thì VM phải có IP tĩnh, vì IP ephemeral đổi sau khi khởi động lại.
- Service account theo nguyên tắc tối thiểu (mục 5), chỉ truy cập dataset của project mới.
- VM không mở cổng thừa. SSH qua IAP hoặc OS Login.

## 14. Quota và tuân thủ chính sách

- Xử lý API data theo [YouTube API Services Developer Policies](https://developers.google.com/youtube/terms/developer-policies) (mục **III.E.4**): mọi dữ liệu lấy bằng API key (bao gồm cả `clean.video_stats_history`) chỉ giữ tối đa **30 ngày** (`STATS_RETENTION_DAYS = 30`, `partition_expiration_days = 30`; `REFRESH_AFTER_DAYS = 25`).
- Task `refresh` định kỳ kiểm tra lại video và kênh (đủ `PARTS`), và tự động chạy `purge` ở cuối mỗi run (xóa comment theo `fetched_at` kèm reply con, không đặt partition expiration trên `clean.comments`).
- `raw.api_responses` (đã lọc bỏ PII tác giả) và staging có partition expiration (30 và 7 ngày).
- Tối thiểu hóa dữ liệu cá nhân trong comment: chỉ lưu trường cần cho phân tích, hash `author_channel_id` bằng SHA-256 kèm `AUTHOR_HASH_SALT` (từ chối chạy nếu salt rỗng) và không lưu ảnh đại diện. README cần có một đoạn về xử lý dữ liệu cá nhân (UK GDPR là bối cảnh thị trường).
- Không thu thập ngoài phạm vi video, comment công khai và thống kê phục vụ project.

## 15. Rủi ro và quyết định xử lý

| Rủi ro | Cách xử lý |
|---|---|
| Không lấy được Top 100 qua API | Dùng bản xuất YouTube Charts làm nguồn danh mục chính thức |
| Không tìm được kênh qua T1/T2 | Kênh phụ `search.list` có trần riêng. Kết quả luôn `PENDING_REVIEW` và cần duyệt |
| search.list tiêu hết quota | Trần `SEARCH_DAILY_UNIT_CAP`, giới hạn mỗi nghệ sĩ, cooldown, có thể tắt bằng `SEARCH_FALLBACK_ENABLED=false` |
| Nghệ sĩ có nhiều kênh hoặc trùng tên | `channel_role`, `verification_method`, `evidence_url`. Không map tự động khi mơ hồ |
| Quota không đủ cho lịch sử và comment | Thứ tự ưu tiên, round-robin, chính sách lấy mẫu A/B, backlog qua nhiều run |
| Hai lượt chạy dùng chung một ngày quota | `quota.py` tính theo giờ Pacific, trần 45%/lượt, dự phòng 10% |
| Snapshot lệch ngày vì 07:00 ICT = 00:00 UTC | `snapshot_date` tính một lần lúc khởi động, quy tắc ghi lần đầu thắng, lượt 23:00 bù phần thiếu |
| Comment bị tắt hoặc hạn chế | Ghi trạng thái nguyên nhân, không coi là lỗi pipeline |
| Page token hết hạn | Quét lại từ đầu playlist, bỏ qua video đã có |
| VM hoặc mạng gián đoạn | Retry có giới hạn, transaction theo batch, `Persistent=true`, chạy lại idempotent |
| Lỗi không ai phát hiện | Log-based alert khi `FAILED`, kiểm tra freshness trong quality checks |
| Chính sách lưu trữ API | Task refresh, partition expiration, ghi rõ trong README |

## 16. Bằng chứng bàn giao

- Link repository mới và commit hash triển khai.
- Ảnh nguồn YouTube Charts, kỳ chart và file danh mục Top 100.
- Bảng xác minh kênh theo tầng T1/T2/T3, gồm số nghệ sĩ dùng `search.list` và kết quả duyệt.
- Schema BigQuery và kết quả truy vấn kiểm tra.
- Log local test 3 và 10 nghệ sĩ, kèm unit theo endpoint.
- Log VM chạy tay, `systemctl list-timers`, `journalctl` của lượt 07:00 và 23:00.
- Bảng quota thực tế theo `quota_day` và theo task.
- Bảng coverage: 100 nghệ sĩ, số kênh xác minh, video đã quét, video có stats hôm nay, video lấy comment theo tầng, video tắt comment, rows stats, backlog.
- README cùng báo cáo Word nêu kết quả thực tế, giới hạn quota, chính sách lấy mẫu và phần việc tiếp theo.

## 17. Trạng thái hiện tại

Tài liệu này là kế hoạch greenfield v2. Chưa có code, cloud resource hay dữ liệu nào được tạo. Bước tiếp theo theo thứ tự: tạo repository mới, tạo GCP project mới, chốt tuần chart, đọc lại Developer Policies về lưu trữ, dựng schema và bắt đầu map kênh T1/T2.
