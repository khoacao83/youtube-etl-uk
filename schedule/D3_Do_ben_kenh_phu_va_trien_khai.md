# Day 3 — Độ bền, kênh phụ và triển khai

> Thuộc kế hoạch `Big_Project_YouTube_ETL_Top_100_UK_v2.md`, đã đồng bộ theo đặc tả cuối trên Notion (*YouTube ETL UK: đặc tả D3 và D4*).

## Tổng quan ngày

| Mục | Nội dung |
|---|---|
| Mục tiêu | Hệ thống chịu được gián đoạn và cạn quota; có kênh phụ `search.list`; chạy được 10 nghệ sĩ; triển khai lên VM; lượt 23:00 tự động chạy |
| Input đầu ngày | Bàn giao D2 (`6f2b154`): ba pipeline chạy được, schema đầy đủ, số unit thật của 3 nghệ sĩ, **89 nghệ sĩ `VERIFIED`**, danh sách **11 nghệ sĩ `NEEDS_DISCOVERY`** |
| Output cuối ngày | Bị ngắt giữa chừng chạy lại vẫn đúng; có số quota thật của 10 nghệ sĩ; search dự phòng chạy được; VM chạy tay thành công; timer bật trước 21:00; lượt 23:00 tự chạy và có dòng trong `raw.pipeline_runs` |
| Ràng buộc cả ngày | Test nặng xong **trước 15:00 ICT**. Timer bật **trước 21:00**. **Không sửa code trực tiếp trên VM** |
| Thời lượng | ~10 giờ (kết thúc sau lượt 23:00) |

### Bốn quyết định đã chốt trước D3

| Hạng mục | Quyết định chốt | Lý do |
|---|---|---|
| 1. Retention `video_stats_history` | **`STATS_RETENTION_DAYS = 30`**, đặt `partition_expiration_days = 30`; **`REFRESH_AFTER_DAYS = 25`** | Chính sách YouTube mục **III.E.4** không cho giữ quá 30 ngày với thống kê lấy bằng API key; để dư 5 ngày phòng thiếu quota |
| 2. Quota `search.list` | **`100` unit/lệnh**, trừ vào hạn mức chung 10.000 unit/ngày (`SEARCH_DAILY_UNIT_CAP = 1000`, tối đa 10 lệnh/ngày) | Đã chốt theo quota thực tế của project |
| 3. Môi trường VM | Tách **`prod` (`yt_uk_prod_*`)** trên VM; sau 15:00 ICT local dùng tối đa **1.000 unit** | Tránh local và VM ghi chồng nhau và tránh tranh khóa cục bộ; 1.000 unit đúng bằng 10% dự phòng |
| 4. Trần gọi reply (`comments.list`) | Tầng A tối đa **10 lệnh/video**, tầng B **0 lệnh** (chỉ giữ inline reply) | Chặn trường hợp 1 video tầng A đốt tới 4.000 unit hoặc tầng B đốt 600 unit |

> **Lưu ý ngày quota:** quota reset lúc 15:00 giờ Việt Nam (mùa đông PST). Test buổi sáng tính vào ngày quota cũ. Từ 15:00 trở đi, mọi test buổi chiều, lượt 23:00 và lượt 07:00 hôm sau dùng chung 9.000 unit:
>
> | Test sau 15:00 đã dùng | Lượt 23:00 được tối đa | Lượt 07:00 còn tối đa |
> |---|---|---|
> | 0 | 4.500 | 4.500 |
> | 1.000 | 4.500 | 3.500 |
> | 3.000 | 4.500 | 1.500 |

## Lịch gợi ý

| Khung giờ | Việc |
|---|---|
| Đầu ngày | 3.0 Sửa trước khi bắt đầu |
| 08:30–10:00 | 3.1 Checkpoint, khóa chạy (`flock`), dừng mềm |
| 10:00–10:45 | 3.2 Thứ tự ưu tiên và xoay vòng theo nghệ sĩ |
| 10:45–11:30 | 3.3 Test ngắt giữa chừng |
| 11:30–12:30 | 3.4 Test 10 nghệ sĩ và đo quota (xong trước 15:00) |
| 13:30–14:15 | 3.5 Comment tầng B |
| 14:15–15:30 | 3.6 Kênh phụ discovery (`search.list`) |
| 15:30–16:15 | 3.7 Refresh và `purge` |
| 16:15–16:45 | 3.8 Test offline và CI |
| 16:45–18:30 | 3.9 Tạo VM, cài đặt, chạy tay |
| 18:30–20:30 | 3.10 systemd timer, Ops Agent và cảnh báo (xong trước 21:00) |
| 23:00–23:30 | 3.11 Theo dõi lượt 23:00 |

---

## Task 3.0 — Sửa trước khi bắt đầu

**Còn phải làm trước khi vào 3.1 (tính trên commit cuối D2 `6f2b154`):**

- [ ] `pyproject.toml`: thêm `google-cloud-bigquery` vào `dependencies` (nếu thiếu thì `pip install -e .` trên VM xong vẫn lỗi import).
- [ ] `.gitignore`: sửa `*/json` thành `*.json`, thêm ngoại lệ `!test/fixtures/**/*.json` (và `!floorplan/**/*.json` cho file đã track) để chặn lọt `key.json` lên repo công khai.
- [ ] `cli.py`: lệnh `run` bổ sung các cờ `--max-units`, `--deadline`, `--dry-run`, `--offline`, và `--task` nhận thêm `all` (cùng `videos_new`, `videos_backlog`, `discovery`, `comments_a`, `comments_b`, `refresh`).
- [ ] `.env.example` và `config.py`: đồng bộ theo quyết định đã chốt `STATS_RETENTION_DAYS=30`, `REFRESH_AFTER_DAYS=25`.

**Đã sửa ngày 01/01/2027, sau khi rà soát D1–D2:**

- [x] `rows_by_table` lấy đúng số dòng từng câu MERGE ghi được, gồm cả `clean.video_stats_history`; đã đối chiếu khớp `COUNT(*)` theo `run_id`.
- [x] Xử lý lỗi API: `NotFound` ở một kênh chỉ ghi `errors_by_type` rồi chạy tiếp; retry 403 `rateLimitExceeded`; 400 `invalidPageToken` thì quét lại từ đầu.
- [x] `comments.py`: trần **10 lệnh `comments.list`/video**, **lọc bỏ tên/ảnh/ID tác giả** trước khi nạp `raw.api_responses`, từ chối chạy khi `AUTHOR_HASH_SALT` ngắn hơn 32 ký tự.
- [x] Dọn dữ liệu comment cũ trên dev và thu lại bằng salt mới (chi tiết ở cuối Task 3.0).
- [x] Toàn bộ lỗi và phần tối ưu trong hai bảng dưới đây.

| # | Mức | Lỗi tìm thấy | Cách xử lý |
|---:|---|---|---|
| 1 | Ưu tiên | Salt trong `.env` trùng giá trị mẫu trên repo công khai, ai cũng dò ngược được `author_hash` | `.env.example` để trống; `require_salt()` dừng run trước khi tốn quota; đã tạo salt mới cho máy local |
| 2 | Ưu tiên | 42 response comment trong `raw.api_responses` còn tên và ID người bình luận | `strip_author()` bỏ mọi trường `author*` trước khi nạp; 42 dòng cũ đã dọn |
| 3 | Ưu tiên | `--artist-id ""` bị hiểu thành chạy tất cả nghệ sĩ | Báo lỗi cú pháp, mã thoát `2` |
| 4 | Ưu tiên | Một playlist bị xóa làm dừng cả run | `ErrorGuard` ghi lỗi của kênh đó rồi chạy tiếp |
| 5 | Ưu tiên | Page token hỏng làm kênh hoặc video kẹt mãi | `InvalidPageToken`: bỏ token, quét lại từ đầu; trang toàn video đã lưu không tính vào trần trang |
| 6 | Ưu tiên | Hết quota giữa video làm mất các comment đã tải | Luôn lưu phần đã đọc kèm `page_token` và `pending_newest` |
| 7 | Ưu tiên | Lỗi DNS, SSL và 403 `rateLimitExceeded` không được retry | Đã retry; riêng lỗi chứng chỉ SSL thì dừng ngay |
| 8 | Vừa | Hơn 250 video mới giữa hai run thì phần vượt bị bỏ sót | `scan_new` mở lại backlog từ trang vừa đọc (log `videos_gap`) |
| 9 | Vừa | Báo `SUCCESS` dù mọi video đều lỗi, `artist_id` gõ sai, hoặc không có kênh `VERIFIED` | `FAILED`; 10 lỗi liên tiếp cũng dừng run để khỏi đốt quota |
| 10 | Vừa | Một comment cha bị xóa làm mất comment của cả video | Chỉ bỏ qua thread đó |
| 11 | Vừa | Video nằm ở hai kênh bị đổi chủ qua lại mỗi run | Kênh thu trước giữ video |
| 12 | Vừa | `verify-channels` ghi CSV trước khi kiểm tra; nạp cả handle chưa tra được | Kiểm tra trước khi ghi; chỉ nạp `channel_id` dạng `UC…` |
| 13 | Phát hiện thêm | API key nằm trên URL nên lọt vào log mỗi khi có lỗi HTTP | Gửi qua header `x-goog-api-key`; đã kiểm tra repo và lịch sử git, chưa lộ key nào |
| 14 | Phát hiện thêm | Video mới nằm dưới video cũ hơn trong playlist bị bỏ sót (có thật ở kênh Michael Jackson) | Lấy mọi ID chưa biết trong trang, không dừng ở ID đã biết đầu tiên |
| 15 | Phát hiện thêm | Video bị gỡ giữa hai run làm backlog bỏ sót video ở ranh giới trang, vì token playlist chỉ là số thứ tự | Checkpoint lưu token của trang **vừa đọc**, run sau đọc chồng 1 trang |

| Tối ưu | D2 | Hiện tại |
|---|---|---|
| Thời gian trung bình mỗi lệnh API, tính cả ghi BigQuery | 8–9 giây | 1,2–1,3 giây |
| Snapshot stats mỗi ngày cho 40.530 video của 89 kênh (ước tính) | 853 unit, khoảng 2 giờ | 811 unit, khoảng 17 phút |
| Ghi BigQuery | 1 load job mỗi bảng cho từng lệnh API | 1 load job cho ít nhất 10 lệnh: 9.000 unit/ngày cần tối đa khoảng 900 job/bảng (trần 1.500) |
| `comments.list` mỗi video | Tới khoảng 4.000 unit | Tối đa 10 unit, ưu tiên thread thiếu nhiều reply nhất |
| Truy vấn đầu task `videos` | 2 truy vấn mỗi kênh | 2 truy vấn cho cả run |

*Cách đo: YouTube API thật, ghi vào bảng tạm của BigQuery session nên dataset dev không đổi. Stats 1.208 video: 25 lệnh trong 31 giây; videos: 28 lệnh trong 33 giây; comments: 24 lệnh trong 32 giây.*

**Giới hạn đã biết, chưa xử lý:**

- Reply mới trong thread cũ không được thu, vì tầng A dừng ở `published_at` của comment gốc.
- Nếu `videos.list` trả thiếu video do sự cố phía YouTube, video bị đánh dấu nhầm `is_available = false` (xem Task 3.7).

**Dọn dữ liệu comment trên dev (đã chạy 01/01/2027):** 42 response không còn trường `author*`, giữ nguyên số dòng và số unit. 2.180 comment băm bằng salt mẫu đã xóa; run `20270101T060124Z-44b770` thu lại 1.932 comment của 6 video tầng A, tốn 29 unit. 347 comment thuộc 3 video đã quá 30 ngày không thu lại. Câu lệnh đã dùng:

```sql
CREATE TEMP FUNCTION strip_author(j STRING) RETURNS STRING LANGUAGE js AS r"""
  return JSON.stringify(JSON.parse(j, (k, v) => k.startsWith('author') ? undefined : v));
""";
UPDATE `yt_uk_dev_raw.api_responses`
SET response_json = PARSE_JSON(strip_author(TO_JSON_STRING(response_json)))
WHERE endpoint IN ('commentThreads.list', 'comments.list');

DELETE FROM `yt_uk_dev_raw.staging_comments` WHERE TRUE;
DELETE FROM `yt_uk_dev_raw.staging_video_comment_status` WHERE TRUE;
DELETE FROM `yt_uk_dev_clean.comments` WHERE TRUE;
DELETE FROM `yt_uk_dev_clean.video_comment_status` WHERE TRUE;
DELETE FROM `yt_uk_dev_raw.pipeline_checkpoints` WHERE task_type = 'comments_a';
```

*(Các mục đã hoàn thành sẵn ở D2 `6f2b154`: sửa `pipelines/stats.py`, đồng bộ tên biến `RAW_RETENTION_DAYS`/`REFRESH_AFTER_DAYS`, thêm `--env` và `--artist-id` vào `cli.py`, hoàn thiện & pass `test/test_warehouse_integration.py`, đạt 89/100 nghệ sĩ `VERIFIED` và push lên `main`.)*

---

## Task 3.1 — Checkpoint, khóa chạy và dừng mềm (08:30–10:00)

- **Input:** Checkpoint của run trước; giờ bắt đầu run; tín hiệu `SIGTERM` từ systemd.
- **Output:** Checkpoint mới ghi cùng transaction với dữ liệu; trạng thái cuối của run; mã thoát của tiến trình.
- **File:** `checkpoint.py` (mới), `runner.py`, `cli.py`, `sql/merge_checkpoint.sql`.

**Giao diện hàm chính**
```python
# checkpoint.py
def get(task_type: str, entity_id: str) -> dict | None:
    """Trả {"watermark": dict, "page_token": str | None, "status": str}, hoặc None nếu chưa có."""

def build_merge(checkpoints: list[dict]) -> tuple[str, dict]:
    """Trả (câu MERGE, tham số) để đưa vào commit_batch. Không tự chạy SQL."""

# runner.py
def acquire_lock(path: str):
    """Trả file đang giữ khóa, hoặc None nếu tiến trình khác đang giữ."""

def should_stop(ctx) -> str | None:
    """Trả "DEADLINE", "SIGTERM" hoặc None. Gọi trước mỗi batch."""
```

**Bảng trạng thái run và mã thoát**

| Chuyện xảy ra | Trạng thái run | Mã thoát |
|---|---|---:|
| Làm hết việc đến hạn | `SUCCESS` | `0` |
| Hết ngân sách, YouTube báo hết quota, gần hết giờ, hoặc nhận `SIGTERM` | `DEFERRED` | `0` |
| Lỗi chưa được phân loại | `FAILED` | `1` |
| Tiến trình khác đang chạy | Không ghi dòng nào, chỉ log `LOCKED` | `75` |

**Ràng buộc**
- Checkpoint **chỉ được ghi bên trong `commit_batch`**, không có hàm nào tự ghi ngoài transaction.
- `build_merge()` phải ghi được **nhiều dòng checkpoint** trong một transaction (một batch comment gồm nhiều video, cộng thêm `runner_cursor`). **Đã xong ở 3.0**, cùng `get_many()` đọc nhiều entity bằng một truy vấn; `checkpoint.py` chỉ còn thiếu `get()`.
- Lấy khóa `fcntl.flock` (`/var/lock/youtube-etl.lock` trên VM, `/tmp/youtube-etl.lock` ở local) **trước `start_run()`** để run bị khóa không tạo dòng `RUNNING` và không tốn unit. Khóa chỉ có tác dụng trong một máy.
- Chỉ kiểm tra dừng (`should_stop`) **giữa hai batch**, không dừng giữa batch.
- Khi nhận `SIGTERM`, chỉ bật cờ dừng rồi để batch hiện tại làm nốt; systemd service cần `TimeoutStopSec=5min` (mặc định 90s dễ bị giết sớm).
- Mốc dừng mềm mặc định: giờ bắt đầu + **5 giờ 45 phút** (15 phút trước `TimeoutStartSec=6h`).

**Done khi**
- Chạy hai tiến trình cùng lúc: tiến trình thứ hai thoát mã `75` và `pipeline_runs` không có thêm dòng.
- `kill -TERM` giữa run cho trạng thái `DEFERRED` (exit `0`), batch đang chạy đã commit đủ.

---

## Task 3.2 — Thứ tự ưu tiên và xoay vòng theo nghệ sĩ (10:00–10:45)

- **Input:** `run_cap` của run; danh sách kênh `VERIFIED`; con trỏ `runner_cursor` của run trước.
- **Output:** Trần unit động của từng task; con trỏ mới; số việc còn lại trong `pipeline_runs.backlog`; cột `units_by_task` trong `raw.pipeline_runs`.
- **File:** `runner.py`, `quota.py`, `pipelines/videos.py`, `sql/003_run_checkpoint_candidate.sql`.

**Thứ tự ưu tiên và công thức chia ngân sách động**
- Thứ tự cố định: `stats` → `videos_new` → `discovery` → `comments_a` → `videos_backlog` → `comments_b` → `refresh`.
- Tỷ lệ tính trên **phần ngân sách còn lại sau `stats`** (không tính trên `run_cap` để `stats` không lấn hết phần `refresh`):
  ```python
  cap = remaining * share[task] // sum(share[t] for t in tasks_not_started)
  ```
  Với tỷ lệ: `videos_new = 15`, `comments_a = 35`, `videos_backlog = 20`, `comments_b = 20`, `refresh = 10` (`stats` không chia lát trong `run_cap`; `discovery` dùng trần `search_cap` riêng).

**Kích thước mỗi lát (`step(ctx, artist) -> bool`)**

| Task | Một lát là |
|---|---|
| `videos_new` | Các trang đầu của mọi kênh thuộc nghệ sĩ, tối đa 5 trang mỗi kênh |
| `comments_a`, `comments_b` | 1 video |
| `videos_backlog` | 5 trang của một kênh, gộp thành 1 batch (≥ 10 lệnh API) |
| `stats`, `refresh` | Không xoay vòng, chạy theo lô 50 video (gom ≥ 10 lệnh/batch commit) |

**Ràng buộc**
- Phân loại `BudgetExhausted` thành 3 loại: `task`, `run`, `search`. Hết lát `task` hoặc `search` → **chuyển sang task tiếp theo**; hết `run` → dừng cả run với `DEFERRED`.
- Xoay vòng theo **nghệ sĩ (`artist_id`)**, không theo kênh (gộp kênh chính và VEVO của cùng nghệ sĩ để không nhận 2 lát/vòng).
- Tách `run_videos` thành hai task riêng `videos_new` và `videos_backlog`. `scan_new` có thể mở lại backlog đã xong (khi có hơn 5 trang video mới), nên `videos_backlog` phải đọc checkpoint sau khi `videos_new` chạy.
- Gom lệnh API bằng lớp `Batch` có sẵn (`batch.py`, tối thiểu 10 lệnh mỗi lần ghi), không gọi `load_rows` và `commit_batch` trực tiếp trong pipeline.
- Con trỏ `runner_cursor`: run sau bắt đầu từ `artist_id` đầu tiên lớn hơn `last_artist_id` (vẫn đúng nếu nghệ sĩ cũ đã bị loại).
- Ghi `backlog` vào `pipeline_runs`: kênh chưa xong backlog, video chờ comment A và B, nghệ sĩ chờ discovery, video đến hạn refresh.
- Thêm cột `units_by_task` (`JSON`) vào `raw.pipeline_runs` (`ALTER TABLE ... ADD COLUMN IF NOT EXISTS`).

**Done khi**
- Test với ngân sách nhỏ: cả 10 nghệ sĩ đều nhận ít nhất một lát trước khi ai nhận lát thứ hai.
- Test khi một task hết lát (`kind="task"`): các task tiếp theo vẫn chạy.

---

## Task 3.3 — Test ngắt giữa chừng (10:45–11:30)

- **Input:** Một nghệ sĩ còn backlog video; số dòng và checkpoint trước khi ngắt.
- **Output:** `docs/evidence/d3_interrupt_test.md` gồm lệnh, log, truy vấn trước và sau; hàm dọn run mồ côi trong `runner.py`.
- **File:** `runner.py`.

**Ràng buộc**
- Run bị `kill -9` nằm mãi ở `RUNNING`: run kế tiếp phải tự tìm các run `RUNNING` quá `ORPHAN_AFTER_SEC` (mặc định 6 giờ, chỉnh được bằng biến môi trường để test) và chuyển thành `FAILED` với lý do `ORPHANED`.
- Khi dọn run mồ côi, **bù `units_total`** bằng tổng `quota_units` của run đó trong `raw.api_responses` (nếu giữ 0 thì ngân sách ngày quota sẽ tính dư).
- Mỗi batch khoảng 10 lệnh API (5 trang backlog), nên cần `--max-backlog-pages 20` trở lên để có batch 2–3 mà ngắt. Jason Derulo (6.305 video, backlog chưa xong) phù hợp để test.
- Quy trình kiểm tra: lưu truy vấn trước khi ngắt → chạy backlog nghệ sĩ nhiều video → `kill -9` tiến trình Python ở batch 2–3 → kiểm tra `COUNT(*) == COUNT(DISTINCT video_id)` và checkpoint → chạy tiếp xác nhận không trùng khóa → test `ORPHAN_AFTER_SEC=60` → lặp lại với pipeline comment.

**Done khi**
- `so_dong == so_video` ở cả hai lần, không mất dòng đã commit, chạy lại tiếp đúng trang.
- Run mồ côi chuyển thành `FAILED` (`ORPHANED`) và có `units_total > 0`.

---

## Task 3.4 — Test 10 nghệ sĩ và đo quota (11:30–12:30, xong trước 15:00)

- **Input:** 10 nghệ sĩ `VERIFIED` trải đều theo rank (gồm kênh VEVO); trần `--max-units 2500`.
- **Output:** `docs/evidence/d3_10_artists.md`; cập nhật bảng 4.5 của kế hoạch với số thật; quyết định phạm vi rõ ràng trước khi tạo VM.
- **File:** `cli.py`, `runner.py`.

```bash
python -m youtube_etl run --env dev --task all --max-units 2500 --artist-id \
uk-20261119-001-eminem,uk-20261119-014-lady-gaga,uk-20261119-020-jamie-miller,\
uk-20261119-035-oasis,uk-20261119-046-2pac,uk-20261119-056-maroon-5,\
uk-20261119-068-sienna-spiro,uk-20261119-075-future,uk-20261119-087-sean-paul,\
uk-20261119-098-shawn-mendes
```

**Ràng buộc**
- Dùng `--artist-id` chỉ định rõ 10 nghệ sĩ trải đều rank (không dùng `--max-artists 10`).
- Tổng số video `V` lấy trực tiếp từ `SUM(video_count)` trong `clean.artist_channels WHERE status = 'VERIFIED'`.
- Mỗi batch cần gói **≥ 10 lệnh API** để không chạm trần **1.500 BigQuery load job/bảng/ngày** (đã có từ 3.0, ở đây chỉ kiểm tra lại bằng `INFORMATION_SCHEMA.JOBS`).
- Ghi đầy đủ: unit theo endpoint & theo task, thời gian mỗi lệnh (`ApiResult.elapsed_ms`), số video, tỷ lệ video tắt comment, số trang comment trung bình mỗi video tầng A, số load job mỗi bảng.
- Nếu `V / 50 + 2 × số kênh` vượt 3.000 unit (30% ngày quota), cân nhắc thử `videos.batchGetStats` trước khi giảm phạm vi và ghi rõ quyết định.

**Done khi**
- Có số liệu thật trong `docs/evidence/d3_10_artists.md` và quyết định phạm vi rõ ràng trước khi tạo VM.

---

## Task 3.5 — Comment tầng B (13:30–14:15)

- **Input:** Snapshot gần nhất của từng video; hàm `fetch_threads` dùng chung với tầng A; checkpoint `comments_b`.
- **Output:** Dòng trong `clean.comments` với `sample_mode = RELEVANCE_SAMPLE`; trạng thái trong `clean.video_comment_status`; checkpoint `sample_done = true`.
- **File:** `pipelines/comments.py`, `sql/merge_comments.sql`.

```python
def fetch_threads(ctx, video, *, order: str, max_pages: int, max_reply_calls: int, stop_at=None):
    """Dùng chung cho hai tầng.
    Tầng A: order="time", max_pages=20, max_reply_calls=10, stop_at=watermark.
    Tầng B: order="relevance", max_pages=3, max_reply_calls=0."""
```

**Ràng buộc**
- Chọn top 5 video theo view từ **snapshot gần nhất của từng video** (`QUALIFY ROW_NUMBER() OVER (PARTITION BY video_id ORDER BY snapshot_date DESC) = 1`), chỉ lấy video đăng **> 30 ngày trước**.
- **Trần reply đã chốt:** tầng B **không gọi `comments.list` (`max_reply_calls=0`)**, chỉ giữ reply đính kèm sẵn; tầng A tối đa **10 lệnh `comments.list`/video**.
- `merge_comments.sql` cập nhật nội dung và `like_count` nhưng **giữ nguyên `sample_mode` cũ** khi trùng `comment_id`.
- Quy tắc watermark tầng A: chỉ đẩy `published_at` lên khi đã đọc chạm mốc cũ hoặc hết trang; nếu chạm trần 20 trang (`PARTIAL_CAPPED`) thì giữ `published_at` cũ, lưu `page_token` và ghi mốc mới nhất vào `pending_newest`. **Đã xong ở 3.0.**
- Chốt tên trước khi viết tầng B: kế hoạch ghi `FULL_RECENT` và `COMPLETE`, code đang ghi `TIER_A_RECENT` và `OK`.
- Hết ngân sách giữa video thì giữ batch đã commit, ghi `DEFERRED_QUOTA`, chưa bật `sample_done`.
- **Lọc bỏ tên, ảnh, URL và ID kênh tác giả** trước khi nạp `raw.api_responses`; **từ chối chạy nếu `AUTHOR_HASH_SALT` rỗng**. **Đã xong ở 3.0** và áp dụng cho mọi response, tầng B không phải làm thêm.

**Done khi**
- Trong một run, mỗi nghệ sĩ có tối đa 5 video tầng B, được xử lý xong hoặc ghi `DEFERRED_QUOTA`.
- Chạy lại ngay thì tầng B tốn 0 unit cho video đã có `sample_done = true`.

---

## Task 3.6 — Kênh phụ `search.list` (14:15–15:30)

- **Input:** Nghệ sĩ chưa có kênh `VERIFIED` hoặc `PENDING_REVIEW` trong BigQuery (hiện **11** nghệ sĩ từ D2); các biến `SEARCH_*`; checkpoint `discovery`.
- **Output:** Ứng viên có điểm trong `raw.channel_candidates`; checkpoint `last_search_at`, `calls_used`; lệnh `review-candidates`.
- **File:** `pipelines/discovery.py` (mới), `api.py`, `quota.py`, `config.py`, `cli.py`.

**Giao diện & thang điểm 0–100**
```python
def artists_needing_discovery(artist_id: str | None = None) -> list[dict]: ...
def score_candidate(artist_name: str, channel: dict, top_subscribers: int) -> tuple[int, list[str]]: ...
def step(ctx, artist) -> bool: ...  # tối đa 2 search.list + 1 channels.list, commit cùng checkpoint
```

| Tiêu chí | Điểm |
|---|---:|
| Tên kênh khớp tên nghệ sĩ sau chuẩn hóa | 40 |
| Có subscriber cao nhất trong các ứng viên của lần tìm này | 20 |
| Handle hoặc `customUrl` chứa tên | 15 |
| Mô tả nhắc tên nghệ sĩ | 10 |
| Có uploads playlist và số video > 0 | 10 |
| Tên kênh không chứa `"- Topic"`, `"fan"`, `"lyrics"` | 5 |

**Ràng buộc**
- **Quota đã chốt:** giữ `UNIT_COST["search.list"] = 100` (trừ vào 10.000 unit ngày), `SEARCH_DAILY_UNIT_CAP = 1000` (tối đa 10 lệnh/ngày), `SEARCH_MAX_CALLS_PER_ARTIST = 2`. Với 11 nghệ sĩ × tối đa 2 lệnh = tối đa 22 lệnh (tự chia qua 2–3 ngày theo trần).
- Lấy danh sách cần tìm từ BigQuery theo điều kiện **"không có kênh `VERIFIED` hoặc `PENDING_REVIEW`"** (không lọc `status = 'NEEDS_DISCOVERY'` vì trạng thái này chỉ có trong CSV).
- Discovery phải tự chọn nghệ sĩ bằng `artists_needing_discovery()`. `select_artists()` báo lỗi với nghệ sĩ chưa có kênh `VERIFIED`, tức đúng nhóm discovery cần.
- Không có ai cần tìm → log `SKIPPED_NOT_NEEDED` và tốn 0 unit.
- Cooldown **7 ngày** áp dụng **kể cả khi lần trước ra 0 ứng viên**.
- Ngưỡng **`SEARCH_MIN_SCORE = 60`** để quyết định có cần gọi lệnh search thứ 2 hay không; kênh `"- Topic"` luôn bị loại khi xét ngưỡng.
- Ghi `status` bằng chữ hoa `'PENDING_REVIEW'` trong `raw.channel_candidates`. **Không** ghi trực tiếp vào `clean.artist_channels`.
- Lệnh `review-candidates --artist-id X --accept <channel_id> --evidence-url <url>` (bắt buộc `--evidence-url`) và `--reject <channel_id> --reason <lý do>`: thay dòng `NEEDS_DISCOVERY` trong CSV bằng `T3_SEARCH_REVIEWED`, sau đó chạy `verify-channels` để điền `uploads_playlist_id` và chuyển `VERIFIED`.

**Done khi**
- Test unit 4 trường hợp bị chặn: tắt cờ, hết trần, đang chờ 7 ngày, đã đủ 2 lệnh.
- Chạy thật với 1–2 nghệ sĩ `NEEDS_DISCOVERY` (hoặc `--trigger manual_validation` nếu không còn ai); không ứng viên nào tự thành `VERIFIED`; run không có ai cần tìm tốn 0 unit search.

---

## Task 3.7 — Refresh và `purge` (15:30–16:15)

- **Input:** Video có `last_checked_at` cũ hơn `REFRESH_AFTER_DAYS` (`25`); kênh `VERIFIED`; các biến `*_RETENTION_DAYS` (`30`).
- **Output:** Video được cập nhật metadata hoặc đánh dấu `is_available = false`; kênh mất thành `UNAVAILABLE`; số dòng đã xóa theo từng bảng.
- **File:** `pipelines/refresh.py` (mới), `sql/mark_video_unavailable.sql`, `sql/002_video_comments_stats.sql`, `cli.py`, `docs/data_retention.md`.

```python
def refresh_videos(ctx) -> None:      # lô 50 video, theo last_checked_at cũ nhất trước
def refresh_channels(ctx) -> None:    # mỗi ngày một lần, 100 kênh ≈ 2 unit
def purge(today: date, dry_run: bool) -> dict[str, int]:  # số dòng xóa theo bảng, 0 unit
```

**Ràng buộc**
- **Retention đã chốt (`30` ngày):** đặt `partition_expiration_days = 30` cho `clean.video_stats_history` (`ALTER TABLE ... SET OPTIONS`), `REFRESH_AFTER_DAYS = 25`.
- `refresh_videos` gọi `videos.list` với **đủ `PARTS`** (như `videos.py`, vẫn 1 unit/50 video nhưng làm mới được cả title/duration); chỉ đánh dấu `is_available = false` + `removed_at` khi API trả thành công nhưng thiếu ID đó.
- `refresh_videos` kiểm lại cả video đang `is_available = false` và bật lại nếu API trả về ID đó. Stats bỏ qua các video này, nên không kiểm lại thì một lần đánh dấu nhầm sẽ mất luôn video.
- `refresh_channels` gọi `channels.list` **qua `api.call()`** để ghi đủ unit vào `pipeline_runs`, cập nhật luôn `video_count` và `subscriber_count` cho D4; nếu kênh thành `UNAVAILABLE`, chạy `verify-channels` ở local để CSV đồng bộ.
- `purge`: xóa comment theo **`fetched_at`** (không đặt partition expiration trên `clean.comments` vì bảng chia theo `published_at`, sẽ xóa nhầm comment cũ tầng B); khi xóa comment cha thì **xóa luôn reply con** để không còn reply mồ côi; **gọi `purge` tự động ở cuối task `refresh` mỗi run** ngoài lệnh CLI `python -m youtube_etl purge [--dry-run]`.

**Done khi**
- Một `video_id` giả trong dataset dev được đánh dấu `is_available = false` và có `removed_at`.
- `purge --dry-run` in số dòng sẽ xóa; sau khi chạy thật, chạy lại `--dry-run` trả 0.

---

## Task 3.8 — Test offline và CI (16:15–16:45)

- **Input:** Response thật trong `raw.api_responses`, đã lọc sạch PII tác giả và không chứa API key.
- **Output:** Fixture trong `test/fixtures/`; hai cờ `--offline` và `--dry-run` độc lập nhau; CI xanh trên cả **Python 3.11 và 3.14**.
- **File:** `api.py`, `cli.py`, `test/`, `.github/workflows/test.yaml`, `.gitignore`.

**Ràng buộc**
- Chỉ thay ở `api.get_youtube_client()` để các pipeline không cần biết đang chạy offline.
- Giữ thư mục `test/` như repo hiện tại (không đổi thành `tests/`).
- Thêm **Python 3.11** (khớp Debian 12 trên VM) vào matrix CI `.github/workflows/test.yaml`.
- Luôn cài bằng `pip install -e .` để tìm đúng thư mục `sql/`.
- Đủ 7 nhóm test chính: phân trang 3 trang (`backlog_done=true`), dừng ở watermark, `commentsDisabled` (`DISABLED`), `BudgetExhausted` giữa batch, 400 `invalidPageToken` (quét lại từ đầu không trùng), transaction lỗi rollback (chạy tay `-m integration` trên dev), và discovery bị chặn (0 lệnh search). **Sáu nhóm đầu đã có từ 3.0**, còn nhóm discovery. Bộ test đã chạy xanh trên Python 3.11 ở local, CI vẫn cần thêm matrix.

**Done khi**
- CI xanh trên cả Python 3.11 và 3.14; `pytest test` pass khi không có mạng.

---

## Task 3.9 — Tạo VM, cài đặt, chạy tay (16:45–18:30)

- **Input:** Commit đã test và đã push; service account `yt-etl-runner`; secret `youtube-api-key`.
- **Output:** Cloud NAT + VM `yt-etl-vm`; code ở `/opt/youtube-etl-uk`; cấu hình ở `/etc/youtube-etl/env` (quyền `600`, `ENV=prod`); một run `trigger=manual` chạy từ VM.

**Cài đặt chuẩn (khác kế hoạch gốc)**
```bash
sudo apt-get update && sudo apt-get install -y python3-venv git
sudo useradd -r -m -d /var/lib/etl -s /usr/sbin/nologin etl
sudo install -d -o etl -g etl /opt/youtube-etl-uk
sudo -u etl git clone https://github.com/khoacao83/youtube-etl-uk /opt/youtube-etl-uk
cd /opt/youtube-etl-uk
sudo -u etl git checkout <commit đã test>
sudo -u etl python3 -m venv .venv
sudo -u etl .venv/bin/pip install -r requirements.txt
sudo -u etl .venv/bin/pip install -e .
```

**`/etc/youtube-etl/env` (quyền `600`, chủ `etl`)**
```bash
ENV=prod
GCP_PROJECT=youtube-etl-uk
BQ_LOCATION=asia-southeast1
BQ_RAW_DATASET=yt_uk_prod_raw
BQ_CLEAN_DATASET=yt_uk_prod_clean
YOUTUBE_API_KEY_SECRET=projects/youtube-etl-uk/secrets/youtube-api-key/versions/latest
STATS_RETENTION_DAYS=30
REFRESH_AFTER_DAYS=25
AUTHOR_HASH_SALT=<chuỗi bí mật cố định, ít nhất 32 ký tự, khác với dev>
LOCK_FILE=/var/lock/youtube-etl.lock
ETL_EXTRA_ARGS=""
```

**Ràng buộc**
- Home của user `etl` đặt ở `/var/lib/etl` (không trùng `/opt/youtube-etl-uk` để `git clone` không báo thư mục không trống do `.bashrc`).
- Cài `requirements.txt` trước `pip install -e .`.
- Tạo 2 dataset **`yt_uk_prod_raw`** và **`yt_uk_prod_clean`**, cấp quyền cho `yt-etl-runner`, rồi chạy đủ **3 lệnh**: `init-schema`, `load-catalogue`, **`load-channels`** (thiếu `load-channels` sẽ có 0 kênh và run ra `SUCCESS` với 0 unit).
- Chạy tay phải nạp `/etc/youtube-etl/env` và đứng trong `/opt/youtube-etl-uk` để `git_commit()` ghi đúng hash.
- Không có API key trên đĩa: `sudo grep -rE 'AIza[0-9A-Za-z_-]{35}' /opt/youtube-etl-uk /etc/youtube-etl` trả rỗng.
- VM không có IP công khai (`--no-address`) nên phải tạo **Cloud NAT** trước.

**Done khi**
- `yt_uk_prod_raw.pipeline_runs` có dòng `trigger=manual`, đúng `git_commit`, `units_total > 0`, không có API key trên đĩa.

---

## Task 3.10 — systemd timer, Ops Agent và cảnh báo (18:30–20:30, xong trước 21:00)

- **Input:** Run tay trên VM đã thành công.
- **Output:** Timer bật (lần chạy kế tiếp 23:00 ICT); Ops Agent parse JSON; **2 cảnh báo email**; ảnh `systemctl list-timers`.
- **File:** `deploy/systemd/youtube-etl.service`, `deploy/systemd/youtube-etl.timer`, `/etc/google-cloud-ops-agent/config.yaml`.

```ini
# deploy/systemd/youtube-etl.service
[Unit]
Description=YouTube ETL UK
Wants=network-online.target
After=network-online.target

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

```ini
# deploy/systemd/youtube-etl.timer
[Unit]
Description=YouTube ETL UK 07:00 và 23:00 giờ Việt Nam

[Timer]
OnCalendar=*-*-* 07,23:00:00 Asia/Ho_Chi_Minh
AccuracySec=1s
Persistent=true
Unit=youtube-etl.service

[Install]
WantedBy=timers.target
```

```yaml
# /etc/google-cloud-ops-agent/config.yaml
logging:
  receivers:
    journal:
      type: systemd_journald
  processors:
    etl_json:
      type: parse_json
      field: MESSAGE
  service:
    pipelines:
      etl:
        receivers: [journal]
        processors: [etl_json]
```

**Ràng buộc**
- `ExecStart` bắt buộc có `--task all --trigger timer $ETL_EXTRA_ARGS`, không lặp `--env` (chỉ đặt trong `/etc/youtube-etl/env`).
- Ghi lại `run_id` của lần chạy thử `systemctl start` (dùng `ETL_EXTRA_ARGS="--max-units 100"`) để loại ra khi đối chiếu ở D4; **xóa giá trị `ETL_EXTRA_ARGS`** ngay sau khi thử.
- Tạo **2 cảnh báo email**: (1) `jsonPayload.status="FAILED"`, (2) dòng systemd `youtube-etl.service: Failed with result` (phòng tiến trình chết trước `finish_run`). Thử bằng `logger '{"event":"run_finished","status":"FAILED","test":true}'`.

**Done khi**
- `systemctl list-timers` hiện next trigger 23:00 ICT (16:00 UTC); lần thử service kết thúc `SUCCESS` hoặc `DEFERRED`; email cảnh báo thử đã tới.

---

## Task 3.11 — Theo dõi lượt 23:00 (23:00–23:30)

- **Input:** Timer đang bật, đã gỡ `ETL_EXTRA_ARGS`.
- **Output:** `docs/evidence/run_2300_<ngày>.md` gồm log `journalctl` và kết quả truy vấn `yt_uk_prod_raw.pipeline_runs`.

**Ràng buộc**
- `units_total ≤ min(4500, 9000 - phần đã dùng sau 15:00)`; `snapshot_date` là ngày UTC hôm nay (23:00 ICT = 16:00 UTC).
- Run có thể chạy tới 04:45 rồi dừng mềm; chưa có `ended_at` thì chưa kết luận. `DEFERRED` là bình thường khi còn backlog.
- Nếu `FAILED`, **không sửa trên VM** — ghi lỗi, sửa local trên dev, push commit mới rồi mới `git checkout` trên VM.

**Done khi**
- Có một run `trigger=timer` bắt đầu lúc 23:00 kết thúc `SUCCESS` hoặc `DEFERRED`.

---

## Checklist cuối ngày D3

- [ ] 3.0 Hoàn tất các mục sửa nền trước D3
- [ ] 3.1 Checkpoint multi-row, khóa `flock` (exit 75), dừng mềm (`--deadline`, `SIGTERM`), dọn run mồ côi
- [ ] 3.2 Thứ tự ưu tiên, ngân sách động sau `stats`, xoay vòng theo nghệ sĩ (`runner_cursor`), `units_by_task`
- [ ] 3.3 Test ngắt giữa chừng có `docs/evidence/d3_interrupt_test.md`
- [ ] 3.4 Số liệu quota thật của 10 nghệ sĩ (`docs/evidence/d3_10_artists.md`), batch ≥ 10 lệnh API, quyết định phạm vi
- [ ] 3.5 Comment tầng B (`max_reply_calls=0`, lọc PII raw, chặn salt rỗng)
- [ ] 3.6 Discovery (`search.list` 100 unit/lệnh, `SEARCH_MIN_SCORE=60`, cooldown 7 ngày, `review-candidates`)
- [ ] 3.7 Refresh (đủ `PARTS`, `REFRESH_AFTER_DAYS=25`) và `purge` tự động (retention 30 ngày)
- [ ] 3.8 Test offline (`--offline`, `--dry-run`, `test/fixtures/`), CI xanh trên Python 3.11 và 3.14
- [ ] 3.9 VM `prod` chạy tay thành công, không có API key trên đĩa
- [ ] 3.10 Timer bật trước 21:00, Ops Agent parse JSON, 2 cảnh báo email đã test
- [ ] 3.11 Lượt 23:00 có `docs/evidence/run_2300_<ngày>.md` và dòng `pipeline_runs`

## Bàn giao sang D4

- [ ] Commit đang chạy trên VM
- [ ] `run_id` của lượt 23:00 và `run_id` của lần chạy thử service ở 3.10
- [ ] File đo quota 10 nghệ sĩ (`docs/evidence/d3_10_artists.md`)
- [ ] Danh sách ứng viên kênh chờ duyệt (`raw.channel_candidates`)
- [ ] Danh sách lỗi còn mở
