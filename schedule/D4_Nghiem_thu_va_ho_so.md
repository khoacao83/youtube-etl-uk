# Day 4 — Nghiệm thu và hồ sơ

> Thuộc kế hoạch `Big_Project_YouTube_ETL_Top_100_UK_v2.md`, đã đồng bộ theo đặc tả cuối trên Notion (*YouTube ETL UK: đặc tả D3 và D4*).

## Tổng quan ngày

| Mục | Nội dung |
|---|---|
| Mục tiêu | Chứng minh hệ thống chạy tự động ở cả hai khung giờ (`23:00` và `07:00`), chất lượng dữ liệu đạt, hồ sơ nộp bài đầy đủ bằng số liệu thật |
| Input đầu ngày | Commit chạy trên VM; `run_id` của lượt 23:00 và lần chạy thử 3.10; số đo 10 nghệ sĩ; ứng viên kênh chờ duyệt; danh sách lỗi mở |
| Output cuối ngày | Bằng chứng cả hai lượt tự động; kết quả kiểm tra chất lượng có giải thích; bảng độ phủ và bảng quota chạy lại được từ SQL; README; báo cáo Word; tag `v1.0-submission` |
| Ràng buộc cả ngày | Mọi con số lấy từ truy vấn đã lưu lại. **Không sửa code trên VM**. Commit của tag `v1.0-submission` phải trùng commit chạy trên VM |
| Thời lượng | ~9 giờ |

> **Thứ tự bắt buộc để tag khớp với VM:** README và bằng chứng cũng là commit. Vì vậy thực hiện đúng thứ tự: **sửa code & test (4.5) → deploy kiểm tra → viết tài liệu (4.6–4.8) → commit cuối & gắn tag `v1.0-submission` → checkout tag trên VM & chạy một lượt nhỏ (4.9)**.
>
> Các truy vấn dưới đây viết cho dataset **`yt_uk_prod_*`** (môi trường VM đã chốt).

## Lịch gợi ý

| Khung giờ | Việc |
|---|---|
| 07:00–07:45 | 4.1 Theo dõi lượt 07:00 |
| 08:30–09:30 | 4.2 Đối chiếu hai lượt theo `run_id` |
| 09:30–11:00 | 4.3 Kiểm tra chất lượng (`quality_checks.sql`) |
| 11:00–11:45 | 4.4 Duyệt ứng viên kênh từ discovery |
| 11:45–13:30 | 4.5 Sửa lỗi và triển khai |
| 14:30–15:30 | 4.6 Bảng độ phủ và bảng quota |
| 15:30–17:00 | 4.7 README hoàn chỉnh |
| 17:00–18:30 | 4.8 Báo cáo Word |
| 18:30–19:00 | 4.9 Bằng chứng và đóng gói (`v1.0-submission`) |

---

## Task 4.1 — Theo dõi lượt 07:00 (07:00–07:45)

- **Input:** Timer; ngân sách còn lại sau lượt 23:00.
- **Output:** `docs/evidence/run_0700_<ngày>.md` gồm log `journalctl` và kết quả truy vấn `yt_uk_prod_raw.pipeline_runs`.

**Ràng buộc**
- `snapshot_date` là ngày UTC mới (07:00 ICT = 00:00 UTC); nếu khởi động sớm vài giây rơi vào ngày cũ thì ghi nhận và kiểm tra lượt 23:00 D4 bù snapshot.
- `quota_day` trùng với lượt 23:00 hôm trước; tổng unit 2 lượt ≤ **9.000**.
- Lượt này chụp snapshot cho gần như toàn bộ video (`~V / 50` unit); nếu số snapshot ít hơn video khả dụng thì kiểm tra `backlog` trước khi kết luận là lỗi.
- Run có thể kéo dài tới 12:45; chưa có `ended_at` thì chưa làm 4.2 (có thể làm trước 4.4 hoặc khung README).

**Done khi**
- Có một run `trigger=timer` bắt đầu lúc 07:00 kết thúc `SUCCESS` hoặc `DEFERRED`.

---

## Task 4.2 — Đối chiếu hai lượt theo `run_id` (08:30–09:30)

- **Input:** `run_id` của hai lượt tự động đã kết thúc (bỏ `run_id` lần chạy thử service 3.10); log `journalctl`; các bảng `raw` và `clean`.
- **Output:** `docs/evidence/run_reconciliation.md` gồm bảng so sánh và lời giải thích cho mọi chênh lệch.

| So số này | Với số này | Lưu ý quan trọng |
|---|---|---|
| `rows_by_table` của stats | `COUNT(*)` trên `clean.video_stats_history` theo `run_id` | Phải khớp tuyệt đối vì bảng này chỉ thêm dòng (`INSERT WHEN NOT MATCHED`) |
| `rows_by_table` của video và comment | `COUNT(DISTINCT video_id)` / `COUNT(DISTINCT comment_id)` trên **`raw.staging_videos`**, **`raw.staging_comments`** theo `run_id` | **Không đếm trong `clean.*`**, vì run sau ghi đè `run_id` của run trước. Staging có thể lớn hơn nếu có batch rollback |
| `units_total` | `SUM(quota_units)` trong `raw.api_responses` theo `run_id` | `units_total` có thể lớn hơn do lệnh lỗi hoặc response chưa kịp nạp |
| `started_at`, `ended_at`, `units_total` | Hai dòng `run_started` và `run_finished` trong `journalctl` | Xác nhận log và BigQuery là cùng một run |

```sql
-- Hai lượt tự động, loại run_id lần chạy thử 3.10
SELECT run_id, status, quota_day, snapshot_date, started_at, ended_at,
       units_total, rows_by_table, errors_by_type, backlog, git_commit
FROM `yt_uk_prod_raw.pipeline_runs`
WHERE trigger = 'timer' AND run_id != '<run_id lần chạy thử>'
ORDER BY started_at DESC
LIMIT 2;

SELECT run_id, COUNT(*) AS so_dong
FROM `yt_uk_prod_clean.video_stats_history`
WHERE run_id IN ('<run_2300>', '<run_0700>')
GROUP BY run_id;

SELECT run_id, COUNT(DISTINCT video_id) AS so_video
FROM `yt_uk_prod_raw.staging_videos`
WHERE run_id IN ('<run_2300>', '<run_0700>')
GROUP BY run_id;

SELECT run_id, SUM(quota_units) AS unit_da_nap
FROM `yt_uk_prod_raw.api_responses`
WHERE run_id IN ('<run_2300>', '<run_0700>')
GROUP BY run_id;
```

**Ràng buộc**
- Staging tự xóa sau 7 ngày nên phải đối chiếu ngay trong tuần này.
- `rows_by_table` phải ghi đúng số dòng MERGE thật sự thêm hoặc sửa.
- Chênh lệch có lời giải thích vẫn đạt; chênh lệch chưa giải thích được đưa vào danh sách lỗi của 4.5.

**Done khi**
- Mọi dòng trong bảng so sánh đều khớp hoặc có giải thích rõ ràng.

---

## Task 4.3 — Kiểm tra chất lượng (09:30–11:00)

- **Input:** Toàn bộ bảng `clean` và `raw`.
- **Output:** `docs/evidence/quality_checks_<ngày>.csv` với 5 cột `check_group, check_name, expected, actual, status`.
- **File:** `sql/quality_checks.sql`, lệnh `quality-check` trong `cli.py`.

| Nhóm (`check_group`) | Kiểm tra | Đạt khi | Không đạt là |
|---|---|---|---|
| Danh mục | Số nghệ sĩ; hạng 1–100 không trùng | `100` và `100` | `FAIL` |
| Danh mục | Nghệ sĩ chưa có kênh trong `clean.artist_channels` | Bằng đúng số `NEEDS_DISCOVERY` trong CSV (sau D2: `11`) | `WARN` |
| Danh mục | Kênh `T3_SEARCH_REVIEWED` thiếu `evidence_url` | `0` | `FAIL` |
| Khóa | Trùng `video_id`, `comment_id`, `video_id + snapshot_date` | `0` | `FAIL` |
| Liên kết | Video không có nghệ sĩ/kênh; reply không có comment cha; comment cấp đầu có `parent_comment_id` | `0` | `FAIL` |
| Checkpoint | `newest_video_id` không có trong `clean.videos`; `updated_run_id` không có trong `pipeline_runs` | `0` | `FAIL` |
| Run | Run `RUNNING` quá 6 giờ; ngày quota vượt 9.000 unit; `search.list` vượt trần | `0` | `FAIL` |
| Lưu trữ | Comment (`fetched_at`) hoặc snapshot (`snapshot_date`) quá **30 ngày** | `0` | `FAIL` |
| Độ tươi | Số giờ từ snapshot gần nhất | ≤ `26` giờ | `WARN` |
| Độ tươi | Video khả dụng có snapshot ngày UTC gần nhất | ≥ `95%` | `WARN` |
| Độ phủ | Video đã quét so với `video_count`, theo nghệ sĩ | ≥ `90%` | `WARN` |
| Công bằng | Độ phủ nghệ sĩ thấp nhất so với trung vị | ≥ `50%` | `WARN` |

**Ràng buộc**
- Chỉ đọc, không sửa dữ liệu, không gọi YouTube.
- `FAIL` = dữ liệu sai (exit code `1`); `WARN` = dữ liệu chưa đủ (ví dụ do quota).
- Giữ tên `sql/quality_checks.sql`, **không đánh số ở đầu** (để `init-schema` bỏ qua).

**Done khi**
- Không còn `FAIL` ở nhóm Khóa, Liên kết, Checkpoint (và Danh mục/Run/Lưu trữ).
- Mọi `WARN` có một câu giải thích đưa vào báo cáo.

---

## Task 4.4 — Duyệt ứng viên kênh từ discovery (11:00–11:45)

- **Input:** Dòng `PENDING_REVIEW` trong `raw.channel_candidates`.
- **Output:** Quyết định cho từng ứng viên; `data/artist_channels.csv` đã commit; kênh mới trong `clean.artist_channels`.
- **Lệnh:** `review-candidates`, `verify-channels`, `load-channels`, `check-channels`.

```sql
SELECT artist_id, channel_id, channel_title, score, score_reasons, subscriber_count
FROM `yt_uk_prod_raw.channel_candidates`
WHERE status = 'PENDING_REVIEW'
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY artist_id, channel_id ORDER BY discovered_at DESC) = 1
ORDER BY artist_id, score DESC;
```

**Ràng buộc**
- Điểm cao không phải bằng chứng; kênh được chấp nhận bắt buộc có `--evidence-url` từ nguồn chính thức.
- Chỉ xét dòng mới nhất của mỗi cặp `(artist_id, channel_id)`.
- Từ chối (`REJECTED`) cũng là quyết định hợp lệ (ví dụ HUNTR/X, KPop Demon Hunters Cast, Disney nếu không có kênh đơn nhất phù hợp).
- Vì VM chạy `prod`, chạy thêm `load-channels` với `ENV=prod`, rồi commit `data/artist_channels.csv` và kiểm tra `check-channels`.

**Done khi**
- Mọi ứng viên có quyết định hoặc ghi rõ backlog; ghi đủ 3 số cho báo cáo: số nghệ sĩ cần search, số lệnh/unit search đã dùng, số kênh được chấp nhận.

---

## Task 4.5 — Sửa lỗi và triển khai (11:45–13:30)

- **Input:** Lỗi trong log 2 lượt; kết quả 4.2 & 4.3; danh sách lỗi mở từ D3.
- **Output:** Commit đã test và chạy trên VM; danh sách lỗi còn lại kèm lý do không sửa.

```bash
# Trên VM, chỉ chạy khi service đang inactive
systemctl is-active youtube-etl.service          # phải trả "inactive"
cd /opt/youtube-etl-uk
sudo -u etl git fetch
sudo -u etl git checkout <commit mới>
sudo -u etl .venv/bin/pip install -r requirements.txt
sudo -u etl .venv/bin/pip install -e .
```

**Ràng buộc**
- Dữ liệu sai/mất bắt buộc sửa; độ phủ thấp do quota ghi là hạn chế.
- Thứ tự cố định: test offline → chạy dev với `--max-units` nhỏ → push → checkout trên VM (chỉ khi `youtube-etl.service` đang `inactive`).
- Đổi câu MERGE → chạy lại test idempotent 2.8 trên dev; thêm cột → phải có `ALTER TABLE ... ADD COLUMN IF NOT EXISTS`.
- Từ 15:00 ICT là ngày quota mới dùng chung với lượt 23:00 tối nay.

**Done khi**
- `git_commit` của run mới nhất trên VM trùng commit vừa push.

---

## Task 4.6 — Bảng độ phủ và bảng quota (14:30–15:30)

- **Input:** Các bảng `clean`, `raw.pipeline_runs`, `raw.pipeline_checkpoints`.
- **Output:** `docs/evidence/coverage_<ngày>.csv`, `docs/evidence/quota_<ngày>.csv`; toàn bộ truy vấn gốc lưu trong `sql/reports/`.

**Ràng buộc**
- Mọi ô đều chạy ra từ truy vấn trong `sql/reports/`; **không dùng số ước lượng**.
- Đếm nghệ sĩ bằng `COUNT(DISTINCT artist_id)` (một nghệ sĩ có thể có nhiều kênh).
- Không gộp comment tầng A và tầng B thành một tỷ lệ phủ (tầng B chỉ là mẫu); tách rõ top-level và reply.
- Bảng quota **gộp cả `dev` và `prod`** (vì chung hạn mức dự án) và cộng thêm `verify-channels`/`smoke-channel` từ `raw.api_responses`.
- Số ngày ước tính để xong backlog = số trang còn lại / số trang hai lượt tự động vừa xử lý.

**Done khi**
- Mọi con số trong hai file CSV đều tái tạo lại được từ `sql/reports/`.

---

## Task 4.7 — README hoàn chỉnh (15:30–17:00)

- **Input:** Bảng số 4.6; `docs/data_retention.md` (30 ngày theo mục III.E.4); trang nền chung.
- **Output:** `README.md` đủ 11 mục bắt buộc:
  1. Mục tiêu và câu phạm vi chuẩn: `Top 100 artists popular in the United Kingdom market, selected from YouTube Charts for one fixed weekly period`.
  2. Nguồn chart, tuần 13–19/11/2026, cách lấy danh mục.
  3. Kiến trúc (Mermaid) và luồng của một run.
  4. Ba tầng xác minh kênh, chính sách VEVO & `"- Topic"`, kênh phụ `search.list` (100 unit/lệnh) và cách bật/tắt.
  5. Ngân sách quota, thứ tự ưu tiên, chính sách lấy mẫu comment (A: tối đa 10 lệnh reply/video; B: 0 lệnh reply).
  6. Các bảng, khóa, partition, ý nghĩa cột chính.
  7. Cài đặt từ bản clone mới: local (ADC) và VM (service account, Secret Manager, systemd, Cloud NAT).
  8. Vận hành: các lệnh, cờ, xem log, chạy lại sau lỗi, duyệt ứng viên kênh.
  9. Lưu trữ và dữ liệu cá nhân (theo mục **III.E.4**, 30 ngày cho cả `video_stats_history`, lọc PII trong `raw.api_responses`).
  10. Hạn chế đã biết: collab, `SHORT_CANDIDATE`, comment bị sửa, tầng B chỉ là mẫu.
  11. Truy vấn mẫu (nếu có truy vấn tăng trưởng view 7 ngày thì ghi rõ là chỉ số tự tính phục vụ học tập để tránh hiểu nhầm là chỉ số gốc từ API).

**Ràng buộc**
- Kiểm chứng chạy thử từng lệnh trong README trên một bản clone mới.
- `run --offline --dry-run` phải chạy được khi không có GCP; ghi rõ `init-schema` cần project GCP riêng.

**Done khi**
- Trên thư mục clone mới, làm theo README chạy được mà không cần sửa gì.

---

## Task 4.8 — Báo cáo Word (17:00–18:30)

- **Input:** Toàn bộ file trong `docs/evidence/`; `README.md`.
- **Output:** File Word gồm 8 phần: (1) Tóm tắt, (2) Phạm vi & nguồn, (3) Kiến trúc & quyết định thiết kế, (4) Kết quả (coverage, quota, quality checks), (5) Bằng chứng vận hành (2 lượt tự động + đối chiếu `run_id`), (6) Hạn chế & rủi ro còn lại, (7) Việc tiếp theo, (8) Phụ lục.

**Ràng buộc**
- Mỗi con số ghi kèm tên file bằng chứng trong `docs/evidence/`. Không dùng ước lượng thay cho số thật.
- Mọi `WARN` của 4.3 đều có giải thích.
- Nêu đủ ≥ 4 hạn chế: tầng B là mẫu; Shorts đoán theo thời lượng (`SHORT_CANDIDATE`); collab chỉ tính cho nghệ sĩ chủ kênh; không phát hiện được comment đã bị sửa.

**Done khi**
- Chọn ngẫu nhiên 5 con số bất kỳ trong báo cáo đều đối chiếu được trong `docs/evidence/`.

---

## Task 4.9 — Bằng chứng và đóng gói (18:30–19:00)

- **Input:** Toàn bộ bằng chứng theo bảng dưới.
- **Output:** Tag `v1.0-submission` đã push; VM chạy đúng commit của tag; `docs/daily_log.md` có mục D4.

| Bằng chứng | File |
|---|---|
| Ảnh chart và danh mục | `docs/evidence/chart_20262412.png`, `data/artists.csv` |
| API đã bật, trang **Quotas & System Limits**, dataset | `API_sever.png`, ảnh quota chụp lại (thay `YtbV3_qouta.png` đang ở tab Metrics), `dataset_img.png` |
| Test 3 và 10 nghệ sĩ | `d2_run_<run_id>.log`, `d3_10_artists.md` |
| Test ngắt giữa chừng | `d3_interrupt_test.md` |
| Timer trên VM | Ảnh `systemctl list-timers` |
| Hai lượt tự động & đối chiếu | `run_2300_<ngày>.md`, `run_0700_<ngày>.md`, `run_reconciliation.md` |
| Chất lượng, độ phủ, quota | `quality_checks_<ngày>.csv`, `coverage_<ngày>.csv`, `quota_<ngày>.csv` |
| Duyệt kênh | Kết quả truy vấn 4.4 kèm quyết định |

```bash
# Rà secret trên toàn bộ lịch sử git: phải không ra dòng nào
git log -p | grep -aE 'AIza[0-9A-Za-z_-]{35}|BEGIN (RSA )?PRIVATE KEY'
```

**Ràng buộc**
- Dùng regex chặt ở trên (không dùng `grep -iE "AIza|private_key"` vì sẽ dính chính file kế hoạch trong `schedule/`).
- Kiểm tra mọi ảnh trước khi commit lên repo công khai, che email và mã billing.
- Gắn tag `v1.0-submission` **sau commit tài liệu cuối cùng**, push cả tag, sau đó `git checkout v1.0-submission` trên VM và chạy một lượt nhỏ để `git_commit` trong `pipeline_runs` khớp tag.

**Done khi**
- `git rev-parse v1.0-submission^{commit}` trùng khớp với `git_commit` của run mới nhất trên VM.

---

## Checklist cuối ngày D4

- [ ] Lượt 07:00 có `docs/evidence/run_0700_<ngày>.md` và dòng `pipeline_runs`
- [ ] Đối chiếu hai lượt theo `run_id` (`run_reconciliation.md`), tổng unit trong ngân sách
- [ ] Quality checks (`quality_checks_<ngày>.csv`): không `FAIL` ở Khóa/Liên kết/Checkpoint/Danh mục/Run/Lưu trữ, mọi `WARN` có giải thích
- [ ] Ứng viên kênh trong `raw.channel_candidates` đã duyệt hoặc ghi backlog
- [ ] Bảng coverage và quota từ truy vấn gốc trong `sql/reports/`
- [ ] README đủ 11 mục, test chạy được trên bản clone mới
- [ ] Báo cáo Word 8 phần, mọi con số truy được về `docs/evidence/`
- [ ] Chụp lại ảnh tab Quotas & System Limits, rà secret sạch, không lộ email/billing
- [ ] Tag `v1.0-submission` đã push và trùng `git_commit` của run mới nhất trên VM; ghi `docs/daily_log.md` mục D4

## Sau D4

- Hệ thống tiếp tục chạy hai lượt mỗi ngày (`07:00` và `23:00` ICT) để giảm backlog.
- Theo dõi email cảnh báo và cột `backlog`. Muốn mở rộng tốc độ thì xin tăng quota theo quy trình của Google.
