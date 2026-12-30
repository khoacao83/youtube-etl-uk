# Daily log

## D1 — Nền móng và danh mục (2026-12-10)

### Việc đã xong
| Task | Kết quả | Bằng chứng |
|---|---|---|
| 1.1 Repo và môi trường | Repo, `pyproject.toml`, `.env.example`, CI `pytest` | GitHub Actions `tests` xanh trên `main` |
| 1.2 GCP | API đã bật, secret `youtube-api-key`, service account, 2 dataset `yt_uk_dev_raw` / `yt_uk_dev_clean` | `docs/evidence/API_sever.png`, `dataset_img.png`, `YtbV3_qouta.png` |
| 1.3 Developer Policies | Quyết định lưu trữ cho từng bảng | `docs/data_retention.md` |
| 1.4 Chốt tuần chart | Tuần 2026-11-13 → 2026-11-19, `data/artists.csv` 100 dòng, `source_method = manual_copy` | `docs/evidence/chart_20262412.png` |
| 1.5 Schema và `clean.artists` | `sql/001_schema.sql`, `load-catalogue` idempotent | `clean.artists` = 100 dòng |
| 1.6 Smoke test | `channels.list` → `raw.api_responses`, có `uploads_playlist_id` | `docs/evidence/task1_6_smoke_log.png`, `task1_6_bg_query.png` |
| 1.7 Map kênh T1/T2 | `data/artist_channels.csv`, lệnh `verify-channels` / `load-channels` / `check-channels` | Commit `7f0b0a3` |
| 1.8 Bàn giao | README phần đầu, nhật ký này | |

### Số liệu cuối ngày
| Chỉ số | Giá trị |
|---|---|
| `clean.artists` | 100 dòng; rank 1–100, không trùng |
| `clean.artist_channels` | 104 dòng / 87 nghệ sĩ |
| Kênh `VERIFIED` | 38 kênh / 38 nghệ sĩ, đều có `evidence_url` và `uploads_playlist_id` (mục tiêu ≥ 30) |
| `PENDING_REVIEW` | 66 kênh / 49 nghệ sĩ: ứng viên từ Wikidata/MusicBrainz, chờ `evidence_url` chính thức |
| `NEEDS_DISCOVERY` | 13 nghệ sĩ, chỉ trong CSV (chưa có `channel_id`) |
| Đếm theo `status` CSV vs BigQuery | Khớp |
| Test | 22 passed |

### Quota
| Nguồn | Giá trị |
|---|---|
| `raw.api_responses` (2026-12-10) | 8 request `channels.list` = 8 unit |
| Console (APIs & Services → Quotas) | _cần điền: số trên Console_ |
| `search.list` | 0 (không dùng trong D1) |

Dự kiến D1 là < 200 unit.

### Vướng mắc và cách xử lý
- **YouTube Charts render bằng JavaScript**: không đọc được link kênh từ trang Charts bằng HTTP thường. T1 lấy link từ website chính thức của nghệ sĩ (website tra qua Wikidata P856) → 38 nghệ sĩ.
- **62 nghệ sĩ không có link YouTube trên trang chủ chính thức** (trang dựng bằng JS, chặn bot 403, hoặc không có website). Lấy ứng viên từ Wikidata (P2397) và MusicBrainz, ghi `PENDING_REVIEW`; theo mục 3.2 đây chưa phải bằng chứng, cần xác nhận tay và dán `evidence_url`.
- **Wikidata trả 429** khi gọi song song: chuyển sang gọi tuần tự có nghỉ.
- **Cột `notes`** thêm vào `001_schema.sql` sau khi bảng đã tạo: bổ sung `ALTER TABLE ... ADD COLUMN IF NOT EXISTS`.
- **Eminem, Maroon 5**: website chính thức chỉ link kênh VEVO nên `VERIFIED` với `channel_role = VEVO`, chưa có `PRIMARY`.
- **Chris Brown**: Wikidata khớp nhầm thực thể, để `NEEDS_DISCOVERY`.

### Chuyển sang D2
- Xác nhận tay 49 nghệ sĩ `PENDING_REVIEW` (dán `evidence_url`, đặt `verification_method = T1_OFFICIAL_LINK`), chạy lại `verify-channels`. Coldplay và George Michael có 2 kênh trùng tên, cần chọn.
- 13 nghệ sĩ `NEEDS_DISCOVERY` xử lý ở D3 bằng `search.list` có giới hạn.
- Input cho D2: commit cuối ngày D1, `clean.artists` 100 dòng, `clean.artist_channels` 38 `VERIFIED`, `warehouse.py` và `api.py` bản tối thiểu, tham số retention trong `.env.example`.

---

## D2 — Luồng thu thập cốt lõi (2026-12-30)

### Việc đã xong
| Task | Kết quả | Bằng chứng |
|---|---|---|
| 2.1 `config`, `api`, `quota` | `pydantic-settings` suy dataset từ `ENV`, validate trần quota; `api.call()` có `UNIT_COST`, timeout 30s, phân loại lỗi, retry 429/5xx tối đa 5 lần (`tenacity`); `quota_day()` theo `America/Los_Angeles` | Commit `592eded`; `test/test_api.py`, `test/test_quota.py` (23 passed, gồm case 14:59 / 15:01 VN tháng 11) |
| 2.2 `warehouse.py` + rollback | `load_rows()` JSON `WRITE_APPEND` schema tường minh; `commit_batch()` multi-statement `BEGIN TRANSACTION ... ROLLBACK`; mọi MERGE lọc theo `run_id` + `batch_id` | `test/test_warehouse.py` (18 passed); `test/test_warehouse_integration.py -m integration` (**1 passed** trên BigQuery dev) |
| 2.3 Schema `002`, `003` | Đủ bảng clean (`videos`, `video_stats_history`, `comments`, `video_comment_status`), staging (7 ngày) và raw (`api_responses` 30 ngày, `pipeline_runs`, `pipeline_checkpoints`, `channel_candidates`) | `sql/002_video_comments_stats.sql`, `sql/003_run_checkpoint_candidate.sql`; `init-schema` idempotent |
| 2.4 `runner.py` + log JSON | `run_id` UTC, tính `snapshot_date`/`quota_day` 1 lần, ghi `pipeline_runs` (`RUNNING` → `SUCCESS`/`DEFERRED`/`FAILED`), log JSON từng dòng gồm từng `api_call` | `src/youtube_etl/runner.py`, `cli.py` (hỗ trợ `--env`, `--task`, `--artist-id`, `--max-artists`, `--max-backlog-pages`) |
| 2.5 Pipeline videos | `scan_new` dừng tại ID đã biết, `scan_backlog` theo `page_token`, batch 50 `videos.list`, suy `video_type` (`REGULAR`/`SHORT_CANDIDATE`/`LIVE`/`PREMIERE`), ghi đồng thời staging stats | `src/youtube_etl/pipelines/videos.py`; `test/test_videos.py` (19 passed) |
| 2.6 Pipeline stats | Lấy video `is_available = true` thiếu snapshot ngày UTC, `INSERT WHEN NOT MATCHED` (ghi lần đầu thắng), đánh dấu `is_available = false` + `removed_at` khi thiếu | `src/youtube_etl/pipelines/stats.py`; `test/test_stats_comments.py`; lần 2 cùng ngày UTC tốn **0 unit** (`stats_all_done`) |
| 2.7 Pipeline comments tầng A | Video ≤ 30 ngày, `order=time`, dừng ở watermark hoặc 20 trang (`PARTIAL_CAPPED`), lấy thêm reply tối đa 2 trang, `author_hash = sha256(salt + authorChannelId)`, xử lý `DISABLED`/`NO_COMMENTS`/`DEFERRED_QUOTA`/`ERROR` | `src/youtube_etl/pipelines/comments.py`; `test/test_stats_comments.py` (6 passed, gồm case `DISABLED` và `DEFERRED_QUOTA`) |
| 2.8 Test 1 → 3 nghệ sĩ & idempotent | Chạy 1 nghệ sĩ (`20261230T064551Z-45091a`), 3 nghệ sĩ lần 1 (`20261230T064656Z-9add96`) và lặp lại y hệt lần 2 (`20261230T065059Z-98135b`) | `docs/evidence/d2_run_20261230T064551Z-45091a.log`, `d2_run_20261230T064656Z-9add96.log`, `d2_run_20261230T065059Z-98135b.log` (cùng 3 log thử nghiệm trước ngày 25/12) |
| 2.9 Phân loại kênh 100 nghệ sĩ | Hoàn tất T1/T2: **89 nghệ sĩ `VERIFIED`** (≥ 85), 11 `NEEDS_DISCOVERY`, 15 ứng viên VEVO/phụ `PENDING_REVIEW`, 4 kênh trùng/0 video `REJECTED` | `data/artist_channels.csv`; `verify-channels` run `20261230T064418Z-d33144` (3 unit); `check-channels` khớp CSV ↔ BigQuery |
| 2.10 Commit & bàn giao | Sửa lỗi nhỏ, chạy 89 unit test + 1 integration test rollback xanh, cập nhật nhật ký này, commit/push CI xanh | Commit code/test/evidence `c353da0` (`main`) |

### Lựa chọn 3 nghệ sĩ test (Task 2.8) và số liệu BigQuery (`2026-12-30`)
**Lý do chọn:**
1. **`uk-20261119-001-eminem` (Eminem — `EminemVEVO`, `VEVO`, 105 video):** nghệ sĩ ít video (< 200), đại diện kênh `VEVO`, dùng cho bước 1 (chạy 1 nghệ sĩ).
2. **`uk-20261119-002-michael-jackson` (Michael Jackson, `PRIMARY`, 159 video):** nghệ sĩ quy mô trung bình (< 200), kênh Official Artist Channel `PRIMARY`, kiểm chứng trường hợp không có video mới trong 30 ngày.
3. **`uk-20261119-020-jamie-miller` (Jamie Miller, `PRIMARY`, 284 video):** số video lớn hơn rõ rệt (> 200), có **7 video đăng trong 30 ngày gần nhất** với cả top-level comment lẫn reply để kiểm chứng đầy đủ pipeline comments tầng A và hoàn tất backlog (`backlog_done = true`).

| Nghệ sĩ | Kênh (`role`) | `videoCount` (API) | Video đã thu | `backlog_done` | Stats ngày `2026-12-30` | Comments (Replies) | Trạng thái comment tầng A |
|---|---|---:|---:|:---:|---:|---:|---|
| Eminem (`001`) | `UC20vb-R_px4CguHzzBPhoyQ` (`VEVO`) | 104 | 105 | `true` | 105 | 0 (0) | Không có video ≤ 30 ngày |
| Michael Jackson (`002`) | `UC5OrDvL9DscpcAstz7JnQGA` (`PRIMARY`) | 20 | 159 | `true` | 159 | 0 (0) | Không có video ≤ 30 ngày |
| Jamie Miller (`020`) | `UCilqV3GecszUjixKZWsuZ-w` (`PRIMARY`) | 281 | 284 | `true` | 284 | 1.985 (247) | 7/7 video `OK` (`threads_fetched=1.738`, `replies_fetched=247`) |

- *Ghi chú đối chiếu `videoCount`*: sai lệch nhỏ (105 vs 104 ở Eminem, 284 vs 281 ở Jamie Miller) do video unlisted/private hoặc độ trễ cập nhật bộ đếm của YouTube; ở Michael Jackson (159 vs 20), kênh OAC chỉ đếm video tải trực tiếp lên kênh chính trong `statistics.videoCount` nhưng playlist uploads `UU...` bao gồm cả các video liên kết thuộc OAC.
- *Dữ liệu thử nghiệm bổ sung ngày 25/12 còn trong dataset dev*: Maroon 5 (`160/160`, `backlog_done = true`), Jason Derulo (`500/6.305`, `backlog_done = false`, 195 comments gồm 26 replies).

### Kết quả kiểm chứng Idempotent, Toàn vẹn và Đối chiếu Log (Task 2.8)
| Run | Lệnh | `status` | `units_total` | `units_by_endpoint` (`pipeline_runs` vs log) | Ghi chú |
|---|---|---|---:|---|---|
| `20261230T064551Z-45091a` | `--env dev --artist-id uk-20261119-001-eminem` | `SUCCESS` | 4 | `videos.list: 3`, `playlistItems.list: 1` (**khớp 100%**) | Snapshot stats 105 video ngày `2026-12-30`, 0 video mới |
| `20261230T064656Z-9add96` | `--env dev --artist-id ...001,...002,...020 --max-backlog-pages 6` | `SUCCESS` | 26 | `videos.list: 10`, `playlistItems.list: 8`, `commentThreads.list: 8` (**khớp 100%**) | Stats 209 video còn lại (bỏ qua Eminem), hoàn tất 234 video backlog Jamie Miller, +349 comment mới |
| `20261230T065059Z-98135b` | Chạy lại y hệt lần 1 (idempotent) | `SUCCESS` | 10 | `playlistItems.list: 3`, `commentThreads.list: 7` (**khớp 100%**) | **`stats` = 0 unit** (`stats_all_done`); `videos.list` = 0; `clean.comments` +0 dòng |

- **Truy vấn kiểm tra trùng khóa trước và sau lượt idempotent (`20261230T065059Z-98135b`):**
  - `clean.videos`: `COUNT(*) = 1.208`, `COUNT(DISTINCT video_id) = 1.208` (trước = sau = `1.208`).
  - `clean.comments`: `COUNT(*) = 2.180`, `COUNT(DISTINCT comment_id) = 2.180` (trước = sau = `2.180`).
  - `clean.video_stats_history`: `COUNT(*) = 1.627`, `COUNT(DISTINCT CONCAT(video_id, CAST(snapshot_date AS STRING))) = 1.627` (trước = sau = `1.627`).
- **Truy vấn liên kết toàn vẹn:**
  - Video không có `artist_id` trong `clean.artists`: **0**
  - Video không có `(artist_id, channel_id)` trong `clean.artist_channels`: **0**
  - Reply không có `parent_comment_id` tồn tại trong `clean.comments`: **0** (trên tổng 273 reply)
  - Comment cấp đầu có `parent_comment_id IS NOT NULL`: **0**

### Phân loại kênh 100 nghệ sĩ (Task 2.9)
| Trạng thái | Số dòng CSV | Số dòng BigQuery (`clean.artist_channels`) | Số nghệ sĩ duy nhất | Ghi chú |
|---|---:|---:|---:|---|
| `VERIFIED` | 89 | 89 | **89** | Đạt mục tiêu ≥ 85; 0 kênh thiếu `uploads_playlist_id`, 0 kênh thiếu `evidence_url`, 0 kênh có `video_count = 0` |
| `PENDING_REVIEW` | 15 | 15 | 0 (chỉ là kênh phụ/VEVO) | Các kênh VEVO/SECONDARY bổ sung của những nghệ sĩ đã có kênh `PRIMARY` `VERIFIED` |
| `REJECTED` | 4 | 4 | 0 | Loại 4 kênh trùng/0 video: `TaylorSwiftVEVO` (0 video, thay bằng OAC `UCqECaJ8Gagnn7YCbPEzWH6g`), Coldplay `@coldplaytv` (0 video), Burna Boy ứng viên MusicBrainz sai (`0 video / 191 sub`, thay bằng OAC `UCEzDdNqNkT-7rSfSGSr1hWg`), George Michael `@georgemofficial` (13 video, chọn OAC `UCR1LVH-teuA3-Kfy576TYSw`) |
| `NEEDS_DISCOVERY` | 11 | 0 (chỉ trong CSV) | **11** | Chưa có `channel_id` (bỏ qua khi nạp BQ vì `channel_id NOT NULL`, đúng thiết kế `test_staging_skips_rows_without_channel`); đều có `notes` giải thích, chuyển D3 `discovery.py` |
| **Tổng** | **119** | **108** | **100** | `test_csv_file_is_valid` pass (100/100 nghệ sĩ trong CSV); `check-channels` khớp CSV ↔ BigQuery |

- *Lưu ý truy vấn `LEFT JOIN clean.artist_channels WHERE c.artist_id IS NULL` trên BigQuery*: trả đúng `11`, tương ứng 11 nghệ sĩ `NEEDS_DISCOVERY` chưa có `channel_id` đang lưu trong `data/artist_channels.csv` để D3 chạy `search.list`.

### Quota D2
| Ngày quota (`America/Los_Angeles`) | Số run (`SUCCESS`/`FAILED`) | Unit trong `pipeline_runs` | `channels.list` ngoài runner | `search.list` |
|---|---:|---:|---:|---:|
| `2026-12-21` | 4 (3 / 1) | 8 | 0 | 0 |
| `2026-12-23` | 8 (4 / 4) | 6 | 0 | 0 |
| `2026-12-24` | 9 (7 / 2) | 69 | 3 | 0 |
| `2026-12-29` (nghiệm thu 30/12 ICT) | 3 (3 / 0) | 40 | 6 | 0 |
| **Tổng D2** | **24** | **123** | **9** | **0** |

Tổng tiêu thụ toàn D2 là **132 unit** (thấp hơn nhiều mức dự kiến 500–1.500 unit; mỗi ngày quota đều < 1% trần 10.000 unit).

### Vướng mắc gặp phải và cách xử lý
- **`merge_video_comment_status.sql` ghi đè `threads_fetched`/`replies_fetched` về `0`** khi chạy lại video không có comment mới (phát hiện ở 2 video Jason Derulo ngày 25/12): sửa câu `WHEN MATCHED` sang cộng dồn `COALESCE(T.threads_fetched, 0) + COALESCE(S.threads_fetched, 0)` và `COALESCE(T.replies_fetched, 0) + COALESCE(S.replies_fetched, 0)` — đã xác nhận giữ đúng `1.738 / 247` ở Jamie Miller sau lượt idempotent.
- **Log D2 ban đầu không có từng lệnh API và `cli.py` thiếu cờ `--env`**: bổ sung cờ `--env dev|prod` vào `cli.py`, phát sự kiện JSON `api_call` (kèm `endpoint`, `request_id`, `units`, `artist_id`) trong `videos.py`/`stats.py`/`comments.py` và in `units_by_endpoint` ở `run_finished` để đối chiếu 1-1 với `raw.pipeline_runs`; xóa file rỗng `docs/evidence/d2_run_1artist.log`.
- **Typo biến retention**: sửa `RAW_RENTENTION_DAYS` → `RAW_RETENTION_DAYS`, khôi phục `STATS_RETENTION_DAYS=365` trong `.env.example` (khớp `docs/data_retention.md` và `README.md`), sửa `REFRESH_RETRNTION_DAYS` → `REFRESH_AFTER_DAYS` trong `config.py`.
- **Ứng viên kênh sai / 0 video từ Wikidata/MusicBrainz**: phát hiện `TaylorSwiftVEVO` (0 video), Burna Boy (`UC3RgU_UalD5aw3kXlWAzUag`, 0 video / 191 sub), Coldplay `@coldplaytv` (0 video) và George Michael 2 kênh trùng tên; đã tra nguồn chính thức, thay đúng Official Artist Channel và đặt 4 dòng thừa thành `REJECTED`.

### Test cuối ngày D2
- Unit test offline (`pytest test -v`): **89 passed** (`test_api`, `test_catalogue`, `test_channels`, `test_quota`, `test_stats_comments`, `test_videos`, `test_warehouse`).
- Integration test rollback (`pytest test/test_warehouse_integration.py -m integration -v`): **1 passed** trên dataset `yt_uk_dev_*`.

### Bàn giao sang D3
- **Commit code/dữ liệu/test D2**: `c353da0` (`c353da0084ad9ac9cd2d5f66e26b023b0943f460`)
- **Ba pipeline chạy thật ổn định**: `videos`, `stats`, `comments` (tầng A), kèm schema `001`–`003` và transaction rollback.
- **Số unit tham chiếu của 3 nghệ sĩ (lần 1 vs lặp lại)**: 26 unit (lần 1 nạp 209 stats + 234 video backlog + 349 comment) → 10 unit (lần 2 idempotent: `stats=0`, `playlistItems=3`, `commentThreads=7`).
- **Danh sách 11 nghệ sĩ `NEEDS_DISCOVERY` cho Task 3.6 (`discovery.py` / `search.list`)**:
  - `#9` `uk-20261119-009-d-block-europe` (D-Block Europe)
  - `#21` `uk-20261119-021-alka-yagnik` (Alka Yagnik)
  - `#22` `uk-20261119-022-antonio-cipriano` (Antonio Cipriano)
  - `#44` `uk-20261119-044-udit-narayan` (Udit Narayan)
  - `#59` `uk-20261119-059-kpop-demon-hunters-cast` (KPop Demon Hunters Cast)
  - `#62` `uk-20261119-062-disney` (Disney)
  - `#84` `uk-20261119-084-gur-sidhu` (Gur Sidhu)
  - `#86` `uk-20261119-086-huntr-x` (HUNTR/X)
  - `#92` `uk-20261119-092-rei-ami` (REI AMI)
  - `#95` `uk-20261119-095-florin-salam` (Florin Salam)
  - `#99` `uk-20261119-099-sombr` (sombr)
- **Danh sách `PENDING_REVIEW`**: 15 kênh VEVO/SECONDARY bổ sung (mọi nghệ sĩ tương ứng đều đã có kênh `PRIMARY` ở trạng thái `VERIFIED`).
