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
