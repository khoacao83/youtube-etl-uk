1. Các chính sách cốt lõi của YouTube (YouTube API Services Developer Policies)

# Thời hạn tối đa được giữ dữ liệu không làm mới là bao lâu?
  • Chính sách (Section III.E.4 - Storage and Caching):
  Google quy định không được lưu trữ dữ liệu API (Authorized Data / API Data lấy bằng API key) quá 30 ngày lịch (30 calendar days) mà không làm mới (refresh) hoặc xóa.
  • Quyết định: Mọi dữ liệu metadata của Video, Kênh và Comment lưu trong database phải được làm mới định kỳ; đặt `REFRESH_AFTER_DAYS = 25` (dự phòng 5 ngày trước mốc 30 ngày khi thiếu quota). Nếu quá 30 ngày không thể làm mới (hoặc không còn theo dõi), dữ liệu phải bị xóa hoặc vô hiệu hóa.

# `video_stats_history` được giữ bao lâu?
  • Chính sách (Section III.E.4 & III.E.2):
  Mục III.E.4 không cho phép lưu quá 30 ngày với số liệu thống kê (views, likes, comments count) lấy bằng API key; mục III.E.2 nói về dữ liệu tổng hợp (aggregated data) chứ không miễn trừ lưu từng bản ghi thô theo video quá 30 ngày.
  • Quyết định: Đặt `STATS_RETENTION_DAYS = 30` và áp dụng `partition_expiration_days = 30` trên `clean.video_stats_history` (partition theo `snapshot_date`, 1 snapshot mỗi video mỗi ngày UTC, ghi lần đầu thắng).

# Comment và thông tin tác giả cần làm mới hay xóa khi nào?
  • Người dùng trên YouTube có quyền sửa, xóa bình luận hoặc xóa tài khoản bất cứ lúc nào.
  • Quyết định:
    • Comment chỉ lưu tối đa 30 ngày (`COMMENT_RETENTION_DAYS = 30`), xóa theo `fetched_at` bằng task `purge` (không đặt partition expiration trên `clean.comments` vì bảng chia partition theo `DATE(published_at)`, sẽ xóa nhầm comment cũ lấy mẫu ở tầng B). Khi xóa comment cha, xóa luôn các reply con để không tạo reply mồ côi.
    • Bảo vệ danh tính tác giả: Không lưu ảnh đại diện, không lưu tên hiển thị; cột `author_hash` băm SHA-256 kèm `AUTHOR_HASH_SALT` (từ chối chạy nếu salt rỗng). Trước khi nạp `raw.api_responses`, lọc bỏ toàn bộ tên, ảnh đại diện và ID kênh tác giả khỏi payload comment.

# Khi video hoặc kênh bị gỡ thì phải xử lý thế nào?
  • Khi một video/kênh bị xóa hoặc chuyển sang chế độ riêng tư (Private/Deleted), API trả về 404 hoặc không trả về ID đó trong batch thành công.
  • Quyết định:
    • Đánh dấu `is_available = FALSE` và ghi `removed_at` cho video (`status = 'UNAVAILABLE'` cho kênh).
    • Xóa các bình luận liên quan thuộc video đã bị gỡ trong tác vụ `purge`.


2. Bảng chốt thời hạn lưu trữ cho từng bảng

| Bảng BigQuery | Thời hạn lưu trữ | Cơ chế xử lý | Lý do theo chính sách |
|---|---|---|---|
| `clean.artists` | Không giới hạn | Cập nhật theo tuần chart | Dữ liệu bảng xếp hạng công khai (YouTube Charts UK), không lấy từ API Data v3. |
| `clean.artist_channels` | Không giới hạn (làm mới mỗi ngày) | Cập nhật / đánh dấu `UNAVAILABLE` | Danh mục mapping nghệ sĩ - kênh YouTube chính thức, kiểm tra hằng ngày qua `refresh_channels`. |
| `clean.videos` | Làm mới mỗi 25 ngày (≤ 30 ngày) | Cập nhật / MERGE đè, đánh dấu `is_available = FALSE` khi bị gỡ | Tuân thủ Section III.E.4 (không giữ API data chưa làm mới quá 30 ngày). |
| `clean.comments` | 30 ngày theo `fetched_at` | `purge` xóa theo `fetched_at` (kèm reply con) và khi video bị gỡ | Tuân thủ Section III.E.4 và quyền riêng tư người dùng; không dùng partition expiration để tránh xóa nhầm tầng B. |
| `clean.video_stats_history` | 30 ngày (`STATS_RETENTION_DAYS = 30`) | `partition_expiration_days = 30` theo `snapshot_date` (UTC) | Tuân thủ Section III.E.4 đối với thống kê lấy bằng API key. |
| `raw.api_responses` | 30 ngày (`RAW_RETENTION_DAYS = 30`) | `partition_expiration_days = 30` theo `DATE(fetched_at)`; đã lọc PII tác giả | Chỉ lưu raw payload phục vụ audit/debug. |
| `raw.staging_*` | 7 ngày | `partition_expiration_days = 7` theo `DATE(load_timestamp)` | Dữ liệu trung chuyển tạm thời trước MERGE. |
| `raw.pipeline_checkpoints` | Không giới hạn | Ghi đè trạng thái mới nhất trong transaction | Dữ liệu trạng thái vận hành, không chứa nội dung YouTube. |
| `raw.pipeline_runs` | 180 ngày | `partition_expiration_days = 180` | Dữ liệu giám sát và đối soát quota. |
