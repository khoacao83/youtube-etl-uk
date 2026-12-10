## Youtube ETL Top 100 UK


## Data Source
- **Week**: 2026-13-11 đến 2026-19-11
- **source_method**: manual_copy 
- **Evidence**: 'docs/evidence/chart_20262412.png'

## Channel Scope
- **Quyết định**: không đưa kênh tự sinh "Artist - Topic" vào phạm vi mặc định (theo mục 3.2 kế hoạch v2).
- **Lý do**: kênh Topic do YouTube tự tạo, chứa audio tự động của toàn bộ catalogue nên số video phình mạnh, tốn quota mà không phản ánh kênh do nghệ sĩ vận hành.
- **Kênh được đưa vào**: `PRIMARY` (Official Artist Channel hoặc kênh được link từ trang chính thức), `VEVO` (nếu là nơi đăng MV chính thức), `SECONDARY`.
- **Thực thi**: `verify-channels` gán `REJECTED` cho mọi kênh có tên kết thúc bằng "- Topic"; danh mục nằm ở `data/artist_channels.csv`.
