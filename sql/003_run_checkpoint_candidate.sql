create table if not exists `${RAW}.api_responses`(
    run_id string not null, -- khớp với log của lần chạy
    endpoint string not null,   -- "channels.list","playlistItems.list",...
    request_params json,     -- {"id":"...", "part":"..."} ( không chứa API key)
    response_json json not null,    -- nguyên văn response
    item_count int64,   
    page_token string,  -- dùng khi phân trang
    quota_units int64 not null,  -- channels.list =1
    fetched_at timestamp not null,  -- lúc gọi APPI 
    load_timestamp timestamp not null  -- lúc ghi vào BigQuery
)
partition by date(fetched_at)
cluster by run_id, endpoint
options ( 
    partition_expiration_days = ${RAW_RETENTION_DAYS},
    description = "raw youtube API payload; audit/debug only"
)