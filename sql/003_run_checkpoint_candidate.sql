create table if not exists `${RAW}.api_responses`(
    run_id string not null, -- khớp với log của lần chạy
    endpoint string not null,   -- "channels.list","playlistItems.list",...
    request_params json,     -- {"id":"...", "part":"..."} ( không chứa API key)
    response_json json not null,    -- response đã bỏ mọi trường author* (tên, ảnh, ID người bình luận)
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
);

create table if not exists `${RAW}.pipeline_runs` (
    run_id string not null,
    env string not null,
    trigger string not null,
    started_at timestamp not null,
    ended_at timestamp,
    status string not null,
    quota_day date not null,
    snapshot_date date,
    units_by_endpoint json,
    units_total int64 not null,
    rows_by_table json,
    errors_by_type json,
    backlog json,
    git_commit string,
    primary key (run_id) not enforced
)
partition by date(started_at)
options (partition_expiration_days=180);

create table if not exists `${RAW}.pipeline_checkpoints`(
    task_type string not null,
    entity_id string not null,
    watermark json,
    page_token string,
    status string,
    last_error string,
    updated_run_id string,
    updated_at timestamp not null,
    primary key (task_type, entity_id) not enforced
);

create table if not exists `${RAW}.channel_candidates`(
    artist_id string not null,
    channel_id string not null,
    discovered_run_id string not null,
    score int64 not null, -- range [0-100]
    score_reasons array<string>,
    status string not null, -- pending_review/accepted/rejected
    discovered_at timestamp not null,
    load_timestamp timestamp not null,
    -- bổ sung 
    channel_title string,
    custom_url string,
    subscriber_count int64,
    video_count int64,
    search_query string,
    review_reject string,
    reviewed_at timestamp,
    primary key (artist_id, channel_id, discovered_run_id) not enforced
);