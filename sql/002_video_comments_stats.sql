create table if not exists `${CLEAN}.videos`(
    video_id STRING  NOT NULL,
    artist_id STRING NOT NULL,
    channel_id STRING NOT NULL,
    title STRING,
    published_at TIMESTAMP,
    duration_seconds INT64,
    video_type STRING,
    live_broadcast_content STRING,
    is_available BOOL NOT NULL,
    last_checked_at TIMESTAMP,
    removed_at TIMESTAMP,
    run_id STRING NOT NULL,
    fetched_at TIMESTAMP NOT NULL,
    load_timestamp TIMESTAMP NOT NULL,
    primary key (video_id) not enforced
)
cluster by artist_id, channel_id;

create table if not exists `${CLEAN}.video_stats_history`(
    video_id STRING NOT NULL,
    artist_id STRING NOT NULL,
    snapshot_date DATE NOT NULL,
    snapshot_ts TIMESTAMP NOT NULL,
    view_count INT64,
    like_count INT64,
    comment_count INT64,
    run_id STRING NOT NULL,
    primary key (video_id, snapshot_date) not enforced
)
partition by snapshot_date
cluster by artist_id, video_id;

CREATE TABLE IF NOT EXISTS `${CLEAN}.comments`(
    comment_id STRING NOT NULL,
    video_id STRING NOT NULL,
    artist_id STRING NOT NULL,
    parent_comment_id STRING,
    is_reply BOOL NOT NULL,
    text_original STRING,
    author_hash string,
    like_count INT64,
    published_at TIMESTAMP NOT NULL,
    updated_at TIMESTAMP,
    sample_mode STRING NOT NULL,
    run_id STRING NOT NULL,
    fetched_at TIMESTAMP NOT NULL,
    load_timestamp TIMESTAMP NOT NULL,
    primary key (comment_id) not enforced
)
partition by  DATE(published_at)
cluster by video_id;

CREATE TABLE IF NOT EXISTS `${CLEAN}.video_comment_status`(
    video_id STRING NOT NULL,
    comment_fetch_status STRING NOT NULL,
    threads_fetched INT64,
    replies_fetched INT64,
    comment_count_at_fetch INT64,
    last_fetched_at TIMESTAMP,
    primary key (video_id) not enforced
);

-- Staging trong raw: load job append vào đây (được phép trùng), MERGE sang clean
-- theo run_id + batch_id. Không có primary key. Partition tự xóa sau 7 ngày.

create table if not exists `${RAW}.staging_videos`(
    video_id STRING NOT NULL,
    artist_id STRING NOT NULL,
    channel_id STRING NOT NULL,
    title STRING,
    published_at TIMESTAMP,
    duration_seconds INT64,
    video_type STRING,
    live_broadcast_content STRING,
    is_available BOOL NOT NULL,
    last_checked_at TIMESTAMP,
    removed_at TIMESTAMP,
    run_id STRING NOT NULL,
    batch_id STRING,
    fetched_at TIMESTAMP NOT NULL,
    load_timestamp TIMESTAMP NOT NULL
)
partition by date(load_timestamp)
cluster by run_id
options (partition_expiration_days = 7);

create table if not exists `${RAW}.staging_video_stats`(
    video_id STRING NOT NULL,
    artist_id STRING NOT NULL,
    snapshot_date DATE NOT NULL,
    snapshot_ts TIMESTAMP NOT NULL,
    view_count INT64,
    like_count INT64,
    comment_count INT64,
    run_id STRING NOT NULL,
    batch_id STRING,
    load_timestamp TIMESTAMP NOT NULL
)
partition by date(load_timestamp)
cluster by run_id
options (partition_expiration_days = 7);

create table if not exists `${RAW}.staging_comments`(
    comment_id STRING NOT NULL,
    video_id STRING NOT NULL,
    artist_id STRING NOT NULL,
    parent_comment_id STRING,
    is_reply BOOL NOT NULL,
    text_original STRING,
    author_hash STRING,
    like_count INT64,
    published_at TIMESTAMP NOT NULL,
    updated_at TIMESTAMP,
    sample_mode STRING NOT NULL,
    run_id STRING NOT NULL,
    batch_id STRING,
    fetched_at TIMESTAMP NOT NULL,
    load_timestamp TIMESTAMP NOT NULL
)
partition by date(load_timestamp)
cluster by run_id
options (partition_expiration_days = 7);

create table if not exists `${RAW}.staging_video_comment_status`(
    video_id STRING NOT NULL,
    comment_fetch_status STRING NOT NULL,
    threads_fetched INT64,
    replies_fetched INT64,
    comment_count_at_fetch INT64,
    last_fetched_at TIMESTAMP,
    run_id STRING NOT NULL,
    batch_id STRING,
    load_timestamp TIMESTAMP NOT NULL
)
partition by date(load_timestamp)
cluster by run_id
options (partition_expiration_days = 7);
