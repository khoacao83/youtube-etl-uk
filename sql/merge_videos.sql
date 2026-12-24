MERGE `${CLEAN}.videos` AS T
USING (
    SELECT * EXCEPT (rn)
    FROM (
        SELECT *,
            ROW_NUMBER() OVER (
                PARTITION BY video_id
                ORDER BY load_timestamp DESC
            ) AS rn
        FROM `${RAW}.staging_videos`
        WHERE run_id = @run_id AND batch_id = @batch_id
    )
    WHERE rn = 1
) AS S
ON T.video_id = S.video_id

WHEN MATCHED THEN UPDATE SET
    artist_id = S.artist_id,
    channel_id = S.channel_id,
    title = S.title,
    published_at = S.published_at,
    duration_seconds = S.duration_seconds,
    video_type = S.video_type,
    live_broadcast_content = S.live_broadcast_content,
    is_available = S.is_available,
    last_checked_at = S.last_checked_at,
    removed_at = S.removed_at,
    run_id = S.run_id,
    fetched_at = S.fetched_at,
    load_timestamp = CURRENT_TIMESTAMP()

WHEN NOT MATCHED THEN INSERT (
    video_id, artist_id, channel_id, title, published_at, duration_seconds,
    video_type, live_broadcast_content, is_available, last_checked_at, removed_at,
    run_id, fetched_at, load_timestamp
) VALUES (
    S.video_id, S.artist_id, S.channel_id, S.title, S.published_at, S.duration_seconds,
    S.video_type, S.live_broadcast_content, S.is_available, S.last_checked_at, S.removed_at,
    S.run_id, S.fetched_at, CURRENT_TIMESTAMP()
);
