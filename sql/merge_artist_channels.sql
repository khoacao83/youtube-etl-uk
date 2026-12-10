MERGE `${CLEAN}.artist_channels` AS T
USING (
    SELECT * EXCEPT (rn)
    FROM (
        SELECT *,
            ROW_NUMBER() OVER (
                PARTITION BY artist_id, channel_id
                ORDER BY load_timestamp DESC
            ) AS rn
        FROM `${RAW}.staging_artist_channels`
        WHERE run_id = @run_id
    )
    WHERE rn = 1
) AS S
ON  T.artist_id = S.artist_id
AND T.channel_id = S.channel_id

WHEN MATCHED THEN UPDATE SET
    channel_title = S.channel_title,
    channel_role = S.channel_role,
    status = S.status,
    verification_method = S.verification_method,
    evidence_url = S.evidence_url,
    uploads_playlist_id = S.uploads_playlist_id,
    -- nạp lại từ CSV không có số liệu API: giữ giá trị cũ
    video_count = COALESCE(S.video_count, T.video_count),
    subscriber_count = COALESCE(S.subscriber_count, T.subscriber_count),
    verified_at = S.verified_at,
    notes = S.notes,
    run_id = S.run_id,
    fetched_at = S.fetched_at,
    load_timestamp = CURRENT_TIMESTAMP()

WHEN NOT MATCHED THEN INSERT (
    artist_id, channel_id, channel_title, channel_role, status, verification_method,
    evidence_url, uploads_playlist_id, video_count, subscriber_count, verified_at,
    notes, run_id, fetched_at, load_timestamp
) VALUES (
    S.artist_id, S.channel_id, S.channel_title, S.channel_role, S.status, S.verification_method,
    S.evidence_url, S.uploads_playlist_id, S.video_count, S.subscriber_count, S.verified_at,
    S.notes, S.run_id, S.fetched_at, CURRENT_TIMESTAMP()
);
