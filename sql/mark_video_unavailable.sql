UPDATE `${CLEAN}.videos`
SET is_available = FALSE,
    removed_at = COALESCE(removed_at, CURRENT_TIMESTAMP()),
    last_checked_at = CURRENT_TIMESTAMP(),
    run_id = @run_id
WHERE video_id IN UNNEST(@missing_ids)