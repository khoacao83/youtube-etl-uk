merge `${CLEAN}.video_comment_status` T
using (
    select * from `${RAW}.staging_video_comment_status`
    where run_id=@run_id and batch_id=@batch_id
) S 
on T.video_id = S.video_id
when matched then update set
    comment_fetch_status = S.comment_fetch_status,
    threads_fetched = COALESCE(T.threads_fetched, 0) + COALESCE(S.threads_fetched, 0),
    replies_fetched = COALESCE(T.replies_fetched, 0) + COALESCE(S.replies_fetched, 0),
    comment_count_at_fetch = COALESCE(S.comment_count_at_fetch, T.comment_count_at_fetch),
    last_fetched_at = S.last_fetched_at
when not matched then insert
    (video_id, comment_fetch_status, threads_fetched, replies_fetched, comment_count_at_fetch, last_fetched_at)
values(
    S.video_id, S.comment_fetch_status, S.threads_fetched, S.replies_fetched, S.comment_count_at_fetch, S.last_fetched_at
)