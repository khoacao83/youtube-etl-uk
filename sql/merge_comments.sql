merge `${CLEAN}.comments` T 
using (
    select * from `${RAW}.staging_comments`
    where run_id=@run_id and batch_id=@batch_id
    qualify row_number() over (partition by comment_id order by fetched_at desc)=1
) S 
on T.comment_id = S.comment_id
when matched then update SET
    text_original=S.text_original,
    like_count=S.like_count,
    updated_at=S.updated_at,
    run_id=S.run_id,
    fetched_at=S.fetched_at,
    load_timestamp=S.load_timestamp
when not matched then insert
(
    comment_id, video_id, artist_id, parent_comment_id, is_reply, text_original,
    author_hash, like_count, published_at, updated_at, sample_mode, run_id, fetched_at,load_timestamp
)    
values(
    S.comment_id, S.video_id, S.artist_id, S.parent_comment_id, S.is_reply, S.text_original,
    S.author_hash, S.like_count, S.published_at, S.updated_at, S.sample_mode, S.run_id, 
    S.fetched_at, S.load_timestamp)