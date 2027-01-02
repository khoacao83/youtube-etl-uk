-- Khử trùng trong nguồn: một batch gồm nhiều lệnh API, và nhánh "not matched" sẽ insert cả hai dòng nếu S trùng khóa
merge `${CLEAN}.video_stats_history` T
using (select* from `${RAW}.staging_video_stats`
        where run_id= @run_id and batch_id=@batch_id
        qualify row_number() over (partition by video_id, snapshot_date order by snapshot_ts)=1) S
on T.video_id = S.video_id and T.snapshot_date=S.snapshot_date
    and T.snapshot_date=@snapshot_date
when not matched then insert
    (video_id, artist_id, snapshot_date, snapshot_ts, view_count, like_count, comment_count, run_id)
values (S.video_id, S.artist_id, S.snapshot_date, S.snapshot_ts, S.view_count, 
        S.like_count, S.comment_count, S.run_id)
