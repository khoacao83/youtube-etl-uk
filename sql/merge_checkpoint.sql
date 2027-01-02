-- @checkpoints: mảng JSON, mỗi phần tử gồm task_type, entity_id, watermark, page_token, status.
-- Một batch gom nhiều kênh/video nên phải ghi được nhiều dòng checkpoint trong một câu.
merge `${RAW}.pipeline_checkpoints` T
using (
    select json_value(c.task_type) as task_type, json_value(c.entity_id) as entity_id,
        c.watermark as watermark, json_value(c.page_token) as page_token, json_value(c.status) as status
    from unnest(json_query_array(parse_json(@checkpoints))) as c
) S
on T.task_type = S.task_type and T.entity_id=S.entity_id
when matched then update set
    watermark=S.watermark, page_token=S.page_token, status=S.status,
    last_error =NULL, updated_run_id=@run_id, updated_at=current_timestamp()
when not matched then insert
    (task_type, entity_id, watermark, page_token, status, updated_run_id, updated_at)
values (S.task_type, S.entity_id, S.watermark, S.page_token, S.status, @run_id, current_timestamp())
