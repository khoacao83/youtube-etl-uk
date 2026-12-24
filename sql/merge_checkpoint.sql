merge `${RAW}.pipeline_checkpoints` T
using (select @task_type as task_type, @entity_id as entity_id) S
on T.task_type = S.task_type and T.entity_id=S.entity_id
when matched then update set
    watermark=parse_json(@watermark), page_token= @page_token, status=@cp_status,
    last_error =NULL, updated_run_id=@run_id, updated_at=current_timestamp()
when not matched then insert
    (task_type, entity_id, watermark, page_token, status, updated_run_id, updated_at)
values (@task_type, @entity_id, parse_json(@watermark), @page_token, @cp_status, @run_id, current_timestamp())
