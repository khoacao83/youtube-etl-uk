""" Lớp truy cập bigquery: chạy sql, load job, merge. """

from functools import lru_cache
from pathlib import Path
from string import Template

from datetime import datetime, timezone, date
from youtube_etl.config import settings

from google.cloud import bigquery
from google.api_core.exceptions import GoogleAPICallError


@lru_cache(maxsize=1)
def get_client() -> bigquery.Client:
    return bigquery.Client(
        project = settings.GCP_PROJECT,
        location= settings.BQ_LOCATION,
    )

def render_sql(sql : str)->str:
    #thay thế raw và clean thành các đường dẫn trong config.py
    return Template(sql).substitute(
        RAW=settings.BQ_RAW_DATASET,
        CLEAN = settings.BQ_CLEAN_DATASET,
        RAW_RETENTION_DAYS = settings.RAW_RETENTION_DAYS,
    )

def apply_sql(path : str | Path) -> None:
    #chạy end 2 end 1 file sql 
    sql =Path(path).read_text(encoding = 'utf-8')
    get_client().query(render_sql(sql)).result()

def load_rows(table: str, rows: list[dict], run_id: str | None=None,
                batch_id: str | None=None)->int:
    # load job JSON, write_append cho table dang ${row}.staging_artists
    if not rows:
        return 0
    
    stamp = { k: v for k,v in (("run_id", run_id), ("batch_id", batch_id)) if v is not None}
    rows = [{**r, **stamp} for r in rows]

    client =get_client()
    target = client.get_table(render_sql(table))
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        schema=target.schema, # schema tường minh, không autodetect
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        create_disposition=bigquery.CreateDisposition.CREATE_NEVER,
        ignore_unknown_values=False,   # thừa cột → lỗi, không lặng lẽ bỏ
        max_bad_records=0,        # 1 dòng hỏng → cả job lỗi
    )
    job=client.load_table_from_json(rows, target.reference, job_config=job_config)
    try:
        job.result()
    except GoogleAPICallError as e:
        raise RuntimeError(f"Load {table} lỗi  (job{job.job_id}): {job.errors or e }") from e

    if job.output_rows != len(rows):
        raise RuntimeError(f"load {table}:{job.output_rows}/{len(rows)} dòng (job {job.job_id})")
    return job.output_rows

def merge(sql:str, params: dict[str, str] | None= None) -> int:
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter(name, "STRING", value)
            for name, value in (params or {}).items()
        ]
    )
    job = get_client().query(render_sql(sql), job_config=job_config)
    job.result()
    return job.num_dml_affected_rows or 0

def _param(name: str, value):
    if isinstance(value, (list, tuple)):
        return bigquery.ArrayQueryParameter(name, "STRING", list(value))
    if isinstance(value, bool):  bq_type="BOOL"
    elif isinstance(value, int): bq_type="INT64"
    elif isinstance(value, float): bq_type="FLOAT64"
    elif isinstance(value, datetime): bq_type="TIMESTAMP"
    elif isinstance(value, date): bq_type="DATE"
    else: bq_type="STRING"
    return bigquery.ScalarQueryParameter(name, bq_type, value)

def build_transaction(statements: list[str])-> str:
    body = ";\n\n".join(s.strip().rstrip(";") for s in statements if s.strip())
    return (
        "BEGIN\n"
        "   BEGIN TRANSACTION;\n\n"
        f"{body};\n\n"
        "   COMMIT TRANSACTION;\n\n"
        "EXCEPTION WHEN ERROR THEN\n"
        "   ROLLBACK TRANSACTION;\n"
        "   RAISE USING MESSAGE = @@error.message;\n"
        "END;"
    )

def commit_batch(statements: list[str], params: dict | None=None)-> int:
    client=get_client()
    script= render_sql(build_transaction(statements))
    job_config=bigquery.QueryJobConfig(
        query_parameters=[_param(k,v) for k,v in (params or {}).items()]
    )
    job = client.query(script, job_config = job_config)
    try:
        job.result()
    except GoogleAPICallError as e:
        raise RuntimeError(f"commit_batch đã ROLLBACK (job {job.job_id}): { e}") from e
    # Script chạy mỗi câu thành một child job; cộng số dòng DML của các câu MERGE
    return sum(c.num_dml_affected_rows or 0 for c in client.list_jobs(parent_job=job.job_id))

def to_api_response_row(run_id, endpoint, params, response, units=1)-> dict:
    now=datetime.now(timezone.utc).isoformat()
    return {
        "run_id": run_id,
        "endpoint": endpoint,
        "request_params": params,
        "response_json": response,
        "item_count": len(response.get("items",[])),
        "page_token": None,
        "quota_units": units,
        "fetched_at": now,
        "load_timestamp": now,
    }

def execute(sql: str, params: dict |None=None)-> int:
    cfg = bigquery.QueryJobConfig(query_parameters=[_param(k,v) for k,v in (params or {}).items()])
    job= get_client().query(render_sql(sql), job_config=cfg)
    job.result()
    return job.num_dml_affected_rows or 0

def query_rows(sql: str, params: dict | None=None)-> list[dict]:
    cfg = bigquery.QueryJobConfig(query_parameters=[_param(k,v) for k,v in (params or {}).items()])
    return [dict(r) for r in get_client().query(render_sql(sql), job_config=cfg).result()]
