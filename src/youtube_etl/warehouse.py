""" Lớp truy cập bigquery: chạy sql, load job, merge. """

from functools import lru_cache
from pathlib import Path
from string import Template

from google.cloud import bigquery
from datetime import datetime, timezone
from youtube_etl.config import settings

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

def load_rows(table: str, rows: list[dict])->int:
    # load job JSON, write_append cho table dang ${row}.staging_artists
    if not rows:
        return 0
    
    client =get_client()
    target = client.get_table(render_sql(table))
    job_config = bigquery.LoadJobConfig(
        schema=target.schema,
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        create_disposition=bigquery.CreateDisposition.CREATE_NEVER,
    )
    job=client.load_table_from_json(
        rows, target.reference, job_config=job_config
    )
    job.result()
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