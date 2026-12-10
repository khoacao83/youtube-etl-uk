from __future__ import annotations

from datetime  import datetime, timezone

from youtube_etl.api import get_youtube_client
from youtube_etl.warehouse import to_api_response_row, load_rows

API_RESPONSES_TABLE ="${RAW}.api_responses"

def smoke_channel(run_id:str, handel: str |None=None, channel_id: str | None=None )-> dict:
        # 1. Dựng params (đúng một bộ lọc, giống channels_list)

    if (handel is None) == (channel_id is None):
        raise ValueError("Add 1 in 2: handel or channel_id")
    params = {"part":"snippet,contentDetails,statistics"}
    if handel:
        params["forHandle"]=handel
    else:
        params["id"]=channel_id
    
        # 2. Gọi API, giữ NGUYÊN response (không chỉ items)

    resp= get_youtube_client().channels().list(**params).execute(num_retries=3)

    # 3. Ghi 1 dòng vào raw.api_responses bằng load job

    row_loaded=load_rows(
        API_RESPONSES_TABLE,
        [to_api_response_row(run_id,"channels.list", params, resp)],
    )

    # 4. Lấy uploads_playlist_id

    items=resp.get("items",[])
    if not items:
        raise ValueError(f"Not found channel: {params}")
    channel = items[0]
    uploads = channel["contentDetails"]["relatedPlaylists"]["uploads"]

    return {
        "run_id": run_id,
        "endpoint": "channels.list",
        "channel_id": channel["id"],
        "channel_title": channel["snippet"]["title"],
        "uploads_playlist_id": uploads,
        "row_loaded": row_loaded,
        "qouta_unit": 1,
    }