import json
import secrets
from datetime import datetime, timezone

def new_run_id() ->str:
    now=datetime.now(timezone.utc)
    return f"{now:%Y%m%dT%H%M%SZ}-{secrets.token_hex(3)}"

def log_event(ctx, event, task=None, artist_id=None, **extra):
    print(json.dumps({"ts":datetime.now(timezone.utc).isoformat(), "run_id": ctx.run_id,
                    "task": task, "artist_id": artist_id, "event":event, **extra},
                    ensure_ascii=False, default=str), flush=True)