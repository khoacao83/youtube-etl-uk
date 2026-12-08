import secrets
from datetime import datetime, timezone

def new_run_id() ->str:
    now=datetime.now(timezone.utc)
    return f"{now:%Y%m%dT%H%M%SZ}-{secrets.token_hex(3)}"