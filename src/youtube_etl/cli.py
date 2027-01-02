import argparse
from pathlib import Path

Root=Path(__file__).resolve().parents[2]
SQl_DIR=Root/"sql"

def cmd_init_schema(arg:argparse.Namespace)->None:
    from youtube_etl.config import settings
    from youtube_etl.warehouse import apply_sql

    for path in sorted(SQl_DIR.glob("[0-9][0-9][0-9]_*.sql")):
        print(f"apply {path.name}")
        apply_sql(path)
    print("Done")

def cmd_load_catalogue(arg: argparse.Namespace)->None:
    from youtube_etl.pipelines.catalogue import load_catalouge
    from youtube_etl.runs import new_run_id
    
    run_id= new_run_id()
    print(f"run_id={run_id} csv={arg.csv}")
    result= load_catalouge(arg.csv, SQl_DIR/"merge_artist.sql",run_id)
    print(f"staged_rows={result['staged_rows']} merged_rows={result['merged_rows']}")
    print("Done")

def cmd_smoke_channel(arg: argparse.Namespace)->None:
    import json
    from youtube_etl.pipelines.smoke import smoke_channel
    from youtube_etl.runs import new_run_id
    result = smoke_channel(new_run_id(), handel=arg.handle, channel_id= arg.channel_id)
    print(json.dumps(result, ensure_ascii=False))

CHANNELS_CSV = Root/"data"/"artist_channels.csv"
ARTISTS_CSV = Root/"data"/"artists.csv"
MERGE_CHANNELS_SQL = SQl_DIR/"merge_artist_channels.sql"

def _print_status_check(rows) -> bool:
    from youtube_etl.pipelines.channels import compare_status_counts
    csv_counts, bq_counts = compare_status_counts(rows)
    ok = csv_counts == bq_counts
    print(f"{'status':<16}{'csv':>6}{'bigquery':>10}")
    for s in sorted(set(csv_counts) | set(bq_counts)):
        print(f"{s:<16}{csv_counts.get(s, 0):>6}{bq_counts.get(s, 0):>10}")
    print("status counts match" if ok else "MISMATCH between CSV and clean.artist_channels")
    return ok

def cmd_verify_channels(arg: argparse.Namespace)->None:
    from collections import Counter
    from youtube_etl.pipelines.channels import load_channels, verify_channels
    from youtube_etl.runs import new_run_id

    run_id = new_run_id()
    print(f"run_id={run_id} csv={arg.csv}")
    res = verify_channels(arg.csv, ARTISTS_CSV, run_id, write=not arg.dry_run)
    print(f"checked={res['checked']} quota_units={res['units']}")
    print("status:", dict(Counter(r["status"] for r in res["rows"])))
    verified_artists = {r["artist_id"] for r in res["rows"] if r["status"] == "VERIFIED"}
    print(f"artists_verified={len(verified_artists)}")
    if arg.dry_run or arg.no_load:
        return
    out = load_channels(res["rows"], ARTISTS_CSV, MERGE_CHANNELS_SQL, run_id,
                        stats=res["stats"], fetched_at=res["fetched_at"])
    print(f"staged_rows={out['staged_rows']} merged_rows={out['merged_rows']} "
          f"skipped_no_channel={out['skipped_no_channel']}")
    _print_status_check(res["rows"])

def cmd_load_channels(arg: argparse.Namespace)->None:
    from youtube_etl.pipelines.channels import load_channels, read_channels_csv
    from youtube_etl.runs import new_run_id

    run_id = new_run_id()
    rows = read_channels_csv(arg.csv)
    out = load_channels(rows, ARTISTS_CSV, MERGE_CHANNELS_SQL, run_id)
    print(f"run_id={run_id} staged_rows={out['staged_rows']} merged_rows={out['merged_rows']} "
          f"skipped_no_channel={out['skipped_no_channel']}")
    _print_status_check(rows)

def cmd_check_channels(arg: argparse.Namespace)->None:
    from youtube_etl.pipelines.channels import read_channels_csv
    if not _print_status_check(read_channels_csv(arg.csv)):
        raise SystemExit(1)

def _artist_ids(text: str)-> list[str]:
    ids = list(dict.fromkeys(x.strip() for x in text.split(",") if x.strip()))
    if not ids:     # ví dụ --artist-id "$BIEN_RONG": không được hiểu thành chạy tất cả
        raise argparse.ArgumentTypeError("không có artist_id nào. Muốn chạy tất cả thì bỏ hẳn cờ này")
    return ids

def cmd_run(arg: argparse.Namespace)-> None:
    if arg.env:
        from youtube_etl.config import settings
        from youtube_etl.warehouse import get_client
        settings.ENV = arg.env
        settings.BQ_RAW_DATASET = f"yt_uk_{arg.env}_raw"
        settings.BQ_CLEAN_DATASET = f"yt_uk_{arg.env}_clean"
        get_client.cache_clear()
    from youtube_etl.runner import run
    all_tasks=["videos","stats","comments"]
    tasks=all_tasks if not arg.task or "all" in arg.task else list(dict.fromkeys(arg.task))
    # pyrefly: ignore[unexpected-keyword]
    run(tasks, max_artists=arg.max_artists, max_backlog_pages=arg.max_backlog_pages, artist_ids=arg.artist_id, trigger=arg.trigger)

def build_parser()-> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="youtube-etl",
        description="Youtube ETL Top 100 UK Data Pipeline"
    )
    sub= parser.add_subparsers(dest="command", required=True)

    p= sub.add_parser("load-catalogue", help="load data/artist.csv -> staging -> merge clean.artist")
    p.add_argument("--csv", type=Path, default=Root/"data"/"artists.csv",
                    help="path file catalogue (default: data/artists.csv)")
    p.set_defaults(func=cmd_load_catalogue)

    p=sub.add_parser("init-schema", 
                    help="create bigquery table from sql/001_schema.sql")
    p.set_defaults(func=cmd_init_schema)

    p=sub.add_parser("smoke-channel", help="channels.list -> raw.api_responses")
    g=p.add_mutually_exclusive_group(required=True)
    g.add_argument("--handle", help="example @eminem")
    g.add_argument("--channel-id", help="example UC.....")
    p.set_defaults(func=cmd_smoke_channel)

    p=sub.add_parser("verify-channels",
                    help="T2: channels.list (batch 50) -> update artist_channels.csv -> MERGE clean.artist_channels")
    p.add_argument("--csv", type=Path, default=CHANNELS_CSV)
    p.add_argument("--dry-run", action="store_true", help="call API, do not write CSV or BigQuery")
    p.add_argument("--no-load", action="store_true", help="update CSV only, skip BigQuery load")
    p.set_defaults(func=cmd_verify_channels)

    p=sub.add_parser("load-channels", help="load artist_channels.csv -> staging -> MERGE clean.artist_channels (no API)")
    p.add_argument("--csv", type=Path, default=CHANNELS_CSV)
    p.set_defaults(func=cmd_load_channels)

    p=sub.add_parser("check-channels", help="compare status counts: CSV vs clean.artist_channels")
    p.add_argument("--csv", type=Path, default=CHANNELS_CSV)
    p.set_defaults(func=cmd_check_channels)

    p=sub.add_parser("run", help="chạy pipeline theo --task")
    p.add_argument("--env", choices=["dev", "prod"], default=None, help="môi trường chạy (dev|prod), ghi đè ENV từ .env")
    p.add_argument("--task", action="append", default=None, choices=["all","videos","stats","comments"])
    p.add_argument("--max-units", type=int, default=None, help="trần unit của run này, chỉ hạ được trần mặc định")
    p.add_argument("--artist-id", type=_artist_ids, default=None, help="danh sách artist_id cách nhau bằng dấu phẩy, ex: id1, id2, id3")
    p.add_argument("--max-artists", type=int, default=None)
    p.add_argument("--max-backlog-pages", type=int, default=5, help="số trang backlog tối đa mõi kênh chảy run")
    p.add_argument("--trigger", choices=["timer", "manual","manual_validation"], default="manual")
    p.set_defaults(func=cmd_run)

    return parser

def main(argvs: list[str] | None = None)-> None:
    args=build_parser().parse_args(argvs)
    args.func(args)

if __name__ == "__main__":
    main()