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
    return parser

def main(argvs: list[str] | None = None)-> None:
    args=build_parser().parse_args(argvs)
    args.func(args)

if __name__ == "__main__":
    main()