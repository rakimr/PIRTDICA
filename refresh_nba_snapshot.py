"""Try one all-or-nothing refresh. Restore never contacts NBA.com."""

import argparse
import os
from utils.db_connection import create_runtime_engine
from utils.nba_season import nba_api_season
from utils.nba_snapshot import (
    baseline,
    captured,
    load_latest,
    restore_local,
    validate,
    publish,
)


def run(engine, database, restore_only=False):
    try:
        with engine.connect() as conn:
            saved = load_latest(conn)
    except Exception as exc:
        print(
            "Durable snapshot unavailable:",
            type(exc).__name__,
            "using bundled December 29 fallback",
        )
        restore_local(database, baseline())
        return 1
    restore_local(database, saved)
    print("Restored NBA inputs through", captured(saved), flush=True)
    if restore_only:
        return 0
    try:
        from utils.nba_collection import collect, prepare

        season = nba_api_season()
        candidate = prepare(collect(season), season, database)
        validate(candidate, saved)
        publish(engine, candidate)
    except Exception as exc:
        print(
            "NBA refresh rejected; keeping saved inputs:",
            type(exc).__name__,
            str(exc)[:180] if isinstance(exc, ValueError) else "",
        )
        return 1
    restore_local(database, candidate)
    print("Published complete NBA inputs through", captured(candidate))
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--restore-only", action="store_true")
    args = parser.parse_args()
    url = os.environ.get("SUPABASE_DATABASE_URL") or os.environ.get("DATABASE_URL")
    return run(
        create_runtime_engine(url) if url else None, "dfs_nba.db", args.restore_only
    )


if __name__ == "__main__":
    raise SystemExit(main())
