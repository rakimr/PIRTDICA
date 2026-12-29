"""Run locally when NBA.com blocks the hosted runner; exports data, never a database."""
import argparse
from datetime import datetime, timezone
import importlib
import json
from pathlib import Path
import re
import time


def source_specs(season):
    if not re.fullmatch(r"\d{4}-\d{2}", season) or (
        int(season[-2:]) != (int(season[:4]) + 1) % 100
    ):
        raise ValueError("Use consecutive years in YYYY-YY format")
    common = {"season": season, "season_type_all_star": "Regular Season"}
    specs = {
        "zones": ("leaguedashplayershotlocations", "LeagueDashPlayerShotLocations",
                  dict(common, distance_range="By Zone", per_mode_detailed="Totals")),
        "hustle": ("leaguehustlestatsplayer", "LeagueHustleStatsPlayer",
                   dict(common, per_mode_time="Totals")),
        "tracking": ("leaguedashptstats", "LeagueDashPtStats",
                     dict(common, per_mode_simple="PerGame", player_or_team="Player",
                          pt_measure_type="Possessions")),
    }
    for name, shot_range in [("overall", "Overall"), ("catch", "Catch and Shoot"),
                             ("pullups", "Pullups"), ("paint", "Less Than 10 ft")]:
        specs[name] = ("leaguedashplayerptshot", "LeagueDashPlayerPtShot",
                       dict(common, per_mode_simple="Totals", general_range_nullable=shot_range))
    return specs


def collect(season, output, timeout=20, only=None):
    specs = source_specs(season)
    bundle = {"format": "pirtdica-archetype-nba-v1", "season": season,
              "season_type": "Regular Season", "datasets": {}, "errors": {}}
    for key, (module, class_name, parameters) in specs.items():
        if only and key != only:
            continue
        print(f"Fetching {key} ({season})...", flush=True)
        try:
            endpoint = getattr(importlib.import_module(
                f"nba_api.stats.endpoints.{module}"), class_name)
            response = endpoint(**parameters, timeout=timeout, headers={
                "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
                              "(KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36",
                "Referer": "https://www.nba.com/", "Origin": "https://www.nba.com",
            })
            frame = response.get_data_frames()[0]
            bundle["datasets"][key] = {
                "endpoint": module, "parameters": parameters,
                "source_fetched_at": datetime.now(timezone.utc).isoformat(),
                "frame": json.loads(frame.to_json(orient="split", index=False)),
            }
        except Exception as error:
            bundle["errors"][key] = f"{type(error).__name__}: {str(error)[:240]}"
            print(f"  Could not fetch {key}: {type(error).__name__}", flush=True)
        time.sleep(1)
    bundle["status"] = "complete" if set(bundle["datasets"]) == set(specs) else "partial"
    output = Path(output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(bundle, allow_nan=False) + "\n")
    print(f"{bundle['status']}: saved {len(bundle['datasets'])}/{len(specs)} datasets to {output}")
    return bundle


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--season", required=True)
    parser.add_argument("--output", type=Path, default=Path("archetype-nba-inputs.json"))
    parser.add_argument("--timeout", type=int, default=20)
    parser.add_argument("--only", choices=list(source_specs("2025-26")),
                        help="Diagnostic probe only; not a complete refresh")
    args = parser.parse_args()
    result = collect(args.season, args.output, args.timeout, args.only)
    raise SystemExit(0 if result["status"] == "complete" else 1)
