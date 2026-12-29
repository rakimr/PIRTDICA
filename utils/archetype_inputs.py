"""Season-explicit archetype sources; no production connection or model writes."""
from datetime import datetime, timezone
import hashlib
import json
import math
from pathlib import Path
import re
import sqlite3

from bs4 import BeautifulSoup, Comment
import pandas as pd
import requests

from utils.player_name_key import nba_player_name_key

PAGES = {
    "per_poss": ("per_poss", "per_poss_stats"),
    "per_game": ("per_game_stats", "per_game"),
    "advanced": ("advanced", "advanced_stats"),
    "play-by-play": ("pbp_stats", "pbp"),
}
PERFORMANCE_TABLES = (
    "player_per100", "player_stats", "player_positions", "player_shot_zones",
    "player_shot_creation", "player_hustle_stats", "player_tracking_stats",
)


def season_year(season):
    if not re.fullmatch(r"\d{4}-\d{2}", season or ""):
        raise ValueError("Season must use YYYY-YY")
    start = int(season[:4])
    if int(season[-2:]) != (start + 1) % 100:
        raise ValueError("Season must contain consecutive years")
    return start


def number(value):
    if value in (None, ""):
        return None
    result = float(str(value).replace("%", "").replace(",", ""))
    if not math.isfinite(result):
        raise ValueError("Non-finite source statistic")
    return result


def parse_bref(html, page, season):
    """Read only the named regular-season table, preserving traded-player totals."""
    season_year(season)
    soup = BeautifulSoup(html, "html.parser")
    if not soup.title or not re.search(rf"\b{re.escape(season)}\b", soup.title.get_text()):
        raise ValueError(f"{page}: response title does not verify season {season}")
    table = next((soup.find("table", id=name) for name in PAGES[page]
                  if soup.find("table", id=name)), None)
    if table is None:
        for comment in soup.find_all(string=lambda value: isinstance(value, Comment)):
            fragment = BeautifulSoup(str(comment), "html.parser")
            table = next((fragment.find("table", id=name) for name in PAGES[page]
                          if fragment.find("table", id=name)), None)
            if table is not None:
                break
    if table is None or table.find("tbody") is None:
        raise ValueError(f"{page}: expected regular-season table is missing")
    groups = {}
    for row in table.find("tbody").find_all("tr"):
        values = {cell.get("data-stat"): cell.get_text(strip=True)
                  for cell in row.find_all(["td", "th"]) if cell.get("data-stat")}
        name_cell = row.find(attrs={"data-stat": "name_display"}) or row.find(
            attrs={"data-stat": "player"})
        link = name_cell.find("a", href=re.compile(r"^/players/")) if name_cell else None
        if not link:
            continue
        name = name_cell.get_text(strip=True)
        key = nba_player_name_key(name)
        values["_name"] = name
        values["_source_id"] = link["href"].rsplit("/", 1)[-1].removesuffix(".html")
        groups.setdefault(key, []).append(values)
    result = []
    for key, rows in groups.items():
        if len({r["_source_id"] for r in rows}) != 1:
            raise ValueError(f"Distinct source player IDs share canonical identity: {key}")
        def priority(row):
            team = row.get("team_name_abbr", row.get("team_id", ""))
            return (bool(re.fullmatch(r"(?:TOT|\d+TM)", team)),
                    number(row.get("mp")) or 0, number(row.get("games", row.get("g"))) or 0)
        ordered = sorted(rows, key=priority, reverse=True)
        combined = dict(ordered[0])
        for other in ordered[1:]:
            for field, value in other.items():
                if combined.get(field) in (None, "") and value not in (None, ""):
                    combined[field] = value
        combined["_identity"] = key
        result.append(combined)
    if not result:
        raise ValueError(f"{page}: no verified player observations")
    return result


def fetch_bref_frames(season, cache_dir, *, use_cache=False):
    year = season_year(season) + 1
    cache_dir = Path(cache_dir)
    cache_dir.mkdir(parents=True, exist_ok=True)
    sources, parsed = {}, {}
    for page in PAGES:
        url = f"https://www.basketball-reference.com/leagues/NBA_{year}_{page}.html"
        path = cache_dir / f"bref-{season}-{page}.html"
        if not (use_cache and path.exists()):
            response = requests.get(url, timeout=(5, 25), headers={
                "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
                              "(KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36"})
            response.raise_for_status()
            path.write_bytes(response.content)
        content = path.read_bytes()
        parsed[page] = parse_bref(content, page, season)
        sources[page] = {
            "source_url": url, "source_season": season, "season_type": "Regular Season",
            "source_fetched_at": datetime.fromtimestamp(path.stat().st_mtime, timezone.utc).isoformat(),
            "sha256": hashlib.sha256(content).hexdigest(),
        }
    per100 = []
    for row in parsed["per_poss"]:
        games = number(row.get("games", row.get("g")))
        minutes = number(row.get("mp"))
        if games is None or games <= 0 or minutes is None:
            continue
        item = {"player_name": row["_name"], "team": row.get("team_name_abbr", row.get("team_id")),
                "source_player_id": row["_source_id"], "games_played": games,
                "total_minutes": minutes, "mpg": minutes / games}
        for target, field in {
            "pts": "pts", "reb": "trb", "ast": "ast", "stl": "stl", "blk": "blk", "tov": "tov",
        }.items():
            item[f"{target}_per100"] = number(row.get(f"{field}_per_poss"))
        complete = all(item[f"{field}_per100"] is not None
                       for field in ("pts", "reb", "ast", "stl", "blk", "tov"))
        if not complete and games >= 10 and item["mpg"] >= 12:
            raise ValueError(f"Missing required per-100 rates for eligible player {row['_name']}")
        item["fp_per100"] = (
            sum(item[f"{field}_per100"] * weight for field, weight in
                [("pts", 1), ("reb", 1.2), ("ast", 1.5), ("stl", 3), ("blk", 3), ("tov", -1)])
            if complete else None)
        per100.append(item)
    advanced = {row["_identity"]: row for row in parsed["advanced"]}
    stats = []
    for row in parsed["per_game"]:
        usage = advanced.get(row["_identity"], {})
        item = {"player_name": row["_name"], "team": row.get("team_name_abbr", row.get("team_id")),
                "source_player_id": row["_source_id"], "games_played": number(row.get("games")),
                "mpg": number(row.get("mp_per_g")), "usg_pct": number(usage.get("usg_pct"))}
        for target, field in {"pts": "pts", "reb": "trb", "ast": "ast", "stl": "stl",
                              "blk": "blk", "tov": "tov", "fg3m": "fg3"}.items():
            item[f"{target}_pg"] = number(row.get(f"{field}_per_g"))
        if item["usg_pct"] is None and (item["mpg"] or 0) >= 12:
            raise ValueError(f"Missing usage measurement for {row['_name']}")
        item["fp_pg"] = sum((item[f"{field}_pg"] or 0) * weight for field, weight in
                           [("pts", 1), ("reb", 1.2), ("ast", 1.5),
                            ("stl", 3), ("blk", 3), ("tov", -1)])
        item["fp_per_min"] = item["fp_pg"] / item["mpg"] if item["mpg"] else None
        stats.append(item)
    positions = []
    for row in parsed["play-by-play"]:
        item = {"player_name": row["_name"], "team": row.get("team_name_abbr", row.get("team_id")),
                "source_player_id": row["_source_id"], "true_position": row.get("pos")}
        for index, position in enumerate(("pg", "sg", "sf", "pf", "c"), 1):
            item[f"{position}_pct"] = number(row.get(f"pct_{index}"))
        positions.append(item)
    frames = {"player_per100": pd.DataFrame(per100), "player_stats": pd.DataFrame(stats),
              "player_positions": pd.DataFrame(positions)}
    for table, frame in frames.items():
        source = sources[{"player_per100": "per_poss", "player_stats": "per_game",
                          "player_positions": "play-by-play"}[table]]
        for column in ("source_url", "source_season", "season_type", "source_fetched_at"):
            frame[column] = source[column]
        # Usage comes from a separately captured, season-verified advanced page.
        if table == "player_stats":
            frame["usage_source_url"] = sources["advanced"]["source_url"]
            frame["usage_source_fetched_at"] = sources["advanced"]["source_fetched_at"]
        frame["scraped_at"] = source["source_fetched_at"]
        if frame.empty or frame.player_name.map(nba_player_name_key).duplicated().any():
            raise ValueError(f"Invalid canonical coverage in {table}")
    return frames, sources


def replace_frames_atomically(database, frames):
    """One SQLite transaction; never merge a new season into untagged old rows."""
    if not set(frames).issubset(PERFORMANCE_TABLES):
        raise ValueError("Unexpected input table")
    connection = sqlite3.connect(database)
    try:
        connection.execute("BEGIN IMMEDIATE")
        for table, frame in frames.items():
            columns = list(frame.columns)
            if frame.empty or any(not re.fullmatch(r"[a-z_][a-z0-9_]*", c) for c in columns):
                raise ValueError(f"Invalid input frame for {table}")
            staging = table + "__season_refresh"
            schema = ", ".join(f'"{c}" {"REAL" if pd.api.types.is_numeric_dtype(frame[c]) else "TEXT"}'
                               for c in columns)
            connection.execute(f'DROP TABLE IF EXISTS "{staging}"')
            connection.execute(f'CREATE TABLE "{staging}" ({schema})')
            values = frame.astype(object).where(frame.notna(), None)
            connection.executemany(
                f'INSERT INTO "{staging}" VALUES ({",".join("?" for _ in columns)})',
                values.itertuples(index=False, name=None))
            connection.execute(f'DROP TABLE IF EXISTS "{table}"')
            connection.execute(f'ALTER TABLE "{staging}" RENAME TO "{table}"')
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()


def validate_input_season(connection, season):
    """Reject missing, stale or differently sourced performance inputs."""
    season_year(season)
    issues, counts = [], {}
    identity_sets = {}
    now = datetime.now(timezone.utc)
    for table in PERFORMANCE_TABLES:
        columns = {row[1] for row in connection.execute(f"PRAGMA table_info({table})")}
        if not {"source_season", "season_type", "source_fetched_at"}.issubset(columns):
            issues.append(f"{table}: missing source-season/fetch provenance")
            continue
        rows = connection.execute(
            f"SELECT player_name, source_fetched_at FROM {table}"
            " WHERE source_season=? AND season_type=?",
            (season, "Regular Season")).fetchall()
        counts[table] = len(rows)
        identity_sets[table] = {nba_player_name_key(name) for name, _ in rows}
        if not rows:
            issues.append(f"{table}: no verified {season} regular-season observations")
            continue
        for _, timestamp in rows:
            try:
                fetched = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
                age = (now - fetched.astimezone(timezone.utc)).total_seconds()
                if fetched.tzinfo is None or not -600 <= age <= 7 * 86400:
                    raise ValueError()
            except (TypeError, ValueError, AttributeError):
                issues.append(f"{table}: invalid or stale source fetch time")
                break
    if issues:
        raise ValueError("Archetype input validation blocked: " + "; ".join(issues))
    eligible = {
        nba_player_name_key(row[0])
        for row in connection.execute(
            "SELECT player_name FROM player_per100 WHERE source_season=?"
            " AND season_type=? AND games_played >= 10 AND mpg >= 12",
            (season, "Regular Season"))
    }
    if not eligible:
        raise ValueError(
            "Archetype input validation blocked: no players meet the existing"
            " 10-game / 12-MPG minimum")
    thresholds = {
        "player_stats": 0.95, "player_positions": 0.95,
        "player_shot_zones": 0.70, "player_shot_creation": 0.70,
        "player_hustle_stats": 0.80, "player_tracking_stats": 0.80,
    }
    for table, minimum in thresholds.items():
        covered = len(eligible & identity_sets[table]) / len(eligible)
        if covered < minimum:
            issues.append(f"{table}: only {covered:.1%} of eligible players covered")
    if issues:
        raise ValueError("Archetype input validation blocked: " + "; ".join(issues))
    return counts


def import_nba_bundle(path, database, season):
    """Decode data-only JSON and run the existing feature transforms without HTTP."""
    from scripts.collect_archetype_nba_inputs import source_specs
    import scrape_shot_zones as transforms

    path = Path(path)
    if path.stat().st_size > 20_000_000:
        raise ValueError("NBA input bundle exceeds the size limit")
    bundle = json.loads(path.read_text())
    specs = source_specs(season)
    if (bundle.get("format") != "pirtdica-archetype-nba-v1"
            or bundle.get("season") != season
            or bundle.get("season_type") != "Regular Season"
            or bundle.get("status") != "complete"
            or set(bundle.get("datasets", {})) != set(specs)):
        raise ValueError("NBA bundle must be complete and match the explicitly selected season")
    frames = {}
    for key, (endpoint, _, parameters) in specs.items():
        record = bundle["datasets"][key]
        if record.get("endpoint") != endpoint or record.get("parameters") != parameters:
            raise ValueError(f"Unexpected request provenance for {key}")
        fetched = datetime.fromisoformat(record["source_fetched_at"].replace("Z", "+00:00"))
        if fetched.tzinfo is None or not -600 <= (
            datetime.now(timezone.utc) - fetched
        ).total_seconds() <= 7 * 86400:
            raise ValueError(f"Stale or invalid NBA source capture: {key}")
        split = record["frame"]
        columns, data = split["columns"], split["data"]
        if not 0 < len(columns) <= 200 or len(data) > 10000:
            raise ValueError(f"Unexpected frame dimensions for {key}")
        if any(len(row) != len(columns) or any(
            not isinstance(cell, (str, int, float, bool, type(None))) for cell in row
        ) for row in data):
            raise ValueError(f"Invalid scalar statistics in {key}")
        if isinstance(columns[0], list):
            if any(len(column) != 2 or not all(isinstance(c, str) for c in column)
                   for column in columns):
                raise ValueError("Invalid multi-level shot-zone headers")
            columns = pd.MultiIndex.from_tuples([tuple(column) for column in columns])
        elif not all(isinstance(column, str) for column in columns):
            raise ValueError("Invalid NBA column names")
        frames[key] = pd.DataFrame(data, columns=columns)

    def replay(endpoint_class, label, **parameters):
        endpoint = endpoint_class.__module__.rsplit(".", 1)[-1]
        matches = [key for key, (module, _, expected) in specs.items()
                   if module == endpoint and expected == parameters]
        if len(matches) != 1:
            raise ValueError(f"Unrecognized replay request: {label}")
        return frames[matches[0]].copy()

    previous = transforms.SEASON, transforms.nba_api_call_with_retry, transforms.inter_call_delay
    try:
        transforms.SEASON = season
        transforms.nba_api_call_with_retry = replay
        transforms.inter_call_delay = lambda: None
        normalized = {
            "player_shot_zones": transforms.scrape_shot_locations(),
            "player_shot_creation": transforms.scrape_shot_creation(),
            "player_hustle_stats": transforms.scrape_hustle_stats(),
            "player_tracking_stats": transforms.scrape_tracking_stats(),
        }
    finally:
        transforms.SEASON, transforms.nba_api_call_with_retry, transforms.inter_call_delay = previous
    # Use the oldest actual HTTP fetch, never the import time.
    fetched_at = min(record["source_fetched_at"] for record in bundle["datasets"].values())
    for table, frame in normalized.items():
        if frame is None or frame.empty:
            raise ValueError(f"{table} has no eligible source observations; model remains blocked")
        frame["source_season"] = season
        frame["season_type"] = "Regular Season"
        frame["source_fetched_at"] = fetched_at
        frame["scraped_at"] = fetched_at
        frame["source_url"] = "https://stats.nba.com/stats/"
    replace_frames_atomically(database, normalized)
    return {table: len(frame) for table, frame in normalized.items()}
