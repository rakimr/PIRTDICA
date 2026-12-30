"""Fetch live WNBA games and FanDuel player props from The Odds API.

Self-contained WNBA ingestion that writes to parallel tables in dfs_nba.db
(`wnba_games`, `wnba_props`) so it never touches the NBA pipeline data. The
web tier reads these via the *_live mirror tables created by sync_to_postgres.

Verified source: The Odds API sport key `basketball_wnba` (FanDuel + DraftKings
player props: points / rebounds / assists / threes / steals / blocks).
"""

import os
import re
import sqlite3
import sys
from datetime import datetime
from zoneinfo import ZoneInfo

from team_map import normalize_wnba_team
from utils.espn_fetch import espn_get_json
from utils.odds_acquisition import collect, run, save_props, validate
from utils.timezone import get_eastern_date_str

SPORT = "basketball_wnba"
EASTERN = ZoneInfo("America/New_York")
ESPN_SCOREBOARD_URL = (
    "https://site.api.espn.com/apis/site/v2/sports/basketball/wnba/scoreboard"
)
SEASON_TYPE_NAMES = {"2": "REGULAR", "3": "PLAYOFF"}

MARKETS = [
    "player_points",
    "player_rebounds",
    "player_assists",
    "player_threes",
    "player_steals",
    "player_blocks",
]
MARKET_TO_STAT = {
    "player_points": "PTS",
    "player_rebounds": "REB",
    "player_assists": "AST",
    "player_threes": "3PM",
    "player_steals": "STL",
    "player_blocks": "BLK",
}
PREFERRED_BOOKS = ["fanduel", "draftkings"]


def _utc_to_et_date(commence_time):
    try:
        dt = datetime.fromisoformat(commence_time)
        return dt.astimezone(EASTERN).date().isoformat()
    except (ValueError, TypeError, AttributeError):
        # A guessed date can associate a game with the wrong ESPN phase.
        return ""


def _normalized_team_name(name):
    """Return a comparison form shared by Odds API and ESPN team names."""
    return re.sub(r"[^a-z0-9]", "", normalize_wnba_team(name).casefold())


def _espn_season_type(event):
    """Translate ESPN's numeric event season type to our persisted value."""
    season = event.get("season")
    if not isinstance(season, dict):
        return "UNKNOWN"
    season_type = season.get("type") or {}
    value = season_type.get("id") if isinstance(season_type, dict) else season_type
    return SEASON_TYPE_NAMES.get(str(value), "UNKNOWN")


def _fetch_espn_season_types(odds_events, fetch_json=None):
    """Build (ET date, home, away) -> phase from dated ESPN scoreboards.

    Matching deliberately uses the teams and Eastern calendar date rather than
    either provider's event ID.  A missing feed, malformed event, or unknown
    ESPN phase remains UNKNOWN; calendar dates are never used to infer phase.
    """
    dates = {_utc_to_et_date(ev.get("commence_time", "")) for ev in odds_events}
    dates.discard("")
    fetch_json = fetch_json or espn_get_json
    result = {}
    for game_date in dates:
        try:
            data = fetch_json(
                f"{ESPN_SCOREBOARD_URL}?dates={game_date.replace('-', '')}"
            )
        except Exception:  # noqa: BLE001 - optional ESPN feed, preserve unknown phase
            data = None
        if not isinstance(data, dict):
            continue
        for event in data.get("events", []):
            if not isinstance(event, dict):
                continue
            event_date = _utc_to_et_date(event.get("date", ""))
            if event_date != game_date:
                continue
            competitions = event.get("competitions") or []
            if not isinstance(competitions, list) or not competitions:
                continue
            competition = competitions[0]
            if not isinstance(competition, dict):
                continue
            competitors = competition.get("competitors", [])
            if not isinstance(competitors, list):
                continue
            teams = {}
            for competitor in competitors:
                if not isinstance(competitor, dict):
                    continue
                team = competitor.get("team") or {}
                if not isinstance(team, dict):
                    continue
                name = team.get("displayName") or team.get("name") or ""
                if competitor.get("homeAway") in ("home", "away"):
                    teams[competitor["homeAway"]] = name
            if "home" not in teams or "away" not in teams:
                continue
            key = (
                game_date,
                _normalized_team_name(teams["home"]),
                _normalized_team_name(teams["away"]),
            )
            result[key] = _espn_season_type(event)
    return result


def _ensure_tables(cur):
    cur.execute("""
    CREATE TABLE IF NOT EXISTS wnba_games (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        event_id TEXT,
        home_team TEXT,
        away_team TEXT,
        commence_time TEXT,
        game_date TEXT,
        scraped_at TEXT
    )
    """)
    # Game odds columns (spread from the HOME team's perspective, game total).
    # Added later than the base table, so patch older DBs in place.
    existing = {r[1] for r in cur.execute("PRAGMA table_info(wnba_games)")}
    for col in ("home_spread REAL", "game_total REAL"):
        if col.split()[0] not in existing:
            cur.execute(f"ALTER TABLE wnba_games ADD COLUMN {col}")
    # Idempotent schema migration for databases created before phase metadata.
    if "season_type" not in existing:
        cur.execute(
            "ALTER TABLE wnba_games ADD COLUMN season_type TEXT DEFAULT 'UNKNOWN'"
        )
    cur.execute("""
    CREATE TABLE IF NOT EXISTS wnba_props (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        player_name TEXT,
        stat TEXT,
        line REAL,
        over_odds INTEGER,
        under_odds INTEGER,
        bookmaker TEXT,
        home_team TEXT,
        away_team TEXT,
        game_date TEXT,
        scraped_at TEXT
    )
    """)


def promote(client, events):
    games = collect(client, events, PREFERRED_BOOKS)
    props = collect(client, events, PREFERRED_BOOKS, MARKET_TO_STAT)
    listings = {**events, **client.future}
    phases = _fetch_espn_season_types(list(events.values())) if events else {}
    with sqlite3.connect("dfs_nba.db", timeout=30) as db:
        db.execute("BEGIN IMMEDIATE")
        validate(events, games, props)
        db.execute("DELETE FROM wnba_games WHERE game_date<?", (client.day,))
        for key, e in listings.items():
            home, away = e["home_team"], e["away_team"]
            day = _utc_to_et_date(e["commence_time"])
            previous = db.execute(
                "SELECT home_spread,game_total,scraped_at,season_type FROM wnba_games WHERE home_team=? AND away_team=? AND game_date=?",
                (home, away, day),
            ).fetchone()
            spread, total, at, phase = previous or (None, None, None, "UNKNOWN")
            prices, receipt = games.get(key, ([], None))
            if prices:
                spread, total = prices
                at = receipt
            observed = phases.get(
                (day, _normalized_team_name(home), _normalized_team_name(away)),
                "UNKNOWN",
            )
            if observed != "UNKNOWN":
                phase = observed
            db.execute(
                "DELETE FROM wnba_games WHERE (home_team=? AND away_team=? AND game_date=?) OR event_id=?",
                (home, away, day, key),
            )
            db.execute(
                "INSERT INTO wnba_games (event_id,home_team,away_team,commence_time,game_date,scraped_at,home_spread,game_total,season_type) VALUES(?,?,?,?,?,?,?,?,?)",
                (
                    key,
                    home,
                    away,
                    e["commence_time"],
                    day,
                    at,
                    spread,
                    total,
                    phase,
                ),
            )
        save_props(db, client.day, events, props, wnba=True)


def main():
    with sqlite3.connect("dfs_nba.db", timeout=30) as db:
        _ensure_tables(db.cursor())
        if (
            "--force" not in sys.argv
            and not os.getenv("ODDS_WINDOW")
            and db.execute(
                "SELECT 1 FROM wnba_props WHERE game_date=? LIMIT 1",
                (get_eastern_date_str(),),
            ).fetchone()
        ):
            print("Already collected today; use --force for a pregame check.")
            return
    run(SPORT, promote)


if __name__ == "__main__":
    main()
