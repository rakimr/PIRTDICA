import os
import sqlite3
import sys

from utils.odds_acquisition import collect, run, save_props, validate
from utils.timezone import get_eastern_date_str

SPORT = "basketball_nba"
MARKETS = [
    "player_points",
    "player_rebounds",
    "player_assists",
    "player_threes",
    "player_steals",
    "player_blocks",
    "player_turnovers",
]

MARKET_TO_STAT = {
    "player_points": "PTS",
    "player_rebounds": "REB",
    "player_assists": "AST",
    "player_threes": "3PM",
    "player_steals": "STL",
    "player_blocks": "BLK",
    "player_turnovers": "TO",
}

PREFERRED_BOOKS = ["fanduel", "draftkings", "betmgm", "caesars"]


def promote(client, events):
    quotes = collect(client, events, PREFERRED_BOOKS, MARKET_TO_STAT)
    with sqlite3.connect("dfs_nba.db", timeout=30) as db:
        db.execute("BEGIN IMMEDIATE")
        validate(events, quotes)
        save_props(db, client.day, events, quotes)
        # A delayed worker belongs to its target, not its completion minute.
        db.execute("CREATE TABLE IF NOT EXISTS prop_windows (target TEXT PRIMARY KEY)")
        db.execute("INSERT OR IGNORE INTO prop_windows VALUES (?)", (client.window,))


def main():
    with sqlite3.connect("dfs_nba.db", timeout=30) as conn:
        cursor = conn.cursor()
        cursor.execute("""
CREATE TABLE IF NOT EXISTS player_props (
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
        cursor.execute("""
CREATE TABLE IF NOT EXISTS player_props_history (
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
        cursor.execute("""
CREATE INDEX IF NOT EXISTS idx_props_history_lookup
ON player_props_history (game_date, player_name, stat, bookmaker, scraped_at)
        """)
        if (
            "--force" not in sys.argv
            and not os.getenv("ODDS_WINDOW")
            and cursor.execute(
                "SELECT 1 FROM player_props WHERE game_date=? LIMIT 1",
                (get_eastern_date_str(),),
            ).fetchone()
        ):
            print("Already collected today; use --force for a pregame check.")
            return
    run(SPORT, promote, kind="props")


if __name__ == "__main__":
    main()
