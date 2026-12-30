import sqlite3
from datetime import UTC, datetime

from utils.odds_acquisition import Stop, collect, run, validate

ODDS_API_TEAM_TO_ABBR = {
    "Atlanta Hawks": "ATL",
    "Boston Celtics": "BOS",
    "Brooklyn Nets": "BKN",
    "Charlotte Hornets": "CHA",
    "Chicago Bulls": "CHI",
    "Cleveland Cavaliers": "CLE",
    "Dallas Mavericks": "DAL",
    "Denver Nuggets": "DEN",
    "Detroit Pistons": "DET",
    "Golden State Warriors": "GS",
    "Houston Rockets": "HOU",
    "Indiana Pacers": "IND",
    "Los Angeles Clippers": "LAC",
    "Los Angeles Lakers": "LAL",
    "Memphis Grizzlies": "MEM",
    "Miami Heat": "MIA",
    "Milwaukee Bucks": "MIL",
    "Minnesota Timberwolves": "MIN",
    "New Orleans Pelicans": "NO",
    "New York Knicks": "NY",
    "Oklahoma City Thunder": "OKC",
    "Orlando Magic": "ORL",
    "Philadelphia 76ers": "PHI",
    "Phoenix Suns": "PHX",
    "Portland Trail Blazers": "POR",
    "Sacramento Kings": "SAC",
    "San Antonio Spurs": "SA",
    "Toronto Raptors": "TOR",
    "Utah Jazz": "UTA",
    "Washington Wizards": "WAS",
}

PREFERRED_BOOKS = ["fanduel", "draftkings", "betmgm", "pointsbetus"]


def promote(client, events):
    games = collect(client, events, PREFERRED_BOOKS)
    rows = []
    for key, ((spread, total), at) in games.items():
        event = events[key]
        away, home = [
            ODDS_API_TEAM_TO_ABBR.get(event[k], event[k])
            for k in ("away_team", "home_team")
        ]
        if not all(t in ODDS_API_TEAM_TO_ABBR.values() for t in (away, home)):
            raise Stop("unrecognized NBA team")
        stamp = (
            datetime.fromisoformat(at).astimezone(UTC).replace(tzinfo=None).isoformat()
        )
        rows.append((away, home, spread, total, stamp))
    with sqlite3.connect("dfs_nba.db", timeout=30) as db:
        db.execute("BEGIN IMMEDIATE")
        validate(events, games)
        db.execute(
            "CREATE TABLE IF NOT EXISTS game_odds (away_team TEXT,home_team TEXT,spread REAL,total REAL,scraped_at TEXT)"
        )
        db.execute("DELETE FROM game_odds")
        db.executemany(
            "INSERT INTO game_odds (away_team,home_team,spread,total,scraped_at) VALUES (?,?,?,?,?)",
            rows,
        )


if __name__ == "__main__":
    run("basketball_nba", promote)
