"""Exercise the actual scraper with deterministic HTTP responses and SQLite."""
import runpy
from datetime import datetime
import sqlite3
from pathlib import Path
from types import SimpleNamespace

import pytest
import requests
from utils import timezone

SCRIPT = Path(__file__).resolve().parents[1] / "scrape_player_props.py"


def market(player, point=2.5):
    return {"key": "player_assists", "outcomes": [
        {"description": player, "name": "Over", "point": point, "price": -110},
        {"description": player, "name": "Under", "point": point, "price": -110},
    ]}


def response(body, code=200):
    return SimpleNamespace(status_code=code, headers={}, json=lambda: body)


def test_new_player_market_can_come_from_another_book(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("THE_ODDS_API_KEY", "test-placeholder")
    monkeypatch.setattr(timezone, "get_eastern_date_str", lambda: "2026-11-14")
    monkeypatch.setattr(timezone, "get_eastern_now", lambda: datetime(2026,11,14,18,tzinfo=timezone.EASTERN))
    def get(url, **kwargs):
        if url.endswith("/events"):
            return response([{"id": "a", "commence_time": "2026-11-15T01:00:00Z",
                              "home_team": "CLE", "away_team": "DAL"}])
        return response({"bookmakers": [
            {"key": "fanduel", "title": "FanDuel", "markets": [market("A")]},
            {"key": "draftkings", "title": "DraftKings", "markets": [market("A", 3.5), market("B")]},
        ]})
    monkeypatch.setattr(requests, "get", get)
    runpy.run_path(str(SCRIPT), run_name="__main__")
    with sqlite3.connect("dfs_nba.db") as conn:
        assert conn.execute("SELECT player_name,line,bookmaker FROM player_props ORDER BY player_name").fetchall() == [
            ("A", 2.5, "FanDuel"), ("B", 2.5, "DraftKings")]


def test_failed_event_preserves_previous_quotes(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("THE_ODDS_API_KEY", "test-placeholder")
    monkeypatch.setattr(timezone, "get_eastern_date_str", lambda: "2026-11-14")
    monkeypatch.setattr(timezone, "get_eastern_now", lambda: datetime(2026,11,14,18,tzinfo=timezone.EASTERN))
    monkeypatch.setattr("sys.argv", ["scrape_player_props.py", "--force"])
    with sqlite3.connect("dfs_nba.db") as conn:
        conn.execute("CREATE TABLE player_props (player_name TEXT, game_date TEXT)")
        conn.execute("INSERT INTO player_props VALUES ('Preserved','2026-11-14')")
    def get(url, **kwargs):
        if url.endswith("/events"):
            return response([{"id": "a", "commence_time": "2026-11-15T01:00:00Z",
                              "home_team": "CLE", "away_team": "DAL"}])
        return response({}, 401)
    monkeypatch.setattr(requests, "get", get)
    with pytest.raises(SystemExit) as exc:
        runpy.run_path(str(SCRIPT), run_name="__main__")
    assert exc.value.code == 1
    with sqlite3.connect("dfs_nba.db") as conn:
        assert conn.execute("SELECT player_name FROM player_props").fetchall() == [("Preserved",)]
