"""Refresh current NBA stats and explicitly sourced missing-player baselines."""

import argparse
from io import StringIO
import os
import sqlite3
import time

import pandas as pd
import requests

from utils.current_nba_teams import build_current_player_team_map
from utils.nba_season import basketball_reference_end_year
from utils.player_stats_coverage import (
    fill_from_history, finalize_stats, needs_history, parse_season, parse_pace,
)
from utils.player_name_key import nba_player_name_key


def fetch_table(session, url, required):
    response = session.get(url, timeout=35)
    response.raise_for_status()
    for table in pd.read_html(StringIO(response.text), flavor="lxml"):
        if isinstance(table.columns, pd.MultiIndex):
            table.columns = [col[-1] for col in table.columns]
        if set(required).issubset(table.columns):
            return table
    raise ValueError(f"Required columns {required} not found at {url}")


def fetch_season(session, season):
    base = f"https://www.basketball-reference.com/leagues/NBA_{season}"
    per_game = fetch_table(session, base + "_per_game.html", ["Player", "Team", "PTS", "MP"])
    time.sleep(3)
    advanced = fetch_table(session, base + "_advanced.html", ["Player", "Team", "USG%"])
    return parse_season(per_game, advanced, season)


def refresh(db_path, history_years=2):
    year = basketball_reference_end_year()
    with sqlite3.connect(db_path) as conn:
        roster = pd.read_sql("SELECT * FROM nba_player_teams", conn)
        salaries = pd.read_sql("SELECT * FROM player_salaries", conn)
        try:
            saved = pd.read_sql("SELECT * FROM player_stats", conn)
        except pd.errors.DatabaseError:
            saved = pd.DataFrame()
    team_map = build_current_player_team_map(roster, salaries)
    if not team_map:
        raise ValueError("No fresh current roster or salary teams; refresh rosters first")
    with requests.Session() as session:
        session.headers["User-Agent"] = "Mozilla/5.0 (compatible; NBAStatsRefresh/1.0)"
        stats = fetch_season(session, year)
        if stats.empty:
            raise ValueError("Current-season stats are empty; preserving saved tables")
        for source_year in range(year - 1, year - history_years - 1, -1):
            if not needs_history(stats, team_map):
                break
            time.sleep(3)
            try:
                historical = fetch_season(session, source_year)
            except (requests.RequestException, ValueError) as exc:
                print(f"WARNING: historical season {source_year} unavailable: {exc}")
                continue
            stats = fill_from_history(stats, historical, team_map)
        # A historical-source outage must not erase a previously verified,
        # still-recent baseline. Freshly fetched observations always win.
        if {"stats_source_season", "source_games_played", "usage_basis"}.issubset(saved.columns):
            cached = saved[saved.stats_source_season.between(year - history_years, year - 1)].copy()
            if not cached.empty:
                cached["_key"] = cached.player_name.map(nba_player_name_key)
                stats = fill_from_history(stats, cached, team_map)
        stats, coverage = finalize_stats(stats, roster, team_map)
        time.sleep(3)
        pace = fetch_table(session,
            f"https://www.basketball-reference.com/leagues/NBA_{year}.html",
            ["Team", "Pace"])
    pace = parse_pace(pace)
    # Stage every table before swapping; failed fetches cannot erase valid data.
    tables = {"player_stats": stats, "player_stats_coverage": coverage, "team_pace": pace}
    with sqlite3.connect(db_path) as conn:
        for name, frame in tables.items():
            frame.to_sql("_staged_" + name, conn, if_exists="replace", index=False)
        with conn:
            conn.execute("BEGIN IMMEDIATE")
            for name in tables:
                conn.execute(f'DROP TABLE IF EXISTS "{name}"')
                conn.execute(f'ALTER TABLE "_staged_{name}" RENAME TO "{name}"')
    print(f"Saved {len(stats)} sourced player stat rows")
    print("Roster minutes coverage:", coverage.minutes_status.value_counts().to_dict())
    print("Roster usage coverage:", coverage.usage_status.value_counts().to_dict())
    missing = coverage[coverage.usage_status.eq("unavailable")]
    if not missing.empty:
        print("Usage still unavailable (no fabricated values):",
              ", ".join(missing.player_name))
    return stats, coverage


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--db", default=os.environ.get("DFS_DB_PATH", "dfs_nba.db"))
    args = parser.parse_args()
    refresh(args.db)
