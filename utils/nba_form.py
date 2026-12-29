"""NBA appearances known before a given slate. No cross-season confidence."""

from datetime import date

import pandas as pd

from utils.nba_season import nba_season_start_year
from utils.season_phase import is_playoff_window_active
from utils.timezone import get_eastern_date_str


def slate_bounds(slate=None):
    day = date.fromisoformat(str(slate or get_eastern_date_str())[:10])
    start = date(nba_season_start_year(day), 10, 1)
    return start.isoformat(), day.isoformat()


def appearances(logs, slate=None):
    """Filter a single player's logs; newest appearance first, one per date."""
    start, end = slate_bounds(slate)
    if "game_date" not in logs:
        return logs.iloc[:0]
    dates = logs.game_date.astype(str).str[:10]
    keep = (dates >= start) & (dates < end)
    if "min" in logs:
        keep &= pd.to_numeric(logs["min"], errors="coerce") > 0
    rows = logs.loc[keep].copy()
    rows["game_date"] = dates[keep]
    if "season_type" not in rows:
        from utils.season_phase import classify_game_date

        rows["season_type"] = rows.game_date.map(classify_game_date)
    # Historical cached logs used a fixed Oct 22 heuristic before opening night was verified.
    rows.loc[rows.game_date.isin(["2026-10-20", "2026-10-21"]), "season_type"] = (
        "REGULAR"
    )
    eligible = rows.season_type.eq("REGULAR")
    if is_playoff_window_active(end):
        eligible |= rows.season_type.eq("PLAYOFF") & (
            rows.game_date >= end[:4] + "-04-13"
        )
    return (
        rows.loc[eligible]
        .sort_values("game_date", ascending=False, kind="stable")
        .drop_duplicates("game_date")
    )
