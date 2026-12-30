"""NBA projected minutes from what players have actually played.

Each player's recent minutes are recency-weighted and follow him to a new team
after a trade. Players who are Out get zero, and the team's rotation is then
fitted to 240 regulation minutes so vacated time goes to active teammates.
"""
import pandas as pd

from team_map import normalize_nba_team
from utils.player_name_key import nba_player_name_key

DECAY, WINDOW, TEAM_GAMES, ROTATION_APPEARANCES = 0.8, 15, 6, 3
MAX_MINUTES, TEAM_MINUTES, NO_HISTORY_CAP, ACTIVE_DAYS = 38.5, 240.0, 10.0, 10


def project_minutes(slate, logs, out_keys, slate_date):
    """Return minutes aligned to `slate`; NaN where a player has no game yet.

    slate: player_name, team. logs: this season's player_name, game_date,
    matchup, min. Only games before `slate_date` are used.
    """
    logs = logs[(logs["min"] > 0)].copy()
    logs["date"] = logs["game_date"].astype(str).str[:10]
    logs = logs[logs["date"] < str(slate_date)[:10]]
    logs["key"] = logs["player_name"].map(nba_player_name_key)
    logs["team"] = logs["matchup"].str.split().str[0].map(normalize_nba_team)
    logs = logs.drop_duplicates(["key", "date"]).sort_values("date")
    history = dict(tuple(logs.groupby("key")))
    recent_dates = {team: set(sorted(g["date"].unique())[-TEAM_GAMES:])
                    for team, g in logs.groupby("team")}
    stale_before = (pd.Timestamp(str(slate_date)[:10])
                    - pd.Timedelta(days=ACTIVE_DAYS)).strftime("%Y-%m-%d")

    minutes = pd.Series(float("nan"), index=slate.index)
    keys = slate["player_name"].map(nba_player_name_key)
    teams = slate["team"].map(normalize_nba_team)
    for team, members in slate.groupby(teams).groups.items():
        rotation, fringe = {}, 0.0
        for i in members:
            if keys[i] in out_keys:
                minutes[i] = 0.0
                continue
            games = history.get(keys[i])
            if games is None:
                continue
            values = games["min"].to_numpy(float)[-WINDOW:]
            weights = DECAY ** pd.RangeIndex(len(values) - 1, -1, -1).to_numpy()
            expected = float((values * weights).sum() / weights.sum())
            minutes[i] = expected
            if games["date"].iloc[-1] < stale_before:
                continue
            team_dates = recent_dates.get(team, set())
            newcomer = games["team"].iloc[-1] != team
            appearances = len(team_dates & set(games.loc[games["team"] == team, "date"]))
            needed = min(ROTATION_APPEARANCES, len(team_dates))
            if newcomer or appearances >= needed:
                rotation[i] = expected
            else:
                minutes[i] = expected * appearances / len(team_dates)
                fringe += minutes[i]
        if not rotation:
            continue
        fitted = pd.Series(rotation)
        gap = TEAM_MINUTES - fringe - fitted.sum()
        if gap < 0:
            fitted *= (TEAM_MINUTES - fringe) / fitted.sum()
        elif len(fitted) >= 7:  # too few known players: do not inflate them
            room = (MAX_MINUTES - fitted).clip(lower=0) * fitted
            if room.sum() > 0:
                fitted += gap * room / room.sum()
        minutes.loc[fitted.index] = fitted.clip(upper=MAX_MINUTES)
    return minutes
