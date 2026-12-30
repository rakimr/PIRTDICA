import sqlite3
import pandas as pd
import numpy as np
import re
from utils.archetype_matching import assign_player_archetypes
from utils.player_name_key import nba_player_name_key
from utils.player_rows import collapse_player_alias_rows
from utils.current_nba_teams import (
    apply_current_player_teams,
    current_player_team_map_from_sqlite,
)


def normalize_name(name):
    return nba_player_name_key(name)


def _collapse_weighted_name_factors(frame, sample_column, factor_columns):
    """Combine legacy alias-keyed adjustment rows by canonical player identity."""
    if frame.empty:
        return frame
    frame = frame.copy()
    frame["player_name_normalized"] = frame["player_name_normalized"].map(nba_player_name_key)
    collapsed_rows = []
    for player_key, group in frame.groupby("player_name_normalized", sort=False):
        weights = pd.to_numeric(group[sample_column], errors="coerce").fillna(0).clip(lower=0)
        result = {
            "player_name_normalized": player_key,
            sample_column: float(weights.sum()),
        }
        for column in factor_columns:
            values = pd.to_numeric(group[column], errors="coerce")
            valid = values.notna()
            if not valid.any():
                result[column] = np.nan
                continue
            valid_weights = weights[valid]
            if valid_weights.sum() > 0:
                result[column] = float(np.average(values[valid], weights=valid_weights))
            else:
                result[column] = float(values[valid].mean())
        collapsed_rows.append(result)
    return pd.DataFrame(collapsed_rows)


conn = sqlite3.connect("dfs_nba.db")

salaries = pd.read_sql("SELECT * FROM player_salaries", conn)

if salaries.empty:
    print("No player salary data available. DFS players table not created.")
    conn.close()
    exit(0)

current_team_map = current_player_team_map_from_sqlite(conn, salary_rows=salaries)
salaries = apply_current_player_teams(
    salaries, current_team_map, clear_unmatched=True
)

_ODDS_TO_PIPELINE_TEAM = {
    "PHX": "PHO", "GSW": "GS", "NYK": "NY", "NOP": "NO", "SAS": "SA",
    "CHO": "CHA", "BRK": "BKN", "UTH": "UTA",
}

rotation = pd.read_sql("SELECT * FROM rotation_minutes", conn)
rotation = apply_current_player_teams(
    rotation, current_team_map, clear_unmatched=True
)
if not rotation.empty and "team" in rotation.columns:
    rotation = rotation[rotation["team"].astype(str).str.strip().ne("")]
game_odds = pd.read_sql("SELECT * FROM game_odds", conn)

if not game_odds.empty:
    game_odds["away_team"] = game_odds["away_team"].map(lambda t: _ODDS_TO_PIPELINE_TEAM.get(t, t))
    game_odds["home_team"] = game_odds["home_team"].map(lambda t: _ODDS_TO_PIPELINE_TEAM.get(t, t))
    today_teams = set(game_odds["away_team"].tolist() + game_odds["home_team"].tolist())
    before_count = len(salaries)
    salaries = salaries[salaries["team"].isin(today_teams)]
    removed = before_count - len(salaries)
    if removed > 0:
        print(f"  GAME DATE FILTER: Removed {removed} players from non-today games (keeping {len(salaries)} players on {len(today_teams)} teams)")
dvp = pd.read_sql("SELECT * FROM dvp_blended", conn)
try:
    dva_stats = pd.read_sql("SELECT opp_team, archetype, dvs_multiplier FROM dva_stats", conn)
except:
    dva_stats = pd.DataFrame()
game_foul_env = pd.read_sql("SELECT * FROM game_foul_environment", conn)
hist_lines = pd.read_sql("SELECT team, AVG(team_line) as avg_team_line FROM historic_lines GROUP BY team", conn)
player_stats = pd.read_sql("SELECT * FROM player_stats", conn)
player_positions = pd.read_sql("SELECT player_name, true_position FROM player_positions", conn)

BBREF_TO_PIPELINE_TEAM = {
    "GSW": "GS", "NYK": "NY", "NOP": "NO", "SAS": "SA",
    "CHO": "CHA", "BRK": "BKN", "UTH": "UTA",
}

try:
    depth_teams = pd.read_sql(
        "SELECT player_name, team FROM depth_charts WHERE team IS NOT NULL",
        conn
    )
    depth_teams = depth_teams.drop_duplicates(subset="player_name", keep="first")
    depth_team_map = dict(zip(depth_teams["player_name"].str.strip(), depth_teams["team"].str.strip()))
    depth_norm_map = {}
    for dname, dteam in depth_team_map.items():
        nk = normalize_name(dname)
        depth_norm_map[nk] = dteam
except Exception:
    depth_team_map = {}
    depth_norm_map = {}

for _tbl_name, _tbl in [("rotation", rotation), ("hist_lines", hist_lines), ("dvp", dvp)]:
    if "team" in _tbl.columns:
        _tbl["team"] = _tbl["team"].replace(BBREF_TO_PIPELINE_TEAM)

if "team" in player_stats.columns:
    player_stats["team"] = player_stats["team"].replace(BBREF_TO_PIPELINE_TEAM)

    multi_team_mask = player_stats["team"].str.contains("TM", na=False)
    resolved = 0
    unresolved_names = []
    for idx in player_stats.index[multi_team_mask]:
        pname = player_stats.at[idx, "player_name"].strip()
        if pname in depth_team_map:
            player_stats.at[idx, "team"] = depth_team_map[pname]
            resolved += 1
        else:
            nk = normalize_name(pname)
            if nk in depth_norm_map:
                player_stats.at[idx, "team"] = depth_norm_map[nk]
                resolved += 1
            else:
                unresolved_names.append(pname)
    if resolved > 0:
        print(f"  TEAM RESOLUTION: Resolved {resolved} traded players (2TM/3TM) via depth charts")
    if unresolved_names:
        print(f"  TEAM RESOLUTION: {len(unresolved_names)} players still unresolved: {', '.join(unresolved_names[:5])}")

salaries["player_name"] = salaries["player_name"].str.strip()
if "team" in salaries.columns:
    salaries["team"] = salaries["team"].replace(BBREF_TO_PIPELINE_TEAM)
salaries["salary"] = pd.to_numeric(salaries["salary"], errors="coerce").fillna(0).astype(int)
salaries = collapse_player_alias_rows(
    salaries,
    key_column="norm_name",
    normalizer=normalize_name,
)
preferred_player_names = dict(zip(salaries["norm_name"], salaries["player_name"]))

FANDUEL_MAX_SALARY = 16000
bad_salary_mask = salaries["salary"] > FANDUEL_MAX_SALARY
if bad_salary_mask.any():
    bad_players = salaries.loc[bad_salary_mask, ["player_name", "team", "salary"]].to_dict("records")
    print(f"SALARY SANITY CHECK: {len(bad_players)} players above ${FANDUEL_MAX_SALARY} cap detected")
    for bp in bad_players:
        print(f"  FLAGGED: {bp['player_name']} ({bp['team']}) - ${bp['salary']}")

    try:
        import os as _os
        from utils.db_connection import create_runtime_engine as _sal_engine
        _sal_db_url = _os.environ.get('DATABASE_URL')
        if _sal_db_url:
            _sal_pg = _sal_engine(_sal_db_url)
            pg_salaries = pd.read_sql_query(
                "SELECT player_name, salary FROM player_salaries_live WHERE salary > 0",
                _sal_pg
            )
            if not pg_salaries.empty:
                pg_sal_dict = dict(zip(
                    pg_salaries["player_name"].str.strip().str.lower(),
                    pg_salaries["salary"]
                ))
                fixed = 0
                for idx in salaries.index[bad_salary_mask]:
                    pname = salaries.at[idx, "player_name"].strip().lower()
                    if pname in pg_sal_dict:
                        correct_sal = int(pg_sal_dict[pname])
                        if correct_sal <= FANDUEL_MAX_SALARY:
                            print(f"  FIXED via PG: {salaries.at[idx, 'player_name']} ${salaries.at[idx, 'salary']} -> ${correct_sal}")
                            salaries.at[idx, "salary"] = correct_sal
                            fixed += 1
                if fixed > 0:
                    print(f"  Cross-referenced {fixed} salaries from PostgreSQL")
    except Exception as _sal_e:
        print(f"  PG cross-reference unavailable: {_sal_e}")

    still_bad = salaries["salary"] > FANDUEL_MAX_SALARY
    if still_bad.any():
        for idx in salaries.index[still_bad]:
            original = salaries.at[idx, "salary"]
            salaries.at[idx, "salary"] = FANDUEL_MAX_SALARY
            print(f"  CAPPED: {salaries.at[idx, 'player_name']} ${original} -> ${FANDUEL_MAX_SALARY}")

rotation["player_name"] = rotation["player_name"].str.strip()
player_stats["player_name"] = player_stats["player_name"].str.strip()
player_positions["player_name"] = player_positions["player_name"].str.strip()

salaries["norm_name"] = salaries["player_name"].apply(normalize_name)
rotation = collapse_player_alias_rows(
    rotation,
    key_column="norm_name",
    group_columns=("team",),
    preferred_names=preferred_player_names,
    normalizer=normalize_name,
)
player_stats = collapse_player_alias_rows(
    player_stats,
    key_column="norm_name",
    preferred_names=preferred_player_names,
    normalizer=normalize_name,
)
player_positions = collapse_player_alias_rows(
    player_positions,
    key_column="norm_name",
    preferred_names=preferred_player_names,
    normalizer=normalize_name,
)

df = salaries.merge(
    rotation[["team", "norm_name", "espn_slot", "projected_min"]],
    on=["team", "norm_name"],
    how="left",
    validate="one_to_one",
)

df = df.merge(
    player_stats[["norm_name", "fp_pg", "fp_per_min", "games_played", "mpg", "usg_pct"]],
    on="norm_name",
    how="left",
    validate="one_to_one",
)

from utils.timezone import get_eastern_date_str, get_eastern_day_utc_bounds
injury_today = get_eastern_date_str()
injury_start_utc, injury_end_utc = get_eastern_day_utc_bounds()
injury_alerts = pd.read_sql(
    """SELECT * FROM injury_alerts
       WHERE status IN ('OUT', 'DOUBTFUL')
       AND ((alert_timestamp IS NOT NULL AND substr(alert_timestamp, 1, 10) = ?)
            OR (alert_timestamp IS NULL AND scraped_at >= ? AND scraped_at < ?))""",
    conn, params=(injury_today, injury_start_utc, injury_end_utc)
)
injury_alerts["norm_name"] = injury_alerts["player_name"].apply(normalize_name)

injury_alerts = injury_alerts.drop(columns=["team"], errors="ignore")
injury_alerts["team"] = injury_alerts["norm_name"].map(current_team_map)
injury_usage_stats = player_stats
if "stats_basis" in player_stats.columns:
    # A player absent all season has not newly vacated last year's role.
    injury_usage_stats = player_stats[player_stats["stats_basis"] != "prior_season"]
injury_alerts = injury_alerts.merge(
    injury_usage_stats[["norm_name", "usg_pct"]].drop_duplicates(subset=["norm_name"]),
    on="norm_name",
    how="left"
)

TEAM_GAMES_PLAYED = 48

df["games_pct"] = (df["games_played"] / TEAM_GAMES_PLAYED * 100).round(1)
df["games_pct"] = df["games_pct"].fillna(0)

GP_THRESHOLD = 60
df["low_gp_flag"] = df["games_pct"] < GP_THRESHOLD

def get_gp_penalty(games_pct):
    if pd.isna(games_pct) or games_pct >= GP_THRESHOLD:
        return 1.0
    elif games_pct >= 50:
        return 0.95
    elif games_pct >= 40:
        return 0.90
    else:
        return 0.85

df["gp_weight"] = df["games_pct"].apply(get_gp_penalty)

USAGE_BETA = 0.7

def calculate_usage_adjustment(row):
    """
    Calculate usage-based FPPM adjustment when teammates are injured.
    
    Formula: FPPM_adj = FPPM_base × (1 + β × (Usage_adj - Usage_base) / Usage_base)
    
    Usage redistribution: When a player is OUT, their usage is redistributed
    proportionally to remaining teammates based on their baseline usage.
    """
    team = row["team"]
    player_norm = row["norm_name"]
    base_usage = row.get("usg_pct")
    base_fppm = row.get("fp_per_min", 1.0)
    
    if base_usage is None or pd.isna(base_usage) or base_usage <= 0:
        return base_fppm, base_usage, 0.0
    if pd.isna(base_fppm) or base_fppm <= 0:
        base_fppm = 1.0
    
    team_injuries = injury_alerts[(injury_alerts["team"] == team) & (injury_alerts["team"].notna())]
    if team_injuries.empty:
        return base_fppm, base_usage, 0.0
    
    injured_usage = 0.0
    for _, inj in team_injuries.iterrows():
        inj_norm = inj["norm_name"]
        if inj_norm == player_norm:
            continue
        inj_usg = inj.get("usg_pct", 0)
        if pd.notna(inj_usg) and inj_usg > 0:
            injured_usage += inj_usg
    
    if injured_usage <= 0:
        return base_fppm, base_usage, 0.0
    
    team_active = df[(df["team"] == team) & (~df["norm_name"].isin(team_injuries["norm_name"]))]
    team_total_usage = team_active["usg_pct"].fillna(0).sum()
    
    if team_total_usage <= 0:
        team_total_usage = 100.0
    
    usage_share = base_usage / team_total_usage
    usage_boost = injured_usage * usage_share * 0.6
    
    adj_usage = base_usage + usage_boost
    
    usage_delta_pct = (adj_usage - base_usage) / base_usage
    fppm_adj = base_fppm * (1 + USAGE_BETA * usage_delta_pct)
    
    return fppm_adj, adj_usage, usage_boost

usage_results = df.apply(calculate_usage_adjustment, axis=1, result_type='expand')
df["fppm_adj"] = usage_results[0]
df["usg_adj"] = usage_results[1]
df["usg_boost"] = usage_results[2]

# Missing usage is unknown, not a fabricated 20% role.

def get_opponent_and_location(row):
    team = row["team"]
    away_match = game_odds[game_odds["away_team"] == team]
    home_match = game_odds[game_odds["home_team"] == team]
    
    if not away_match.empty:
        return pd.Series({
            "opponent": away_match.iloc[0]["home_team"],
            "location": "away",
            "spread": away_match.iloc[0]["spread"],
            "total": away_match.iloc[0]["total"]
        })
    elif not home_match.empty:
        return pd.Series({
            "opponent": home_match.iloc[0]["away_team"],
            "location": "home",
            "spread": -home_match.iloc[0]["spread"],
            "total": home_match.iloc[0]["total"]
        })
    return pd.Series({"opponent": None, "location": None, "spread": None, "total": None})

game_info = df.apply(get_opponent_and_location, axis=1)
df = pd.concat([df, game_info], axis=1)

df["implied_total"] = (df["total"] / 2) - (df["spread"] / 2)

df = df.merge(hist_lines, on="team", how="left")

df["line_weight"] = df["implied_total"] / df["avg_team_line"]
df["line_weight"] = df["line_weight"].fillna(1.0)

df = df.merge(
    player_positions[["norm_name", "true_position"]],
    on="norm_name",
    how="left",
    validate="one_to_one",
)

def get_dvp_weight(row):
    if pd.isna(row["opponent"]) or pd.isna(row["true_position"]):
        return 1.0
    
    match = dvp[(dvp["team"] == row["opponent"]) & (dvp["position"] == row["true_position"])]
    if match.empty:
        return 1.0
    
    return match.iloc[0]["dvp_score"]

df["dvp_raw"] = df.apply(get_dvp_weight, axis=1)

dvp_mean = df["dvp_raw"].mean()
dvp_std = df["dvp_raw"].std()
df["dvp_weight"] = 1 + ((df["dvp_raw"] - dvp_mean) / dvp_std) * 0.10
df["dvp_weight"] = df["dvp_weight"].clip(0.85, 1.15)

LEAGUE_AVG_FOULS_PG = 40.3

def get_ref_weight(row):
    if pd.isna(row["location"]) or pd.isna(row["team"]):
        return 1.0
    
    match = game_foul_env[
        (game_foul_env["home_team"] == row["team"]) | 
        (game_foul_env["away_team"] == row["team"])
    ]
    
    if match.empty:
        return 1.0
    
    crew_foul_diff = match.iloc[0]["avg_foul_diff"]
    crew_fouls_pg = match.iloc[0].get("avg_fouls_pg", LEAGUE_AVG_FOULS_PG)
    
    if pd.isna(crew_foul_diff):
        return 1.0
    if pd.isna(crew_fouls_pg):
        crew_fouls_pg = LEAGUE_AVG_FOULS_PG
    
    volume_factor = crew_fouls_pg / LEAGUE_AVG_FOULS_PG
    
    bias_direction = crew_foul_diff / 2.0
    
    impact = bias_direction * volume_factor * 0.05
    
    if row["location"] == "home":
        return max(0.92, min(1.08, 1.0 + impact))
    else:
        return max(0.92, min(1.08, 1.0 - impact))

df["ref_weight"] = df.apply(get_ref_weight, axis=1)

DEFAULT_FP_PER_MIN = 1.0

df["fp_per_min"] = df["fp_per_min"].fillna(DEFAULT_FP_PER_MIN)
df["fppm_adj"] = df["fppm_adj"].fillna(df["fp_per_min"])
df["fp_pg"] = df["fp_pg"].fillna(0)

try:
    from utils.db_connection import create_runtime_engine as _create_engine
    _database_url = os.environ.get('DATABASE_URL')
    if _database_url:
        _pg_engine = _create_engine(_database_url)
        _min_factors = pd.read_sql_query(
            "SELECT player_name_normalized, minutes_adjustment_factor, minutes_sample_size, avg_minutes_error FROM player_adjustment_factors WHERE minutes_sample_size >= 2 AND minutes_adjustment_factor != 1.0",
            _pg_engine
        )
        if len(_min_factors) > 0:
            _min_factors = _collapse_weighted_name_factors(
                _min_factors,
                "minutes_sample_size",
                ["minutes_adjustment_factor", "avg_minutes_error"],
            )
            if 'player_name_normalized' not in df.columns:
                df['player_name_normalized'] = df['player_name'].map(nba_player_name_key)
            min_adj_dict = dict(zip(_min_factors['player_name_normalized'], _min_factors['minutes_adjustment_factor']))
            df['ml_min_adj'] = df['player_name_normalized'].map(min_adj_dict).fillna(1.0)
            df['projected_min'] = df['projected_min'] * df['ml_min_adj']
            min_adj_count = (df['ml_min_adj'] != 1.0).sum()
            print(f"ML Model 3 (Minutes): Adjusted projected minutes for {min_adj_count} players")
        else:
            df['ml_min_adj'] = 1.0
    else:
        df['ml_min_adj'] = 1.0
except Exception as e:
    df['ml_min_adj'] = 1.0

try:
    from rest_features import compute_team_rest, is_star_baseline
    from datetime import date as _date

    _today_iso = _date.today().isoformat()
    _rest_features = compute_team_rest(today_iso=_today_iso)

    df['team_days_rest'] = df['team'].map(
        lambda t: _rest_features.get(t, {}).get('days_rest')
    )
    df['team_is_b2b'] = df['team'].map(
        lambda t: bool(_rest_features.get(t, {}).get('is_b2b'))
    ).astype(bool)
    df['team_is_3in4'] = df['team'].map(
        lambda t: bool(_rest_features.get(t, {}).get('is_3in4'))
    ).astype(bool)

    B2B_STAR_MIN_PENALTY = 2.5
    B2B_FPPM_PENALTY = 0.975

    df['load_mgmt_risk'] = False
    star_mask = df.apply(
        lambda r: is_star_baseline(r.get('mpg'), r.get('projected_min')),
        axis=1,
    )
    star_b2b_mask = star_mask & df['team_is_b2b']
    df.loc[star_b2b_mask, 'projected_min'] = (
        df.loc[star_b2b_mask, 'projected_min'].fillna(0) - B2B_STAR_MIN_PENALTY
    ).clip(lower=0)
    df.loc[star_b2b_mask, 'load_mgmt_risk'] = True

    b2b_mask = df['team_is_b2b']
    df.loc[b2b_mask, 'fppm_adj'] = df.loc[b2b_mask, 'fppm_adj'] * B2B_FPPM_PENALTY

    df['opp_days_rest'] = df['opponent'].map(
        lambda t: _rest_features.get(t, {}).get('days_rest')
    )
    df['opp_is_b2b'] = df['opponent'].map(
        lambda t: bool(_rest_features.get(t, {}).get('is_b2b'))
    ).astype(bool)
    df['rest_advantage_days'] = df.apply(
        lambda r: (
            (r['team_days_rest'] - r['opp_days_rest'])
            if r.get('team_days_rest') is not None
            and r.get('opp_days_rest') is not None
            else None
        ),
        axis=1,
    )

    b2b_teams = sorted({t for t, f in _rest_features.items() if f.get('is_b2b')})
    threein4_teams = sorted({t for t, f in _rest_features.items() if f.get('is_3in4')})
    print(
        f"B2B Fatigue: {len(b2b_teams)} teams on B2B {b2b_teams or '[]'} "
        f"// {int(star_b2b_mask.sum())} star players flagged for load mgmt "
        f"// 3-in-4 teams: {threein4_teams or '[]'}"
    )
except Exception as _b2b_e:
    print(f"B2B Fatigue: skipped ({_b2b_e})")
    df['team_days_rest'] = None
    df['team_is_b2b'] = False
    df['team_is_3in4'] = False
    df['load_mgmt_risk'] = False
    df['opp_days_rest'] = None
    df['opp_is_b2b'] = False
    df['rest_advantage_days'] = None

from utils.rotation_budget import cap_team_minutes
df["projected_min"] = cap_team_minutes(df)
df["base_fp"] = df["fppm_adj"] * df["projected_min"].fillna(0)

vol_df = pd.read_sql("SELECT player_name, min_sd, fp_sd, avg_fp, max_fp, min_fp, avg_fppm, fppm_sd FROM player_volatility", conn)
vol_df = collapse_player_alias_rows(
    vol_df,
    key_column="norm_name",
    preferred_names=preferred_player_names,
    normalizer=normalize_name,
)
df = df.merge(
    vol_df[["norm_name", "min_sd", "fp_sd", "avg_fp", "max_fp", "min_fp", "avg_fppm", "fppm_sd"]],
    on="norm_name",
    how="left",
    validate="one_to_one",
)
df['fp_sd'] = df['fp_sd'].fillna(15.0)
df['hist_avg_fp'] = df['avg_fp']
df['hist_max_fp'] = df['max_fp']
df['hist_min_fp'] = df['min_fp']

def calc_omega(row):
    gp = row.get('games_pct', 50) / 100
    sd = row.get('min_sd', None)
    if pd.isna(sd):
        sd = 7.0
    sd_factor = max(0, min(1, 1 - (sd - 3) / 7))
    return round(max(0.10, min(0.90, (gp * 0.5) + (sd_factor * 0.5))), 3)

df['omega'] = df.apply(calc_omega, axis=1)
df['omega_weight'] = 0.95 + df['omega'] * 0.10

try:
    standings_df = pd.read_sql("SELECT team, incentive_score, variance_multiplier FROM team_standings", conn)
    df = df.merge(standings_df, on='team', how='left')
    df['incentive_score'] = df['incentive_score'].fillna(0.0)
    df['variance_multiplier'] = df['variance_multiplier'].fillna(1.0)
    df['fp_sd'] = df['fp_sd'] * df['variance_multiplier']
    print(f"Applied incentive-based variance adjustments to {(df['variance_multiplier'] != 1.0).sum()} players")
except Exception as e:
    df['incentive_score'] = 0.0
    df['variance_multiplier'] = 1.0

df["proj_fp"] = df["base_fp"] * df["line_weight"] * df["dvp_weight"] * df["ref_weight"] * df["gp_weight"] * df["omega_weight"]

try:
    from utils.db_connection import create_runtime_engine as create_engine
    import os
    database_url = os.environ.get('DATABASE_URL')
    if database_url:
        pg_engine = create_engine(database_url)
        adj_factors = pd.read_sql_query(
            "SELECT player_name_normalized, adjustment_factor, variance_dampening, prediction_variance, avg_actual_fp, sample_size FROM player_adjustment_factors WHERE sample_size >= 3",
            pg_engine
        )
        if len(adj_factors) > 0:
            adj_factors = _collapse_weighted_name_factors(
                adj_factors,
                "sample_size",
                ["adjustment_factor", "variance_dampening", "prediction_variance", "avg_actual_fp"],
            )
            df['player_name_normalized'] = df['player_name'].map(nba_player_name_key)
            
            bias_dict = dict(zip(adj_factors['player_name_normalized'], adj_factors['adjustment_factor']))
            df['ml_bias'] = df['player_name_normalized'].map(bias_dict).fillna(1.0)
            
            variance_dict = dict(zip(adj_factors['player_name_normalized'], adj_factors['variance_dampening']))
            avg_actual_dict = dict(zip(adj_factors['player_name_normalized'], adj_factors['avg_actual_fp']))
            df['ml_variance'] = df['player_name_normalized'].map(variance_dict).fillna(1.0)
            df['ml_avg_actual'] = df['player_name_normalized'].map(avg_actual_dict)
            
            df["proj_fp"] = df["proj_fp"] * df["ml_bias"]
            bias_count = (df['ml_bias'] != 1.0).sum()
            
            variance_mask = (df['ml_variance'] < 1.0) & df['ml_avg_actual'].notna()
            if variance_mask.any():
                df.loc[variance_mask, 'proj_fp'] = (
                    df.loc[variance_mask, 'proj_fp'] * df.loc[variance_mask, 'ml_variance'] +
                    df.loc[variance_mask, 'ml_avg_actual'] * (1 - df.loc[variance_mask, 'ml_variance'])
                )
            variance_count = variance_mask.sum()
            
            df['ml_adjustment'] = df['ml_bias'] * df['ml_variance']
            
            print(f"ML Model 1 (Bias): Adjusted {bias_count} players for systematic over/under-projection")
            print(f"ML Model 2 (Variance): Dampened {variance_count} players with high prediction variance")
        else:
            df['ml_adjustment'] = 1.0
            df['ml_bias'] = 1.0
            df['ml_variance'] = 1.0
except Exception as e:
    df['ml_adjustment'] = 1.0
    df['ml_bias'] = 1.0
    df['ml_variance'] = 1.0

df["proj_fp"] = df["proj_fp"].round(2)

try:
    from matchup_engine import load_data as load_matchup_data, build_matchup_familiarity, build_archetype_matchup_profiles, compute_matchup_adjustment
    
    matchup_data = load_matchup_data()
    fam_df = build_matchup_familiarity(matchup_data)
    arch_prof = build_archetype_matchup_profiles(matchup_data)
    
    matchup_adj_count = 0
    matchup_adjustments = []
    
    for idx, row in df.iterrows():
        player = row.get('player_name', '')
        opponent = row.get('opponent', '')
        if player and opponent:
            result = compute_matchup_adjustment(player, opponent, matchup_data, fam_df, arch_prof)
            adj = result['fp_adjustment_est']
            if adj != 0:
                df.at[idx, 'proj_fp'] = df.at[idx, 'proj_fp'] + adj
                matchup_adj_count += 1
                matchup_adjustments.append((player, opponent, adj))
    
    df['matchup_adj'] = 0.0
    for player, opponent, adj in matchup_adjustments:
        mask = (df['player_name'] == player) & (df['opponent'] == opponent)
        df.loc[mask, 'matchup_adj'] = adj
    
    print(f"Model 6 (Matchup Interaction): Adjusted {matchup_adj_count} players for matchup context")
    if matchup_adjustments:
        adjs = [a for _, _, a in matchup_adjustments]
        pos = sum(1 for a in adjs if a > 0)
        neg = sum(1 for a in adjs if a < 0)
        zero_adj = len(df) - len(adjs) + sum(1 for a in adjs if a == 0)
        import numpy as np_dist
        print(f"  Distribution: {pos} positive / {neg} negative / {zero_adj} zero")
        print(f"  Mean: {np_dist.mean(adjs):+.2f}, Median: {np_dist.median(adjs):+.2f}, Std: {np_dist.std(adjs):.2f}")
        print(f"  Range: [{min(adjs):+.1f}, {max(adjs):+.1f}]")
        if pos > 0 and neg > 0:
            ratio = pos / neg
            if ratio > 3.0 or ratio < 0.33:
                print(f"  WARNING: Skewed distribution (pos/neg ratio: {ratio:.1f}). Check for regression.")
        top_boosts = sorted(matchup_adjustments, key=lambda x: x[2], reverse=True)[:5]
        for p, o, a in top_boosts:
            print(f"  +{a:.1f} FP: {p} vs {o}")
except Exception as e:
    print(f"Warning: Matchup Interaction Layer skipped: {e}")
    df['matchup_adj'] = 0.0

try:
    from salary_tier_volatility import regularize_fp_sd, cap_tails, compute_value_score
    df, adj_count, tier_profiles = regularize_fp_sd(df)
    print(f"Model 5 (Tier Volatility): Regularized fp_sd for {adj_count} players")
except Exception as e:
    print(f"Warning: Tier volatility model skipped: {e}")
    tier_profiles = None

df["ceiling"] = (df["proj_fp"] + 1.5 * df["fp_sd"]).round(1)
df["floor"] = (df["proj_fp"] - 1.0 * df["fp_sd"]).clip(lower=0).round(1)
df["fp_range"] = df["ceiling"] - df["floor"]
_safe_proj_fp = df["proj_fp"].where(df["proj_fp"] > 0)
df["upside_ratio"] = ((df["ceiling"] - df["proj_fp"]) / _safe_proj_fp).round(3).fillna(0)

try:
    if tier_profiles:
        df, cap_count = cap_tails(df, tier_profiles)
        print(f"Model 5 (Tier Volatility): Capped {cap_count} unrealistic tails")
        df = compute_value_score(df)
except Exception as e:
    print(f"Warning: Tail capping skipped: {e}")

def clean_display_name(name):
    """Remove Jr., Sr., II, III suffixes for cleaner display."""
    if pd.isna(name):
        return name
    name = str(name).strip()
    name = re.sub(r'\s+(Jr\.?|Sr\.?|II|III|IV|V)$', '', name, flags=re.IGNORECASE)
    return name.strip()

df["player_name"] = df["player_name"].apply(clean_display_name)

try:
    archetypes_df = pd.read_sql_query("SELECT player_name, archetype FROM player_archetypes", conn)
    df, archetype_stats = assign_player_archetypes(
        df, archetypes_df, normalize_name
    )
    print(
        "Matched data-backed archetypes for "
        f"{archetype_stats['matched_players']} players; "
        f"{archetype_stats['unknown_players']} left Unknown "
        f"({archetype_stats['ambiguous_players']} ambiguous name match(es))."
    )
except Exception:
    df['archetype'] = 'Unknown'
    print("No archetype data found - run build_player_archetypes.py first")

if not dva_stats.empty and 'archetype' in df.columns:
    def get_dva_weight(row):
        if pd.isna(row.get("opponent")) or pd.isna(row.get("archetype")):
            return 0.0
        match = dva_stats[(dva_stats["opp_team"] == row["opponent"]) & (dva_stats["archetype"] == row["archetype"])]
        if match.empty:
            return 0.0
        return match.iloc[0]["dvs_multiplier"]

    df["dvs_raw"] = df.apply(get_dva_weight, axis=1)
    df["dva_weight"] = 1 + (df["dvs_raw"] / 100.0)
    df["dva_weight"] = df["dva_weight"].clip(0.90, 1.12)

    total_games = 0
    try:
        total_games = pd.read_sql_query("SELECT COUNT(DISTINCT game_date) as n FROM player_game_logs", conn).iloc[0]['n']
    except:
        pass

    if total_games > 0:
        season_pct = min(total_games / 82, 1.0)
        DVP_BLEND = max(0.30, 0.70 - 0.40 * season_pct)
    else:
        DVP_BLEND = 0.50
        season_pct = 0.0

    dvp_only = df["dvp_weight"].copy()
    dva_only = df["dva_weight"].copy()
    has_both = (dvp_only != 1.0) & (dva_only != 1.0)
    if has_both.sum() > 10:
        corr = dvp_only[has_both].corr(dva_only[has_both])
        print(f"DVP vs DVS Correlation: {corr:.3f} (n={has_both.sum()})")
        if corr > 0.6:
            print(f"  High correlation — signals overlap, blend conservatively")
        elif corr < 0.3:
            print(f"  Low correlation — orthogonal edges, blend adds new info")
        else:
            print(f"  Moderate correlation — partial overlap")

    df["dvp_weight"] = (df["dvp_weight"] * DVP_BLEND) + (df["dva_weight"] * (1 - DVP_BLEND))
    df["proj_fp"] = df["base_fp"] * df["line_weight"] * df["dvp_weight"] * df["ref_weight"] * df["gp_weight"] * df["omega_weight"]

    dvs_abs = df["dvs_raw"].abs()
    favorable_mask = df["dvs_raw"] > 2.0
    unfavorable_mask = df["dvs_raw"] < -2.0
    dvs_ceil_boost = (df["dvs_raw"].clip(0, None) / 100.0) * 0.5
    df.loc[favorable_mask, "fp_sd"] = df.loc[favorable_mask, "fp_sd"] * (1 + dvs_ceil_boost[favorable_mask])
    dvs_floor_shrink = (df["dvs_raw"].clip(None, 0).abs() / 100.0) * 0.3
    df.loc[unfavorable_mask, "fp_sd"] = df.loc[unfavorable_mask, "fp_sd"] * (1 - dvs_floor_shrink[unfavorable_mask])

    df["ceiling"] = (df["proj_fp"] + 1.5 * df["fp_sd"]).round(1)
    df["floor"] = (df["proj_fp"] - 1.0 * df["fp_sd"]).clip(lower=0).round(1)
    df["fp_range"] = df["ceiling"] - df["floor"]
    _safe_proj_fp = df["proj_fp"].where(df["proj_fp"] > 0)
    df["upside_ratio"] = ((df["ceiling"] - df["proj_fp"]) / _safe_proj_fp).round(3).fillna(0)

    dva_applied = (df["dvs_raw"].abs() > 0.01).sum()
    ceil_boosted = favorable_mask.sum()
    print(f"DVA/DVS Integration: Blended DVS multiplier for {dva_applied} players ({int(DVP_BLEND*100)}/{int((1-DVP_BLEND)*100)} DVP/DVS, season {season_pct*100:.0f}% complete)")
    print(f"Ceiling Asymmetry: {ceil_boosted} players with boosted upside from favorable DVS matchups")

# Questionable players keep their spot with a 10% haircut, applied once here.
from utils.injury_status import players_with_status, QUESTIONABLE_PENALTY
_q_keys = players_with_status(conn, "QUESTIONABLE")
_q_mask = df["player_name"].map(nba_player_name_key).isin(_q_keys)
for _col in ["proj_fp", "ceiling", "floor", "fp_range", "value_ratio"]:
    if _col in df.columns:
        df.loc[_q_mask, _col] = df.loc[_q_mask, _col] * QUESTIONABLE_PENALTY
if "value_vs_tier" in df.columns:
    df.loc[_q_mask, "value_vs_tier"] = (df.loc[_q_mask, "value_vs_tier"] + 1) * QUESTIONABLE_PENALTY - 1
print(f"Questionable penalty (-10%) applied to {int(_q_mask.sum())} players")

value_cols = []
for col in ['tier', 'raw_fp_sd', 'tier_cv', 'tier_expected_sd', 'value_ratio', 'value_vs_tier', 'archetype']:
    if col in df.columns:
        value_cols.append(col)

output_cols = [
    "player_name", "position", "true_position", "projected_min", "salary",
    "team", "opponent", "location", "implied_total", "fp_pg", "fp_per_min", "usg_pct", "usg_boost", "fppm_adj",
    "ref_weight", "dvp_weight", "line_weight", "games_pct", "gp_weight", "low_gp_flag", "min_sd", "omega", "omega_weight",
    "proj_fp", "fp_sd", "ceiling", "floor", "fp_range", "upside_ratio", "hist_max_fp", "hist_min_fp",
    "team_days_rest", "team_is_b2b", "team_is_3in4", "load_mgmt_risk",
    "opp_days_rest", "opp_is_b2b", "rest_advantage_days"
] + value_cols

df_output = df[output_cols].copy()
df_output = df_output.rename(columns={"position": "fd_position"})

_pre = len(df_output)
_pmin_nan = df_output['projected_min'].isna().sum()
_opp_nan = df_output['opponent'].isna().sum()
df_output = df_output.dropna(subset=["projected_min"])
df_output = df_output.dropna(subset=["opponent"])
print(f"  Slate filter: {_pre} players in -> {len(df_output)} out (dropped {_pmin_nan} no-projected_min, {_opp_nan} no-opponent)")

STALENESS_DAYS = 10
try:
    from datetime import datetime, timedelta
    game_logs = pd.read_sql("SELECT player_name, MAX(game_date) as last_game FROM player_game_logs GROUP BY player_name", conn)
    game_logs['norm_name'] = game_logs['player_name'].apply(normalize_name)
    norm_latest = game_logs.groupby('norm_name')['last_game'].max().reset_index()
    cutoff_date = (datetime.now() - timedelta(days=STALENESS_DAYS)).strftime('%Y-%m-%d')
    stale_norms = set(norm_latest[norm_latest['last_game'] < cutoff_date]['norm_name'])
    df_output['_norm'] = df_output['player_name'].apply(normalize_name)
    stale_mask = df_output['_norm'].isin(stale_norms)
    stale_in_slate = df_output[stale_mask]
    if len(stale_in_slate) > 0:
        print(f"\n  STALENESS FILTER: Removing {len(stale_in_slate)} players with no game in {STALENESS_DAYS}+ days:")
        for _, sp in stale_in_slate.iterrows():
            norm = sp['_norm']
            last = norm_latest[norm_latest['norm_name'] == norm]['last_game'].iloc[0]
            print(f"    REMOVED: {sp['player_name']} ({sp['team']}) - last game {last}")
        df_output = df_output[~stale_mask]
    df_output = df_output.drop(columns=['_norm'])
except Exception as e:
    print(f"  Warning: Staleness filter skipped: {e}")

df_output = df_output.sort_values("proj_fp", ascending=False)

output_name_keys = df_output["player_name"].apply(normalize_name)
duplicate_player_mask = output_name_keys.duplicated(keep=False)
if duplicate_player_mask.any():
    duplicate_names = sorted(set(df_output.loc[duplicate_player_mask, "player_name"]))
    raise ValueError(
        "DFS output contains multiple rows for the same canonical player identity: "
        + ", ".join(duplicate_names)
    )

df_output.to_sql("dfs_players", conn, if_exists="replace", index=False)

conn.close()

df_output.to_csv("dfs_players.csv", index=False)

print(f"DFS Players table created with {len(df_output)} players.\n")
print("=== Top 20 Projected Players ===")
print(df_output.head(20).to_string(index=False))

print("\n=== Weight Summary ===")
print(f"Line Weight Range: {df_output['line_weight'].min():.3f} - {df_output['line_weight'].max():.3f}")
print(f"DVP Weight Range: {df_output['dvp_weight'].min():.3f} - {df_output['dvp_weight'].max():.3f}")
print(f"Ref Weight Range: {df_output['ref_weight'].min():.3f} - {df_output['ref_weight'].max():.3f}")
print(f"\nExported to dfs_players.csv")
