import os
import sqlite3
import time
import pandas as pd
from sqlalchemy import text, bindparam, inspect
from backend.database import engine
from utils.current_nba_teams import (
    apply_current_player_teams as _apply_current_player_teams,
    build_current_player_team_map,
)
from utils.player_name_key import nba_player_name_key


_CURRENT_TEAM_CACHE_SECONDS = 60
_current_team_cache = {}
_current_team_cache_loaded_at = 0.0


def _pg_query(query, params=None):
    try:
        with engine.connect() as conn:
            if params:
                result = conn.execute(text(query), params)
            else:
                result = conn.execute(text(query))
            cols = list(result.keys())
            rows = result.fetchall()
            if not rows:
                return pd.DataFrame(columns=cols)
            return pd.DataFrame(rows, columns=cols)
    except Exception:
        return pd.DataFrame()


def _pg_table_has_data(table_name):
    try:
        with engine.connect() as conn:
            result = conn.execute(text(f"SELECT COUNT(*) FROM {table_name}"))
            return result.scalar() > 0
    except Exception:
        return False


def use_postgres():
    return _pg_table_has_data("dfs_players_live")


def _read_local_frame(query):
    try:
        conn = sqlite3.connect("dfs_nba.db")
        try:
            return pd.read_sql_query(query, conn)
        finally:
            conn.close()
    except Exception:
        return pd.DataFrame()


def _get_player_salaries_raw():
    if use_postgres():
        result = _pg_query(
            "SELECT player_name, team, salary, position, scraped_at "
            "FROM player_salaries_live"
        )
        if not result.empty:
            return result
    return _read_local_frame(
        "SELECT player_name, team, salary, position, scraped_at FROM player_salaries"
    )


def get_current_player_team_map(force_refresh=False):
    """Return fresh official roster teams, with current-slate salary fallback."""
    global _current_team_cache, _current_team_cache_loaded_at
    now = time.monotonic()
    if (
        not force_refresh
        and _current_team_cache
        and now - _current_team_cache_loaded_at < _CURRENT_TEAM_CACHE_SECONDS
    ):
        return dict(_current_team_cache)

    roster_rows = pd.DataFrame()
    salary_rows = pd.DataFrame()
    if use_postgres():
        roster_rows = _pg_query(
            "SELECT player_name, team, scraped_at FROM nba_player_teams_live"
        )
        salary_rows = _get_player_salaries_raw()
    if roster_rows.empty:
        roster_rows = _read_local_frame(
            "SELECT player_name, team, scraped_at FROM nba_player_teams"
        )
    if salary_rows.empty:
        salary_rows = _read_local_frame(
            "SELECT player_name, team, scraped_at FROM player_salaries"
        )

    _current_team_cache = build_current_player_team_map(roster_rows, salary_rows)
    _current_team_cache_loaded_at = now
    return dict(_current_team_cache)


def apply_current_player_teams(frame, clear_unmatched=False):
    return _apply_current_player_teams(
        frame,
        get_current_player_team_map(),
        clear_unmatched=clear_unmatched,
    )


def get_dfs_players():
    if use_postgres():
        frame = _pg_query("SELECT * FROM dfs_players_live")
        if not frame.empty:
            return apply_current_player_teams(frame, clear_unmatched=True)
    for path in ["dfs_players_valued.csv", "dfs_players.csv"]:
        if os.path.exists(path):
            return apply_current_player_teams(pd.read_csv(path), clear_unmatched=True)
    return pd.DataFrame()


def get_prop_recommendations():
    if use_postgres():
        frame = _pg_query("SELECT * FROM prop_recommendations_live")
        if not frame.empty:
            return apply_current_player_teams(frame, clear_unmatched=True)
    if os.path.exists("prop_recommendations.csv"):
        return apply_current_player_teams(
            pd.read_csv("prop_recommendations.csv"), clear_unmatched=True
        )
    return pd.DataFrame()


def get_article_prop_recommendations(slate_date, csv_path="prop_recommendations.csv"):
    """Prefer same-slate durable rows, with a provenance-checked local fallback."""
    from datetime import datetime
    from utils.timezone import EASTERN, get_eastern_today
    frame = get_prop_recommendations()
    if 'game_date' in frame.columns:
        matched = frame[frame['game_date'].astype(str) == slate_date.isoformat()]
        if not matched.empty:
            return apply_current_player_teams(matched, clear_unmatched=True)
    if not os.path.exists(csv_path):
        return pd.DataFrame()
    frame = pd.read_csv(csv_path)
    if 'game_date' in frame.columns:
        return apply_current_player_teams(
            frame[frame['game_date'].astype(str) == slate_date.isoformat()],
            clear_unmatched=True,
        )
    # Legacy undated exports are only usable on the day they were generated.
    today = get_eastern_today()
    if slate_date == today and datetime.fromtimestamp(os.path.getmtime(csv_path), EASTERN).date() == today:
        return apply_current_player_teams(frame, clear_unmatched=True)
    return frame.iloc[0:0]


def get_wnba_prop_recommendations():
    """WNBA recommendations from durable PostgreSQL, with local CSV fallback."""
    if _pg_table_has_data("wnba_prop_recommendations_live"):
        frame = _pg_query("SELECT * FROM wnba_prop_recommendations_live")
        if not frame.empty:
            return frame
    for path in ("wnba_prop_recommendations.csv",
                 os.path.join(os.path.dirname(__file__), "..", "wnba_prop_recommendations.csv")):
        if os.path.exists(path):
            try:
                return pd.read_csv(path)
            except Exception:
                return pd.DataFrame()
    return pd.DataFrame()


def get_wnba_article_prop_recommendations(slate_date, csv_path="wnba_prop_recommendations.csv"):
    """Return only WNBA recommendations verified to match the article slate."""
    frame = get_wnba_prop_recommendations()
    slate = slate_date.isoformat() if hasattr(slate_date, "isoformat") else str(slate_date)
    if "game_date" in frame.columns:
        matched = frame[frame["game_date"].astype(str) == slate]
        if not matched.empty:
            return matched.copy()
    paths = (csv_path, os.path.join(os.path.dirname(__file__), "..", csv_path))
    for path in paths:
        if not os.path.exists(path):
            continue
        try:
            fallback = pd.read_csv(path)
        except Exception:
            continue
        if "game_date" in fallback.columns:
            matched = fallback[fallback["game_date"].astype(str) == slate]
            if not matched.empty:
                return matched.copy()
    return frame.iloc[0:0].copy()


def latest_recommendation_slate(frame):
    """Keep a chart table to one dated slate and return the displayed date."""
    if frame is None or frame.empty:
        return pd.DataFrame(), None
    if "game_date" not in frame.columns:
        return frame.copy(), None
    dates = frame["game_date"].dropna().astype(str).str.strip()
    dates = dates[dates != ""]
    if dates.empty:
        return frame.iloc[0:0].copy(), None
    latest = dates.max()
    return frame[frame["game_date"].astype(str) == latest].copy(), latest


def get_targeted_plays():
    if use_postgres():
        frame = _pg_query("SELECT * FROM targeted_plays_live")
    else:
        frame = pd.DataFrame()
    if frame.empty and os.path.exists("targeted_plays.csv"):
        frame = pd.read_csv("targeted_plays.csv")
    if frame.empty:
        return pd.DataFrame()

    # This table is a saved batch, so filter it against today's injury feed
    # every time it is served. If we cannot verify current designations, fail
    # closed rather than showing a possibly-out player as an active target.
    try:
        injuries = get_injury_alerts(strict=True)
    except Exception as exc:
        print(f"Targeted plays hidden: could not verify current injuries ({exc})")
        return frame.iloc[0:0].copy()

    out_keys = {
        nba_player_name_key(row.player_name)
        for row in injuries.itertuples()
        if str(row.status).strip().upper() == "OUT"
    } if not injuries.empty else set()
    if out_keys and "player_name" in frame.columns:
        frame = frame[
            ~frame["player_name"].map(nba_player_name_key).isin(out_keys)
        ].copy()
    return apply_current_player_teams(frame, clear_unmatched=True)


def _sqlite_query(query, params=None):
    """Read directly from the SQLite staging DB (WNBA parallel tables)."""
    import sqlite3
    for path in ("dfs_nba.db", os.path.join(os.path.dirname(__file__), "..", "dfs_nba.db")):
        if os.path.exists(path):
            try:
                conn = sqlite3.connect(path)
                df = pd.read_sql_query(query, conn, params=params)
                conn.close()
                return df
            except Exception:
                return pd.DataFrame()
    return pd.DataFrame()


def get_wnba_props():
    if _pg_table_has_data("wnba_props_live"):
        return _pg_query("SELECT * FROM wnba_props_live")
    return _sqlite_query("SELECT * FROM wnba_props")


def get_wnba_games():
    if _pg_table_has_data("wnba_games_live"):
        return _pg_query("SELECT * FROM wnba_games_live")
    return _sqlite_query("SELECT * FROM wnba_games")


def get_wnba_standings():
    if _pg_table_has_data("wnba_standings_live"):
        return _pg_query("SELECT * FROM wnba_standings_live")
    return _sqlite_query("SELECT * FROM wnba_standings")


def get_wnba_slump_risk():
    """WNBA Slump Risk Engine output (build_wnba_slump_risk.py). Mirrors the
    other WNBA readers: postgres live mirror first, SQLite staging fallback."""
    if _pg_table_has_data("wnba_slump_risk_live"):
        return _pg_query(
            "SELECT * FROM wnba_slump_risk_live ORDER BY overall_score DESC")
    return _sqlite_query(
        "SELECT * FROM wnba_slump_risk ORDER BY overall_score DESC")


def get_wnba_fp_pace():
    """Per-player season fantasy-point pace for the live hot/cold read.
    SQLite-only (wnba_player_value is not synced to postgres). Returns
    player_name, fp_avg, min_avg."""
    return _sqlite_query(
        "SELECT player_name, fp_avg, min_avg FROM wnba_player_value")


def get_wnba_official_picks(slate_date):
    """Tonight's PIRTDICA official WNBA picks for the live pick-highlight layer.
    Reads wnba_daily_articles (official_picks_json, then picks_json) for the given
    date. Postgres first, SQLite staging fallback. Returns a list of pick dicts."""
    import json
    sd = str(slate_date)
    row = None
    try:
        df = _pg_query(
            "SELECT official_picks_json, picks_json FROM wnba_daily_articles "
            "WHERE slate_date = :d", {"d": sd})
        if df is not None and not df.empty:
            row = df.iloc[0]
    except Exception:
        row = None
    if row is None:
        df = _sqlite_query(
            "SELECT official_picks_json, picks_json FROM wnba_daily_articles "
            "WHERE slate_date = ?", (sd,))
        if df is not None and not df.empty:
            row = df.iloc[0]
    if row is None:
        return []
    for col in ("official_picks_json", "picks_json"):
        raw = row.get(col) if hasattr(row, "get") else row[col]
        if raw:
            try:
                picks = json.loads(raw)
                if isinstance(picks, list) and picks:
                    return picks
            except Exception:
                continue
    return []


def get_ownership_projections():
    if use_postgres():
        return _pg_query("SELECT * FROM ownership_projections_live")
    if os.path.exists("ownership_projections.csv"):
        return pd.read_csv("ownership_projections.csv")
    return pd.DataFrame()


def get_player_salaries_game_times():
    if use_postgres():
        return _pg_query(
            "SELECT DISTINCT game, game_time FROM player_salaries_live WHERE game_time IS NOT NULL"
        )
    try:
        import sqlite3
        conn = sqlite3.connect("dfs_nba.db")
        df = pd.read_sql_query(
            "SELECT DISTINCT game, game_time FROM player_salaries WHERE game_time IS NOT NULL",
            conn
        )
        conn.close()
        return df
    except Exception:
        return pd.DataFrame(columns=["game", "game_time"])


def get_player_salaries():
    df = _get_player_salaries_raw()
    if df.empty:
        return pd.DataFrame(columns=["player_name", "team", "salary", "position"])
    df = apply_current_player_teams(df, clear_unmatched=True)
    return df.drop(columns=["scraped_at"], errors="ignore")


def get_injury_alerts(strict=False):
    from utils.timezone import get_eastern_date_str, get_eastern_day_utc_bounds
    today_prefix = get_eastern_date_str() + "%"
    day_start_utc, day_end_utc = get_eastern_day_utc_bounds()
    query = """SELECT player_name, status FROM injury_alerts_live
               WHERE status IN ('OUT', 'QUESTIONABLE', 'PROBABLE', 'DOUBTFUL', 'GTD')
               AND ((alert_timestamp IS NOT NULL AND alert_timestamp LIKE :today)
                    OR (alert_timestamp IS NULL
                        AND scraped_at >= :day_start_utc
                        AND scraped_at < :day_end_utc))"""
    params = {
        "today": today_prefix,
        "day_start_utc": day_start_utc,
        "day_end_utc": day_end_utc,
    }
    if use_postgres():
        if strict:
            with engine.connect() as conn:
                result = conn.execute(text(query), params)
                rows = result.fetchall()
                return pd.DataFrame(rows, columns=result.keys())
        return _pg_query(
            query,
            params,
        )
    try:
        import sqlite3
        conn = sqlite3.connect("dfs_nba.db")
        try:
            return pd.read_sql_query(
                """SELECT player_name, status FROM injury_alerts
                   WHERE status IN ('OUT', 'QUESTIONABLE', 'PROBABLE', 'DOUBTFUL', 'GTD')
                   AND ((alert_timestamp IS NOT NULL AND alert_timestamp LIKE ?)
                        OR (alert_timestamp IS NULL
                            AND scraped_at >= ? AND scraped_at < ?))""",
                conn, params=(today_prefix, day_start_utc, day_end_utc)
            )
        finally:
            conn.close()
    except Exception:
        if strict:
            raise
        return pd.DataFrame(columns=["player_name", "status"])


def get_player_salary_count():
    if use_postgres():
        try:
            with engine.connect() as conn:
                result = conn.execute(text("SELECT COUNT(*) FROM player_salaries_live"))
                return result.scalar()
        except Exception:
            return 0
    try:
        import sqlite3
        conn = sqlite3.connect("dfs_nba.db")
        cursor = conn.cursor()
        cursor.execute("SELECT COUNT(*) FROM player_salaries")
        count = cursor.fetchone()[0]
        conn.close()
        return count
    except Exception:
        return 0


def _team_aliases(t):
    from team_map import nba_team_aliases
    return nba_team_aliases(t)


def _parse_matchup_teams(game_str):
    """Extract both team codes from a 'game' field like 'OKC vs @PHO',
    'DEN vs MIN', or 'LAL @ HOU'. Returns set of normalized aliases."""
    if not game_str:
        return set()
    s = str(game_str).replace('@', ' ').replace(' vs ', ' ').replace(' VS ', ' ')
    parts = [p.strip().upper() for p in s.split() if p.strip() and p.strip().lower() != 'vs']
    if len(parts) < 2:
        return set()
    out = set()
    for p in parts[:2]:
        out |= _team_aliases(p)
    return out


def get_all_game_times():
    """Return distinct game_time strings from TODAY's tracked slate only.
    Cross-references with game_odds (sqlite) / game_odds_live (postgres) at
    the matchup level: a salary row's game must contain BOTH teams that are
    in today's slate. Empty slate returns [] (no fallback) to avoid stale times.
    """
    if use_postgres():
        try:
            with engine.connect() as conn:
                slate_rows = conn.execute(text(
                    "SELECT home_team, away_team FROM game_odds_live"
                )).fetchall()
                slate_teams = set()
                for h, a in slate_rows:
                    slate_teams |= _team_aliases(h)
                    slate_teams |= _team_aliases(a)
                if not slate_teams:
                    return []

                rows = conn.execute(text(
                    "SELECT DISTINCT game, game_time FROM player_salaries_live "
                    "WHERE game_time IS NOT NULL AND game IS NOT NULL"
                )).fetchall()
                times = set()
                for game_str, gt in rows:
                    matchup = _parse_matchup_teams(game_str)
                    if not matchup:
                        continue
                    teams_in_slate = matchup & slate_teams
                    if len(teams_in_slate) >= 2 or (matchup and matchup.issubset(slate_teams)):
                        times.add(gt)
                return list(times)
        except Exception:
            return []
    try:
        import sqlite3
        conn = sqlite3.connect("dfs_nba.db")
        cur = conn.cursor()
        cur.execute("SELECT home_team, away_team FROM game_odds")
        slate_teams = set()
        for h, a in cur.fetchall():
            slate_teams |= _team_aliases(h)
            slate_teams |= _team_aliases(a)
        if not slate_teams:
            conn.close()
            return []
        cur.execute("SELECT DISTINCT game, game_time FROM player_salaries WHERE game_time IS NOT NULL AND game IS NOT NULL")
        rows = cur.fetchall()
        conn.close()
        times = set()
        for game_str, gt in rows:
            matchup = _parse_matchup_teams(game_str)
            if not matchup:
                continue
            if matchup.issubset(slate_teams) and len(matchup) >= 2:
                times.add(gt)
        return list(times)
    except Exception:
        return []


def get_game_lock_rows():
    if use_postgres():
        try:
            with engine.connect() as conn:
                result = conn.execute(text(
                    "SELECT DISTINCT game, game_time FROM player_salaries_live WHERE game_time IS NOT NULL"
                ))
                return result.fetchall()
        except Exception:
            return []
    try:
        import sqlite3
        conn = sqlite3.connect("dfs_nba.db")
        cur = conn.cursor()
        cur.execute("SELECT DISTINCT game, game_time FROM player_salaries WHERE game_time IS NOT NULL")
        rows = cur.fetchall()
        conn.close()
        return rows
    except Exception:
        return []


def get_player_archetypes():
    from utils.archetype_fallback import load_fallback
    approved = load_fallback()
    if approved is not None:
        return apply_current_player_teams(approved, clear_unmatched=True)
    composite_cols = ("creation_idx, playmaking_idx, interior_idx, perimeter_idx, "
                      "offball_idx, rebound_idx, defense_idx, size_idx")
    full_cols = f"player_name, team, archetype, cluster, {composite_cols}"
    basic_cols = "player_name, team, archetype, cluster"

    def _try_sqlite(with_composites=True):
        try:
            import sqlite3
            conn = sqlite3.connect("dfs_nba.db")
            try:
                df = pd.read_sql_query(f"SELECT {full_cols} FROM player_archetypes", conn)
            except Exception:
                if with_composites:
                    conn.close()
                    return pd.DataFrame()
                df = pd.read_sql_query(f"SELECT {basic_cols} FROM player_archetypes", conn)
            conn.close()
            return df
        except Exception:
            return pd.DataFrame()

    if use_postgres():
        df = _pg_query(f"SELECT {full_cols} FROM player_archetypes_live")
        if not df.empty and 'creation_idx' in df.columns:
            return apply_current_player_teams(df, clear_unmatched=True)
        sqlite_df = _try_sqlite(with_composites=True)
        if not sqlite_df.empty and 'creation_idx' in sqlite_df.columns:
            return apply_current_player_teams(sqlite_df, clear_unmatched=True)
        df = _pg_query(f"SELECT {basic_cols} FROM player_archetypes_live")
        if not df.empty:
            return apply_current_player_teams(df, clear_unmatched=True)
        return apply_current_player_teams(
            _try_sqlite(with_composites=False), clear_unmatched=True
        )
    return apply_current_player_teams(
        _try_sqlite(with_composites=True), clear_unmatched=True
    )


def get_player_per100():
    if use_postgres():
        return _pg_query(
            "SELECT player_name, pts_per100, reb_per100, ast_per100, stl_per100, blk_per100 "
            "FROM player_per100_live WHERE games_played >= 10 AND mpg >= 12"
        )
    try:
        import sqlite3
        conn = sqlite3.connect("dfs_nba.db")
        df = pd.read_sql_query(
            "SELECT player_name, pts_per100, reb_per100, ast_per100, stl_per100, blk_per100 "
            "FROM player_per100 WHERE games_played >= 10 AND mpg >= 12", conn
        )
        conn.close()
        return df
    except Exception:
        return pd.DataFrame()


def get_player_positions():
    if use_postgres():
        return _pg_query("SELECT player_name, pg_pct, sg_pct, sf_pct, pf_pct, c_pct FROM player_positions_live")
    try:
        import sqlite3
        conn = sqlite3.connect("dfs_nba.db")
        df = pd.read_sql_query("SELECT player_name, pg_pct, sg_pct, sf_pct, pf_pct, c_pct FROM player_positions", conn)
        conn.close()
        return df
    except Exception:
        return pd.DataFrame()


def get_player_usage():
    if use_postgres():
        return _pg_query("SELECT * FROM player_stats_live")
    try:
        import sqlite3
        conn = sqlite3.connect("dfs_nba.db")
        df = pd.read_sql_query("SELECT * FROM player_stats", conn)
        conn.close()
        return df
    except Exception:
        return pd.DataFrame()


def get_player_game_log_averages():
    if use_postgres():
        return _pg_query(
            "SELECT player_name, AVG(fg3m) as fg3m_pg, AVG(min) as min_pg "
            "FROM player_game_logs_live WHERE min >= 10 "
            "GROUP BY player_name HAVING COUNT(*) >= 5"
        )
    try:
        import sqlite3
        conn = sqlite3.connect("dfs_nba.db")
        df = pd.read_sql_query(
            "SELECT player_name, AVG(fg3m) as fg3m_pg, AVG(min) as min_pg "
            "FROM player_game_logs WHERE min >= 10 "
            "GROUP BY player_name HAVING COUNT(*) >= 5", conn
        )
        conn.close()
        return df
    except Exception:
        return pd.DataFrame()


def get_player_shot_zones():
    if use_postgres():
        df = _pg_query(
            "SELECT z.player_name, z.rim_paint_pct, z.three_pct, z.corner3_fga, "
            "z.atb3_fga, z.three_fga, p.team "
            "FROM player_shot_zones_live z "
            "LEFT JOIN player_per100_live p ON p.player_name = z.player_name"
        )
        if df is not None and not df.empty:
            df = df.drop_duplicates(subset=['player_name'], keep='first')
        return df
    try:
        import sqlite3
        conn = sqlite3.connect("dfs_nba.db")
        df = pd.read_sql_query(
            "SELECT z.player_name, z.rim_paint_pct, z.three_pct, z.corner3_fga, "
            "z.atb3_fga, z.three_fga, p.team "
            "FROM player_shot_zones z "
            "LEFT JOIN player_per100 p ON p.player_name = z.player_name", conn
        )
        conn.close()
        if not df.empty:
            df = df.drop_duplicates(subset=['player_name'], keep='first')
        return df
    except Exception:
        return pd.DataFrame()


def get_player_shot_creation():
    if use_postgres():
        return _pg_query("SELECT player_name, cs_pct, pu_pct FROM player_shot_creation_live")
    try:
        import sqlite3
        conn = sqlite3.connect("dfs_nba.db")
        df = pd.read_sql_query("SELECT player_name, cs_pct, pu_pct FROM player_shot_creation", conn)
        conn.close()
        return df
    except Exception:
        return pd.DataFrame()


def get_player_hustle_stats():
    if use_postgres():
        return _pg_query(
            "SELECT player_name, deflections_per48, contested_per48 FROM player_hustle_stats_live"
        )
    try:
        import sqlite3
        conn = sqlite3.connect("dfs_nba.db")
        df = pd.read_sql_query(
            "SELECT player_name, deflections_per48, contested_per48 FROM player_hustle_stats", conn
        )
        conn.close()
        return df
    except Exception:
        return pd.DataFrame()


def get_dva_data():
    from utils.archetype_fallback import fallback_info
    # The bundled/local DVA is rebuilt against the approved role snapshot.
    # Do not combine it with a pre-fallback PostgreSQL role grouping.
    if use_postgres() and not fallback_info():
        try:
            with engine.connect() as conn:
                result = conn.execute(text("SELECT COUNT(*) FROM dva_stats_live"))
                if result.scalar() == 0:
                    return None, None

                rows = conn.execute(text(
                    "SELECT opp_team, archetype, fp_pm, fp_pm_diff, sample_n, "
                    "pts_pm_diff, reb_pm_diff, ast_pm_diff, stl_pm_diff, blk_pm_diff, fg3m_pm_diff, tov_pm_diff, "
                    "dvs_multiplier, "
                    "pts_component, reb_component, ast_component, stl_component, blk_component, fg3m_component, tov_component "
                    "FROM dva_stats_live ORDER BY opp_team, archetype"
                )).fetchall()

                profiles = {}
                prof_result = conn.execute(text("SELECT * FROM archetype_profiles_live"))
                prof_cols = list(prof_result.keys())
                for r in prof_result.fetchall():
                    rd = dict(zip(prof_cols, r))
                    profiles[rd['archetype']] = {k: rd[k] for k in rd if k not in ('archetype', 'id', 'updated_at')}

                return rows, profiles
        except Exception:
            return None, None
    try:
        import sqlite3
        conn = sqlite3.connect("dfs_nba.db")
        cur = conn.cursor()
        tables = [r[0] for r in cur.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()]
        if 'dva_stats' not in tables:
            conn.close()
            return None, None

        rows = cur.execute(
            "SELECT opp_team, archetype, fp_pm, fp_pm_diff, sample_n, "
            "pts_pm_diff, reb_pm_diff, ast_pm_diff, stl_pm_diff, blk_pm_diff, fg3m_pm_diff, tov_pm_diff, "
            "dvs_multiplier, "
            "pts_component, reb_component, ast_component, stl_component, blk_component, fg3m_component, tov_component "
            "FROM dva_stats ORDER BY opp_team, archetype"
        ).fetchall()

        profiles = {}
        if 'archetype_profiles' in tables:
            prof_rows = cur.execute("SELECT * FROM archetype_profiles").fetchall()
            prof_cols = [d[0] for d in cur.description]
            for r in prof_rows:
                rd = dict(zip(prof_cols, r))
                profiles[rd['archetype']] = {k: rd[k] for k in rd if k != 'archetype'}

        conn.close()
        return rows, profiles
    except Exception:
        return None, None


def get_player_game_log(player_name, stat_col, n=20):
    """Resolve canonical aliases, keeping one sourced stat per player/game."""
    from utils.player_name_key import nba_player_name_key
    from utils.player_rows import collapse_player_alias_rows

    if stat_col not in {"pts", "reb", "ast", "stl", "blk", "fp", "min", "tov", "fg3m"}:
        return None, "Invalid game-log statistic."
    key = nba_player_name_key(player_name)
    if not key:
        return [], None
    try:
        limit = max(1, min(int(n), 200))
        postgres = use_postgres()
        table = "player_game_logs_live" if postgres else "player_game_logs"
        if postgres:
            existing_cols = {col["name"] for col in inspect(engine).get_columns(table)}
        else:
            with sqlite3.connect("dfs_nba.db") as conn:
                existing_cols = {row[1] for row in conn.execute(
                    "PRAGMA table_info(player_game_logs)").fetchall()}
        if stat_col not in existing_cols:
            return None, f"{stat_col.upper()} data not yet available."
        extra = [col for col in ("season_type", "scraped_at", "updated_at", "player_id")
                 if col in existing_cols]
        columns = ", ".join(["player_name", "game_date", "matchup", stat_col, *extra])
        if postgres:
            with engine.connect() as conn:
                names = conn.execute(text(f"SELECT DISTINCT player_name FROM {table}")).scalars().all()
                aliases = [name for name in names if nba_player_name_key(name) == key]
                if not aliases:
                    return [], None
                statement = text(
                    f"SELECT {columns} FROM {table} WHERE player_name IN :names"
                ).bindparams(bindparam("names", expanding=True))
                frame = pd.read_sql(statement, conn, params={"names": aliases})
        else:
            with sqlite3.connect("dfs_nba.db") as conn:
                names = [row[0] for row in conn.execute(
                    "SELECT DISTINCT player_name FROM player_game_logs")]
                aliases = [name for name in names if nba_player_name_key(name) == key]
                if not aliases:
                    return [], None
                placeholders = ", ".join("?" for _ in aliases)
                frame = pd.read_sql_query(
                    f"SELECT {columns} FROM {table} WHERE player_name IN ({placeholders})",
                    conn, params=aliases,
                )
        if "player_id" in frame and frame.player_id.dropna().nunique() > 1:
            return None, "Multiple player identities match this name; game logs need review."
        groups = ["game_date"] + (["season_type"] if "season_type" in frame else [])
        frame = collapse_player_alias_rows(
            frame, group_columns=groups,
            recency_column="scraped_at" if "scraped_at" in frame else "updated_at",
        )
        frame = frame[frame[stat_col].notna()].sort_values("game_date", ascending=False).head(limit)
        return list(frame[["game_date", "matchup", stat_col]].itertuples(index=False, name=None)), None
    except Exception as e:
        print(f"[GAME LOGS] Lookup failed: {type(e).__name__}")
        return None, "Game logs could not be loaded. Please try again."


def get_player_shot_zone_detail(player_name_key, league="nba"):
    tbl = "wnba_player_shot_zones" if league == "wnba" else "player_shot_zones"
    if use_postgres():
        try:
            df = _pg_query(f"SELECT * FROM {tbl}_live")
            if df is not None and not df.empty:
                return df
        except Exception:
            pass
    try:
        import sqlite3
        conn = sqlite3.connect("dfs_nba.db")
        tables = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()]
        if tbl not in tables:
            conn.close()
            return None
        df = pd.read_sql_query(f"SELECT * FROM {tbl}", conn)
        conn.close()
        return df if not df.empty else None
    except Exception:
        return None


def get_team_defense_shot_zone(team, league="nba"):
    tbl = "wnba_team_defense_shot_zones" if league == "wnba" else "team_defense_shot_zones"
    if use_postgres():
        try:
            with engine.connect() as conn:
                result = conn.execute(text(
                    "SELECT team, team_name, total_fga, ra_fga, ra_fgm, paint_fga, paint_fgm, "
                    "mid_fga, mid_fgm, corner3_fga, corner3_fgm, atb3_fga, atb3_fgm, "
                    "ra_freq, paint_freq, mid_freq, corner3_freq, atb3_freq, "
                    "ra_fg_pct, paint_fg_pct, mid_fg_pct, corner3_fg_pct, atb3_fg_pct "
                    f"FROM {tbl}_live WHERE team = :team"
                ), {"team": team.upper()})
                row = result.fetchone()

                all_rows = conn.execute(text(
                    "SELECT total_fga, ra_fga, ra_fgm, paint_fga, paint_fgm, mid_fga, mid_fgm, "
                    f"corner3_fga, corner3_fgm, atb3_fga, atb3_fgm FROM {tbl}_live"
                )).fetchall()
                if row is not None or all_rows:
                    return row, all_rows
        except Exception:
            pass
    try:
        import sqlite3
        conn = sqlite3.connect("dfs_nba.db")
        tables = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()]
        if tbl not in tables:
            conn.close()
            return None, []

        row = conn.execute(
            "SELECT team, team_name, total_fga, ra_fga, ra_fgm, paint_fga, paint_fgm, "
            "mid_fga, mid_fgm, corner3_fga, corner3_fgm, atb3_fga, atb3_fgm, "
            "ra_freq, paint_freq, mid_freq, corner3_freq, atb3_freq, "
            "ra_fg_pct, paint_fg_pct, mid_fg_pct, corner3_fg_pct, atb3_fg_pct "
            f"FROM {tbl} WHERE team = ?",
            (team.upper(),)
        ).fetchone()

        all_rows = conn.execute(
            "SELECT total_fga, ra_fga, ra_fgm, paint_fga, paint_fgm, mid_fga, mid_fgm, "
            f"corner3_fga, corner3_fgm, atb3_fga, atb3_fgm FROM {tbl}"
        ).fetchall()
        conn.close()
        return row, all_rows
    except Exception:
        return None, []


def get_team_defense_teams(league="nba"):
    tbl = "wnba_team_defense_shot_zones" if league == "wnba" else "team_defense_shot_zones"
    if use_postgres():
        try:
            with engine.connect() as conn:
                result = conn.execute(text(
                    f"SELECT DISTINCT team FROM {tbl}_live ORDER BY team"
                ))
                teams = [row[0] for row in result.fetchall()]
                if teams:
                    return teams
        except Exception:
            pass
    try:
        import sqlite3
        conn = sqlite3.connect("dfs_nba.db")
        tables = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()]
        if tbl not in tables:
            conn.close()
            return []
        teams = [r[0] for r in conn.execute(f"SELECT DISTINCT team FROM {tbl} ORDER BY team").fetchall()]
        conn.close()
        return teams
    except Exception:
        return []


def get_team_play_types():
    if use_postgres():
        try:
            with engine.connect() as conn:
                count = conn.execute(text("SELECT COUNT(*) FROM team_play_types_live")).scalar()
                if count == 0:
                    return None, None
                conn2 = engine.connect()
                conn2 = conn2.execution_options(stream_results=False)

                off_result = conn.execute(text(
                    "SELECT team, play_type, play_type_label, poss_pct, ppp, fg_pct, tov_poss_pct, "
                    "score_poss_pct, efg_pct, percentile "
                    "FROM team_play_types_live WHERE type_grouping='Offensive' ORDER BY team, poss_pct DESC"
                ))
                off_rows = off_result.fetchall()
                off_cols = list(off_result.keys())

                def_result = conn.execute(text(
                    "SELECT team, play_type, play_type_label, poss_pct, ppp, fg_pct, tov_poss_pct, "
                    "score_poss_pct, efg_pct, percentile "
                    "FROM team_play_types_live WHERE type_grouping='Defensive' ORDER BY team, poss_pct DESC"
                ))
                def_rows = def_result.fetchall()

                return off_rows, def_rows
        except Exception:
            return None, None
    try:
        import sqlite3
        conn = sqlite3.connect("dfs_nba.db")
        conn.row_factory = sqlite3.Row
        tables = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()]
        if "team_play_types" not in tables:
            conn.close()
            return None, None

        off_rows = conn.execute(
            "SELECT team, play_type, play_type_label, poss_pct, ppp, fg_pct, tov_poss_pct, "
            "score_poss_pct, efg_pct, percentile FROM team_play_types "
            "WHERE type_grouping='Offensive' ORDER BY team, poss_pct DESC"
        ).fetchall()

        def_rows = conn.execute(
            "SELECT team, play_type, play_type_label, poss_pct, ppp, fg_pct, tov_poss_pct, "
            "score_poss_pct, efg_pct, percentile FROM team_play_types "
            "WHERE type_grouping='Defensive' ORDER BY team, poss_pct DESC"
        ).fetchall()
        conn.close()
        return off_rows, def_rows
    except Exception:
        return None, None


def get_player_headshots(league="nba"):
    if (league or "nba").strip().lower() == "wnba":
        rows = _sqlite_query(
            "SELECT player_name, espn_id FROM wnba_player_stats "
            "WHERE espn_id IS NOT NULL AND TRIM(espn_id) != ''"
        )
        headshots = []
        for _, row in rows.iterrows():
            player_name = str(row.get("player_name") or "").strip()
            espn_id = str(row.get("espn_id") or "").strip()
            if player_name and espn_id.isdigit():
                headshots.append((
                    player_name,
                    f"https://a.espncdn.com/i/headshots/wnba/players/full/{espn_id}.png",
                ))
        return headshots

    if use_postgres():
        try:
            with engine.connect() as conn:
                result = conn.execute(text("SELECT player_name, headshot_url FROM player_headshots_live"))
                return result.fetchall()
        except Exception:
            return []
    try:
        import sqlite3
        conn = sqlite3.connect("dfs_nba.db")
        cursor = conn.cursor()
        cursor.execute("SELECT player_name, headshot_url FROM player_headshots")
        rows = cursor.fetchall()
        conn.close()
        return rows
    except Exception:
        return []


def get_current_nba_roster_headshots():
    """Return fresh ESPN cutouts for the official current NBA roster."""
    rows = pd.DataFrame()
    if use_postgres():
        rows = _pg_query(
            "SELECT player_name, espn_id, scraped_at FROM nba_player_teams_live"
        )
    if rows.empty:
        rows = _read_local_frame(
            "SELECT player_name, espn_id, scraped_at FROM nba_player_teams"
        )
    if rows.empty or not {"player_name", "espn_id", "scraped_at"}.issubset(rows.columns):
        return []

    scraped = pd.to_datetime(rows["scraped_at"], utc=True, errors="coerce")
    cutoff = pd.Timestamp.now(tz="UTC") - pd.Timedelta(days=7)
    rows = rows.loc[scraped >= cutoff].dropna(subset=["player_name", "espn_id"])

    headshots = []
    for _, row in rows.drop_duplicates(subset=["player_name"]).iterrows():
        player_name = str(row["player_name"]).strip()
        espn_id = str(row["espn_id"]).strip()
        if player_name and espn_id.isdigit():
            headshots.append((
                player_name,
                f"https://a.espncdn.com/i/headshots/nba/players/full/{espn_id}.png",
            ))
    return headshots


def write_manual_injury(player_name, normalized_name, status="OUT", reason="Manual override"):
    if use_postgres():
        try:
            from sqlalchemy.orm import Session
            from backend.database import SessionLocal
            from backend import models
            session = SessionLocal()
            existing = session.query(models.InjuryAlertLive).filter(
                models.InjuryAlertLive.player_name == normalized_name
            ).first()
            if existing:
                existing.status = status
                existing.reason = reason
            else:
                new_injury = models.InjuryAlertLive(
                    player_name=normalized_name,
                    status=status,
                    reason=reason,
                    alert_title=f"Manual: {normalized_name} - {status}"
                )
                session.add(new_injury)
            session.commit()
            session.close()
            return True
        except Exception:
            return False

    try:
        import sqlite3
        from utils.timezone import get_eastern_now
        conn = sqlite3.connect("dfs_nba.db")
        conn.execute("""
            CREATE TABLE IF NOT EXISTS manual_injuries (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                player_name TEXT UNIQUE,
                status TEXT DEFAULT 'OUT',
                reason TEXT,
                added_at TEXT
            )
        """)
        conn.execute(
            "INSERT OR REPLACE INTO manual_injuries (player_name, status, reason, added_at) VALUES (?, ?, ?, ?)",
            (normalized_name, status, reason, get_eastern_now().isoformat())
        )
        conn.commit()
        conn.close()
        return True
    except Exception:
        return False
