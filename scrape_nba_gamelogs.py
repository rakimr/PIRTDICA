"""
Scrape all player game logs from NBA.com stats API.
Calculates minutes SD, fantasy point SD, and volatility metrics.
"""

from nba_api.stats.endpoints import leaguegamelog
import pandas as pd
import numpy as np
import sqlite3
import time
import sys
import os
from datetime import datetime, timedelta

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from utils.nba_api_helpers import nba_api_call_with_retry
from utils.nba_season import nba_api_season
from utils.timezone import get_eastern_now
from utils.player_name_key import nba_player_name_key
from utils.player_rows import collapse_player_alias_rows


def _collapse_player_game_rows(frame):
    """Keep one row per canonical player-game while coalescing missing fields."""
    return collapse_player_alias_rows(
        frame,
        key_column='_player_key',
        group_columns=('game_date', 'season_type'),
        normalizer=nba_player_name_key,
    )


def calc_fanduel_fp(row):
    """Calculate FanDuel fantasy points from box score stats."""
    pts = row.get('PTS', 0) or 0
    reb = row.get('REB', 0) or 0
    ast = row.get('AST', 0) or 0
    stl = row.get('STL', 0) or 0
    blk = row.get('BLK', 0) or 0
    tov = row.get('TOV', 0) or 0
    return pts + (reb * 1.2) + (ast * 1.5) + (stl * 3) + (blk * 3) - tov


def _last_saved_date(season_start):
    conn = sqlite3.connect('dfs_nba.db')
    try:
        return conn.execute(
            "SELECT MAX(substr(game_date, 1, 10)) FROM player_game_logs WHERE game_date >= ?",
            (season_start,)).fetchone()[0]
    except sqlite3.OperationalError:
        return None
    finally:
        conn.close()


def _already_current(last_saved):
    """True when last night is saved and was read after it finished (1 AM ET)."""
    if not last_saved or last_saved < (get_eastern_now() - timedelta(days=1)).strftime("%Y-%m-%d"):
        return False
    final_after = (datetime.strptime(last_saved, "%Y-%m-%d") + timedelta(days=1, hours=6)).isoformat()
    conn = sqlite3.connect('dfs_nba.db')
    try:
        first_read = conn.execute(
            "SELECT MIN(scraped_at) FROM player_game_logs WHERE substr(game_date, 1, 10) = ?",
            (last_saved,)).fetchone()[0]
    finally:
        conn.close()
    return bool(first_read) and first_read >= final_after


def scrape_gamelogs():
    season = nba_api_season()
    season_start = f"{season[:4]}-10-01"
    last_saved = _last_saved_date(season_start)
    if _already_current(last_saved):
        print(f"Game logs already saved through {last_saved}; nothing to request.")
        return None
    # NBA.com takes MM/DD/YYYY. The last saved date is re-read so late games
    # from that night are not lost; earlier dates are never requested again.
    date_from = datetime.strptime(last_saved, "%Y-%m-%d").strftime("%m/%d/%Y") if last_saved else ""
    print(f"Fetching NBA.com game logs for {season} from {last_saved or 'the season start'}...")

    df_reg = nba_api_call_with_retry(
        leaguegamelog.LeagueGameLog,
        "regular season game logs",
        season=season,
        player_or_team_abbreviation='P',
        season_type_all_star='Regular Season',
        date_from_nullable=date_from
    )
    if df_reg is not None and len(df_reg) == 0:
        print("  No new games since the last saved date.")
        return None
    if df_reg is not None and len(df_reg) > 0:
        df_reg = df_reg.copy()
        df_reg['season_type'] = 'REGULAR'
        print(f"  Regular Season: {len(df_reg)} entries")
    else:
        df_reg = None

    df_po = nba_api_call_with_retry(
        leaguegamelog.LeagueGameLog,
        "playoffs game logs",
        season=season,
        player_or_team_abbreviation='P',
        season_type_all_star='Playoffs',
        date_from_nullable=date_from
    ) if datetime.now().month in (4, 5, 6) else None
    if df_po is not None and len(df_po) > 0:
        df_po = df_po.copy()
        df_po['season_type'] = 'PLAYOFF'
        print(f"  Playoffs: {len(df_po)} entries")
    else:
        df_po = None

    df_pi = nba_api_call_with_retry(
        leaguegamelog.LeagueGameLog,
        "play-in game logs",
        season=season,
        player_or_team_abbreviation='P',
        season_type_all_star='PlayIn',
        date_from_nullable=date_from
    ) if datetime.now().month in (4, 5, 6) else None
    if df_pi is not None and len(df_pi) > 0:
        df_pi = df_pi.copy()
        df_pi['season_type'] = 'PLAYOFF'
        print(f"  Play-In: {len(df_pi)} entries (treated as PLAYOFF)")
    else:
        df_pi = None

    parts = [p for p in (df_reg, df_po, df_pi) if p is not None]
    if parts:
        df = pd.concat(parts, ignore_index=True)
    else:
        df = None

    if df is None or len(df) == 0:
        print("WARNING: NBA.com unreachable — trying Basketball Reference fallback...")
        try:
            from scrape_bref_gamelogs import scrape_gamelogs_bref
            result = scrape_gamelogs_bref()
            if result is not None:
                print("Basketball Reference fallback succeeded")
                return pd.DataFrame()
            else:
                print("Basketball Reference fallback returned no new data")
        except Exception as e:
            print(f"Basketball Reference fallback failed: {e}")

        conn = sqlite3.connect('dfs_nba.db')
        try:
            existing = pd.read_sql("SELECT COUNT(*) as cnt FROM player_volatility", conn)
            cnt = existing['cnt'].iloc[0]
        except:
            cnt = 0
        conn.close()
        if cnt > 0:
            print(f"Using cached data ({cnt} players in player_volatility)")
            return None
        else:
            print("ERROR: No data source available and no cached data")
            return None
    
    print(f"Got {len(df)} game log entries for {df['PLAYER_NAME'].nunique()} players")
    
    df = df[df['MIN'] > 0]
    print(f"After filtering DNPs: {len(df)} entries")
    
    df['FP'] = df.apply(calc_fanduel_fp, axis=1)

    conn = sqlite3.connect('dfs_nba.db')

    log_cols = ['PLAYER_NAME', 'GAME_DATE', 'MATCHUP', 'MIN', 'PTS', 'REB', 'AST', 'STL', 'BLK', 'TOV', 'FP']
    rename_map = {
        'PLAYER_NAME': 'player_name',
        'GAME_DATE': 'game_date',
        'MATCHUP': 'matchup',
        'MIN': 'min',
        'PTS': 'pts',
        'REB': 'reb',
        'AST': 'ast',
        'STL': 'stl',
        'BLK': 'blk',
        'TOV': 'tov',
        'FP': 'fp'
    }
    if 'FG3M' in df.columns:
        log_cols.append('FG3M')
        rename_map['FG3M'] = 'fg3m'
    if 'season_type' in df.columns:
        log_cols.append('season_type')
    game_logs = df[log_cols].copy()
    game_logs = game_logs.rename(columns=rename_map)
    if 'season_type' not in game_logs.columns:
        from utils.season_phase import classify_game_date
        game_logs['season_type'] = game_logs['game_date'].apply(classify_game_date)
    else:
        game_logs['season_type'] = game_logs['season_type'].fillna('REGULAR')
    game_logs['scraped_at'] = datetime.now().isoformat()
    game_logs = game_logs.sort_values(['player_name', 'game_date'], ascending=[True, False])

    try:
        existing_logs = pd.read_sql("SELECT * FROM player_game_logs", conn)
    except Exception:
        existing_logs = pd.DataFrame()

    if len(existing_logs) > 0:
        from utils.season_phase import classify_game_date

        for logs in (game_logs, existing_logs):
            logs['game_date'] = pd.to_datetime(
                logs['game_date'], errors='coerce'
            ).dt.strftime('%Y-%m-%d')
            if 'season_type' not in logs.columns:
                logs['season_type'] = logs['game_date'].apply(classify_game_date)
            else:
                missing_phase = logs['season_type'].isna() | (logs['season_type'] == '')
                logs.loc[missing_phase, 'season_type'] = logs.loc[
                    missing_phase, 'game_date'
                ].apply(classify_game_date)
            logs['season_type'] = logs['season_type'].fillna('REGULAR').astype(str)
            logs['_player_key'] = logs['player_name'].map(nba_player_name_key)

        event_key = ['_player_key', 'game_date', 'season_type']

        existing_before = len(existing_logs)
        existing_logs = _collapse_player_game_rows(existing_logs)
        duplicate_existing = existing_before - len(existing_logs)
        game_logs = _collapse_player_game_rows(game_logs)

        new_log_keys = set(map(tuple, game_logs[event_key].itertuples(index=False, name=None)))
        existing_log_keys = set(map(tuple, existing_logs[event_key].itertuples(index=False, name=None)))
        preserved_log_keys = existing_log_keys - new_log_keys
        existing_event_keys = pd.Series(
            list(map(tuple, existing_logs[event_key].itertuples(index=False, name=None))),
            index=existing_logs.index,
        )
        preserved_logs = existing_logs.loc[existing_event_keys.isin(preserved_log_keys)].copy()
        new_count = len(new_log_keys - existing_log_keys)
        updated_count = len(new_log_keys & existing_log_keys)
        preserved_count = len(preserved_log_keys)
        merged_logs = pd.concat([game_logs, preserved_logs], ignore_index=True)
        merged_logs = merged_logs.drop_duplicates(event_key, keep='first')
        print(
            f"[player_game_logs] Upsert: {updated_count} updated, {new_count} new, "
            f"{preserved_count} preserved; removed {duplicate_existing} duplicate legacy row(s)"
        )
    else:
        merged_logs = game_logs
        print(f"[player_game_logs] Fresh insert: {len(game_logs)} entries")

    if not merged_logs.empty:
        from utils.season_phase import classify_game_date

        merged_logs['game_date'] = pd.to_datetime(
            merged_logs['game_date'], errors='coerce'
        ).dt.strftime('%Y-%m-%d')
        if 'season_type' not in merged_logs.columns:
            merged_logs['season_type'] = merged_logs['game_date'].apply(classify_game_date)
        else:
            missing_phase = merged_logs['season_type'].isna() | (merged_logs['season_type'] == '')
            merged_logs.loc[missing_phase, 'season_type'] = merged_logs.loc[
                missing_phase, 'game_date'
            ].apply(classify_game_date)
        merged_logs['season_type'] = merged_logs['season_type'].fillna('REGULAR').astype(str)
        if '_player_key' not in merged_logs.columns:
            merged_logs['_player_key'] = merged_logs['player_name'].map(nba_player_name_key)
        event_key = ['_player_key', 'game_date', 'season_type']
        before_final_dedup = len(merged_logs)
        merged_logs = _collapse_player_game_rows(merged_logs)
        final_duplicates_removed = before_final_dedup - len(merged_logs)
        if final_duplicates_removed:
            print(
                f"[player_game_logs] Removed {final_duplicates_removed} duplicate "
                "normalized player-game row(s)"
            )

    if '_player_key' in merged_logs.columns:
        merged_logs = merged_logs.drop(columns=['_player_key'])
    if 'season_type' not in merged_logs.columns:
        from utils.season_phase import classify_game_date
        merged_logs['season_type'] = merged_logs['game_date'].apply(classify_game_date)
    else:
        from utils.season_phase import classify_game_date
        missing = merged_logs['season_type'].isna() | (merged_logs['season_type'] == '')
        if missing.any():
            merged_logs.loc[missing, 'season_type'] = merged_logs.loc[missing, 'game_date'].apply(classify_game_date)

    merged_logs.to_sql('player_game_logs', conn, if_exists='replace', index=False)

    season_logs = merged_logs[(merged_logs['game_date'] >= season_start) & (merged_logs['min'] > 0)]
    df = season_logs.rename(columns={'player_name': 'PLAYER_NAME', 'min': 'MIN', 'fp': 'FP'}).copy()
    df['FPPM'] = df['FP'] / df['MIN']
    stats = df.groupby('PLAYER_NAME').agg(
        games_played=('MIN', 'count'),
        avg_min=('MIN', 'mean'),
        min_sd=('MIN', 'std'),
        avg_fp=('FP', 'mean'),
        fp_sd=('FP', 'std'),
        avg_fppm=('FPPM', 'mean'),
        fppm_sd=('FPPM', 'std'),
        max_fp=('FP', 'max'),
        min_fp=('FP', 'min')
    ).reset_index()
    
    stats = stats.rename(columns={'PLAYER_NAME': 'player_name'})
    stats['min_sd'] = stats['min_sd'].fillna(10.0).round(2)
    stats['avg_min'] = stats['avg_min'].round(2)
    stats['fp_sd'] = stats['fp_sd'].fillna(15.0).round(2)
    stats['avg_fp'] = stats['avg_fp'].round(2)
    stats['avg_fppm'] = stats['avg_fppm'].round(3)
    stats['fppm_sd'] = stats['fppm_sd'].fillna(0.5).round(3)
    stats['max_fp'] = stats['max_fp'].round(1)
    stats['min_fp'] = stats['min_fp'].round(1)
    
    max_games = 50
    def calc_omega(row):
        gp = min(row['games_played'] / max_games, 1.0)
        sd = row['min_sd']
        sd_factor = max(0, min(1, 1 - (sd - 3) / 7))
        return round(max(0.10, min(0.90, (gp * 0.5) + (sd_factor * 0.5))), 3)
    
    stats['omega'] = stats.apply(calc_omega, axis=1)
    stats['scraped_at'] = datetime.now().isoformat()
    
    try:
        existing_vol = pd.read_sql("SELECT * FROM player_volatility", conn)
    except Exception:
        existing_vol = pd.DataFrame()

    if len(existing_vol) > 0:
        new_players_vol = set(stats['player_name']) - set(existing_vol['player_name'])
        updated_players_vol = set(stats['player_name']) & set(existing_vol['player_name'])
        preserved_players_vol = set(existing_vol['player_name']) - set(stats['player_name'])
        preserved_vol = existing_vol[existing_vol['player_name'].isin(preserved_players_vol)].copy()
        merged_vol = pd.concat([stats, preserved_vol], ignore_index=True)
        print(f"\n[player_volatility] Upsert: {len(updated_players_vol)} updated, {len(new_players_vol)} new, {len(preserved_players_vol)} preserved")
    else:
        merged_vol = stats
        print(f"\n[player_volatility] Fresh insert: {len(stats)} players")

    merged_vol.to_sql('player_volatility', conn, if_exists='replace', index=False)

    try:
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_pgl_player_phase_date "
            "ON player_game_logs(player_name, season_type, game_date DESC)"
        )
        conn.commit()
    except Exception as e:
        print(f"[player_game_logs] index recreate warning: {e}")
    print(f"Saved {len(merged_logs)} total game log entries to player_game_logs table.")

    conn.close()

    print(f"Saved volatility data for {len(merged_vol)} players.")
    print(f"New columns: avg_fp, fp_sd, avg_fppm, fppm_sd, max_fp, min_fp")
    return stats

if __name__ == "__main__":
    stats = scrape_gamelogs()
    if stats is not None:
        print("\n=== Most Stable (Low SD) ===")
        print(stats.nsmallest(5, 'min_sd')[['player_name', 'games_played', 'min_sd']].to_string(index=False))
        print("\n=== Most Volatile (High SD) ===")
        print(stats.nlargest(5, 'min_sd')[['player_name', 'games_played', 'min_sd']].to_string(index=False))
