"""
Scrape NBA.com team opponent shot zone data for defensive shot charts.

Data source: leaguedashteamshotlocations (opponent shooting by zone per team)
Shows where opponents shoot against each team relative to league average.
Zones: Restricted Area, Paint (Non-RA), Mid-Range, Above Break 3, Corner 3
"""

import sqlite3
from utils.nba_season import nba_api_season
import pandas as pd
import numpy as np
import time
import sys
import os
from datetime import datetime

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from utils.nba_api_helpers import MAX_RETRIES, NBA_TIMEOUT_FIRST, NBA_TIMEOUT_RETRY, get_nba_headers, is_circuit_open, trip_circuit

DB_PATH = 'dfs_nba.db'
SEASON = nba_api_season()


TEAM_NAME_TO_ABBR = {
    'Atlanta Hawks': 'ATL', 'Boston Celtics': 'BOS', 'Brooklyn Nets': 'BKN',
    'Charlotte Hornets': 'CHA', 'Chicago Bulls': 'CHI', 'Cleveland Cavaliers': 'CLE',
    'Dallas Mavericks': 'DAL', 'Denver Nuggets': 'DEN', 'Detroit Pistons': 'DET',
    'Golden State Warriors': 'GSW', 'Houston Rockets': 'HOU', 'Indiana Pacers': 'IND',
    'LA Clippers': 'LAC', 'Los Angeles Lakers': 'LAL', 'Memphis Grizzlies': 'MEM',
    'Miami Heat': 'MIA', 'Milwaukee Bucks': 'MIL', 'Minnesota Timberwolves': 'MIN',
    'New Orleans Pelicans': 'NOP', 'New York Knicks': 'NYK', 'Oklahoma City Thunder': 'OKC',
    'Orlando Magic': 'ORL', 'Philadelphia 76ers': 'PHI', 'Phoenix Suns': 'PHX',
    'Portland Trail Blazers': 'POR', 'Sacramento Kings': 'SAC', 'San Antonio Spurs': 'SAS',
    'Toronto Raptors': 'TOR', 'Utah Jazz': 'UTA', 'Washington Wizards': 'WAS',
}


def scrape_team_defense_shot_zones():
    from nba_api.stats.endpoints import leaguedashteamshotlocations

    import random
    print("Fetching team opponent shot zone data from NBA.com...")

    if is_circuit_open():
        print("  CIRCUIT BREAKER: Skipping team defense zones — NBA.com marked unreachable this run")
        raw = None
    else:
        RETRY_DELAYS = [5, 15]
        warmup = random.uniform(2, 5)
        print(f"  Warming up {warmup:.1f}s...")
        time.sleep(warmup)

        raw = None
        for attempt in range(MAX_RETRIES):
            try:
                headers = get_nba_headers()
                timeout = NBA_TIMEOUT_FIRST if attempt == 0 else NBA_TIMEOUT_RETRY
                shot_locs = leaguedashteamshotlocations.LeagueDashTeamShotLocations(
                    season=SEASON,
                    season_type_all_star='Regular Season',
                    distance_range='By Zone',
                    per_mode_detailed='Totals',
                    measure_type_simple='Opponent',
                    timeout=timeout,
                    headers=headers
                )
                raw = shot_locs.get_data_frames()[0]
                break
            except Exception as e:
                base_delay = RETRY_DELAYS[attempt] if attempt < len(RETRY_DELAYS) else 15
                jitter = random.uniform(-3, 3)
                delay = max(3, base_delay + jitter)
                print(f"  Attempt {attempt+1}/{MAX_RETRIES} failed: {e}")
                if attempt < MAX_RETRIES - 1:
                    print(f"  Retrying in {delay:.0f}s...")
                    time.sleep(delay)
        
        if raw is None:
            trip_circuit("team_defense_zones")
    
    if raw is None:
        conn = sqlite3.connect(DB_PATH)
        try:
            cnt = conn.execute("SELECT COUNT(*) FROM team_defense_shot_zones").fetchone()[0]
        except:
            cnt = 0
        conn.close()
        if cnt > 0:
            print(f"WARNING: NBA.com unreachable - using cached data ({cnt} team records)")
        else:
            print("ERROR: NBA.com unreachable and no cached data available")
        return
    
    print(f"  Got data for {len(raw)} teams")

    return transform_team_defense(raw)


def transform_team_defense(raw):
    flat_cols = []
    for c in raw.columns:
        if isinstance(c, tuple):
            zone = str(c[0]).strip()
            stat = str(c[1]).strip()
            if zone:
                flat_cols.append(f"{zone}_{stat}")
            else:
                flat_cols.append(stat)
        else:
            flat_cols.append(str(c))
    raw.columns = flat_cols

    rows = []
    for _, r in raw.iterrows():
        team_name = r.get('TEAM_NAME', '')
        team_id = r.get('TEAM_ID', '')
        team_abbr = TEAM_NAME_TO_ABBR.get(team_name, '')

        if not team_abbr:
            print(f"  WARNING: Unknown team name '{team_name}', skipping")
            continue

        def _safe(val):
            if val is None or (isinstance(val, float) and np.isnan(val)):
                return 0
            return val

        ra_fga = _safe(r.get('Restricted Area_OPP_FGA', 0))
        ra_fgm = _safe(r.get('Restricted Area_OPP_FGM', 0))
        paint_fga = _safe(r.get('In The Paint (Non-RA)_OPP_FGA', 0))
        paint_fgm = _safe(r.get('In The Paint (Non-RA)_OPP_FGM', 0))
        mid_fga = _safe(r.get('Mid-Range_OPP_FGA', 0))
        mid_fgm = _safe(r.get('Mid-Range_OPP_FGM', 0))
        corner3_fga = _safe(r.get('Corner 3_OPP_FGA', 0))
        corner3_fgm = _safe(r.get('Corner 3_OPP_FGM', 0))
        atb3_fga = _safe(r.get('Above the Break 3_OPP_FGA', 0))
        atb3_fgm = _safe(r.get('Above the Break 3_OPP_FGM', 0))

        total_fga = ra_fga + paint_fga + mid_fga + corner3_fga + atb3_fga

        if total_fga == 0:
            continue

        rows.append({
            'team': team_abbr,
            'team_name': team_name,
            'team_id': int(team_id),
            'total_fga': int(total_fga),
            'ra_fga': int(ra_fga),
            'ra_fgm': int(ra_fgm),
            'paint_fga': int(paint_fga),
            'paint_fgm': int(paint_fgm),
            'mid_fga': int(mid_fga),
            'mid_fgm': int(mid_fgm),
            'corner3_fga': int(corner3_fga),
            'corner3_fgm': int(corner3_fgm),
            'atb3_fga': int(atb3_fga),
            'atb3_fgm': int(atb3_fgm),
            'ra_freq': round(ra_fga / total_fga * 100, 1),
            'paint_freq': round(paint_fga / total_fga * 100, 1),
            'mid_freq': round(mid_fga / total_fga * 100, 1),
            'corner3_freq': round(corner3_fga / total_fga * 100, 1),
            'atb3_freq': round(atb3_fga / total_fga * 100, 1),
            'ra_fg_pct': round(ra_fgm / ra_fga * 100, 1) if ra_fga > 0 else 0,
            'paint_fg_pct': round(paint_fgm / paint_fga * 100, 1) if paint_fga > 0 else 0,
            'mid_fg_pct': round(mid_fgm / mid_fga * 100, 1) if mid_fga > 0 else 0,
            'corner3_fg_pct': round(corner3_fgm / corner3_fga * 100, 1) if corner3_fga > 0 else 0,
            'atb3_fg_pct': round(atb3_fgm / atb3_fga * 100, 1) if atb3_fga > 0 else 0,
        })

    df = pd.DataFrame(rows)
    print(f"  Processed {len(df)} teams")
    return df


def save_to_db(df):
    conn = sqlite3.connect(DB_PATH)
    now = datetime.now().isoformat()
    df['scraped_at'] = now

    try:
        existing = pd.read_sql("SELECT * FROM team_defense_shot_zones", conn)
    except Exception:
        existing = pd.DataFrame()

    if existing.empty:
        df.to_sql('team_defense_shot_zones', conn, if_exists='replace', index=False)
        print(f"\nSaved {len(df)} teams to team_defense_shot_zones (fresh write)")
    else:
        new_teams = set(df['team'].unique())
        existing_teams = set(existing['team'].unique())

        updated = len(new_teams & existing_teams)
        new = len(new_teams - existing_teams)
        preserved_teams = existing_teams - new_teams
        preserved = len(preserved_teams)

        preserved_df = existing[existing['team'].isin(preserved_teams)]
        merged = pd.concat([df, preserved_df], ignore_index=True)
        merged.to_sql('team_defense_shot_zones', conn, if_exists='replace', index=False)

        print(f"\nUpsert to team_defense_shot_zones: {updated} updated, {new} new, {preserved} preserved")
        print(f"  Total teams in table: {len(merged)}")

    conn.close()


def main():
    print("=" * 60)
    print("NBA.COM TEAM DEFENSIVE SHOT ZONE SCRAPER")
    print(f"Season: {SEASON}")
    print("=" * 60)

    df = scrape_team_defense_shot_zones()
    if df is None:
        print("Done! (using cached data)")
        return
    save_to_db(df)

    print("\n" + "=" * 80)
    print("TEAM DEFENSIVE SHOT ZONE SUMMARY (Opponent FGA Distribution)")
    print("=" * 80)
    print(f"{'Team':<6} {'TotalFGA':>9} {'RA%':>6} {'Paint%':>7} {'Mid%':>6} {'Corner3%':>9} {'ATB3%':>6}")
    print('-' * 55)
    for _, r in df.sort_values('ra_freq').iterrows():
        print(f"{r['team']:<6} {r['total_fga']:>9} {r['ra_freq']:>5.1f}% {r['paint_freq']:>6.1f}% "
              f"{r['mid_freq']:>5.1f}% {r['corner3_freq']:>8.1f}% {r['atb3_freq']:>5.1f}%")

    print("\nDone!")


if __name__ == '__main__':
    # Standalone writes must pass the same all-feed gate as the daily job.
    from refresh_nba_snapshot import main as protected_refresh
    raise SystemExit(protected_refresh())
