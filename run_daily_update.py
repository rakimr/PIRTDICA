import subprocess
import sys
import os
import json
import urllib.request
from datetime import datetime

NBA_COM_SCRIPTS = {
    "scrape_nba_gamelogs.py",
    "refresh_nba_snapshot.py",
}

SCRIPTS = [
    ("scrape_nba_rosters.py", "Current NBA Player Teams (ESPN)"),
    ("scrape_player_salaries.py", "Player Salaries"),
    ("scrape_depth_charts.py", "Depth Charts"),
    ("scrape_game_odds.py", "Game Odds"),
    ("scrape_dvp.py", "DVP Stats"),
    ("scrape_per100_stats.py", "Per-100 Possession Stats"),
    ("scrape_referee_stats.py", "Referee Stats"),
    ("scrape_referee_assignments.py", "Referee Assignments"),
    ("scrape_injury_alerts.py", "Injury Alerts (RotoGrinders)"),
    ("scrape_espn_injuries.py", "Injury Alerts (ESPN Backup)"),
    ("manual_injuries.py sync", "Manual Injury Overrides"),
    ("scrape_nba_gamelogs.py", "NBA Game Logs (Volatility)"),
    ("scrape_standings.py", "Team Standings"),
    ("etl_referee_stats_agg.py", "Referee Stats Aggregation"),
    ("etl_game_foul_environment.py", "Game Foul Environment"),
    ("detect_rotation_changes.py", "Rotation Detection"),
    ("refresh_nba_snapshot.py", "Validated NBA player and team inputs"),
    ("scrape_measurements.py", "Player Physical Measurements"),
    ("build_player_archetypes.py", "Player Archetype Classification"),
    ("build_dva.py", "Defense vs Archetype (DVA)"),
    ("matchup_engine.py", "Matchup Interaction Layer"),
    ("dfs_players.py", "DFS Player Projections"),
    ("scrape_player_props.py", "Player Prop Odds (The Odds API)"),
    ("scrape_wnba_props.py --force", "WNBA Games & Props (The Odds API)"),
    ("scrape_wnba_standings.py", "WNBA Standings (ESPN)"),
    ("scrape_wnba_gamelogs.py", "WNBA Game Logs & Season Stats (ESPN)"),
    ("scrape_wnba_player_shot_zones.py", "WNBA Player Shot Zones (Basketball Reference)"),
    ("scrape_wnba_team_defense_zones.py", "WNBA Defensive Shot Zones (ESPN play-by-play)"),
    ("scrape_wnba_quarter_splits.py", "WNBA Quarter/Clutch Splits (ESPN play-by-play)"),
    ("build_wnba_projections.py", "WNBA Projections & Prop Recommendations"),
    ("build_wnba_slump_risk.py", "WNBA Slump Risk Engine (cool-off warning signals)"),
    ("scrape_wnba_referee_assignments.py", "WNBA Referee Assignments (official.nba.com)"),
    ("build_wnba_referee_stats.py", "WNBA Referee Foul Tendencies (ESPN)"),
    ("scrape_fta_ownership.py", "FTA Ownership Projections"),
    ("analysis/player_value.py", "Player Value Analysis"),
    ("estimate_ownership.py --iterations 500 --update-calibration", "Ownership Estimation (with FTA calibration)"),
    ("generate_house_lineup.py --force", "House Lineup Generation"),
    ("score_contest.py --update-factors", "Score Yesterday's Contest + Update ML Factors"),
    ("grade_picks.py", "Grade Yesterday's Article Picks"),
    ("generate_article.py", "Generate Daily Article"),
    ("generate_wnba_charts.py", "WNBA Chart Gallery (value/upside/DVP)"),
    ("generate_wnba_article.py", "Generate WNBA Daily Article"),
    ("grade_wnba_picks.py", "Grade Yesterday's WNBA Article Picks"),
    ("grade_prop_recommendations.py", "Grade All Saved Prop Recommendations"),
    ("sync_to_postgres.py", "Sync Pipeline Data to PostgreSQL"),
]

def run_script(script_name, description):
    print(f"\n{'='*50}")
    print(f"Running: {description}")
    print(f"{'='*50}", flush=True)
    
    parts = script_name.split()
    base_script = parts[0]
    cmd = [sys.executable, "-u"] + parts
    
    if base_script == "scrape_nba_gamelogs.py":
        timeout = 1800
    elif base_script in NBA_COM_SCRIPTS:
        timeout = 300
    else:
        timeout = 600
    
    try:
        result = subprocess.run(
            cmd,
            text=True,
            timeout=timeout,
            env={**os.environ, "PYTHONUNBUFFERED": "1"}
        )
    except subprocess.TimeoutExpired:
        print(f"TIMEOUT: {script_name} exceeded {timeout}s limit - skipping")
        return False
    
    if result.returncode != 0:
        print(f"ERROR in {script_name} (exit code {result.returncode})")
        return False
    
    return True

PIPELINE_LOCK_FILE = "/home/runner/workspace/.pipeline.lock"


def main():
    print("="*50)
    print("NBA DFS Daily Update")
    print("="*50)

    try:
        with open(PIPELINE_LOCK_FILE, "w") as lf:
            lf.write(f"daily {os.getpid()} {datetime.now().isoformat()}\n")
    except Exception as e:
        print(f"Warning: could not write pipeline lock: {e}")

    from utils.nba_api_helpers import reset_circuit, get_circuit_info
    reset_circuit()

    success_count = 0
    fail_count = 0

    try:
        failed_odds = set()
        for script, description in SCRIPTS:
            base = script.split()[0]
            if (failed_odds & {"scrape_game_odds.py", "scrape_player_props.py"} and base in {
                "detect_rotation_changes.py", "matchup_engine.py", "dfs_players.py", "analysis/player_value.py",
                "estimate_ownership.py", "generate_house_lineup.py", "generate_article.py",
            }) or ("scrape_wnba_props.py" in failed_odds and base in {
                "build_wnba_projections.py", "build_wnba_slump_risk.py", "generate_wnba_article.py", "generate_wnba_charts.py",
            }):
                print(f"Skipping {base}: incomplete odds, preserving previous results")
                continue
            if run_script(script, description):
                success_count += 1
            else:
                fail_count += 1
                if base in {"scrape_game_odds.py", "scrape_player_props.py", "scrape_wnba_props.py"}:
                    failed_odds.add(base)
                if script.split()[0] in {
                    "build_player_archetypes.py", "build_dva.py",
                    "matchup_engine.py", "dfs_players.py",
                }:
                    print(f"CRITICAL: {script} failed. Stopping before dependent "
                          "recommendations, articles, synchronization or publishing.")
                    raise SystemExit(1)

        circuit_info = get_circuit_info()
        if circuit_info and circuit_info.get('tripped'):
            print(f"\nCIRCUIT BREAKER: NBA.com was unreachable (tripped by: {circuit_info.get('tripped_by', 'unknown')})")
            print("The protected NBA player/team refresh runs independently of this circuit.")

        print("\n" + "="*50)
        print(f"Daily Update Complete: {success_count} succeeded, {fail_count} failed")
        print("="*50)

        push_to_github()
    finally:
        try:
            os.remove(PIPELINE_LOCK_FILE)
        except OSError:
            pass

def push_to_github():
    print(f"\n{'='*50}")
    print("Auto-Push to GitHub")
    print(f"{'='*50}")
    try:
        from datetime import datetime
        date_str = datetime.now().strftime("%b %d")
        result = subprocess.run(
            [sys.executable, "push_to_github.py", f"Daily pipeline data — {date_str}"],
            cwd="/home/runner/workspace",
            capture_output=True, text=True, timeout=120
        )
        output = result.stdout.strip()
        if output:
            for line in output.split('\n'):
                if line.strip() and not line.startswith('='):
                    print(f"  {line.strip()}")
        if result.returncode != 0 and result.stderr:
            safe_err = result.stderr.strip()[-200:]
            if "x-access-token" in safe_err or "Bearer" in safe_err:
                safe_err = "[error redacted — contains token]"
            print(f"  Push error: {safe_err}")
    except subprocess.TimeoutExpired:
        print("  Push timed out — will retry next run")
    except Exception as e:
        print(f"  Push error: {e}")

if __name__ == "__main__":
    from utils.odds_journal import window_env
    from utils.timezone import get_eastern_now
    if not os.getenv("ODDS_WINDOW"):
        os.environ.update(window_env("manual", get_eastern_now()))
    main()
