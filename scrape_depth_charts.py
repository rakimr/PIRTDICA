import pandas as pd
import sqlite3
from datetime import datetime
from team_map import normalize_nba_team
from utils.espn_fetch import espn_get_json
from baseline_minutes import get_baseline_minutes

# ============================
# 1. CONNECT TO DATABASE
# ============================

conn = sqlite3.connect("dfs_nba.db")
cursor = conn.cursor()

# Ensure table exists but DO NOT drop it yet // we only clear rows after a
# successful fetch+parse so a transient ESPN failure
# leaves the previous depth chart in place as a fallback.
cursor.execute("""
CREATE TABLE IF NOT EXISTS depth_charts (
    team TEXT,
    position_slot TEXT,
    player_name TEXT,
    baseline_min REAL,
    injury_indicator TEXT,
    scraped_at TEXT
)
""")
conn.commit()

# ============================
# 2. FETCH ESPN DEPTH CHARTS
# ============================
# The www.espn.com depth chart page sits behind a bot challenge (HTTP 202),
# so read the per-team data feed that carries the same chart.

API = "https://site.api.espn.com/apis/site/v2/sports/basketball/nba/teams"
STATUS = {"out": "OUT", "doubtful": "DOUBTFUL",
          "questionable": "QUESTIONABLE", "day-to-day": "QUESTIONABLE"}


def parse_team(payload):
    team = normalize_nba_team(payload["team"]["abbreviation"])
    now = datetime.utcnow().isoformat()
    rows = []
    for chart in payload.get("depthchart", []):
        for position, group in chart.get("positions", {}).items():
            for depth, athlete in enumerate(group.get("athletes", []), start=1):
                slot = f"{position.upper()}{depth}"
                injuries = athlete.get("injuries") or [{}]
                rows.append({
                    "team": team,
                    "position_slot": slot,
                    "player_name": athlete["displayName"],
                    "baseline_min": get_baseline_minutes(slot),
                    "injury_indicator": STATUS.get(str(injuries[0].get("status", "")).lower()),
                    "scraped_at": now,
                })
    # A player can be listed under several positions (e.g. C1 and PF5). Keep the
    # highest spot so a backup listing never hides a starting role.
    best = {}
    for row in sorted(rows, key=lambda r: int(r["position_slot"].lstrip("PGSFC"))):
        best.setdefault(row["player_name"], row)
    return list(best.values())


print("Fetching ESPN depth charts...")
listing = espn_get_json(API)
team_ids = [t["team"]["id"] for t in listing["sports"][0]["leagues"][0]["teams"]] if listing else []

rows, teams = [], set()
for team_id in team_ids:
    payload = espn_get_json(f"{API}/{team_id}/depthcharts")
    team_rows = parse_team(payload) if payload else []
    if team_rows:
        rows.extend(team_rows)
        teams.add(team_rows[0]["team"])

# ============================
# 3. SAVE TO DATABASE
# ============================

if teams:
    # Replace only the teams we actually received; others keep their last chart.
    cursor.executemany("DELETE FROM depth_charts WHERE team = ?", [(t,) for t in teams])
    pd.DataFrame(rows).to_sql("depth_charts", conn, if_exists="append", index=False)
    conn.commit()
    print(f"Depth charts scraped successfully. {len(rows)} rows for {len(teams)} teams saved.")
conn.close()

if len(teams) < 30:
    print(f"Depth chart fetch incomplete: {len(teams)}/30 teams // older rows kept for the rest")
    raise SystemExit(1)
