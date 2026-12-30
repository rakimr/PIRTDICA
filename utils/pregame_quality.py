"""Read-only pregame source audit; acquisition timestamps, never mirror timestamps."""
import json
import sqlite3
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

ET = ZoneInfo("America/New_York")


def instant(value):
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except (ValueError, TypeError):
        return None


def eastern_date(value):
    dt = instant(value)
    return dt.astimezone(ET).date().isoformat() if dt else None


def audit(db_path="dfs_nba.db", now=None):
    now = now or datetime.now(timezone.utc)
    today = now.astimezone(ET).date().isoformat()
    result = {"slate_date": today, "checked_at": now.isoformat(),
              "errors": [], "warnings": [], "sources": {}, "games": []}
    with sqlite3.connect(f"file:{db_path}?mode=ro", uri=True) as conn:
        conn.row_factory = sqlite3.Row
        def rows(table):
            try:
                return [dict(r) for r in conn.execute(f"SELECT * FROM {table}")]
            except sqlite3.Error:
                return []
        availability = {(r['home'],r['away']):r for r in rows('prop_availability')
                        if r['sport']=='nba' and r['day']==today}
        def market_state(home,away):
            entry=availability.get((home,away))
            if not entry:
                return 'offered'  # legacy snapshots must still pass age checks
            if entry['state']!='offered':
                return entry['state']
            return 'started' if instant(entry['tip']) <= now else 'offered'
        for table, age_limit, critical in [
            ("player_salaries", 120, True), ("game_odds", 45, True),
            ("player_props", 45, True), ("espn_injuries", 45, True),
            ("depth_charts", 1440, False), ("player_stats", 2880, True),
            ("team_play_types", 2880, False), ("player_shot_zones", 2880, False),
            ("team_defense_shot_zones", 2880, False),
        ]:
            data = rows(table)
            if table == "player_props":
                data = [r for r in data if r.get("game_date") == today
                        and market_state(r.get('home_team'),r.get('away_team'))=='offered']
            times = [instant(r.get("stats_fetched_at") if table == "player_stats"
                             else r.get("scraped_at")) for r in data]
            times = [t for t in times if t]
            newest = max(times) if times else None
            age = (now - newest).total_seconds() / 60 if newest else None
            fresh = age is not None and -5 <= age <= age_limit
            result["sources"][table] = {
                "rows": len(data), "source_at": newest.isoformat() if newest else None,
                "age_minutes": round(age, 1) if age is not None else None,
                "status": "fresh" if fresh else "stale_or_missing",
            }
            if not fresh:
                result["errors" if critical else "warnings"].append(f"{table}: stale or missing")
        props = rows("player_props")
        for (home, away) in sorted({(r.get("home_team", ""), r.get("away_team", ""))
                                  for r in props if r.get("game_date") == today}):
            markets = [r for r in props if r.get("game_date") == today
                       and r.get("home_team") == home and r.get("away_team") == away]
            state=market_state(home,away)
            if state!='offered':
                result['games'].append({'home':home,'away':away,'markets':len(markets),'status':state})
                continue
            stale = any(not instant(r.get("scraped_at")) or
                        (now - instant(r["scraped_at"])).total_seconds() > 2700
                        for r in markets)
            result["games"].append({"home": home, "away": away, "markets": len(markets),
                                    "players": len({r["player_name"] for r in markets}),
                                    "status": "stale" if stale else "fresh"})
            if stale:
                result["errors"].append(f"{away} @ {home}: stale markets")
        if len(result["games"]) < result["sources"]["game_odds"]["rows"]:
            result["warnings"].append("Some scheduled games have no offered player markets")
    result["status"] = "blocked" if result["errors"] else "degraded" if result["warnings"] else "fresh"
    return result


def team_role_context(db_path="dfs_nba.db", now=None):
    """Injury evidence includes OUT players absent from the active DFS export."""
    from utils.player_name_key import nba_player_name_key
    now = now or datetime.now(timezone.utc)
    today = now.astimezone(ET).date().isoformat()
    context = {}
    with sqlite3.connect(f"file:{db_path}?mode=ro", uri=True) as conn:
        conn.row_factory = sqlite3.Row
        stats = {nba_player_name_key(r["player_name"]): dict(r)
                 for r in conn.execute("SELECT * FROM player_stats")}
        for r in conn.execute("SELECT * FROM injury_alerts"):
            r = dict(r)
            if eastern_date(r.get("scraped_at")) != today:
                continue
            s = stats.get(nba_player_name_key(r["player_name"]), {})
            team = s.get("team")
            if not team:
                continue
            context.setdefault(team, []).append({
                "player": r["player_name"], "status": r["status"],
                "reason": r.get("reason"), "source_at": r.get("scraped_at"),
                "baseline_minutes": s.get("mpg"), "baseline_usage": s.get("usg_pct"),
                "stats_basis": s.get("stats_basis", "unavailable"),
                "note": "Historical-only role is not newly vacated opportunity"
                        if s.get("stats_basis") == "prior_season" else "Baseline, not a guaranteed redistribution",
            })
    return context


if __name__ == "__main__":
    report = audit()
    print(json.dumps(report, indent=2))
    raise SystemExit(1 if report["errors"] else 0)
