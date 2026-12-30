import sqlite3
from datetime import datetime, timezone

import pandas as pd
import pytest

from utils.pregame_quality import audit, eastern_date, team_role_context
import scheduler_pregame as scheduler
import scheduler_props


NOW = datetime(2026, 11, 15, 0, 16, tzinfo=timezone.utc)


@pytest.fixture
def db(tmp_path):
    path = str(tmp_path / "sources.db")
    with sqlite3.connect(path) as conn:
        for table in ("player_salaries", "game_odds", "espn_injuries", "depth_charts",
                      "team_play_types", "player_shot_zones", "team_defense_shot_zones"):
            conn.execute(f"CREATE TABLE {table} (scraped_at TEXT)")
            conn.execute(f"INSERT INTO {table} VALUES (?)", (NOW.isoformat(),))
        conn.execute("CREATE TABLE player_stats (player_name TEXT, team TEXT, mpg REAL, usg_pct REAL, stats_basis TEXT, stats_fetched_at TEXT)")
        conn.executemany("INSERT INTO player_stats VALUES (?,?,?,?,?,?)", [
            ("Player A", "CLE", 30, 20, "current_season", NOW.isoformat()),
            ("Player B", "DAL", 25, 19, "prior_season", NOW.isoformat()),
        ])
        conn.execute("CREATE TABLE injury_alerts (player_name TEXT, status TEXT, reason TEXT, scraped_at TEXT)")
        conn.executemany("INSERT INTO injury_alerts VALUES (?,?,?,?)", [
            ("Player A", "OUT", "injury", NOW.isoformat()),
            ("Player B", "QUESTIONABLE", "illness", NOW.isoformat()),
        ])
        conn.execute("CREATE TABLE player_props (player_name TEXT, home_team TEXT, away_team TEXT, game_date TEXT, scraped_at TEXT)")
        conn.execute("INSERT INTO player_props VALUES (?,?,?,?,?)", ("Player C", "CLE", "DAL", "2026-11-14", NOW.isoformat()))
    return path


def test_utc_midnight_is_still_eastern_game_day():
    assert eastern_date("2026-11-15T00:10:00") == "2026-11-14"


def test_team_minutes_cannot_exceed_regulation_budget():
    from utils.rotation_budget import cap_team_minutes
    frame = pd.DataFrame({"team": ["CLE"] * 10 + ["DAL"] * 3,
                          "projected_min": [37.5] * 10 + [30, 20, None]})
    result = cap_team_minutes(frame)
    totals = result.groupby(frame["team"]).sum()
    assert totals["CLE"] == pytest.approx(240)
    assert totals["DAL"] == 50  # Do not fabricate minutes to fill missing players.
    assert result.max() <= 48


def test_prop_role_adjustment_respects_csv_minutes_budget():
    from analysis.player_value import _build_game_environment
    cache = {
        "odds": {}, "pace": {}, "league_avg_pace": 100, "depth_charts": {},
        "injuries_out": {"absent player"}, "archetypes": {},
        "player_stats": {
            "Absent Player": {"player_name": "Absent Player", "team": "CLE",
                              "mpg": 34, "usg_pct": 30, "stats_basis": "current_season"},
            "Active Player": {"player_name": "Active Player", "team": "CLE",
                              "mpg": 20, "usg_pct": 20, "stats_basis": "current_season"},
        },
    }
    result = _build_game_environment(
        {"player_name": "Active Player", "team": "CLE", "opponent": "DAL", "proj_min": 26},
        cache)
    assert result["projected_min"] <= 26
    assert result["vacated_minutes"] == 34
    assert result["out_player_details"][0]["name"] == "Absent Player"


def test_fresh_sources_and_game_coverage(db):
    result = audit(db, NOW)
    assert result["status"] == "fresh"
    assert result["games"][0]["players"] == 1


def test_stale_depth_is_explicit_degraded_not_fresh(db):
    with sqlite3.connect(db) as conn:
        conn.execute("UPDATE depth_charts SET scraped_at='2026-07-01T00:00:00'")
    result = audit(db, NOW)
    assert result["status"] == "degraded"
    assert result["warnings"] == ["depth_charts: stale or missing"]


def test_stale_market_blocks_even_with_new_other_game(db):
    with sqlite3.connect(db) as conn:
        conn.execute("UPDATE player_props SET scraped_at='2026-11-14T17:00:00'")
        conn.execute("INSERT INTO player_props VALUES (?,?,?,?,?)",
                     ("Player D", "NY", "BOS", "2026-11-14", NOW.isoformat()))
    assert audit(db, NOW)["status"] == "blocked"


def test_injury_context_covers_both_teams_without_dfs_rows(db):
    context = team_role_context(db, NOW)
    assert context["CLE"][0]["status"] == "OUT"
    assert context["DAL"][0]["status"] == "QUESTIONABLE"
    assert "not newly vacated" in context["DAL"][0]["note"]


def test_initial_and_final_waves_exclude_started_games(monkeypatch):
    now = NOW.astimezone(scheduler.ET)
    monkeypatch.setattr(scheduler, "get_et_now", lambda: now)
    tips = [now.replace(hour=19, minute=0), now.replace(hour=20, minute=0)]
    monkeypatch.setattr(scheduler, "get_all_game_times_today_et", lambda _: tips)
    waves = scheduler.compute_refresh_waves()
    assert len(waves) == 3
    assert [w[0].strftime("%H:%M") for w in waves] == ["18:30", "19:00", "19:30"]


def test_prop_scheduler_recognizes_utc_evening_salaries(tmp_path, monkeypatch):
    path = str(tmp_path / "slate.db")
    with sqlite3.connect(path) as conn:
        conn.execute("CREATE TABLE player_salaries (game_time TEXT, scraped_at TEXT)")
        conn.execute("INSERT INTO player_salaries VALUES ('8:00PM','2026-11-15T00:10:00')")
    monkeypatch.setattr(scheduler_props, "DB_PATH", path)
    monkeypatch.setattr(scheduler_props, "get_et_now", lambda: NOW.astimezone(scheduler.ET))
    assert scheduler_props.has_games_today()


def test_writer_receives_low_candidates_without_promoting_them(tmp_path, monkeypatch):
    import generate_article as article
    monkeypatch.chdir(tmp_path)
    # Supply the verified form required before the writer may see HIGH inputs.
    monkeypatch.setattr(article, "_get_recent_games", lambda *a, **kw: [{"val": 12}] * 5)
    day = NOW.astimezone(scheduler.ET).date()
    pd.DataFrame([
        {"game_date": str(day), "player": "A", "stat": "PTS", "book_line": 10.5, "confidence": "HIGH", "last5_avg": 12.0},
        {"game_date": str(day), "player": "B", "stat": "AST", "book_line": 2.5, "confidence": "LOW"},
    ]).to_csv("prop_recommendations.csv", index=False)
    pd.DataFrame([{"team": "CLE", "opponent": "DAL", "location": "home"}]).to_csv("dfs_players.csv", index=False)
    monkeypatch.setattr(article, "_get_slate_game_count", lambda **kw: 1)
    class Captured(Exception):
        pass
    def capture(props, *_args, **_kwargs):
        assert set(props["player"]) == {"A", "B"}
        assert list(props["confidence"]) == ["HIGH", "LOW"]
        raise Captured()
    monkeypatch.setattr(article, "build_claude_analyst", capture)
    with pytest.raises(Captured):
        article.generate_article(day)


def test_analyst_abstention_does_not_force_model_picks(tmp_path, monkeypatch):
    import generate_article as article
    monkeypatch.chdir(tmp_path)
    # Supply the verified form required before the writer may see HIGH inputs.
    monkeypatch.setattr(article, "_get_recent_games", lambda *a, **kw: [{"val": 12}] * 5)
    day = NOW.astimezone(scheduler.ET).date()
    pd.DataFrame([{"game_date": str(day), "player": "A", "stat": "PTS",
                   "book_line": 10.5, "confidence": "HIGH", "last5_avg": 12.0}]).to_csv("prop_recommendations.csv", index=False)
    pd.DataFrame([{"team": "CLE", "opponent": "DAL", "location": "home"}]).to_csv("dfs_players.csv", index=False)
    monkeypatch.setattr(article, "_get_slate_game_count", lambda **kw: 1)
    monkeypatch.setattr(article, "build_claude_analyst", lambda *a, **kw: {"picks_data": [], "analysis_data": []})
    calls = []
    monkeypatch.setattr(article, "save_to_db", lambda *a, **kw: calls.append((a, kw)))
    assert article.generate_article(day)
    assert calls[0][0][2] == []
    assert calls[0][1]["clear_unlocked"] is True


@pytest.mark.parametrize("blocked,wnba_failure", [(False,False), (True,False), (False,True)])
def test_pipeline_audits_fresh_inputs_before_projection_and_publish(tmp_path, monkeypatch, blocked, wnba_failure):
    import run_pregame_refresh as runner
    from utils import pregame_quality
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(runner, "PIPELINE_LOCK_FILE", str(tmp_path / "pipeline.lock"))
    monkeypatch.setattr(runner, "RESEARCH_LOCK_FILE", str(tmp_path / "research.lock"))
    monkeypatch.setattr(runner, "QUALITY_PATH", str(tmp_path / "quality.json"))
    monkeypatch.setattr(scheduler, "get_all_game_times_today_et", lambda: [])
    with sqlite3.connect("dfs_nba.db") as conn:
        conn.execute("CREATE TABLE game_odds (team TEXT)")
        conn.execute("INSERT INTO game_odds VALUES ('CLE')")
    calls = []
    def step(script, description):
        calls.append(script)
        return not (wnba_failure and script.startswith("scrape_wnba_props.py"))
    def check():
        calls.append("AUDIT")
        return {"status": "blocked" if blocked else "fresh", "errors": ["stale"] if blocked else []}
    monkeypatch.setattr(runner, "run_script", step)
    monkeypatch.setattr(pregame_quality, "audit", check)
    assert runner.main() == (1 if blocked else 0)
    assert calls.index("scrape_player_props.py --force") < calls.index("AUDIT")
    assert calls.index("scrape_per100_stats.py") < calls.index("AUDIT")
    if blocked:
        assert "generate_article.py" not in calls
        assert "sync_to_postgres.py" not in calls
    else:
        assert calls.index("AUDIT") < calls.index("detect_rotation_changes.py") < calls.index("generate_article.py")
        assert calls.index("generate_article.py") < calls.index("sync_to_postgres.py")
    if wnba_failure:
        assert calls.index("scrape_wnba_props.py --force") < calls.index("sync_to_postgres.py")
        assert not set(calls).intersection({"build_wnba_projections.py", "build_wnba_slump_risk.py", "generate_wnba_article.py"})
    assert not (tmp_path / "pipeline.lock").exists()
