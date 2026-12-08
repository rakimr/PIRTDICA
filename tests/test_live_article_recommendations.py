import asyncio
from datetime import date, datetime
from pathlib import Path
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pandas as pd
import pytest
from jinja2 import Environment, FileSystemLoader

from backend import main, stripe_billing, data_access
from utils.recommendation_refresh import refresh_recommendations


TODAY = date(2026, 11, 4)


def research_frame():
    return pd.DataFrame([dict(
        game_date=TODAY.isoformat(), player="Research Player", team="PHX",
        opponent="POR", stat="PTS", player_avg=15., book_line=10.5,
        projected_value=16.5, vs_book_edge=57.1, recommendation="OVER",
        confidence="LOW", hit_rate=70., cv=.25, composite_score=80.,
    )])


@pytest.fixture
def route(monkeypatch):
    article = SimpleNamespace(
        slate_date=TODAY, picks_json="[]", analysis_json="[]",
        updated_at=datetime(2026, 11, 4, 19), official_picks_json=None,
        official_locked_at=None, header_image_path=None, game_count=14,
        best_available=False,
    )
    state = {"article": article, "access": True, "frame": research_frame()}

    class Query:
        def filter(self, *_args):
            return self

        def order_by(self, *_args):
            return self

        def first(self):
            return state["article"]

    monkeypatch.setattr(main, "get_current_user", lambda *_: object())
    monkeypatch.setattr(main, "get_league", lambda *_: "nba")
    monkeypatch.setattr(main, "get_eastern_today", lambda: TODAY)
    monkeypatch.setattr(main, "get_eastern_now", lambda: datetime(
        2026, 11, 4, 18, 40, tzinfo=ZoneInfo("America/New_York")))
    monkeypatch.setattr(main, "get_game_lock_status", lambda: (None, False, None))
    monkeypatch.setattr(stripe_billing, "has_picks_access", lambda *_: state["access"])
    monkeypatch.setattr(main, "_resolve_header_image", lambda *_args, **_kw: None)
    monkeypatch.setattr(main.templates, "TemplateResponse", lambda _name, context: context)

    def load(slate, *_args):
        assert slate == TODAY
        return state["frame"].copy()

    monkeypatch.setattr(data_access, "get_article_prop_recommendations", load)
    db = SimpleNamespace(query=lambda *_args: Query())
    return state, lambda: asyncio.run(main.articles_page(object(), db))


def render_article(context):
    root = Path(__file__).resolve().parents[1] / "templates"
    env = Environment(loader=FileSystemLoader(root))
    env.filters["player_name"] = lambda name, *_: name
    from backend.legal import template_context as _legal_ctx
    env.globals["legal"] = _legal_ctx()
    source = (root / "articles.html").read_text().replace('{% extends "base.html" %}', "")
    return env.from_string(source).render(**context)


def test_no_high_picks_shows_empty_state_and_research_table_during_pregame_window(route):
    _state, request = route
    context = request()
    assert "pre_lock" not in context
    assert context["picks"] == []
    assert len(context["prop_recs"]) == 1
    html = render_article(context)
    assert "Picks are brewing" not in html
    assert "No verified HIGH-confidence picks for this slate" in html
    assert "Research Player" in html
    assert 'class="props-table article-table prop-recs-table"' in html
    assert 'data-prop-sort="hr"' in html


def test_research_available_before_article_exists(route):
    state, request = route
    state["article"] = None
    context = request()
    assert len(context["prop_recs"]) == 1
    assert "Research Player" in render_article(context)


def test_no_article_and_no_recommendations_uses_no_high_state(route):
    state, request = route
    state["article"] = None
    state["frame"] = pd.DataFrame()
    html = render_article(request())
    assert "No verified HIGH-confidence picks for this slate" in html
    assert "Picks are brewing" not in html


def test_saved_high_picks_remain_visible_during_pregame_window(route):
    state, request = route
    state["article"].picks_json = (
        '[{"player":"Featured Player","stat":"PTS","pick":"OVER","confidence":"HIGH"}]'
    )
    context = request()
    assert context["picks"][0]["player"] == "Featured Player"
    assert len(context["prop_recs"]) == 1


def test_new_projection_reads_do_not_depend_on_article_regeneration(route):
    state, request = route
    assert request()["prop_recs"][0]["projected"] == 16.5
    state["frame"].loc[0, "projected_value"] = 18.5
    assert request()["prop_recs"][0]["projected"] == 18.5
    assert state["article"].picks_json == "[]"


def test_research_never_loaded_without_paid_access(route, monkeypatch):
    state, request = route
    state["access"] = False
    monkeypatch.setattr(main, "_load_article_recommendations",
                        lambda *_: pytest.fail("Private recommendations loaded"))
    assert request()["prop_recs"] == []


def test_empty_slate_has_no_stale_recommendation_rows(route):
    state, request = route
    state["frame"] = pd.DataFrame()
    html = render_article(request())
    assert "Research Player" not in html
    assert "No prior-day recommendations are shown" in html


def test_recommendation_source_rejects_other_dates(tmp_path, monkeypatch):
    frame = research_frame()
    frame["game_date"] = "2026-11-03"
    monkeypatch.setattr(data_access, "get_prop_recommendations", lambda: frame)
    result = data_access.get_article_prop_recommendations(
        TODAY, str(tmp_path / "missing.csv"))
    assert result.empty


def test_intraday_rebuild_updates_inputs_then_publishes_without_rewriting_articles(tmp_path):
    calls = []
    result = refresh_recommendations(
        lambda script, _desc: calls.append(script) or True,
        has_nba_games=True, refresh_injuries=True,
        pipeline_lock=str(tmp_path / "pipeline.lock"),
        refresh_lock=str(tmp_path / "refresh.lock"),
    )
    assert result is True
    assert calls[0] == "scrape_injury_alerts.py"
    assert calls.index("detect_rotation_changes.py") < calls.index("dfs_players.py")
    assert calls.index("dfs_players.py") < calls.index("analysis/player_value.py")
    assert calls[-1] == "sync_to_postgres.py"
    assert "generate_article.py" not in calls


def test_failed_projection_rebuild_is_not_published(tmp_path):
    calls = []

    def fail(script, _desc):
        calls.append(script)
        return script != "dfs_players.py"

    assert refresh_recommendations(
        fail, has_nba_games=True,
        pipeline_lock=str(tmp_path / "pipeline.lock"),
        refresh_lock=str(tmp_path / "refresh.lock"),
    ) is False
    assert "sync_to_postgres.py" not in calls
    assert "analysis/player_value.py" not in calls


def test_no_game_day_skips_nba_rebuild(tmp_path):
    calls = []
    assert refresh_recommendations(
        lambda script, _desc: calls.append(script) or True,
        has_nba_games=False,
        pipeline_lock=str(tmp_path / "pipeline.lock"),
        refresh_lock=str(tmp_path / "refresh.lock"),
    )
    assert calls == ["sync_to_postgres.py"]


def test_full_pipeline_owns_refresh_when_running(tmp_path):
    lock = tmp_path / "pipeline.lock"
    lock.write_text("running")
    assert refresh_recommendations(
        lambda *_: pytest.fail("Overlapping rebuild"),
        has_nba_games=True, pipeline_lock=str(lock),
        refresh_lock=str(tmp_path / "refresh.lock"),
    ) is False


def test_intraday_props_rebuild_and_publish_before_article_movement_check(monkeypatch):
    import scheduler_props
    import utils.recommendation_refresh as refresh

    calls = []
    monkeypatch.setattr(scheduler_props.os.path, "exists", lambda _path: False)
    monkeypatch.setattr(scheduler_props, "run_wnba_scrape", lambda: None)
    monkeypatch.setattr(scheduler_props, "has_games_today", lambda: True)
    monkeypatch.setattr(scheduler_props.subprocess, "run",
                        lambda *_args, **_kw: SimpleNamespace(returncode=0))

    def rebuild(_runner, **kwargs):
        assert kwargs == {"has_nba_games": True, "refresh_injuries": True}
        calls.append("rebuild_and_publish")
        return True

    monkeypatch.setattr(refresh, "refresh_recommendations", rebuild)
    monkeypatch.setattr(scheduler_props, "maybe_regen_article_for_movement",
                        lambda: calls.append("article"))
    scheduler_props.run_scrape()
    assert calls == ["rebuild_and_publish", "article"]
