from datetime import date
from unittest.mock import patch

import pandas as pd
import pytest

from backend import data_access
import scrape_standings as standings
from analysis.player_value import _save_prop_recommendations


def test_standings_json_handles_clippers_and_complete_league():
    entries = []
    for name in standings.BBREF_TEAM_NAMES:
        entries.append({
            "team": {"displayName": "LA Clippers" if name == "Los Angeles Clippers" else name},
            "stats": [{"name": "wins", "value": 2}, {"name": "losses", "value": 1},
                      {"name": "gamesBehind", "value": 0.5}],
        })
    with patch("utils.espn_fetch.espn_get_json", return_value={"children": [
        {"standings": {"entries": entries}}
    ]}), patch.object(standings.requests, "get", side_effect=AssertionError("No HTML needed")):
        result = standings.scrape_standings()
    assert len(result) == 30
    assert "Clippers" in set(result.team_name)
    assert set(result.wins) == {2}


def test_failed_standings_never_return_historical_constants():
    with patch("utils.espn_fetch.espn_get_json", return_value=None), \
         patch.object(standings.requests, "get", side_effect=RuntimeError("offline")):
        with pytest.raises(RuntimeError, match="preserving"):
            standings.scrape_standings()


def test_dated_database_props_do_not_need_local_export(tmp_path):
    frame = pd.DataFrame([{"player": "A", "game_date": "2026-10-23"}])
    with patch.object(data_access, "get_prop_recommendations", return_value=frame):
        result = data_access.get_article_prop_recommendations(date(2026, 10, 23), tmp_path / "missing.csv")
    assert list(result.player) == ["A"]


def test_wrong_slate_database_props_use_matching_local_export(tmp_path):
    path = tmp_path / "props.csv"
    pd.DataFrame([{"player": "B", "game_date": "2026-10-24"}]).to_csv(path, index=False)
    with patch.object(data_access, "get_prop_recommendations",
                      return_value=pd.DataFrame([{"player": "A", "game_date": "2026-10-23"}])):
        assert list(data_access.get_article_prop_recommendations(date(2026, 10, 24), path).player) == ["B"]
        assert data_access.get_article_prop_recommendations(date(2026, 10, 22), path).empty


def test_atomic_props_export_preserves_dated_empty_schema(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    _save_prop_recommendations(pd.DataFrame([{"player": "A", "game_date": "2026-10-24"}]))
    _save_prop_recommendations(pd.DataFrame(columns=["player", "game_date", "stat"]))
    result = pd.read_csv("prop_recommendations.csv")
    assert result.empty
    assert "game_date" in result.columns
    assert len(list(tmp_path.iterdir())) == 1


def test_subscriber_recommendations_render_without_high_picks():
    from pathlib import Path
    from types import SimpleNamespace
    from jinja2 import Environment, FileSystemLoader
    templates = Path(__file__).resolve().parents[1] / "templates"
    source = (templates / "articles.html").read_text()
    env = Environment(loader=FileSystemLoader(templates))
    env.filters["player_name"] = lambda value, *args: value
    from backend.legal import template_context as _legal_ctx
    env.globals["legal"] = _legal_ctx()
    from utils.paywall_media import paywall_media_version
    env.globals["paywall_media_version"] = paywall_media_version
    template = env.from_string(source.replace('{% extends "base.html" %}', ''))
    context = dict(
        article=SimpleNamespace(best_available=False, slate_date=date(2026, 10, 24),
                                game_count=1, claude_selected=False),
        league="nba", user=None, has_access=True, picks=[], analysis=[], pre_lock=False,
        header_image=None, parlay_cards=[], parlay_status="", official_locked=False,
        prop_recs=[dict(player="Example Player", team="A", opponent="B", stat="PTS",
                       avg=15, line=14.5, projected=16, edge="+10%", pick="OVER",
                       confidence="MEDIUM", hit_rate="60%", cv="0.3", composite=70)],
    )
    html = template.render(**context)
    assert "Example Player" in html
    assert "14.5" in html
    original_recs = context["prop_recs"]
    context["prop_recs"] = []
    assert "No recommendations are available for today's slate" in template.render(**context)
    context["has_access"] = False
    context["prop_recs"] = original_recs
    assert "Example Player" not in template.render(**context)
