from datetime import date
import json
from pathlib import Path
import re
from types import SimpleNamespace

from jinja2 import Environment, FileSystemLoader, select_autoescape
import pytest

ROOT = Path(__file__).resolve().parents[1]


def render(template, **changes):
    env = Environment(loader=FileSystemLoader(ROOT / "templates"),
                      autoescape=select_autoescape(["html"]))
    env.filters["player_name"] = lambda name, *args: name
    from backend.legal import template_context as _legal_ctx
    env.globals["legal"] = _legal_ctx()
    from utils.paywall_media import paywall_media_version
    env.globals["paywall_media_version"] = paywall_media_version
    env.globals["trusted_base_url"] = lambda request: "https://pirtdica.com"
    context = dict(
        request=SimpleNamespace(url_for=lambda name, path: "/static/" + path),
        user=None, league="nba", has_access=False, header_image="/PRIVATE_HEADER.png",
        article=SimpleNamespace(slate_date=date(2026, 10, 23), game_count=3,
                                best_available=False, claude_selected=True),
        picks=[dict(player="PRIVATE_CURRENT_PICK", confidence="HIGH")],
        analysis=[dict(player="PRIVATE_REASONING")], prop_recs=[dict(player="PRIVATE_PROP")],
        pre_lock=False, official_locked=False, parlay_scenarios=[],
    )
    context.update(changes)
    return env.get_template(template).render(**context)


@pytest.mark.parametrize("league", ["nba", "wnba"])
@pytest.mark.parametrize("user", [None, SimpleNamespace(username="unpaid", is_admin=False)])
def test_guest_and_unpaid_articles_get_previews_not_current_content(league, user):
    html = render("articles.html", league=league, user=user)
    assert html.count("data-pirtdica-carousel") == 1
    assert html.count("data-carousel-slide") == 6
    assert "PRIVATE_" not in html
    assert "pricing" in html


def test_articles_preview_survives_missing_daily_article():
    html = render("articles.html", article=None)
    assert "data-pirtdica-carousel" in html
    assert "articles-high-confidence-nba.jpg" in html


def test_paid_article_keeps_existing_subscriber_view():
    html = render("articles.html", has_access=True, picks=[], analysis=[], prop_recs=[])
    assert "data-pirtdica-carousel" not in html
    assert "No recommendations are available for the displayed slate" in html


@pytest.mark.parametrize("league", ["nba", "wnba"])
def test_chart_paywall_covers_inventory_with_static_historical_assets(league):
    html = render("trends_paywall.html", league=league)
    assert html.count("data-carousel-slide") == 18
    assert html.count("<video ") == 2
    assert "Historical" in html and "replay" in html
    assert "minutes/regression only" in html
    for url in re.findall(r'(?:src|poster)="(/static/images/paywall_previews/[^"]+)"', html):
        assert (ROOT / url.split("?", 1)[0].lstrip("/")).is_file(), url
    assert "/api/" not in html
    assert "PRIVATE_" not in html


def test_capture_provenance_is_historical_and_has_no_raw_subscriber_data():
    path = ROOT / "static/images/paywall_previews/chart-capture-provenance.json"
    captures = json.loads(path.read_text())["captures"]
    features = {item["feature"] for item in captures}
    assert {"dva", "archetypes", "player-explorer", "top-value", "targeted-stats",
            "prop-recommendations", "player-trend", "offensive-scheme-interaction",
            "defensive-scheme-interaction", "wnba-defense-vs-stat", "wnba-slump-risk"} <= features
    for item in captures:
        assert date.fromisoformat(item["data_through"]) < date.today()
        assert (path.parent / item["file"]).is_file()
        assert set(item) <= {"file", "feature", "source", "data_through"}


@pytest.mark.parametrize("loaded", [True, False])
def test_capture_rejects_an_unloaded_historical_heatmap(loaded):
    from scripts.capture_paywall_previews import require_loaded_image
    image = SimpleNamespace(evaluate=lambda script: {
        "loaded": loaded, "src": "/static/images/wnba_dvp_heatmap.png"})
    if loaded:
        require_loaded_image(image)
    else:
        with pytest.raises(RuntimeError, match="Historical source image did not load"):
            require_loaded_image(image)
