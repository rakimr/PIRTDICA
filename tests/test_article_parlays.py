"""PIRTDICA PARLAYS remains a subscriber research scenario, not a quote."""
import csv
import sqlite3
from datetime import date, timedelta

from backend.parlays import _legacy_highs, build_cards


def _pick(player, stat, side="OVER", line=19.5, team="NY", opp="MIN", confidence="HIGH"):
    return dict(player=player, stat=stat, pick=side, line=line,
                team=team, opponent=opp, confidence=confidence)


def _history(n=50):
    rows = []
    for i in range(n):
        day = (date(2026, 5, 1) + timedelta(days=i)).isoformat()
        event = day + ":MIN:NY"
        rows.extend([
            dict(league="wnba", player="A", team="NY", opponent="MIN",
                 date=day, event=event, minutes=32,
                 stats=dict(PTS=20 if i % 2 else 19, REB=7 if i % 2 else 6)),
            dict(league="wnba", player="B", team="NY", opponent="MIN",
                 date=day, event=event, minutes=28,
                 stats=dict(PTS=20 if i % 2 else 19, REB=7 if i % 2 else 6)),
        ])
    return rows


def test_two_high_picks_move_both_lines_and_show_joint_sample():
    cards = build_cards([_pick("A", "PTS"), _pick("B", "REB", line=6.5)],
                        "wnba", "2026-09-24", _history())
    assert len(cards) == 1
    card = cards[0]
    assert [(leg["original_line"], leg["adjusted_line"]) for leg in card["legs"]] == [
        (19.5, 18.5), (6.5, 5.5)]
    assert card["sample_games"] == 50
    assert card["joint_pct"] >= card["original_single_pct"]
    assert "odds" not in card and "expected_roi" not in card


def test_under_moves_up_and_same_player_stats_are_supported():
    cards = build_cards([_pick("A", "PTS"), _pick("A", "REB", "UNDER", 6.5)],
                        "wnba", "2026-09-24", _history())
    assert len(cards) == 1
    assert cards[0]["group"] == "same player"
    assert cards[0]["legs"][1]["adjusted_line"] > 6.5


def test_no_cross_game_or_medium_confidence_or_short_history():
    picks = [_pick("A", "PTS"), _pick("B", "REB", line=6.5)]
    assert build_cards([picks[0], _pick("B", "REB", line=6.5, team="LA", opp="CHI")],
                       "wnba", "2026-09-24", _history()) == []
    assert build_cards([picks[0], _pick("B", "REB", line=6.5, confidence="MEDIUM")],
                       "wnba", "2026-09-24", _history()) == []
    assert build_cards(picks, "wnba", "2026-09-24", _history(12)) == []


def test_cutoff_never_uses_target_or_future_games():
    picks = [_pick("A", "PTS"), _pick("B", "REB", line=6.5)]
    cards = build_cards(picks, "wnba", "2026-09-24", _history())
    later = _history()
    for row in later:
        row["date"] = "2026-09-24"
        row["event"] = "2026-09-24:MIN:NY"
        row["stats"] = {"PTS": 0, "REB": 0}
    assert build_cards(picks, "wnba", "2026-09-24", _history() + later) == cards


def test_legacy_article_confidence_requires_same_slate_quote(tmp_path):
    db = tmp_path / "slate.sqlite"
    with sqlite3.connect(db) as conn:
        conn.execute("CREATE TABLE wnba_props (player_name TEXT, stat TEXT, line REAL, game_date TEXT)")
        conn.execute("INSERT INTO wnba_props VALUES ('A','PTS',19.5,'2026-09-24')")
    recs = tmp_path / "recs.csv"
    with recs.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["player", "stat", "recommendation",
                                               "book_line", "confidence", "team",
                                               "opponent", "game_date"])
        writer.writeheader()
        writer.writerow(dict(player="A", stat="PTS", recommendation="OVER",
                             book_line="19.5", confidence="HIGH", team="NY",
                             opponent="MIN", game_date="2026-09-24"))
    old = dict(player="A", stat="PTS", pick="OVER", line=19.5)
    assert len(_legacy_highs([old], "wnba", "2026-09-24", db, recs)) == 1
    assert _legacy_highs([old], "wnba", "2026-09-25", db, recs) == {}
    # NBA's recommendations CSV has no date; a coincidental quote cannot
    # retroactively grant an old article pick HIGH provenance.
    assert _legacy_highs([old], "nba", "2026-09-24", db, recs) == {}


def test_article_section_uses_existing_paywall():
    from pathlib import Path
    from types import SimpleNamespace
    from jinja2 import Environment, FileSystemLoader, select_autoescape

    root = Path(__file__).resolve().parents[1] / "templates"
    env = Environment(loader=FileSystemLoader(root), autoescape=select_autoescape(["html"]))
    env.filters["player_name"] = lambda name, *_args: str(name)
    from backend.legal import template_context as _legal_ctx
    env.globals["legal"] = _legal_ctx()
    from utils.paywall_media import paywall_media_version
    env.globals["paywall_media_version"] = paywall_media_version
    source = (root / "articles.html").read_text().replace('{% extends "base.html" %}', "")
    template = env.from_string(source)
    article = SimpleNamespace(best_available=False, slate_date=date(2026, 9, 24), game_count=1)
    card = dict(matchup="NY vs MIN", group="teammates", joint_pct=90.0,
                original_pair_pct=50.0, original_single_pct=70.0,
                lower_pct=80.0, upper_pct=95.0, sample_games=50,
                legs=[dict(player="A", stat="PTS", side="OVER",
                           original_line=19.5, adjusted_line=18.5)])
    context = dict(article=article, header_image=None, user=None, pre_lock=False,
                   picks=[], analysis=[], prop_recs=[], official_locked=False,
                   parlay_cards=[card], parlay_status="")
    html = template.render(**context, has_access=True)
    assert "PIRTDICA PARLAYS" not in html
    assert "OVER 18.5" not in html
    context["picks"] = [dict(rank=1, player="A", game="NY vs MIN", stat="PTS",
                             avg=17, line=19.5, projected=22, edge="+10%",
                             pick="OVER", confidence="HIGH")]
    html = template.render(**context, has_access=True)
    assert "PIRTDICA PARLAYS" in html
    assert "OVER 18.5" in html
    assert "90.0%" in html
    html = template.render(**context, has_access=False)
    assert "PIRTDICA PARLAYS" not in html
    assert "OVER 18.5" not in html


def test_wnba_article_does_not_promote_unverified_picks_to_high_in_page_heading():
    from pathlib import Path
    from types import SimpleNamespace
    from jinja2 import Environment, FileSystemLoader

    root = Path(__file__).resolve().parents[1] / "templates"
    env = Environment(loader=FileSystemLoader(root))
    env.filters["player_name"] = lambda name, *_args: str(name)
    from backend.legal import template_context as _legal_ctx
    env.globals["legal"] = _legal_ctx()
    source = (root / "articles.html").read_text().replace('{% extends "base.html" %}', "")
    template = env.from_string(source)
    context = dict(
        article=SimpleNamespace(best_available=False, slate_date=date(2026, 9, 24),
                                game_count=1, claude_selected=False),
        league="wnba", header_image="/static/images/old-high-header.png",
        user=None, has_access=True, pre_lock=False, official_locked=False,
        parlay_cards=[], parlay_status="", prop_recs=[],
        analysis=[dict(player="A", stat="PTS", call="OVER", archetype="Guard",
                       team="IND", opponent="MIN", analysis="A fallback analysis.")],
    )
    medium = dict(rank=1, player="A", game="IND vs MIN", stat="PTS", avg=20,
                  line=21.5, projected=23, edge="+5%", pick="OVER",
                  confidence="MEDIUM")
    html = template.render(**context, picks=[medium])
    assert "ARTICLE PICKS" in html
    assert "Today's Article Picks" in html
    assert "HIGH CONFIDENCE" not in html.upper()
    assert "old-high-header.png" not in html
    assert "data-driven fallback, not Claude" in html
    html = template.render(**context, picks=[dict(medium, confidence="HIGH")])
    assert "HIGH CONFIDENCE PROPS" in html
    assert "old-high-header.png" in html
    html = template.render(**context, picks=[dict(medium, confidence=None)])
    assert "HIGH CONFIDENCE PROPS" not in html


def test_article_route_does_not_compute_or_pass_parlays_without_access(monkeypatch):
    import asyncio
    import json
    from types import SimpleNamespace
    from backend import main, parlays, stripe_billing

    tomorrow = date(2026, 9, 25)
    article = SimpleNamespace(
        slate_date=tomorrow, picks_json=json.dumps([_pick("A", "PTS")]),
        official_picks_json=None, analysis_json="[]", updated_at=None,
        official_locked_at=None, header_image_path=None,
    )

    class Query:
        def filter(self, *_args):
            return self

        def first(self):
            return article

    class DB:
        def query(self, *_args):
            return Query()

    monkeypatch.setattr(main, "get_current_user", lambda *_: object())
    monkeypatch.setattr(main, "get_league", lambda *_: "nba")
    monkeypatch.setattr(main, "get_eastern_today", lambda: date(2026, 9, 24))
    monkeypatch.setattr(main.templates, "TemplateResponse", lambda _name, context: context)
    monkeypatch.setattr(main, "_resolve_header_image", lambda *_args, **_kwargs: None)
    calls = []
    monkeypatch.setattr(parlays, "for_article", lambda *_args: calls.append(1) or ["private scenario"])

    monkeypatch.setattr(stripe_billing, "has_picks_access", lambda *_: False)
    denied = asyncio.run(main.articles_page(object(), DB()))
    assert denied["picks"] == []
    assert denied["parlay_cards"] == []
    assert calls == []

    monkeypatch.setattr(stripe_billing, "has_picks_access", lambda *_: True)
    allowed = asyncio.run(main.articles_page(object(), DB()))
    assert allowed["parlay_cards"] == ["private scenario"]
    assert calls == [1]


def test_wnba_saved_article_pick_carries_source_confidence():
    import generate_wnba_article as article

    pick = dict(player="A", team="NY", opponent="MIN", stat="PTS",
                book_line=19.5, pick="OVER", edge="+12%", avg=17,
                projected=21, composite_score=80)
    original = dict(player="A", team="NY", opponent="MIN", stat="PTS",
                    book_line=19.5, model_side="OVER", confidence="HIGH")
    saved, _ = article._to_template_shapes({"picks": [pick], "analyses": []}, {}, [original])
    assert saved[0]["confidence"] == "HIGH"
    assert saved[0]["team"] == "NY"
    assert saved[0]["opponent"] == "MIN"
    original["model_side"] = "UNDER"
    saved, _ = article._to_template_shapes({"picks": [pick], "analyses": []}, {}, [original])
    assert saved == [], "An opposite-side pick cannot borrow model-HIGH confidence"


def test_wnba_article_route_hides_parlays_from_non_subscribers(monkeypatch):
    import json
    from types import SimpleNamespace
    from backend import main, parlays, stripe_billing

    article = SimpleNamespace(
        slate_date=date(2026, 9, 25),
        picks_json=json.dumps([_pick("A", "PTS")]),
        official_picks_json=None, analysis_json="[]",
        official_locked_at=None, header_image_path=None,
    )

    class DB:
        def query(self, *_args):
            return self

        def filter(self, *_args):
            return self

        def first(self):
            return article

    monkeypatch.setattr(main.data_access, "get_wnba_games", lambda: None)
    monkeypatch.setattr(main, "get_eastern_today", lambda: date(2026, 9, 24))
    monkeypatch.setattr(main.templates, "TemplateResponse", lambda _name, context: context)
    monkeypatch.setattr(main, "_resolve_header_image", lambda *_args, **_kwargs: None)
    calls = []
    monkeypatch.setattr(parlays, "for_article", lambda *_args: calls.append(1) or ["private scenario"])
    monkeypatch.setattr(stripe_billing, "has_picks_access", lambda *_: False)
    denied = main._render_wnba_articles(object(), object(), DB())
    assert denied["parlay_cards"] == []
    assert calls == []
    monkeypatch.setattr(stripe_billing, "has_picks_access", lambda *_: True)
    allowed = main._render_wnba_articles(object(), object(), DB())
    assert allowed["parlay_cards"] == ["private scenario"]
    assert calls == [1]