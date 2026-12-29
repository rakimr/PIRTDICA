import sqlite3

import pandas as pd
import pytest

import generate_article as article
from analysis.player_value import _evaluate_prop_confidence


def brown_logs():
    rows = [
        (f"2026-04-{i}", n, "PLAYOFF", 35)
        for i, n in enumerate([25, 20, 22, 18, 33], 23)
    ]
    rows += [("2026-10-19", 99, "PRESEASON", 30), ("2026-10-20", 19, "PRESEASON", 35)]
    rows += [
        (f"2026-11-{i:02}", n, "REGULAR", 30)
        for i, n in enumerate(
            [21, 27, 16, 20, 16, 25, 30, 20, 29, 13, 18, 31, 31, 20, 6], 1
        )
    ]
    rows += [
        (f"2026-12-{i}", n, "REGULAR", 30)
        for i, n in zip([17, 21, 23, 25, 27], [6, 25, 20, 12, 12])
    ]
    rows += [
        ("2026-12-28", 0, "REGULAR", 0),
        ("2026-12-29", 80, "REGULAR", 31),
        ("2026-12-30", 90, "REGULAR", 29),
    ]
    frame = pd.DataFrame(rows, columns=["game_date", "pts", "season_type", "min"])
    return frame.assign(player_name="Jaylen Brown", matchup="PHI @ NYK").sample(
        frac=1, random_state=10
    )


def test_brown_uses_only_prior_current_regular_appearances():
    result = _evaluate_prop_confidence(
        "Jaylen Brown",
        "pts",
        20.5,
        19.9,
        brown_logs(),
        dva_diff=2.43,
        dvp_diff=2.19,
        slate_date="2026-12-29",
    )
    assert (result["last5_avg"], result["hit_rate"], result["cv"]) == (15, 38.1, 0.37)
    assert result["confidence"] == "LOW" and result["playoff_n"] == 0
    assert set(result["gate_failures"]) == {
        "last5_vs_line",
        "hit_rate",
        "cv",
        "trend_down",
    }


@pytest.mark.parametrize("count", [1, 2, 3, 4])
def test_postseason_does_not_replace_five_most_recent_appearances(count):
    games = brown_logs()
    for i in range(count):
        games.loc[len(games)] = [
            f"2027-04-{15 + i}",
            10,
            "PLAYOFF",
            30,
            "Jaylen Brown",
            "PHI @ NYK",
        ]
    result = _evaluate_prop_confidence(
        "Jaylen Brown", "pts", 20.5, 19.9, games, slate_date="2027-04-21"
    )
    assert result["playoff_weight_applied"] == (count >= 3)
    assert result["last5_avg"] == sum(([10] * count + [90, 80, 12, 12, 20])[:5]) / 5


def test_box_score_fact_check_replaces_false_claim_and_refuses_short_sample(
    tmp_path, monkeypatch
):
    monkeypatch.chdir(tmp_path)
    with sqlite3.connect("dfs_nba.db") as db:
        brown_logs().to_sql("player_game_logs", db, index=False)
    text = article._verified_analysis(
        "Good matchup. His last-5 is 23.6, clearing the line by 3.1.",
        "Jaylen Brown",
        "PTS",
        "2026-12-29",
    )
    assert "23.6" not in text and "3.1" not in text
    assert (
        "Good matchup." in text and "12, 12, 20, 25, 6" in text and "15.0 PTS" in text
    )
    with pytest.raises(ValueError):
        article._verified_analysis(
            "His last five average is 23.6.", "Jaylen Brown", "PTS", "2026-10-23"
        )


def test_stale_high_export_cannot_publish(tmp_path, monkeypatch):
    from datetime import date

    monkeypatch.chdir(tmp_path)
    with sqlite3.connect("dfs_nba.db") as db:
        brown_logs().to_sql("player_game_logs", db, index=False)
    pd.DataFrame(
        [
            dict(
                player="Jaylen Brown",
                game_date="2026-12-29",
                stat="PTS",
                book_line=20.5,
                confidence="HIGH",
                last5_avg=23.6,
            )
        ]
    ).to_csv("prop_recommendations.csv", index=False)
    pd.DataFrame([dict(team="PHI", opponent="SAC")]).to_csv(
        "dfs_players.csv", index=False
    )
    monkeypatch.setattr(article, "_get_slate_game_count", lambda **kwargs: 1)
    monkeypatch.setattr(
        article, "save_to_db", lambda *a, **kw: pytest.fail("stale article")
    )
    monkeypatch.setattr(
        article, "build_claude_analyst", lambda *a, **kw: pytest.fail("stale briefing")
    )
    assert article.generate_article(date(2026, 12, 29)) is False
