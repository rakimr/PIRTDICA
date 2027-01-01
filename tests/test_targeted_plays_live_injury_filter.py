import pandas as pd

from backend import data_access


def _targeted_rows():
    return pd.DataFrame([
        {
            "player_name": "Stephon Castle",
            "team": "SA",
            "opponent": "BOS",
            "stat": "Points",
        },
        {
            "player_name": "Active Player",
            "team": "SA",
            "opponent": "BOS",
            "stat": "Rebounds",
        },
        {
            "player_name": "Questionable Player",
            "team": "SA",
            "opponent": "BOS",
            "stat": "Assists",
        },
    ])


def test_targeted_plays_remove_players_currently_marked_out(monkeypatch):
    monkeypatch.setattr(data_access, "use_postgres", lambda: True)
    monkeypatch.setattr(data_access, "_pg_query", lambda *_args: _targeted_rows())
    monkeypatch.setattr(
        data_access,
        "get_injury_alerts",
        lambda strict=False: pd.DataFrame([
            {"player_name": "Stephon Castle", "status": "OUT"},
            {"player_name": "Questionable Player", "status": "QUESTIONABLE"},
        ]),
    )
    monkeypatch.setattr(
        data_access,
        "apply_current_player_teams",
        lambda frame, clear_unmatched=False: frame,
    )

    plays = data_access.get_targeted_plays()

    assert plays.player_name.tolist() == ["Active Player", "Questionable Player"]


def test_targeted_plays_fail_closed_when_current_injuries_cannot_be_checked(monkeypatch):
    monkeypatch.setattr(data_access, "use_postgres", lambda: True)
    monkeypatch.setattr(data_access, "_pg_query", lambda *_args: _targeted_rows())

    def unavailable(*, strict=False):
        raise RuntimeError("injury feed unavailable")

    monkeypatch.setattr(data_access, "get_injury_alerts", unavailable)
    monkeypatch.setattr(
        data_access,
        "apply_current_player_teams",
        lambda frame, clear_unmatched=False: frame,
    )

    plays = data_access.get_targeted_plays()

    assert plays.empty
