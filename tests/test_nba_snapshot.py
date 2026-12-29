from datetime import timedelta
import sqlite3
from unittest.mock import MagicMock

import pytest

import refresh_nba_snapshot as refresh
from utils import nba_collection
from utils.nba_snapshot import baseline, captured, instant, restore_local, validate


def newer():
    snap = baseline()
    for rows in snap["tables"].values():
        for row in rows:
            for field in ("scraped_at", "source_fetched_at"):
                if field in row:
                    row[field] = (
                        instant(row[field]) + timedelta(seconds=60)
                    ).isoformat()
    return snap


def test_complete_newer_and_replay(tmp_path):
    saved, candidate = baseline(), newer()
    validate(candidate, saved)
    for stale in (saved, candidate):
        with pytest.raises(ValueError):
            validate(stale, candidate)
    path = tmp_path / "inputs.db"
    restore_local(path, candidate)
    restore_local(path, saved)
    with sqlite3.connect(path) as db:
        for table, rows in candidate["tables"].items():
            count, stamp = db.execute(
                f"SELECT count(*),min(scraped_at) FROM {table}"
            ).fetchone()
            assert count == len(rows)
            assert stamp == min(r["scraped_at"] for r in rows)


@pytest.mark.parametrize("table", list(baseline()["tables"]))
def test_one_missing_identity_rejects_entire_snapshot(table):
    candidate = newer()
    candidate["tables"][table].pop()
    with pytest.raises(ValueError):
        validate(candidate, baseline())


def test_incomplete_raw_feed_and_regression():
    saved = baseline()
    for mutate in (
        lambda x: x["players"]["catch"].pop(),
        lambda x: x.update(season="2025-26"),
        lambda x: x["tables"]["player_shot_zones"][0].update(total_fga=25),
        lambda x: x["tables"]["player_tracking_stats"][0].update(
            source_season="2025-26"
        ),
    ):
        candidate = newer()
        mutate(candidate)
        with pytest.raises(ValueError):
            validate(candidate, saved)


def test_timeout_retains_latest_without_publishing(tmp_path, monkeypatch):
    saved = newer()
    path = tmp_path / "attempt.db"
    monkeypatch.setattr(refresh, "load_latest", lambda conn: saved)

    def fail(*args):
        raise TimeoutError()

    monkeypatch.setattr(nba_collection, "collect", fail)
    monkeypatch.setattr(
        refresh, "publish", lambda *args: pytest.fail("published partial data")
    )
    assert refresh.run(MagicMock(), path) == 1
    with sqlite3.connect(path) as db:
        assert (
            db.execute("select min(scraped_at) from player_shot_zones").fetchone()[0]
            == captured(saved).isoformat()
        )


def test_offline_boot(tmp_path):
    path = tmp_path / "offline.db"
    assert refresh.run(None, path, True) == 1
    with sqlite3.connect(path) as db:
        assert db.execute("select count(*) from team_play_types").fetchone()[0] == 660
        assert db.execute(
            "select total_fga from player_shot_zones where player_name=?",
            ("Kel'el Ware",),
        ).fetchone() == (320,)


def test_missing_request_rejected_before_conversion(tmp_path):
    with pytest.raises(ValueError, match="Incomplete set"):
        nba_collection.prepare({}, "2026-27", tmp_path / "unused.db")


def test_legacy_sync_cannot_publish_protected_tables(monkeypatch):
    import sync_to_postgres as sync

    monkeypatch.setattr(sync, "engine", MagicMock())
    for name in baseline()["tables"]:
        assert sync.sync_sqlite_table(name, name + "_live") == 0
    sync.engine.begin.assert_not_called()
