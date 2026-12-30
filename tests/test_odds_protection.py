"""Offline replays; never use a real credential, provider or pipeline database."""

import sqlite3
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from types import SimpleNamespace

import pytest
import requests

import scrape_game_odds as games
import scrape_player_props as props
import scrape_wnba_props as wnba
from utils import timezone as clock
from utils.odds_journal import window_env


def answer(body, status=200, last=0, used=10, remaining=100):
    return SimpleNamespace(
        json=lambda: body,
        status_code=status,
        headers={
            f"x-requests-{k}": str(v)
            for k, v in [("last", last), ("used", used), ("remaining", remaining)]
        },
    )


def event(key, hour, home="CLE", away="DAL"):
    return {
        "id": key,
        "commence_time": f"2026-12-29T{hour:02}:00:00-05:00",
        "home_team": home,
        "away_team": away,
    }


def quote(e):
    return dict(
        e,
        bookmakers=[
            {
                "key": "fanduel",
                "markets": [
                    {"key": "totals", "outcomes": [{"name": "Over", "point": 225}]},
                    {
                        "key": "spreads",
                        "outcomes": [
                            {"name": e["away_team"], "point": 3},
                            {"name": e["home_team"], "point": -3},
                        ],
                    },
                    {
                        "key": "player_points",
                        "outcomes": [
                            {
                                "description": "Player " + e["id"],
                                "name": side,
                                "price": -110,
                                "point": 20.5,
                            }
                            for side in ["Over", "Under"]
                        ],
                    },
                ],
            }
        ],
    )


def rows(query, journal=False):
    with sqlite3.connect(".odds_private/ledger.db" if journal else "dfs_nba.db") as db:
        return db.execute(query).fetchall()


def bulk():
    games.run(props.SPORT, games.promote)


@pytest.fixture
def api(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(sys, "argv", ["scrape", "--force"])
    monkeypatch.setenv("THE_ODDS_API_KEY", "never-display-this")
    monkeypatch.delenv("THE_ODDS_API_FREE_KEY", raising=False)
    state = SimpleNamespace(
        now=datetime(2026, 12, 29, 17, 30, tzinfo=clock.EASTERN),
        events=[event("a", 19), event("b", 22, "BOS", "CHI")],
        paid=[],
        failures={},
        remaining=100,
        used=10,
    )

    def window():
        for k, v in window_env("pregame", state.now).items():
            monkeypatch.setenv(k, v)

    state.window = window
    window()
    monkeypatch.setattr(clock, "get_eastern_now", lambda: state.now)
    monkeypatch.setattr(wnba, "_fetch_espn_season_types", lambda events: {})
    monkeypatch.setattr("utils.odds_journal.time.sleep", lambda _: None)

    def get(url, params, **kw):
        if url.endswith("/events"):
            return answer(state.events, remaining=state.remaining, used=state.used)
        events = {e["id"]: e for e in state.events}
        batch = params.get("eventIds")
        key = "bulk:" + batch if batch else url.split("/")[-2]
        state.paid.append(key)
        if state.failures.get(key):
            fail = state.failures[key].pop(0)
            if isinstance(fail, Exception):
                raise fail
            return fail
        state.used += 1
        state.remaining -= 1
        return answer(
            [quote(events[k]) for k in batch.split(",")]
            if batch
            else quote(events[key]),
            last=1,
            used=state.used,
            remaining=state.remaining,
        )

    monkeypatch.setattr(requests, "get", get)
    return state


def test_five_failed_downstream_runs_then_new_opportunity(api):
    for _ in range(5):
        bulk()
        props.main()
        api.now += timedelta(minutes=5)
    assert api.paid == ["bulk:a,b", "a", "b"]
    assert rows("select count(*),min(scraped_at) from player_props_history") == [
        (2, "2026-12-29T17:30:00-05:00")
    ]
    api.now += timedelta(minutes=5)
    api.window()
    bulk()
    props.main()
    assert api.paid == ["bulk:a,b", "a", "b"] * 2
    assert rows("select count(*) from player_props_history") == [(4,)]


def test_simultaneous_workers(api):
    with ThreadPoolExecutor(3) as pool:
        list(pool.map(lambda _: props.main(), range(3)))
    assert api.paid == ["a", "b"]
    assert rows("select count(*) from player_props_history") == [(2,)]


def test_partial_preserves_active_and_retries_only_missing(api):
    bulk()
    props.main()
    api.now += timedelta(minutes=30)
    api.window()
    api.paid.clear()
    api.failures = {
        "bulk:a,b": [answer([quote(api.events[0])], last=2)],
        "b": [answer({"error_code": "OUT_OF_USAGE_CREDITS"}, 401, remaining=2)],
    }
    old = dict(rows("select home_team,scraped_at from game_odds"))
    bulk()
    current = dict(rows("select home_team,scraped_at from game_odds"))
    assert current["CLE"] != old["CLE"] and current["BOS"] == old["BOS"]
    bulk()
    before = dict(rows("select home_team,scraped_at from player_props"))
    props.main()
    after = dict(rows("select home_team,scraped_at from player_props"))
    assert after["CLE"] != before["CLE"] and after["BOS"] == before["BOS"]
    assert rows("select home from prop_availability where state='failed'") == [("BOS",)]
    api.remaining = 2
    props.main()
    api.remaining = 500
    props.main()
    assert api.paid == ["bulk:a,b", "bulk:b", "a", "b", "b"]
    assert rows("select count(*) from player_props_history") == [(4,)]


@pytest.mark.parametrize(
    "status,why", [(401, "credentials"), (429, "throttled"), (503, "server")]
)
def test_provider_rejections(api, status, why, capsys):
    api.events = api.events[:1]
    api.failures = {
        "a": [
            answer(
                {"error_code": "never-display-this", "message": "never-display-this"},
                status,
            )
        ]
        * 5
    }
    with pytest.raises(SystemExit):
        props.main()
    assert len(api.paid) == (1 if status == 401 else 3)
    assert rows("select distinct result from usage where kind='props'", True) == [
        (why,)
    ]
    assert "never-display-this" not in capsys.readouterr().out + str(
        rows("select * from usage", True)
    )


def test_unknown_charge_not_replayed(api, capsys):
    api.failures = {"b": [requests.Timeout("never-display-this")]}
    for _ in range(2):
        props.main()
        assert rows("select home_team from player_props") == [("CLE",)]
    assert api.paid == ["a", "b"]
    assert rows("select result,last,gap from usage where event='b'", True) == [
        ("timeout", None, None)
    ]
    assert "never-display-this" not in capsys.readouterr().out


def test_last_credit_stops_and_free_probe_recovers(api):
    api.remaining = 1
    for _ in range(2):
        props.main()
        assert rows("select home_team from player_props") == [("CLE",)]
    assert api.paid == ["a"]
    api.remaining = 100
    api.used = 0
    props.main()
    assert api.paid == ["a", "b"]


def test_manual_late_and_wnba(api, monkeypatch):
    monkeypatch.delenv("ODDS_WINDOW")
    monkeypatch.delenv("ODDS_WORKFLOW")
    api.now = api.now.replace(hour=19, minute=0)
    api.events.append(event("future", 23) | {"commence_time": "2026-12-31T02:00:00Z"})
    bulk()
    props.main()
    wnba.main()
    assert api.paid == ["bulk:b", "b"] * 2
    assert rows("select event_id,home_spread from wnba_games order by event_id") == [
        ("b", -3),
        ("future", None),
    ]
    assert rows("select spread from game_odds") == [(3,)]
    api.now = api.now.replace(hour=22)
    bulk()
    props.main()
    wnba.main()
    assert len(api.paid) == 4 and len(rows("select * from player_props")) == 1
    assert rows("select count(*) from player_props_history") == [(1,)]


def test_empty_slate(api):
    api.events = []
    bulk()
    props.main()
    wnba.main()
    assert not api.paid


def test_delayed_tip(api):
    api.now = api.now.replace(hour=20)
    api.events[0] = event("a", 21)
    api.window()
    props.main()
    assert api.paid == ["a", "b"]


def test_expired_receipt_does_not_refresh_timestamp(api):
    props.main()
    before = rows("select * from player_props")
    api.now += timedelta(minutes=46)
    with pytest.raises(SystemExit):
        props.main()
    assert rows("select * from player_props") == before and api.paid == ["a", "b"]


def test_remote_usage_gap_and_superseded_window(api, monkeypatch):
    props.main()
    api.used += 7
    old = api.now
    api.now += timedelta(minutes=30)
    api.window()
    props.main()
    assert rows("select gap from usage where gap>0", True) == [(7,)]
    monkeypatch.setenv("ODDS_WINDOW", old.isoformat())
    current = rows("select * from player_props")
    monkeypatch.setattr(
        requests,
        "get",
        lambda *a, **kw: pytest.fail("superseded worker called provider"),
    )
    props.main()
    assert rows("select * from player_props") == current
    assert api.paid == ["a", "b"] * 2


def test_failed_publication_reuses_both_receipts(api, monkeypatch):
    original = props.save_props

    def fail(*args):
        original(*args)
        raise sqlite3.OperationalError("locked")

    monkeypatch.setattr(props, "save_props", fail)
    with pytest.raises(SystemExit):
        props.main()
    assert not rows("select * from player_props_history")
    monkeypatch.setattr(props, "save_props", original)
    props.main()
    assert (
        api.paid == ["a", "b"] and len(rows("select * from player_props_history")) == 2
    )


def test_late_earlier_snapshot_cannot_swallow_next_window(api, monkeypatch):
    import scheduler_props as scheduler

    monkeypatch.setattr(scheduler, "get_et_now", lambda: api.now)
    monkeypatch.setattr(scheduler, "DB_PATH", "dfs_nba.db")
    api.now = api.now.replace(hour=15)
    api.window()
    api.now = api.now.replace(hour=16, minute=0)
    props.main()
    assert 16 not in scheduler.windows_satisfied_by_db(exact=True)
    api.window()
    props.main()
    assert scheduler.windows_satisfied_by_db(exact=True) == {16}


def test_fresh_wave_supersedes_unfinished_one(api, tmp_path):
    import scheduler_pregame as scheduler

    waves = [
        (
            api.now + timedelta(minutes=delay),
            api.now + timedelta(minutes=90),
            str(delay),
        )
        for delay in (0, 30, 60)
    ]
    action = scheduler.find_next_action(
        waves[1][0], waves, state_path=str(tmp_path / "state")
    )
    assert action[:2] == ("fire", waves[1][0])


def test_retry_may_not_cross_tip(api, monkeypatch):
    api.failures = {"a": [answer({}, 503)]}
    monkeypatch.setattr(
        "utils.odds_journal.time.sleep",
        lambda _: setattr(api, "now", api.now.replace(hour=19)),
    )
    props.main()
    assert api.paid == ["a", "b"]
    assert rows("select home_team from player_props") == [("BOS",)]


def test_uncharged_throttle_recovers(api):
    api.failures = {"a": [answer({}, 429)]}
    props.main()
    assert api.paid == ["a", "a", "b"]


def test_unusable_bulk_response_does_not_repurchase_or_clear(api):
    bulk()
    original = rows("select * from game_odds")
    api.now += timedelta(minutes=30)
    api.window()
    api.failures = {"bulk:a,b": [answer([], last=2)]}
    for _ in range(2):
        with pytest.raises(SystemExit):
            bulk()
    assert api.paid == ["bulk:a,b"] * 2 and rows("select * from game_odds") == original


def test_killed_worker_does_not_replay_a_pending_purchase(api, monkeypatch):
    original = requests.get

    def killed(url, **kwargs):
        if url.endswith("/odds"):
            raise KeyboardInterrupt()
        return original(url, **kwargs)

    monkeypatch.setattr(requests, "get", killed)
    with pytest.raises(KeyboardInterrupt):
        props.main()
    monkeypatch.setattr(requests, "get", original)
    props.main()
    assert rows("select result from usage where event='a'", True) == [("unknown",)]
    assert api.paid == ["b"]


def test_nine_game_replay(api):
    teams = list(games.ODDS_API_TEAM_TO_ABBR.values())
    api.events = [event(str(i), 19, teams[2 * i], teams[2 * i + 1]) for i in range(9)]
    for _ in range(5):
        bulk()
        props.main()
        api.now += timedelta(minutes=5)
    one = ["bulk:0,1,2,3,4,5,6,7,8", *[str(i) for i in range(9)]]
    assert api.paid == one
    api.now += timedelta(minutes=5)
    api.window()
    bulk()
    props.main()
    assert api.paid == one * 2
    assert rows("SELECT count(*) FROM player_props_history") == [(18,)]


def test_unposted_props_retain_old_receipt_but_refresh_other_game(api):
    props.main()
    old = rows("select home_team,scraped_at from player_props order by home_team")
    api.now += timedelta(minutes=30)
    api.window()
    api.failures = {"a": [answer({**api.events[0], "bookmakers": []})]}
    props.main()
    props.main()
    refreshed = rows("select home_team,scraped_at from player_props order by home_team")
    assert refreshed[0] != old[0] and refreshed[1] == old[1]
    assert api.paid == ["a", "b"] * 2
    assert rows("select home from prop_availability where state='no_market'") == [
        ("CLE",)
    ]
    assert rows("select event from usage where result='no_market'", True) == [("a",)]
    assert len(rows("select * from player_props_history")) == 3


def test_missing_spread_and_valid_other_game(api):
    a, b = map(quote, api.events)
    a["bookmakers"][0]["markets"].pop(1)
    api.failures = {"bulk:a,b": [answer([a, b])]}
    bulk()
    bulk()
    assert rows("select home_team from game_odds") == [("BOS",)]
    assert api.paid == ["bulk:a,b"]


def test_early_games_remain_after_tip_and_no_stale_audit_error(api):
    from utils.pregame_quality import audit

    bulk()
    props.main()
    wnba.main()
    tables = ["game_odds", "player_props", "wnba_games", "wnba_props"]

    def snapshots(home):
        return [
            rows(
                f"select scraped_at from {table} where home_team=?".replace(
                    "?", f"'{home}'"
                )
            )
            for table in tables
        ]

    early, late = snapshots("CLE"), snapshots("BOS")
    api.now += timedelta(hours=2)
    api.window()
    api.paid.clear()
    bulk()
    props.main()
    wnba.main()
    assert api.paid == ["bulk:b", "b"] * 2
    assert all(early) and snapshots("CLE") == early
    assert all(x != y for x, y in zip(late, snapshots("BOS"), strict=True))
    report = audit(now=api.now)
    assert not any("stale markets" in e for e in report["errors"])
    assert {g["status"] for g in report["games"]} == {"started", "fresh"}


def test_postponed_event_does_not_freeze_other_game(api):
    bulk()
    props.main()
    api.events.pop(0)
    api.paid.clear()
    api.now += timedelta(minutes=30)
    api.window()
    bulk()
    props.main()
    assert api.paid == ["bulk:b", "b"]
    assert rows("select home from prop_availability where state='removed'") == [
        ("CLE",)
    ]
    assert rows("select event from schedule", True) == [("b",)]


def test_wnba_future_schedule_free_and_independent_market_coverage(api):
    api.events = [event("next", 21) | {"commence_time": "2026-12-31T02:00:00Z"}]
    wnba.main()
    assert rows("select game_date,home_spread from wnba_games") == [
        ("2026-12-30", None)
    ]
    assert not api.paid
    api.events = [event("a", 19), event("b", 22, "BOS", "CHI")]
    api.now += timedelta(minutes=30)
    api.window()
    a, b = api.events
    api.failures = {
        "bulk:a,b": [answer([{**a, "bookmakers": []}, quote(b)])],
        "b": [answer({**b, "bookmakers": []})],
    }
    wnba.main()
    assert rows("select home_team from wnba_props") == [("CLE",)]
    assert rows(
        "select home_team,home_spread from wnba_games where game_date='2026-12-29' order by home_team"
    ) == [("BOS", -3), ("CLE", None)]


def test_unposted_prop_is_not_a_current_candidate(api, monkeypatch):
    from analysis import player_value

    monkeypatch.setattr(player_value, "get_db_path", lambda: "dfs_nba.db")
    monkeypatch.setattr(player_value, "get_eastern_date_str", lambda: "2026-12-29")
    props.main()
    assert len(player_value._load_book_props()) == 2
    api.now += timedelta(minutes=30)
    api.window()
    api.failures = {"b": [answer({**api.events[1], "bookmakers": []})]}
    props.main()
    assert len(rows("SELECT * FROM player_props")) == 2
    assert len(player_value._load_book_props()) == 1


@pytest.mark.parametrize(
    "failure", [requests.Timeout("unknown charge"), answer({}, 503)]
)
def test_middle_failure_only_excludes_that_event(api, failure):
    api.events.append(event("c", 23, "MIA", "LAL"))
    api.failures = {"b": [failure] * 3}
    props.main()
    assert rows("select home_team from player_props order by home_team") == [
        ("CLE",),
        ("MIA",),
    ]
    assert rows("select home from prop_availability where state='failed'") == [("BOS",)]
    assert api.paid.count("a") == api.paid.count("c") == 1


def test_wnba_timeout_publishes_other_event(api):
    api.failures = {"a": [requests.Timeout()]}
    wnba.main()
    assert rows("select home_team from wnba_props") == [("BOS",)]
    assert rows(
        "select home from prop_availability where state='failed' and sport='wnba'"
    ) == [("CLE",)]


@pytest.fixture
def dual(api, monkeypatch):
    monkeypatch.setenv("THE_ODDS_API_FREE_KEY", "test-backup-only")
    primary = requests.get
    api.remaining = 0
    api.used = 20000
    api.free = 500
    api.routes = []
    api.free_probe_error = None

    def routed(url, params, **kwargs):
        backup = params["apiKey"] == "test-backup-only"
        probe = url.endswith("/events")
        api.routes.append(
            ("backup" if backup else "primary", "events" if probe else "purchase")
        )
        if not backup:
            return primary(url, params, **kwargs)
        if probe and api.free_probe_error:
            raise api.free_probe_error
        saved = api.used, api.remaining
        api.used, api.remaining = 500 - api.free, api.free
        try:
            return primary(url, params, **kwargs)
        finally:
            api.free = api.remaining
            api.used, api.remaining = saved

    monkeypatch.setattr(requests, "get", routed)
    return api


def test_free_bridge_and_recovery_share_quotes_not_balances(dual, capsys):
    props.main()
    assert dual.routes == [
        ("primary", "events"),
        ("backup", "events"),
        ("backup", "purchase"),
        ("backup", "purchase"),
    ]
    assert dual.free == 498
    dual.remaining = 20000
    dual.used = 0
    props.main()  # Same opportunity, primary recovered: no repeat purchase
    assert dual.remaining == 20000 and dual.free == 498
    dual.now += timedelta(minutes=30)
    dual.window()
    props.main()
    assert dual.remaining == 19998 and dual.free == 498
    assert dual.routes[-3:] == [
        ("primary", "events"),
        ("primary", "purchase"),
        ("primary", "purchase"),
    ]
    assert rows(
        "select account,sum(last) from usage group by account order by account", True
    ) == [("backup", 2), ("primary", 2)]
    assert not rows("select * from usage where gap>0", True)
    assert not rows("select * from blocked", True)
    assert len(rows("select * from player_props_history")) == 4
    log = capsys.readouterr().out + str(rows("select * from usage", True))
    assert "test-backup-only" not in log and "never-display-this" not in log


def test_mid_slate_last_credit_switches_only_missing_game(dual):
    dual.remaining = 1
    dual.used = 19999
    props.main()
    assert dual.paid == ["a", "b"]
    assert dual.free == 499 and dual.remaining == 0
    assert rows(
        "select event,account from usage where kind='props' order by id", True
    ) == [("a", "primary"), ("b", "backup")]


def test_confirmed_uncharged_quota_rejection_can_switch(dual):
    dual.remaining = 2
    dual.used = 19998
    dual.failures = {
        "a": [answer({"error_code": "OUT_OF_USAGE_CREDITS"}, 401, 0, 19998, 2)]
    }
    props.main()
    assert dual.paid == ["a", "a", "b"] and dual.free == 498
    assert len(rows("select * from player_props_history")) == 2


@pytest.mark.parametrize(
    "failure",
    [
        requests.Timeout(),
        answer({}, 401),
        answer({}, 429),
        answer({}, 503),
        answer({"error_code": "OUT_OF_USAGE_CREDITS"}, 401, None, 20000, 0),
    ],
)
def test_no_backup_replay_on_other_errors_or_uncertain_charge(dual, failure):
    dual.events = dual.events[:1]
    dual.remaining = 100
    dual.failures = {"a": [failure] * 3}
    with pytest.raises(SystemExit):
        props.main()
    assert dual.free == 500 and all(key == "primary" for key, _ in dual.routes)


def test_backup_quota_cannot_block_primary_or_buy_when_empty(dual):
    dual.free = 0
    with pytest.raises(SystemExit):
        bulk()
    assert dual.paid == []
    dual.remaining = 20000
    dual.used = 0
    bulk()
    assert dual.paid == ["bulk:a,b"] and dual.free == 0
    assert rows("select account from blocked", True) == [("backup",)]


def test_failed_backup_probe_never_buys(dual):
    dual.free_probe_error = requests.Timeout()
    with pytest.raises(SystemExit):
        props.main()
    assert not dual.paid


def test_wnba_and_bulk_use_same_backup_protection(dual):
    bulk()
    wnba.main()
    bulk()
    wnba.main()
    assert dual.free == 496 and dual.paid == ["bulk:a,b", "bulk:a,b", "a", "b"]
    assert all(acct == "backup" for acct, kind in dual.routes if kind == "purchase")


def test_temporary_backup_retires_on_primary_recovery(dual):
    bulk()
    assert dual.free == 499
    dual.remaining = 20000
    dual.used = 0
    dual.now += timedelta(minutes=30)
    dual.window()
    bulk()
    assert dual.remaining == 19999
    dual.remaining = 0
    dual.used = 20000
    dual.now += timedelta(minutes=30)
    dual.window()
    with pytest.raises(SystemExit):
        bulk()
    assert dual.free == 499


def test_legacy_journal_treats_existing_usage_as_primary(dual):
    from pathlib import Path

    Path(".odds_private").mkdir()
    with sqlite3.connect(".odds_private/ledger.db") as db:
        db.executescript("""CREATE TABLE blocked(reason TEXT,used INTEGER,remaining INTEGER);
        INSERT INTO blocked VALUES('quota',20000,0);
        CREATE TABLE usage(id INTEGER PRIMARY KEY, at TEXT, workflow TEXT, window TEXT, sport TEXT,
            kind TEXT, event TEXT, status INTEGER, result TEXT, code TEXT, ms INTEGER, last INTEGER, used INTEGER, remaining INTEGER, gap INTEGER);
        INSERT INTO usage(result,used,remaining) VALUES('success',20000,0);""")
    bulk()
    assert rows("select account from usage where id=1", True) == [("primary",)]
    assert rows("select account from blocked", True) == [("primary",)]
    assert dual.free == 499
