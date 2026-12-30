"""Dated, pre-tip only acquisitions. A journal receipt outlives any consumer."""

import json
import math
import re
from datetime import UTC, datetime, timedelta

from utils import timezone as clock
from utils.odds_journal import Client, Stop, Superseded, journal


def tip(event):
    when = datetime.fromisoformat(event["commence_time"])
    if not when.tzinfo:
        raise Stop("undated event")
    return when.astimezone(clock.EASTERN)


def schedule(client):
    now = clock.get_eastern_now()
    tomorrow = now.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(
        days=1
    )
    body, _ = client.request("events", [], {}, tomorrow)
    events = {}
    client.future = {}
    for e in body:
        if (
            not re.fullmatch("[A-Za-z0-9_-]{1,80}", e["id"])
            or not isinstance(e["home_team"], str)
            or not isinstance(e["away_team"], str)
            or e["home_team"] == e["away_team"]
            or not e["home_team"]
            or not e["away_team"]
            or e["id"] in events
        ):
            raise Stop("invalid event")
        if tip(e).date() == now.date() and not e.get("completed") and not e.get("live"):
            events[e["id"]] = e
        elif tip(e).date() > now.date() and client.sport == "basketball_wnba":
            client.future[e["id"]] = e
    db = client.db
    for row in db.execute(
        "SELECT event,tip FROM schedule WHERE sport=? AND day=?",
        (client.sport, client.day),
    ):
        if row["event"] not in events and datetime.fromisoformat(row["tip"]) > now:
            print(
                "[odds] upcoming event removed from schedule; retaining prior quotes only"
            )
    db.execute("BEGIN")
    db.execute(
        "DELETE FROM schedule WHERE sport=? AND day=?", (client.sport, client.day)
    )
    for key, e in events.items():
        db.execute(
            "INSERT OR REPLACE INTO schedule VALUES(?,?,?,?)",
            (client.sport, client.day, key, tip(e).isoformat()),
        )
    db.commit()
    return {k: e for k, e in events.items() if tip(e) > clock.get_eastern_now()}


def number(x):
    return type(x) in (int, float) and math.isfinite(x)


def parse(data, event, books, markets, wnba):
    if (
        not isinstance(data, dict)
        or any(
            data.get(k, event[k]) != event[k] for k in ("id", "home_team", "away_team")
        )
        or ("commence_time" in data and tip(data) != tip(event))
    ):
        raise Stop("event changed")
    if not isinstance(data["bookmakers"], list):
        raise Stop("invalid bookmakers")
    ranked = sorted(
        data["bookmakers"],
        key=lambda b: books.index(b["key"]) if b["key"] in books else len(books),
    )
    if wnba:
        ranked = [b for b in ranked if b["key"] in books][:1]
    values = {}
    spread = total = None
    for book in ranked:
        for m in book["markets"]:
            if not markets:
                for o in m["outcomes"]:
                    if (
                        m["key"] == "spreads"
                        and spread is None
                        and o["name"] == event["home_team" if wnba else "away_team"]
                    ):
                        spread = o["point"]
                    if (
                        m["key"] == "totals"
                        and total is None
                        and o["name"].lower() == "over"
                    ):
                        total = o["point"]
                continue
            if m["key"] not in markets:
                continue
            pairs = {}
            for o in m["outcomes"]:
                if o["description"] and number(o["point"]) and number(o["price"]):
                    pairs.setdefault((o["description"], o["point"]), {})[
                        o["name"].lower()
                    ] = o["price"]
            for (player, line), sides in pairs.items():
                if not {"over", "under"} <= sides.keys():
                    continue
                stat = markets[m["key"]]
                bookname = book["key"] if wnba else book.get("title", book["key"])
                values.setdefault(
                    (player, stat),
                    [player, stat, line, sides["over"], sides["under"], bookname],
                )
    if markets:
        return list(values.values())
    if number(spread) and number(total) and total > 0:
        return [spread, total]
    return []


def collect(client, events, books, markets=None):
    kind = "props" if markets else "games"
    client.check_current(kind)
    client.feeds.add(kind)
    wnba = client.sport == "basketball_wnba"
    db = client.db
    identity = (client.window, client.sport, kind)
    output = {}
    missing = []
    for key, e in events.items():
        row = db.execute(
            "SELECT * FROM quotes WHERE window=? AND sport=? AND kind=? AND event=?",
            (*identity, key),
        ).fetchone()
        if row:
            if (row["tip"], row["home"], row["away"]) != (
                tip(e).isoformat(),
                e["home_team"],
                e["away_team"],
            ):
                print(f"[odds] {kind} {key}: rescheduled; not reusing previous quote")
                continue
            output[key] = (json.loads(row["payload"]), row["at"])
        else:
            missing.append(key)
    validate(events, output)
    batches = [[key] for key in missing] if markets else ([missing] if missing else [])
    for ids in batches:
        params = {
            "regions": "us",
            "markets": ",".join(markets) if markets else "spreads,totals",
            "oddsFormat": "american",
        }
        if wnba:
            params["bookmakers"] = ",".join(books)
        if not markets:
            params.update(
                eventIds=",".join(ids),
                dateFormat="iso",
                commenceTimeFrom=clock.get_eastern_now()
                .astimezone(UTC)
                .strftime("%Y-%m-%dT%H:%M:%SZ"),
            )
        deadline = min(tip(events[key]) for key in ids)
        try:
            data, rid = client.request(kind, ids, params, deadline)
        except Superseded:
            raise
        except Stop as exc:
            print(f"[odds] {kind} {','.join(ids)}: {exc}")
            # Timeouts and uncertain charges are event-specific. A quota,
            # credential or sustained rate-limit stop applies to the feed.
            if str(exc) in {"quota", "credentials", "throttled"}:
                break
            continue
        at = clock.get_eastern_now()
        # Commit valid events even when the provider omits a different game.
        db.execute("BEGIN")
        for item in [data] if markets else data:
            try:
                key = ids[0] if markets else item["id"]
                if key not in ids or key in output or at >= tip(events[key]):
                    continue
                payload = parse(item, events[key], books, markets, wnba)
                # A dated response with an empty book is a valid observation,
                # unlike a missing event or malformed body. Cache it, not a price.
                if not payload:
                    db.execute("UPDATE usage SET result='no_market' WHERE id=?", (rid,))
                db.execute(
                    "INSERT INTO quotes VALUES(?,?,?,?,?,?,?,?,?)",
                    (
                        *identity,
                        key,
                        tip(events[key]).isoformat(),
                        events[key]["home_team"],
                        events[key]["away_team"],
                        at.isoformat(),
                        json.dumps(payload),
                    ),
                )
                output[key] = (payload, at.isoformat())
            except (KeyError, ValueError, TypeError, AttributeError, Stop):
                continue
        if not all(k in output for k in ids):
            db.execute(
                "UPDATE usage SET result=? WHERE id=?",
                ("partial" if any(k in output for k in ids) else "invalid", rid),
            )
        db.commit()
    failed = sorted(events.keys() - output.keys())
    if failed:
        print(f"[odds] incomplete {kind}: {','.join(failed)}; previous rows retained")
        if not output:
            raise Stop(f"no usable {kind} responses")
    return output


def validate(events, *snapshots):
    now = clock.get_eastern_now()
    for snapshot in snapshots:
        for key, (_, at) in snapshot.items():
            age = now - datetime.fromisoformat(at)
            if now >= tip(events[key]) or not timedelta(0) <= age < timedelta(
                minutes=45
            ):
                raise Stop("expired quote; wait for fresh window")


def save_props(db, day, events, quotes, wnba=False):
    table = "wnba_props" if wnba else "player_props"
    columns = "player_name,stat,line,over_odds,under_odds,bookmaker,home_team,away_team,game_date,scraped_at"
    if wnba:
        db.execute("DELETE FROM wnba_props WHERE game_date<?", (day,))
    # Retain started games verbatim. Withdrawn prices remain available as
    # historical evidence, but are not candidates for a new recommendation.
    db.execute("""CREATE TABLE IF NOT EXISTS prop_availability (
        sport TEXT, day TEXT, home TEXT, away TEXT, tip TEXT, state TEXT,
        PRIMARY KEY(sport,day,home,away))""")
    sport = "wnba" if wnba else "nba"
    db.execute("DELETE FROM prop_availability WHERE day<?", (day,))
    db.execute(
        "UPDATE prop_availability SET state='removed' WHERE sport=? AND day=? AND tip>?",
        (sport, day, clock.get_eastern_now().isoformat()),
    )
    for key, e in events.items():
        lines, at = quotes.get(key, (None, None))
        db.execute(
            "INSERT OR REPLACE INTO prop_availability VALUES (?,?,?,?,?,?)",
            (
                sport,
                day,
                e["home_team"],
                e["away_team"],
                tip(e).isoformat(),
                "failed" if lines is None else ("offered" if lines else "no_market"),
            ),
        )
        if not lines:
            continue
        db.execute(
            f"DELETE FROM {table} WHERE game_date=? AND home_team=? AND away_team=?",
            (day, e["home_team"], e["away_team"]),
        )
        rows = [[*line, e["home_team"], e["away_team"], day, at] for line in lines]
        db.executemany(
            f"INSERT INTO {table} ({columns}) VALUES (?,?,?,?,?,?,?,?,?,?)", rows
        )
        if (
            not wnba
            and not db.execute(
                "SELECT 1 FROM player_props_history WHERE game_date=? AND home_team=? AND away_team=? AND scraped_at=? LIMIT 1",
                (day, e["home_team"], e["away_team"], at),
            ).fetchone()
        ):
            db.executemany(
                f"INSERT INTO player_props_history ({columns}) VALUES (?,?,?,?,?,?,?,?,?,?)",
                rows,
            )


def run(sport, promote, *, kind="games"):
    try:
        with journal() as db:
            client = Client(db, sport)
            client.feeds = set()
            client.check_current(kind)
            events = schedule(client)
            promote(client, events)
            # Only a completed local write, never a mere HTTP attempt,
            # authorizes a competing worker to continue with newer prices.
            db.execute("BEGIN")
            db.executemany(
                "INSERT OR REPLACE INTO promoted VALUES (?,?,?)",
                [(sport, kind, client.window) for kind in client.feeds],
            )
            db.commit()
            print(f"{sport}: {len(events)} upcoming games for {client.day}")
    except Superseded:
        print("[odds] Keeping newer published snapshot; continuing downstream work.")
    except Stop as exc:
        print(f"[odds] stopped: {exc}")
        raise SystemExit(1) from None
    except Exception as exc:  # noqa: BLE001 - never expose provider payloads
        print("[odds] local storage or validation failure:", type(exc).__name__)
        raise SystemExit(1) from None
