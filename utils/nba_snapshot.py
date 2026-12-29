"""Last-known-good NBA inputs. Never promote an unvalidated SQLite mirror."""

from datetime import datetime, timezone, timedelta
import gzip
import hashlib
import json
import math
from pathlib import Path
import sqlite3

from sqlalchemy import text
from utils.player_name_key import nba_player_name_key

BASE = Path(__file__).resolve().parents[1] / "data/nba_20261229.json.gz"
DIGEST = "808159387066c904b14a17414eba11acf28955e306249b8124e01b34ac450fd4"
TRACKING = "player_tracking_stats"
KEYS = {
    t: ("player_id",)
    for t in (
        "player_shot_zones",
        "player_shot_creation",
        "player_hustle_stats",
        TRACKING,
    )
}
KEYS.update(
    team_defense_shot_zones=("team",),
    team_play_types=("team", "play_type", "type_grouping"),
)


def baseline():
    data = BASE.read_bytes()
    if hashlib.sha256(data).hexdigest() != DIGEST:
        raise ValueError("December 29 fallback integrity check failed")
    return json.loads(gzip.decompress(data))


def instant(value):
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if not dt.tzinfo:
        raise ValueError("Missing source timezone")
    return dt.astimezone(timezone.utc)


def captured(snapshot):
    return min(
        instant(row["scraped_at"])
        for rows in snapshot["tables"].values()
        for row in rows
    )


def indexed(table, rows):
    return {tuple(r[k] for k in KEYS[table]): r for r in rows}


def validate(snapshot, previous, *, advancing=True):
    """Compare identities, not just counts. Season rollover never relabels a fallback."""
    season = snapshot["season"]
    same = season == previous["season"]
    if season < previous["season"] or set(snapshot["tables"]) != set(KEYS):
        raise ValueError("Wrong season or missing NBA tables")
    players = snapshot["players"]
    if set(players) != set(previous["players"]) or len(players["zones"]) < 400:
        raise ValueError("Incomplete player inputs")
    for feed, ids in players.items():
        if (
            not ids
            or len(ids) != len(set(ids))
            or not set(ids) <= set(players["zones"])
        ):
            raise ValueError(f"{feed}: invalid identities")
        if same and not set(previous["players"][feed]) <= set(ids):
            raise ValueError(f"{feed}: lost previously covered players")
    now = datetime.now(timezone.utc)
    start = captured(snapshot)
    if start < captured(previous) or (advancing and start <= captured(previous)):
        raise ValueError("Older or repeated source capture")
    for table, rows in snapshot["tables"].items():
        before = indexed(table, previous["tables"][table])
        after = indexed(table, rows)
        expected = set(next(iter(before.values())))
        if not rows or len(after) != len(rows):
            raise ValueError(f"{table}: empty or duplicate records")
        if table.startswith("team_"):
            if before.keys() != after.keys():
                raise ValueError(f"{table}: missing or unexpected team combinations")
        else:
            names = {nba_player_name_key(r["player_name"]) for r in rows}
            if "" in names or len(names) != len(rows) or len(rows) < 300:
                raise ValueError(f"{table}: invalid player coverage")
            if same and not before.keys() <= after.keys():
                raise ValueError(f"{table}: incomplete eligible players")
        for key, r in after.items():
            if set(r) != expected or any(
                v is None or isinstance(v, float) and not math.isfinite(v)
                for v in r.values()
            ):
                raise ValueError(f"{table}: invalid observation")
            stamp = instant(r["scraped_at"])
            if stamp > now + timedelta(minutes=10) or stamp - start > timedelta(
                minutes=15
            ):
                raise ValueError("Inconsistent capture window")
            if "player_id" in r and (
                r["player_id"] not in players["zones"]
                or r["source_season"] != season
                or r["season_type"] != "Regular Season"
                or instant(r["source_fetched_at"]) != stamp
            ):
                raise ValueError("Invalid player provenance")
            old = before.get(key)
            if old and same:
                if "player_name" in r and nba_player_name_key(
                    r["player_name"]
                ) != nba_player_name_key(old["player_name"]):
                    raise ValueError(f"{table}: conflicting NBA identity")
                if "team_id" in r and r["team_id"] != old["team_id"]:
                    raise ValueError("Team ID mismatch")
                if advancing and stamp <= instant(old["scraped_at"]):
                    raise ValueError(f"{table}: stale record")
                for count in ("total_fga", "gp"):
                    if count in old and r[count] < old[count]:
                        raise ValueError(f"{table}: cumulative {count} regressed")
    return snapshot


def restore_local(path, snapshot):
    """Update matching identities only, retaining older ineligible players as-is."""
    validate(snapshot, baseline(), advancing=False)
    with sqlite3.connect(path, timeout=3) as conn:
        conn.execute("BEGIN IMMEDIATE")
        for table, keys in KEYS.items():
            rows = snapshot["tables"][table]
            columns = list(rows[0])
            fields = ",".join(columns)
            types = {r[1] for r in conn.execute(f"PRAGMA table_info({table})")}
            if not types:
                schema = ",".join(
                    f"{k} " + ("TEXT" if isinstance(v, str) else "NUMERIC")
                    for k, v in rows[0].items()
                )
                conn.execute(f"CREATE TABLE {table} ({schema})")
            else:
                for col in set(columns) - types:
                    if col not in (
                        "source_url",
                        "source_fetched_at",
                        "source_season",
                        "season_type",
                    ):
                        raise ValueError(f"{table}: unexpected schema")
                    conn.execute(f"ALTER TABLE {table} ADD COLUMN {col} TEXT")
            where = " AND ".join(f"{k}=:{k}" for k in keys)
            assignments = ",".join(f"{k}=:{k}" for k in columns)
            params = ",".join(":" + k for k in columns)
            conn.execute(
                f"CREATE INDEX IF NOT EXISTS nba_safe_{table} ON {table} ({','.join(keys)})"
            )
            for r in rows:
                old = conn.execute(
                    f"SELECT max(scraped_at) FROM {table} WHERE {where}", r
                ).fetchone()[0]
                if old:
                    # Legacy scrapers wrote naive UTC, the protected collector uses offsets.
                    stamp = datetime.fromisoformat(old)
                    if stamp.tzinfo is None:
                        stamp = stamp.replace(tzinfo=timezone.utc)
                    if stamp >= instant(r["scraped_at"]):
                        continue
                if not conn.execute(
                    f"UPDATE {table} SET {assignments} WHERE {where}", r
                ).rowcount:
                    conn.execute(f"INSERT INTO {table} ({fields}) VALUES ({params})", r)


def load_latest(conn):
    raw = conn.execute(
        text("SELECT payload FROM public.pirtdica_nba_snapshot WHERE singleton")
    ).scalar_one()
    return validate(
        json.loads(gzip.decompress(bytes(raw))), baseline(), advancing=False
    )


def publish(engine, snapshot):
    """One transaction covers five live tables and the durable six-feed snapshot."""
    with engine.begin() as conn:
        conn.execute(text("SET LOCAL lock_timeout='2s'"))
        conn.execute(text("SET LOCAL statement_timeout='10s'"))
        conn.execute(
            text("SELECT singleton FROM public.pirtdica_nba_snapshot FOR UPDATE")
        ).scalar_one()
        validate(snapshot, load_latest(conn))
        for table, keys in KEYS.items():
            if table == TRACKING:  # model-only input included in the durable snapshot
                continue
            target = table + "_live"
            rows = snapshot["tables"][table]
            fields = ",".join(rows[0])
            src = f"jsonb_populate_recordset(null::{target},cast(:batch as jsonb)) s"
            match = " AND ".join(f"t.{k}=s.{k}" for k in keys)
            updates = ",".join(f"{k}=s.{k}" for k in rows[0] if k not in keys)
            if table != "team_play_types":
                updates += ",updated_at=now()"
            params = {"batch": json.dumps(rows, allow_nan=False)}
            conn.execute(
                text(f"UPDATE {target} t SET {updates} FROM {src} WHERE {match}"),
                params,
            )
            conn.execute(
                text(
                    f"INSERT INTO {target} ({fields}) SELECT {fields} FROM {src} "
                    f"WHERE NOT EXISTS (SELECT 1 FROM {target} t WHERE {match})"
                ),
                params,
            )
        conn.execute(
            text(
                "UPDATE public.pirtdica_nba_snapshot SET captured_at=:stamp,payload=:payload WHERE singleton"
            ),
            {
                "stamp": captured(snapshot),
                "payload": gzip.compress(
                    json.dumps(snapshot, allow_nan=False).encode()
                ),
            },
        )
