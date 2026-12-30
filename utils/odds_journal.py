"""Single-VM purchase journal. No application DB locks during HTTP calls."""

import fcntl
import os
import sqlite3
import time
from contextlib import closing, contextmanager
from datetime import datetime, timedelta
from pathlib import Path

import requests

from utils import timezone as clock


class Stop(Exception):
    """A sanitized reason, safe for pipeline logs."""


class QuotaStop(Stop):
    """Confirmed exhaustion, with no charge for the pending operation."""


class Superseded(Stop):
    """A newer opportunity has already published this feed."""


def window_env(workflow, target):
    return {
        "ODDS_WORKFLOW": workflow,
        "ODDS_WINDOW": target.astimezone(clock.EASTERN).isoformat(timespec="minutes"),
    }


@contextmanager
def journal():
    root = Path(".odds_private")
    root.mkdir(mode=0o700, exist_ok=True)
    with (root / "lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        with closing(sqlite3.connect(root / "ledger.db", isolation_level=None)) as db:
            db.row_factory = sqlite3.Row
            db.executescript("""
            CREATE TABLE IF NOT EXISTS usage(id INTEGER PRIMARY KEY, at TEXT, workflow TEXT, window TEXT, sport TEXT,
            kind TEXT, event TEXT, status INTEGER, result TEXT, code TEXT, ms INTEGER, last INTEGER, used INTEGER, remaining INTEGER, gap INTEGER);
            CREATE INDEX IF NOT EXISTS attempt ON usage(window,sport,kind);
            CREATE TABLE IF NOT EXISTS promoted(sport TEXT, kind TEXT, window TEXT, PRIMARY KEY(sport,kind));
            CREATE TABLE IF NOT EXISTS backup_bridge(id INTEGER PRIMARY KEY CHECK(id=1), retired INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS blocked(reason TEXT, used INTEGER, remaining INTEGER);
            CREATE TABLE IF NOT EXISTS quotes(window TEXT, sport TEXT, kind TEXT, event TEXT, tip TEXT, home TEXT, away TEXT, at TEXT, payload TEXT,
            PRIMARY KEY(window,sport,kind,event));
            CREATE TABLE IF NOT EXISTS schedule(sport TEXT, day TEXT, event TEXT, tip TEXT, PRIMARY KEY(sport,day,event));
            UPDATE usage SET result='unknown' WHERE result='pending';
            """)
            # Old rows belong to the original account. Only accounting and
            # quota stops are separate; purchase receipts stay shared.
            for table in ("usage", "blocked"):
                if "account" not in {
                    row[1] for row in db.execute(f"PRAGMA table_info({table})")
                }:
                    db.execute(
                        f"ALTER TABLE {table} ADD COLUMN account TEXT NOT NULL DEFAULT 'primary'"
                    )
            db.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS account_stop ON blocked(account)"
            )
            cutoff = (clock.get_eastern_now() - timedelta(days=7)).date().isoformat()
            for table, col in [("quotes", "window"), ("schedule", "day")]:
                db.execute(f"DELETE FROM {table} WHERE {col}<?", (cutoff,))
            yield db


def credits(response, field):
    try:
        value = int(response.headers.get("x-requests-" + field))
        return value if 0 <= value < 2**63 else None
    except (ValueError, TypeError):
        return None


class Client:
    def __init__(self, db, sport):
        self.db, self.sport = db, sport
        self.account = "primary"
        self.key = os.environ.get("THE_ODDS_API_KEY")
        self.backup = os.environ.get("THE_ODDS_API_FREE_KEY")
        self.backup_events = None
        if not self.key:
            raise Stop("missing credentials")
        self.workflow = os.getenv("ODDS_WORKFLOW", "manual")
        if self.workflow not in ("manual", "pregame", "daily", "charts", "props"):
            raise Stop("invalid workflow")
        now = clock.get_eastern_now()
        target = (
            datetime.fromisoformat(os.environ["ODDS_WINDOW"])
            if "ODDS_WINDOW" in os.environ
            else now
        )
        self.window = window_env(self.workflow, target)["ODDS_WINDOW"]
        self.day = now.date().isoformat()
        if self.window[:10] != self.day or target > now:
            raise Stop("wrong slate window")

    def check_current(self, kind):
        if self.db.execute(
            "SELECT 1 FROM promoted WHERE sport=? AND kind=? AND window>?",
            (self.sport, kind, self.window),
        ).fetchone():
            raise Superseded("newer snapshot already published")
        if self.db.execute(
            "SELECT 1 FROM usage WHERE sport=? AND kind=? AND window>? LIMIT 1",
            (self.sport, kind, self.window),
        ).fetchone():
            raise Stop("newer purchase attempted but no newer publication verified")

    def check(self, kind):
        if kind != "events":
            self.check_current(kind)
        blocked = self.db.execute(
            "SELECT * FROM blocked WHERE account=?", (self.account,)
        ).fetchone()
        if blocked and kind != "events":
            if blocked["reason"] == "quota":
                raise QuotaStop("quota")
            raise Stop(blocked["reason"])
        return blocked

    def request(self, kind, ids, params, deadline):
        """Always start on primary. Only a confirmed quota stop can switch accounts."""
        try:
            return self._request(kind, ids, params, deadline)
        except QuotaStop:
            if self.account != "primary" or not self.backup or self.backup == self.key:
                raise
            # This is a temporary bridge, not permission to draw on the free
            # account again after a later, unrelated quota exhaustion.
            if self.db.execute(
                "SELECT 1 FROM backup_bridge WHERE retired=1"
            ).fetchone():
                raise
            self.db.execute("INSERT OR IGNORE INTO backup_bridge VALUES(1,0)")
            events, rid = self.probe_backup(deadline)
            if kind == "events":
                return events, rid
            return self._request(kind, ids, params, deadline)

    def probe_backup(self, deadline):
        """Check only the zero-cost schedule before enabling backup purchases."""
        if not self.backup or self.backup == self.key:
            raise Stop("separate backup unavailable")
        self.account = "backup"
        self.key = self.backup
        self.backup_events = {}
        print("[odds] Checking backup balance.", flush=True)
        events, rid = self._request("events", [], {}, deadline)
        balance = self.db.execute(
            "SELECT remaining FROM usage WHERE id=?", (rid,)
        ).fetchone()[0]
        if balance is None or balance <= 0:
            raise Stop("backup quota empty or unverified")
        self.backup_events = {e["id"]: e for e in events}
        return events, rid

    def _request(self, kind, ids, params, deadline):
        """Persist intent before sending. Never replay an ambiguous paid attempt."""
        paid = kind != "events"
        path = {
            "events": "events",
            "games": "odds",
            "props": f"events/{ids[0]}/odds" if ids else "",
        }[kind]
        identity = (self.window, self.sport, kind)
        attempts = 0
        throttled = False
        if paid:
            if self.backup_events is not None:
                # A fallback probe may reveal a game that has moved or started.
                for event_id in ids:
                    event = self.backup_events.get(event_id)
                    if not event or event.get("live") or event.get("completed"):
                        raise Stop("backup event unavailable")
                    when = datetime.fromisoformat(event["commence_time"])
                    if (
                        not when.tzinfo
                        or when.astimezone(clock.EASTERN).date().isoformat() != self.day
                    ):
                        raise Stop("backup event date changed")
                    deadline = min(deadline, when)
            for row in self.db.execute(
                "SELECT * FROM usage WHERE window=? AND sport=? AND kind=?", identity
            ):
                if not set(ids).intersection(row["event"].split(",")):
                    continue
                if row["result"] in (
                    "unknown",
                    "timeout",
                    "network",
                    "invalid",
                    "success",
                ) or (row["last"] and row["result"] != "partial"):
                    raise Stop("paid receipt missing or charge uncertain; no replay")
                if row["result"] == "quota" and row["last"] is None:
                    raise Stop("unknown charge; no replay")
                if row["result"] == "partial":
                    # Do not turn repeated incomplete responses into an unbounded bill.
                    attempts += 1
                if row["result"] == "rejected":
                    raise Stop("rejected request; wait for next window")
                if row["result"] in ("throttled", "server"):
                    throttled = row["result"] == "throttled"
                    if row["last"] != 0:
                        raise Stop("unknown charge; no replay")
                    attempts += 1
        while attempts < 3:
            blocked = self.check(kind)
            now = clock.get_eastern_now()
            if now >= deadline:
                raise Stop("expired pregame opportunity")
            rid = self.db.execute(
                "INSERT INTO usage(at,workflow,window,sport,kind,event,account,result) VALUES(?,?,?,?,?,?,?,'pending')",
                (
                    now.isoformat(),
                    self.workflow,
                    *identity,
                    ",".join(ids),
                    self.account,
                ),
            ).lastrowid
            # Recheck after flushing the intent; disk contention may cross tip.
            if clock.get_eastern_now() >= deadline:
                self.db.execute(
                    "UPDATE usage SET result='expired',last=0 WHERE id=?", (rid,)
                )
                raise Stop("expired pregame opportunity")
            start = time.monotonic()
            status = code = last = used = remaining = gap = body = None
            try:
                response = requests.get(
                    "https://api.the-odds-api.com/v4/sports/" + self.sport + "/" + path,
                    params={**params, "apiKey": self.key},
                    timeout=(5, 20),
                    allow_redirects=False,
                )
                status = response.status_code
                last, used, remaining = [
                    credits(response, k) for k in ("last", "used", "remaining")
                ]
                try:
                    body = response.json()
                except ValueError:
                    pass
                if isinstance(body, dict) and body.get("error_code") in (
                    "OUT_OF_USAGE_CREDITS",
                    "INVALID_KEY",
                    "MISSING_KEY",
                    "EXCEEDED_FREQ_LIMIT",
                    "INVALID_MARKET",
                    "INVALID_REGION",
                    "INVALID_EVENT_ID",
                    "INVALID_BOOKMAKERS",
                ):
                    code = body["error_code"]
                if code == "OUT_OF_USAGE_CREDITS" or status == 402:
                    result = "quota"
                elif status in (401, 403) or code in ("INVALID_KEY", "MISSING_KEY"):
                    result = "credentials"
                elif status == 429:
                    result = "throttled"
                elif status >= 500:
                    result = "server"
                elif status != 200:
                    result = "rejected"
                elif not isinstance(body, dict if kind == "props" else list):
                    result = "invalid"
                else:
                    result = "success"
            except requests.Timeout:
                result = "timeout"
            except Exception:  # noqa: BLE001 - exceptions may contain the authenticated URL
                result = "network"
            prior = self.db.execute(
                "SELECT used FROM usage WHERE id<? AND account=? ORDER BY id DESC LIMIT 1",
                (rid, self.account),
            ).fetchone()
            if (
                prior
                and prior[0] is not None
                and used is not None
                and last is not None
                and used >= prior[0] + last
            ):
                gap = used - prior[0] - last
            ms = int((time.monotonic() - start) * 1000)
            self.db.execute("BEGIN")
            self.db.execute(
                "UPDATE usage SET status=?,result=?,code=?,ms=?,last=?,used=?,remaining=?,gap=? WHERE id=?",
                (status, result, code, ms, last, used, remaining, gap, rid),
            )
            if result in ("quota", "credentials") or remaining == 0:
                self.db.execute("DELETE FROM blocked WHERE account=?", (self.account,))
                self.db.execute(
                    "INSERT INTO blocked(reason,used,remaining,account) VALUES(?,?,?,?)",
                    (
                        "credentials" if result == "credentials" else "quota",
                        used,
                        remaining,
                        self.account,
                    ),
                )
            elif (
                blocked
                and result == "success"
                and not paid
                and (
                    blocked["reason"] == "credentials"
                    or (
                        remaining
                        and (
                            remaining > (blocked["remaining"] or 0)
                            or (
                                used is not None
                                and blocked["used"] is not None
                                and used < blocked["used"]
                            )
                        )
                    )
                )
            ):
                self.db.execute("DELETE FROM blocked WHERE account=?", (self.account,))
                if (
                    self.account == "primary"
                    and remaining
                    and blocked["reason"] == "quota"
                ):
                    self.db.execute("UPDATE backup_bridge SET retired=1 WHERE id=1")
            self.db.commit()
            print(
                f"[odds] {self.account} {self.workflow} {self.window} {self.sport} {kind} HTTP={status} {result} code={code} {ms}ms last={last} used={used} remaining={remaining} unattributed={gap}",
                flush=True,
            )
            if result == "success":
                return body, rid
            attempts += 1
            throttled = result == "throttled"
            if result == "quota" and (not paid or last == 0):
                raise QuotaStop("quota")
            if remaining == 0:
                raise Stop(result)
            if result not in ("server", "throttled", "network", "timeout") or (
                paid and last != 0
            ):
                raise Stop(result)
            if attempts < 3:
                time.sleep(2**attempts)
        raise Stop("throttled" if throttled else "transient retry limit")
