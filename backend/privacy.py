"""Data-minimization helpers for consented page-view analytics.

The Privacy Policy promises that analytics store only the page, the referring
site's domain, the device type, and the random consent ID, and that records are
deleted after ANALYTICS_RETENTION_DAYS. These helpers enforce both promises.
"""
import threading
import time
from datetime import datetime, timedelta
from urllib.parse import urlsplit

from backend.legal import ANALYTICS_RETENTION_DAYS

_MAINTENANCE_INTERVAL_SECONDS = 24 * 3600
_last_maintenance = 0.0
_maintenance_lock = threading.Lock()


def referrer_domain(referrer):
    """Reduce a referrer URL to its host name, dropping path and query string,
    which can carry search terms or personal tokens."""
    if not referrer:
        return None
    try:
        host = urlsplit(str(referrer).strip()).hostname
    except ValueError:
        return None
    return host[:255] if host else None


def device_type_from_user_agent(user_agent):
    ua = (user_agent or "").lower()
    if "ipad" in ua or "tablet" in ua:
        return "tablet"
    if "mobile" in ua or "android" in ua or "iphone" in ua:
        return "mobile"
    return "desktop"


def global_privacy_control_enabled(request):
    return request.headers.get("sec-gpc", "").strip() == "1"


def enforce_analytics_retention(db):
    """Delete expired page views and strip fields we no longer collect.

    Returns (deleted_rows, scrubbed_rows). Commits on success.
    """
    from backend.models import PageView

    cutoff = datetime.utcnow() - timedelta(days=ANALYTICS_RETENTION_DAYS)
    deleted = db.query(PageView).filter(PageView.created_at < cutoff).delete(
        synchronize_session=False)

    scrubbed = 0
    legacy_rows = db.query(PageView).filter(
        (PageView.ip_hash.isnot(None))
        | (PageView.user_agent.isnot(None))
        | (PageView.user_id.isnot(None))
        | (PageView.referrer.like("%/%"))
    ).all()
    for row in legacy_rows:
        row.ip_hash = None
        row.user_agent = None
        row.user_id = None
        row.referrer = referrer_domain(row.referrer)
        scrubbed += 1
    db.commit()
    return deleted, scrubbed


def maybe_run_analytics_maintenance(session_factory, force=False):
    """Run retention at most once per day per process, without blocking."""
    global _last_maintenance
    now = time.monotonic()
    with _maintenance_lock:
        if not force and _last_maintenance and now - _last_maintenance < _MAINTENANCE_INTERVAL_SECONDS:
            return False
        _last_maintenance = now

    def _run():
        db = session_factory()
        try:
            deleted, scrubbed = enforce_analytics_retention(db)
            if deleted or scrubbed:
                print(f"[Privacy] Analytics retention: deleted {deleted} expired page views, "
                      f"minimized {scrubbed} older records")
        except Exception as e:
            db.rollback()
            print(f"[Privacy] Analytics retention failed: {e}")
        finally:
            db.close()

    threading.Thread(target=_run, daemon=True).start()
    return True
