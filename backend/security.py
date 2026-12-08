"""Small, dependency-free security helpers for the web tier.

Design constraints (see .agents/memory/probe-protection.md):
- Never make access decisions from client IP addresses. Forwarded-for headers
  are spoofable, and shared proxies would lock out real visitors.
- Throttles are keyed by account identifiers (username / email), live in
  process memory, and are bounded so they cannot grow without limit.
"""
import os
import threading
import time
from collections import deque

# bcrypt only uses the first 72 bytes of a password. Anything longer would be
# silently truncated, so two different long passwords could unlock the same
# account. New passwords must fit inside that limit.
BCRYPT_MAX_PASSWORD_BYTES = 72
MIN_PASSWORD_LENGTH = 6


def password_problem(password):
    """Return a user-facing error for an unacceptable new password, or None."""
    value = password or ""
    if len(value) < MIN_PASSWORD_LENGTH:
        return f"Password must be at least {MIN_PASSWORD_LENGTH} characters."
    if len(value.encode("utf-8")) > BCRYPT_MAX_PASSWORD_BYTES:
        return f"Password must be {BCRYPT_MAX_PASSWORD_BYTES} characters or fewer."
    return None


class AttemptThrottle:
    """Sliding-window counter keyed by an account identifier."""

    def __init__(self, max_attempts, window_seconds, max_keys=20000):
        self.max_attempts = max_attempts
        self.window_seconds = window_seconds
        self.max_keys = max_keys
        self._events = {}
        self._lock = threading.Lock()

    @staticmethod
    def _key(identifier):
        return str(identifier or "").strip().casefold()[:254]

    def _prune(self, events, now):
        while events and now - events[0] >= self.window_seconds:
            events.popleft()

    def is_blocked(self, identifier):
        key = self._key(identifier)
        now = time.monotonic()
        with self._lock:
            events = self._events.get(key)
            if not events:
                return False
            self._prune(events, now)
            if not events:
                self._events.pop(key, None)
                return False
            return len(events) >= self.max_attempts

    def record(self, identifier):
        key = self._key(identifier)
        now = time.monotonic()
        with self._lock:
            if key not in self._events and len(self._events) >= self.max_keys:
                for stale_key in list(self._events):
                    stale = self._events[stale_key]
                    self._prune(stale, now)
                    if not stale:
                        del self._events[stale_key]
                if len(self._events) >= self.max_keys:
                    # Still full of live entries: drop the oldest key rather
                    # than letting memory grow without bound.
                    del self._events[next(iter(self._events))]
            events = self._events.setdefault(key, deque())
            self._prune(events, now)
            events.append(now)

    def reset(self, identifier):
        with self._lock:
            self._events.pop(self._key(identifier), None)


# 10 wrong passwords per username per 15 minutes, then a cool-down.
login_throttle = AttemptThrottle(max_attempts=10, window_seconds=15 * 60)
# 3 reset emails per address per 15 minutes (stops inbox flooding).
reset_email_throttle = AttemptThrottle(max_attempts=3, window_seconds=15 * 60)


_dummy_hash = None
_dummy_hash_lock = threading.Lock()


def _get_dummy_hash():
    global _dummy_hash
    if _dummy_hash is None:
        with _dummy_hash_lock:
            if _dummy_hash is None:
                from backend.auth import hash_password
                _dummy_hash = hash_password("pirtdica-timing-equalizer")
    return _dummy_hash


def burn_password_check(password):
    """Spend the same bcrypt work as a real check when no account matched, so
    response time does not reveal whether a username exists."""
    from backend.auth import verify_password
    try:
        verify_password(password or "", _get_dummy_hash())
    except Exception:
        pass


PRODUCTION_BASE_URL = "https://pirtdica.com"
_LOCAL_HOSTS = {"localhost", "127.0.0.1"}


def _allowed_public_hosts():
    hosts = {"pirtdica.com", "www.pirtdica.com"}
    for name in ("REPLIT_DOMAINS", "REPLIT_DEV_DOMAIN"):
        for host in os.environ.get(name, "").split(","):
            host = host.strip().lower()
            if host:
                hosts.add(host)
    return hosts


def trusted_base_url(request):
    """Absolute site URL for links in emails, Stripe redirects, and meta tags.

    Built from an allowlist instead of the request's Host header, so a forged
    Host header cannot plant an attacker's domain in a password-reset email,
    a checkout redirect, or a cached page.
    """
    host = (request.url.hostname or "").lower()
    if host in _allowed_public_hosts():
        return f"https://{host}"
    if host in _LOCAL_HOSTS and not os.environ.get("REPLIT_DEPLOYMENT"):
        port = request.url.port
        return f"http://{host}:{port}" if port else f"http://{host}"
    return PRODUCTION_BASE_URL


def request_is_https(request):
    return (request.url.scheme == "https"
            or request.headers.get("x-forwarded-proto", "").lower() == "https")
