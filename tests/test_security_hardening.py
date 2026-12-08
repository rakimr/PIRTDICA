import re
import time
from datetime import datetime, timedelta
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from backend import security
from backend.email_templates import welcome_email


def _request(host, scheme="https", port=None, headers=None):
    return SimpleNamespace(
        url=SimpleNamespace(hostname=host, scheme=scheme, port=port),
        headers=headers or {},
    )


def test_password_rules_block_bcrypt_truncation():
    assert security.password_problem("short") is not None
    assert security.password_problem("a" * 72) is None
    assert security.password_problem("a" * 73) is not None
    # 24 three-byte characters = 72 bytes OK; 25 = 75 bytes rejected.
    assert security.password_problem("€" * 24) is None
    assert security.password_problem("€" * 25) is not None


def test_throttle_blocks_after_limit_and_resets():
    t = security.AttemptThrottle(max_attempts=3, window_seconds=60)
    for _ in range(2):
        t.record("Coach")
    assert not t.is_blocked("coach")
    t.record("COACH")
    assert t.is_blocked("coach")
    t.reset("coach")
    assert not t.is_blocked("coach")


def test_throttle_window_expires():
    t = security.AttemptThrottle(max_attempts=1, window_seconds=0.05)
    t.record("x")
    assert t.is_blocked("x")
    time.sleep(0.08)
    assert not t.is_blocked("x")


def test_throttle_memory_is_bounded():
    t = security.AttemptThrottle(max_attempts=5, window_seconds=60, max_keys=10)
    for i in range(100):
        t.record(f"user{i}")
    assert len(t._events) <= 10


def test_trusted_base_url_ignores_forged_host(monkeypatch):
    monkeypatch.setenv("REPLIT_DOMAINS", "app.example.replit.app")
    monkeypatch.setenv("REPLIT_DEPLOYMENT", "1")
    assert security.trusted_base_url(_request("evil.com")) == "https://pirtdica.com"
    assert security.trusted_base_url(_request("pirtdica.com", scheme="http")) == "https://pirtdica.com"
    assert security.trusted_base_url(_request("app.example.replit.app")) == "https://app.example.replit.app"
    assert security.trusted_base_url(_request("localhost", port=5000)) == "https://pirtdica.com"


def test_trusted_base_url_allows_local_dev(monkeypatch):
    monkeypatch.delenv("REPLIT_DEPLOYMENT", raising=False)
    assert security.trusted_base_url(_request("localhost", "http", 5000)) == "http://localhost:5000"


def test_name_suffix_regex_is_linear_and_equivalent():
    from backend.main import normalize_name
    import unicodedata
    old = re.compile(r'\s+(Jr\.?|Sr\.?|II|III|IV)$', re.IGNORECASE)
    for name in ["Bobby Portis Jr.", "Jaren Jackson Jr", "Gary Trent  Jr.",
                 "Robert Williams III", "Kevin Porter Jr.  ", "LeBron James",
                 "Jr Smith", "Tim Hardaway Jr", "Marcus Morris Sr."]:
        assert normalize_name(name) == old.sub("", name).strip()
    hostile = "a" + " " * 50000 + "x"
    start = time.perf_counter()
    normalize_name(hostile)
    assert time.perf_counter() - start < 0.5


def test_welcome_email_escapes_username():
    _, html = welcome_email("<script>alert(1)</script>")
    assert "<script>alert(1)</script>" not in html
    assert "&lt;script&gt;" in html


def test_reset_token_cannot_be_claimed_twice():
    from backend import auth
    from backend.models import PasswordResetToken

    engine = create_engine("sqlite://")
    PasswordResetToken.__table__.create(engine)
    db = sessionmaker(bind=engine)()
    record = PasswordResetToken(
        user_id=1, token_hash="h" * 64,
        expires_at=datetime.utcnow() + timedelta(minutes=10),
    )
    db.add(record)
    db.commit()
    assert auth.claim_password_reset_token(db, record) is True
    db.commit()
    assert auth.claim_password_reset_token(db, record) is False


def test_expired_reset_token_cannot_be_claimed():
    from backend import auth
    from backend.models import PasswordResetToken

    engine = create_engine("sqlite://")
    PasswordResetToken.__table__.create(engine)
    db = sessionmaker(bind=engine)()
    record = PasswordResetToken(
        user_id=1, token_hash="e" * 64,
        expires_at=datetime.utcnow() - timedelta(minutes=1),
    )
    db.add(record)
    db.commit()
    assert auth.claim_password_reset_token(db, record) is False
