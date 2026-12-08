from types import SimpleNamespace

from fastapi.testclient import TestClient

from backend import legal, privacy
from backend.main import app


client = TestClient(app)


def test_legal_pages_render_business_facts():
    for path in ("/terms", "/privacy", "/cookies", "/refunds", "/accessibility"):
        res = client.get(path)
        assert res.status_code == 200, path
        assert legal.LEGAL_NAME in res.text
        assert legal.CONTACT_EMAIL in res.text
    terms = client.get("/terms").text
    assert "18 years old" in terms
    assert "State of New York" in terms
    assert "non-refundable" in terms
    assert "arbitration" not in terms.lower()


def test_footer_links_legal_pages_and_has_no_google_fonts():
    html = client.get("/terms").text
    for href in ('href="/terms"', 'href="/privacy"', 'href="/cookies"', 'href="/refunds"'):
        assert href in html
    assert "fonts.googleapis.com" not in html
    assert "Skip to main content" in html
    assert 'id="main"' in html


def test_register_requires_age_and_terms_boxes():
    res = client.post("/register", data={
        "username": "nocheckbox_user",
        "email": "nocheckbox@example.test",
        "password": "a-long-password-123",
    }, follow_redirects=False)
    assert res.status_code == 200
    assert "18 or older" in res.text
    page = client.get("/register").text
    assert 'name="age_confirm"' in page and 'name="accept_terms"' in page


def test_referrer_is_reduced_to_domain():
    assert privacy.referrer_domain("https://www.google.com/search?q=secret") == "www.google.com"
    assert privacy.referrer_domain("") is None
    assert privacy.referrer_domain("not a url") is None


def test_device_type_detection():
    assert privacy.device_type_from_user_agent("Mozilla/5.0 (iPhone; Mobile)") == "mobile"
    assert privacy.device_type_from_user_agent("Mozilla/5.0 (iPad; CPU OS) Mobile") == "tablet"
    assert privacy.device_type_from_user_agent("Mozilla/5.0 (Windows NT 10.0)") == "desktop"


def test_global_privacy_control_header():
    req = SimpleNamespace(headers={"sec-gpc": "1"})
    assert privacy.global_privacy_control_enabled(req)
    assert not privacy.global_privacy_control_enabled(SimpleNamespace(headers={}))


def test_track_skips_with_gpc():
    res = client.post("/api/track", json={"path": "/"},
                      headers={"Sec-GPC": "1"}, cookies={"consent_id": "x"})
    assert res.json()["status"] == "skipped"
