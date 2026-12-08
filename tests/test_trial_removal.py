import asyncio
import inspect
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from jinja2 import Environment, FileSystemLoader
from starlette.requests import Request

import backend.database as database
import backend.main as main
import backend.stripe_billing as stripe_billing


def _request(query):
    return Request({
        "type": "http",
        "method": "GET",
        "scheme": "https",
        "server": ("example.test", 443),
        "path": "/subscribe",
        "root_path": "",
        "query_string": query.encode(),
        "headers": [],
    })


def test_checkout_session_never_sends_trial_configuration(monkeypatch):
    checkout_calls = []
    client = SimpleNamespace(
        Customer=SimpleNamespace(retrieve=lambda customer_id: SimpleNamespace(id=customer_id)),
        checkout=SimpleNamespace(
            Session=SimpleNamespace(
                create=lambda **kwargs: checkout_calls.append(kwargs)
                or SimpleNamespace(id="cs_test", url="https://checkout.test/session")
            )
        ),
    )
    user = SimpleNamespace(
        id=12,
        username="subscriber",
        email="subscriber@example.test",
        stripe_customer_id="cus_existing",
    )
    monkeypatch.setattr(stripe_billing, "get_stripe_client", lambda: client)
    monkeypatch.setattr(stripe_billing, "ensure_product_and_price", lambda plan: "price_paid")

    session, customer_id = stripe_billing.create_checkout_session(
        user,
        success_url="https://example.test/success",
        cancel_url="https://example.test/cancel",
        plan_key="bundle",
    )

    assert session.id == "cs_test"
    assert customer_id == "cus_existing"
    assert checkout_calls == [{
        "customer": "cus_existing",
        "payment_method_types": ["card"],
        "line_items": [{"price": "price_paid", "quantity": 1}],
        "mode": "subscription",
        "success_url": "https://example.test/success",
        "cancel_url": "https://example.test/cancel",
        "metadata": {"user_id": "12", "plan": "bundle"},
        "custom_text": {"submit": {"message": stripe_billing.plan_billing_terms(stripe_billing.PLANS["bundle"])}},
    }]
    disclosure = checkout_calls[0]["custom_text"]["submit"]["message"]
    assert len(disclosure) <= 1200
    assert "renews automatically every month at $60.00" in disclosure
    assert "non-refundable" in disclosure
    assert "trial" not in disclosure.lower()
    assert "trial_days" not in inspect.signature(
        stripe_billing.create_checkout_session
    ).parameters


def test_subscribe_ignores_legacy_trial_query_params(monkeypatch):
    checkout_calls = []
    user = SimpleNamespace(
        id=4,
        username="paid-user",
        email="paid@example.test",
        stripe_customer_id="cus_paid",
    )
    db = SimpleNamespace(commit=lambda: None)

    monkeypatch.setattr(main, "get_current_user", lambda request, db: user)
    monkeypatch.setattr(stripe_billing, "_load_stripe_keys", lambda: {"secret": "configured"})
    monkeypatch.setattr(stripe_billing, "get_user_active_plans", lambda db, user_id: [])

    def fake_checkout(*args, **kwargs):
        checkout_calls.append(kwargs)
        return SimpleNamespace(url="https://checkout.test/paid"), "cus_paid"

    monkeypatch.setattr(stripe_billing, "create_checkout_session", fake_checkout)

    response = asyncio.run(main.subscribe_page(
        _request("plan=picks&trial=0&trial_days=30&trial_period_days=90"),
        db,
    ))

    assert response.status_code in (302, 303, 307)
    assert response.headers["location"] == "https://checkout.test/paid"
    assert checkout_calls == [{
        "success_url": (
            # Unknown Host headers never reach Stripe redirects.
            "https://pirtdica.com/subscribe/success"
            "?session_id={CHECKOUT_SESSION_ID}&plan=picks"
        ),
        "cancel_url": "https://pirtdica.com/articles",
        "plan_key": "picks",
    }]


def test_templates_have_no_trial_acquisition_copy_or_links():
    forbidden = (
        "trial_eligible",
        "trial_days",
        "trial=0",
        "skip trial",
        "start 7-day free trial",
        "first 7 days free",
        "$0 today",
    )
    for template in Path("templates").glob("*.html"):
        contents = template.read_text().lower()
        for phrase in forbidden:
            assert phrase not in contents, f"{phrase!r} remains in {template}"


def test_pricing_cards_render_paid_subscribe_buttons_even_with_old_context():
    template = Environment(
        loader=FileSystemLoader("templates"),
        autoescape=True,
    ).get_template("pricing_cards.html")

    from backend.legal import template_context
    rendered = template.render(user=SimpleNamespace(id=1), trial_eligible=True, legal=template_context())

    assert rendered.count(">Subscribe</a>") == 3
    assert "trial" not in rendered.lower()
    assert "trial=" not in rendered


def test_trialing_subscriptions_do_not_grant_access_but_remain_manageable():
    trial_user = SimpleNamespace(
        subscription_status="trialing",
        subscription_plan="bundle",
    )
    assert not stripe_billing.has_picks_access(trial_user)
    assert not stripe_billing.has_statpack_access(trial_user)
    assert "trialing" not in stripe_billing.ENTITLED_STATUSES
    assert "trialing" in stripe_billing.SUBSCRIPTION_MANAGEMENT_STATUSES


@pytest.mark.parametrize("subscription_id", ["sub_paid", "manual_bundle_owner_grant"])
def test_active_paid_or_admin_granted_subscription_grants_access(subscription_id):
    paid_user = SimpleNamespace(
        subscription_status="active",
        subscription_plan="bundle",
        stripe_subscription_id=subscription_id,
    )
    assert stripe_billing.has_picks_access(paid_user)
    assert stripe_billing.has_statpack_access(paid_user)


@pytest.mark.parametrize("payment_status", ["unpaid", "no_payment_required", None])
def test_checkout_return_does_not_activate_unpaid_session(monkeypatch, payment_status):
    user = SimpleNamespace(id=12, username="subscriber", stripe_customer_id="cus_existing")
    session = SimpleNamespace(
        payment_status=payment_status,
        subscription="sub_not_paid",
        customer="cus_not_paid",
        metadata={"user_id": "12"},
    )
    client = SimpleNamespace(
        checkout=SimpleNamespace(Session=SimpleNamespace(retrieve=lambda session_id: session))
    )
    monkeypatch.setattr(main, "get_current_user", lambda request, db: user)
    monkeypatch.setattr(stripe_billing, "get_stripe_client", lambda: client)

    def unexpected_activation(*args, **kwargs):
        pytest.fail("An unpaid checkout must not activate a subscription")

    monkeypatch.setattr(stripe_billing, "resolve_plan_from_subscription", unexpected_activation)
    response = asyncio.run(main.subscribe_success(
        _request("session_id=cs_unpaid&plan=bundle"), SimpleNamespace()
    ))

    assert response.headers["location"] == "/billing"
    assert user.stripe_customer_id == "cus_existing"


@pytest.mark.parametrize("payment_status", ["unpaid", "no_payment_required", None])
def test_checkout_webhook_does_not_activate_unpaid_session(monkeypatch, payment_status):
    queries = []

    def unexpected_query(*args, **kwargs):
        queries.append(args)
        raise AssertionError("An unpaid checkout must not update access")

    db = SimpleNamespace(query=unexpected_query, close=lambda: None, rollback=lambda: None)
    event = SimpleNamespace(
        id="evt_unpaid",
        type="checkout.session.completed",
        data=SimpleNamespace(object={
            "customer": "cus_unpaid",
            "subscription": "sub_unpaid",
            "payment_status": payment_status,
            "metadata": {"user_id": "12", "plan": "bundle"},
        }),
    )

    async def body():
        return b"{}"

    monkeypatch.setattr(database, "SessionLocal", lambda: db)
    monkeypatch.setattr(stripe_billing, "construct_webhook_event", lambda *args: event)
    response = asyncio.run(main.stripe_webhook(SimpleNamespace(body=body, headers={})))

    assert json.loads(response.body) == {"received": True}
    assert queries == []


def test_checkout_paid_state_is_explicit():
    assert stripe_billing.checkout_session_is_paid({"payment_status": "paid"})
    assert stripe_billing.checkout_session_is_paid(SimpleNamespace(payment_status="paid"))


def test_paid_checkout_return_still_processes_subscription(monkeypatch):
    user = SimpleNamespace(id=12, username="subscriber", stripe_customer_id="cus_existing")
    session = SimpleNamespace(
        payment_status="paid", subscription="sub_paid", customer="cus_paid",
        metadata={"user_id": "12"},
    )
    sub = SimpleNamespace(id="sub_paid", status="active")
    client = SimpleNamespace(
        checkout=SimpleNamespace(Session=SimpleNamespace(retrieve=lambda session_id: session))
    )
    synced, commits = [], []
    monkeypatch.setattr(main, "get_current_user", lambda request, db: user)
    monkeypatch.setattr(stripe_billing, "get_stripe_client", lambda: client)
    monkeypatch.setattr(stripe_billing, "resolve_plan_from_subscription",
                        lambda *args: (sub, "bundle"))
    monkeypatch.setattr(stripe_billing, "get_subscription_period_end", lambda sub: None)
    monkeypatch.setattr(stripe_billing, "upsert_user_subscription",
                        lambda *args: (None, False))
    monkeypatch.setattr(stripe_billing, "sync_user_subscription_fields",
                        lambda *args: synced.append(args))
    monkeypatch.setattr(stripe_billing, "cancel_individual_subs_for_bundle", lambda *args: [])
    monkeypatch.setattr(stripe_billing, "cancel_duplicate_plan_subs", lambda *args: [])
    db = SimpleNamespace(commit=lambda: commits.append(True))

    response = asyncio.run(main.subscribe_success(
        _request("session_id=cs_paid&plan=bundle"), db
    ))

    assert response.headers["location"] == "/"
    assert user.stripe_customer_id == "cus_paid"
    assert len(synced) == 1
    assert commits == [True]