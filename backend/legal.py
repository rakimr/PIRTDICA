"""Business facts and policy settings shared by the legal pages, footer,
sign-up form, checkout disclosure, and analytics retention.

Change a fact here once and every page that shows it stays consistent. When the
Terms or Privacy Policy change materially, bump TERMS_VERSION and update
POLICY_EFFECTIVE_DATE so new acceptances are recorded against the new text.
"""

LEGAL_NAME = "PIRTDICA Sports Co. LLC"
BRAND_NAME = "PIRTDICA"
BUSINESS_LOCATION = "New York, USA"
GOVERNING_STATE = "New York"
CONTACT_EMAIL = "pirtdicaco@gmail.com"
SITE_URL = "https://pirtdica.com"

POLICY_EFFECTIVE_DATE = "December 8, 2026"
TERMS_VERSION = "2026-12-08"

MINIMUM_AGE = 18

# Consented page-view analytics are deleted after this many days.
ANALYTICS_RETENTION_DAYS = 365

# Problem-gambling resources shown next to sports analysis.
GAMBLING_HELP_NATIONAL = "1-800-GAMBLER"
GAMBLING_HELP_NEW_YORK = "1-877-8-HOPENY"


def plan_billing_terms(plan):
    """Plain-language auto-renewal terms for a plan dict from stripe_billing.PLANS."""
    amount = plan.get("amount", 0) / 100
    interval = plan.get("interval", "month")
    price = f"${amount:,.2f}"
    return (
        f"Your subscription renews automatically every {interval} at {price} "
        f"(plus any applicable tax) until you cancel. Cancel anytime from the "
        f"Billing page; you keep access until the end of the period you already "
        f"paid for. All charges are final and non-refundable. By subscribing you "
        f"agree to the Terms & Conditions and Refund Policy at {SITE_URL}/terms "
        f"and {SITE_URL}/refunds."
    )


def template_context():
    return {
        "legal_name": LEGAL_NAME,
        "brand_name": BRAND_NAME,
        "business_location": BUSINESS_LOCATION,
        "governing_state": GOVERNING_STATE,
        "contact_email": CONTACT_EMAIL,
        "site_url": SITE_URL,
        "effective_date": POLICY_EFFECTIVE_DATE,
        "minimum_age": MINIMUM_AGE,
        "analytics_retention_days": ANALYTICS_RETENTION_DAYS,
        "gambling_help_national": GAMBLING_HELP_NATIONAL,
        "gambling_help_new_york": GAMBLING_HELP_NEW_YORK,
    }
