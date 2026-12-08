# PIRTDICA SPORTS CO. - NBA DFS Platform

## Overview
PIRTDICA SPORTS CO. offers an NBA Daily Fantasy Sports (DFS) platform focused on accurate player projections through advanced analytics like sophisticated player archetype classification and salary-tier volatility modeling. Its core purpose is to provide a skill-based esports competition platform, moving beyond traditional gambling. Key features include a "Beat the House" game using Monte Carlo simulation, competitive play against AI, and a single-currency economy (Coach Coin) earned through gameplay. The platform aims to establish a new standard for competitive fantasy sports with a business vision to capture market share in competitive fantasy sports and esports.

## User Preferences
Preferred communication style: Simple, everyday language.
Grading is internal-only: no user-facing pick-grading displays anywhere on the site. Grades exist solely to feed Claude's pick-feedback records. Ask before re-adding any public grading/W-L display.
Auto-push to GitHub: Always push changes to GitHub at the end of every task using Replit's GitHub connector OAuth token.
Daily auto-push: `run_daily_update.py` automatically commits and pushes pipeline data (CSVs, chart images) to GitHub after each run, keeping the live site current. Standalone `push_to_github.py` can also be run manually.
Production hosting: Replit Reserved VM serves both the FastAPI web tier (uvicorn :5000) and the four schedulers via `start_production.sh` // custom domain `pirtdica.com` points at the Reserved VM // pushes to GitHub no longer trigger a separate deploy hook (Render was retired April 2026; the Reserved VM is the single source of truth for production).
Scheduler env gate: All four schedulers (`scheduler_pregame.py`, `scheduler_charts.py`, `scheduler_postgame.py`, `scheduler_props.py`) check `SCHEDULERS_ENABLED=1` at startup and exit cleanly otherwise. The Reserved VM launcher (`start_production.sh`) sets the gate and is the single source of truth for live runs.
Scheduler visibility: `start_production.sh` tees each scheduler's stdout/stderr to BOTH the local file (`/tmp/pirtdica_logs/<name>.log`) AND the deployment's stdout (so `fetch_deployment_logs` shows live activity prefixed with `[scheduler_name]`). `set -m` puts each backgrounded subshell in its own process group so SIGTERM cleanup reaches supervisor+python+awk+tee on graceful shutdown. Admin-only `/admin/scheduler-status` endpoint + the "Scheduler Status (Reserved VM)" card on `/admin` show per-scheduler log freshness, state JSON, and a tail of the last 40 log lines, with a 15s auto-refresh toggle.
Launcher resilience: `start_production.sh` runs each scheduler under a SUPERVISOR loop that auto-restarts it (after `SCHEDULER_RESTART_DELAY`, default 15s) if it exits or crashes, and the script waits ONLY on the uvicorn web PID (`wait "$WEB_PID"`), not `wait -n`. The deployment's health/readiness is therefore tied to the web tier alone // a scheduler crash during the publish readiness probe can no longer tear down uvicorn and fail the health check. Previously a shared `wait -n` meant any single scheduler exit fired `cleanup` and killed the web server, which caused publishes to never become ready. If uvicorn itself exits, `cleanup` runs and the platform restarts the VM.
Do NOT push to GitHub: `articles/` directory and conversation logs. These are local-only and must never be committed or pushed.
Visual aesthetic for tables/cards/charts: PIRTDICA is a LIGHT theme. When building any table, card, or chart, mirror the existing `.standings-table` pattern in `static/css/style.css` and use the `:root` CSS variables (`--bg`/`--bg-card`/`--bg-input`, `--text`/`--text-muted`, `--border`, `--primary` near-black header bars, `--wnba-accent` orange for WNBA accents). Font is `'Marvel', sans-serif`. Never hardcode dark backgrounds or light text, and never invent new colors // dark-on-light caused invisible content once. Cards: `--bg-card` bg, `1px solid var(--border)`, `border-radius: 12px`; header bar `--primary` bg + white uppercase text; status colors green `#15803d` / red `#b91c1c`.

## System Architecture
The system utilizes an ETL pattern, staging data in SQLite and storing operational data in PostgreSQL. Core projection models include minutes projection and usage-based FPPM adjustment. Advanced analytics are driven by Phillips Archetype Classification v2 and a Salary-Tier Volatility Model. A Ceiling/Floor Model generates projection distributions, while Blended DVP and DVA systems provide dynamic matchup ratings. A Team Incentive Score adjusts volatility, and a Prop Trend Analysis Modal offers OVER/UNDER calls. The Context Engine v2 dynamically adjusts projections using various factors.

Data sourcing includes game date filtering via The Odds API, team resolution using ESPN depth charts, and API resilience with circuit breaker patterns and cached data fallbacks for NBA.com and Basketball Reference. Injury status reconciliation prioritizes ESPN with RotoGrinders overrides and FanDuel slate cross-referencing.

Lineup optimization uses PuLP for linear programming and a Monte Carlo optimizer. The platform features "Beat the House" and "Coach vs Coach" competitive play with a lobby, coin escrow, and live scoring.

The web platform is built with FastAPI (Python) for the backend, SQLAlchemy for ORM, and Jinja2 templates with custom CSS for the frontend. The single-currency system (Coach Coin) supports a Play-to-Earn (P2E) model focused on Identity, Prestige, Access, and Analytics, strictly avoiding pay-to-win. Monetization relies on rake on H2H competitions, cosmetic sales, and Stripe subscriptions. Stripe integration manages subscription tiers, webhooks, and customer portals, with Resend for notifications. There is no free trial (owner decision, Dec 2026): Checkout charges immediately, and `trialing` remains in `ENTITLED_STATUSES` only for legacy subscriptions. Checkout shows an auto-renewal/cancellation/no-refund disclosure via `custom_text.submit` built from `backend/legal.plan_billing_terms`. Billing/profile show only the standard "Renews <date>" like any subscription. Manual subscription granting is available via an admin panel. Stripe SDK 15.x defaults to API version 2025-09-30+ which moved `current_period_end` from the Subscription object onto `subscription.items.data[i].current_period_end`; `backend/stripe_billing.get_subscription_period_end(sub)` reads the new location with a fallback to the legacy top-level field, and is used by every activation/renewal/recovery callsite (subscribe_success, /stripe/webhook, /billing/recover, /billing auto-recovery).

The player archetype system includes 11 archetypes classified by Phillips Archetype Classification v2. The projection philosophy, "Minimal Viable Elite (MVE)", balances predictive signal with complexity.

Static asset serving on the Reserved VM uses a custom EIO-resilient handler (`backend/static_handler.CachedStaticFiles`) instead of `fastapi.staticfiles.StaticFiles`. The default StaticFiles streams via sendfile/aiofiles and is vulnerable to transient `[Errno 5] Input/output error` on the Reserved VM filesystem (which produced unstyled "metadata-only" pages). The custom handler caches file bytes in memory keyed on (mtime_ns, size), retries OS calls on EIO with a short backoff, falls back to the stale cached copy when reads fail, and returns 503 with Retry-After only when nothing is cached. Cache-Control is `public, max-age=300`. It also tolerates Starlette Mount path-stripping differences by deduping a redundant leading `static/` segment. Memory cost is bounded by the static dir size (~18 MB).

A chart screenshot infrastructure uses Playwright. Article header images are generated via Pillow. The Articles page displays daily HIGH Confidence Props analysis. Article generation uses a three-tier system: Claude Analyst (primary), statistical model + Claude narrator (fallback), and a rule-based template engine (final fallback). Official-pick grading runs nightly and stores results in PostgreSQL (`wnba_daily_pick_grades` / `daily_pick_grades`) for the internal Claude pick-feedback loop ONLY — the subscriber-facing grading report was removed from /articles by owner decision (Aug 2026). A separate internal `prop_recommendation_outcomes` archive stores the latest pre-tip recommendation for each league/slate/player/stat across confidence bands; `grade_prop_recommendations.py` grades saved rows from game logs, and `report_prop_outcomes.py` summarizes by season, confidence, and stat. Missing or ambiguous game-log rows remain unresolved; pushes and confirmed no-minute rows are excluded from hit-rate denominators. Never expose these internal grades publicly without the owner's approval. All ESPN JSON fetches go through `utils/espn_fetch.espn_get_json` (default client UA + curl fallback); ESPN 403s spoofed "Mozilla/5.0" UAs since Aug 2026.

The Stat-Specific Projection Engine generates projected values, supported by Role Change Detection, a Probabilistic Minutes Model, and an Opportunity-Based Rebound Model. A Composite Score ranks prop recommendations. Playoff awareness is integrated throughout the system, adjusting data lookups, weighting, and article generation logic based on the season phase.

Pipeline resilience features include robust ESPN depth chart scraping with retries and fallbacks, a synthesized MPG-based fallback rotation, and guarded `nlargest` calls in `player_value.py` to prevent pipeline failures. B2B fatigue features compute per-team rest, integrating into ML adjustments, composite scores, and article generation. The Composite Score includes line-movement modifiers based on total drift, last-hour drift, and move-pattern bonuses. The Usage Redistribution Model v2 uses hierarchical, archetype-weighted redistribution for vacated usage, MPG, and archetypes of OUT players. Prop recommendations require actual sportsbook lines, with HIGH Confidence classification adhering to strict criteria, including hit rate, CV, last-5 average, DVA/DVP support, and implied team total support.

Avatar & Identity Design follows "Strategic Minimalism meets Editorial Sports Design" with specific design rules and an accent palette. Cookie consent and analytics tracking are implemented with `PageView` and `CookieConsent` models, a fixed cookie banner, and a `/cookie-settings` page, storing only path, referrer domain, device type, and consent ID (no IP, user agent, or user ID); Global Privacy Control is honored and page views are purged after 365 days (`backend/privacy.py`). Legal pages (/terms, /privacy, /cookies, /refunds, /accessibility) pull business facts from `backend/legal.py` (PIRTDICA Sports Co. LLC, New York, 18+, no refunds, NY governing law); bump `TERMS_VERSION` when terms change materially. Sign-up requires 18+ and Terms checkboxes, recorded in `terms_acceptances`. Fonts and Chart.js are self-hosted under `static/vendor/`.

## External Dependencies

### Web Scraping Targets
- ESPN: Depth charts
- RotoGrinders, FantasyPros: Player lineups, injury alerts, FanDuel salaries
- TeamRankings: Game odds/spreads
- HashtagBasketball: Defense vs Position stats
- Basketball Reference: Player stats, historical game logs
- NBA.com Stats API: Player game logs, stats, hustle stats
- NBAStuffer: Historical referee statistics
- SportsDatabase: Historic betting lines
- FantasyTeamAdvice.com: FanDuel NBA ownership data

### APIs
- The Odds API: Player prop lines (FanDuel)
- plaintextsports.com/nba: Live scoring data
- Resend API: Email service
- Anthropic: Claude AI (via Replit AI Integrations)

### Databases
- SQLite: Staging database (dfs_nba.db)
- PostgreSQL: Production database
- Supabase: Used for syncing platform tables