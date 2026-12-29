"""
NBA season phase classification.

Classifies a game date as 'PRESEASON', 'REGULAR', or 'PLAYOFF'
(PLAYOFF includes Play-In Tournament + Playoffs proper).

Modern NBA calendar:
  - Preseason: late September to ~Oct 21
  - Regular season: ~Oct 22 to mid-April (Apr 12-14)
  - Play-In Tournament: Apr 14-19
  - Playoffs Round 1: Apr 18-22 onward
  - Finals: through mid-June

Cutoffs used (date heuristic, fallback when source feed does not provide type):
  - PRESEASON: month == 9, OR month == 10 AND day < 22
  - PLAYOFF:   month in (5, 6, 7, 8) OR (month == 4 AND day >= 13)
  - REGULAR:   everything else
"""

from datetime import date, datetime


def _coerce_date(game_date):
    """Coerce input to date, return None on failure."""
    if game_date is None:
        return None
    if isinstance(game_date, str):
        try:
            return datetime.strptime(game_date[:10], "%Y-%m-%d").date()
        except (ValueError, TypeError):
            return None
    if isinstance(game_date, datetime):
        return game_date.date()
    if isinstance(game_date, date):
        return game_date
    return None


def classify_game_date(game_date) -> str:
    """Return 'PRESEASON', 'PLAYOFF', or 'REGULAR' for the given date.

    Accepts a `date`, `datetime`, or ISO-format string ('YYYY-MM-DD').
    Returns 'REGULAR' for malformed input (safe default for backfill).
    """
    d = _coerce_date(game_date)
    if d is None:
        return 'REGULAR'

    m, day = d.month, d.day

    if m == 9:
        return 'PRESEASON'
    if m == 10 and day < (20 if d.year == 2026 else 22):
        return 'PRESEASON'

    if 5 <= m <= 8:
        return 'PLAYOFF'
    if m == 4 and day >= 13:
        return 'PLAYOFF'

    return 'REGULAR'


def is_playoff_window_active(today=None) -> bool:
    """True when today's date is in the Play-In/Playoffs window."""
    if today is None:
        today = date.today()
    return classify_game_date(today) == 'PLAYOFF'


def is_preseason_window_active(today=None) -> bool:
    """True when today's date is in the preseason window."""
    if today is None:
        today = date.today()
    return classify_game_date(today) == 'PRESEASON'


def current_playoff_window_start(today=None):
    """Return the date marking the start of the CURRENT playoff window.

    If `today` is inside a playoff window (per `is_playoff_window_active`),
    returns April 13 of that calendar year. Otherwise returns None.

    Used by the article briefing to constrain "current series" lookups so
    that historical playoff games vs the same opponent in prior postseasons
    cannot leak into series_avg_vs_opponent.
    """
    d = _coerce_date(today) if today is not None else date.today()
    if d is None or not is_playoff_window_active(d):
        return None
    return date(d.year, 4, 13)
