"""NBA season identifiers shared by the data scrapers."""

from utils.timezone import get_eastern_now


def nba_season_start_year(on_date=None):
    """Return the season's start year (e.g. 2026 for the 2026-27 season)."""
    if on_date is None:
        on_date = get_eastern_now().date()
    elif hasattr(on_date, "date"):
        on_date = on_date.date()
    return on_date.year if on_date.month >= 10 else on_date.year - 1


def nba_api_season(on_date=None):
    """NBA API season format, such as ``2026-27``."""
    start = nba_season_start_year(on_date)
    return f"{start}-{(start + 1) % 100:02d}"


def basketball_reference_end_year(on_date=None):
    """Basketball Reference league-page year, such as ``2027``."""
    return nba_season_start_year(on_date) + 1


def nba_season_full_years(on_date=None):
    """Full-year range used by referee-stat sources, such as ``2026-2027``."""
    start = nba_season_start_year(on_date)
    return f"{start}-{start + 1}"
