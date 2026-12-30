"""Today's NBA injury designations, keyed by canonical player name."""
from utils.player_name_key import nba_player_name_key
from utils.timezone import get_eastern_date_str, get_eastern_day_utc_bounds

QUESTIONABLE_PENALTY = 0.90


def players_with_status(conn, status):
    start_utc, end_utc = get_eastern_day_utc_bounds()
    rows = conn.execute(
        """SELECT player_name FROM injury_alerts WHERE status = ?
           AND ((alert_timestamp IS NOT NULL AND substr(alert_timestamp, 1, 10) = ?)
                OR (alert_timestamp IS NULL AND scraped_at >= ? AND scraped_at < ?))""",
        (status, get_eastern_date_str(), start_utc, end_utc)).fetchall()
    return {nba_player_name_key(name) for (name,) in rows}
