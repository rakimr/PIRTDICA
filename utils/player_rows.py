"""DataFrame helpers for keeping one canonical row per NBA player identity."""

import pandas as pd

from utils.player_name_key import nba_player_name_key


def collapse_player_alias_rows(
    frame,
    *,
    name_column="player_name",
    key_column="norm_name",
    group_columns=(),
    preferred_names=None,
    normalizer=nba_player_name_key,
    recency_column="scraped_at",
):
    """Collapse alias rows, prefer the canonical spelling, and coalesce blanks.

    Conflicting non-empty values are not added or averaged: the preferred-name
    row wins, then the newest row, then the most complete row. Missing values
    are filled from the remaining aliases in that same priority order.
    """
    if frame is None:
        return pd.DataFrame(columns=[name_column, key_column, *group_columns])

    result = frame.copy()
    if name_column not in result.columns:
        raise KeyError(f"Missing player-name column: {name_column}")
    if key_column not in result.columns:
        result[key_column] = ""
    result[key_column] = result[name_column].map(normalizer)

    group_columns = list(group_columns)
    missing_group_columns = [column for column in group_columns if column not in result.columns]
    if missing_group_columns:
        raise KeyError(f"Missing player grouping columns: {missing_group_columns}")

    original_columns = list(result.columns)
    result["_identity_group"] = result[key_column]
    blank_keys = result[key_column].eq("")
    result.loc[blank_keys, "_identity_group"] = [
        f"__unnamed_{index}" for index in result.index[blank_keys]
    ]

    preferred_names = preferred_names or {}
    preferred = result[key_column].map(preferred_names)
    result["_preferred_name_match"] = preferred.notna() & preferred.ne("") & (
        result[name_column].astype(str).str.strip().eq(preferred)
    )
    if recency_column in result.columns:
        result["_recency_rank"] = pd.to_datetime(
            result[recency_column], errors="coerce", utc=True
        )
    else:
        result["_recency_rank"] = pd.NaT
    result["_completeness_rank"] = result[original_columns].notna().sum(axis=1)

    result = result.sort_values(
        ["_preferred_name_match", "_recency_rank", "_completeness_rank"],
        ascending=[False, False, False],
        kind="stable",
        na_position="last",
    )
    if result.empty:
        return result[original_columns].copy()
    # In stable priority order, first() selects the first non-null value
    # independently per column, without constructing a Series per appearance.
    grouping_columns = [*group_columns, "_identity_group"]
    rows = result.groupby(
        grouping_columns, sort=False, dropna=False, observed=True
    ).first().reset_index()[original_columns]
    if preferred_names:
        preferred = rows[key_column].map(preferred_names)
        mask = preferred.notna() & preferred.ne("")
        rows.loc[mask, name_column] = preferred[mask]
    return rows
