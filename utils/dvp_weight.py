"""Defense-vs-position matchup weight, compared within the player's position.

Positions allow very different fantasy totals (centers far more than small
forwards), so each defense is measured against the league average for that
position. The scale stays the league-wide spread across all position rows.
"""
import pandas as pd


def dvp_weights(players, dvp):
    """Return a 0.85-1.15 weight per player; 1.0 when there is no matchup row."""
    scores = dvp.drop_duplicates(["team", "position"])
    spread = scores["dvp_score"].std()
    weights = pd.Series(1.0, index=players.index)
    if not spread > 0:
        return weights
    edge = scores["dvp_score"] - scores.groupby("position")["dvp_score"].transform("mean")
    lookup = dict(zip(zip(scores["team"], scores["position"]), edge))
    found = pd.Series(
        [lookup.get(key, 0.0) for key in zip(players["opponent"], players["true_position"])],
        index=players.index, dtype=float,
    ).fillna(0.0)
    return (weights + found / spread * 0.10).clip(0.85, 1.15)
