"""Owner-approved historical classifications, never an automatic model refit."""
import hashlib
import json
from pathlib import Path
import sqlite3

import pandas as pd

from utils.current_nba_teams import apply_current_player_teams, current_player_team_map_from_sqlite
from utils.player_name_key import nba_player_name_key

FALLBACK_PATH = Path(__file__).resolve().parents[1] / "data/nba_archetype_fallback.json"


def fallback_info():
    if not FALLBACK_PATH.exists():
        return None
    payload = json.loads(FALLBACK_PATH.read_text())
    if payload.get("enabled") is not True:
        return None
    return {"season": payload["season"], "snapshot_date": payload["snapshot_date"]}


def load_fallback(path=FALLBACK_PATH):
    if not Path(path).exists():
        return None
    payload = json.loads(Path(path).read_text())
    if payload.get("enabled") is not True:
        return None
    if payload.get("format") != "pirtdica-approved-archetypes-v1":
        raise ValueError("Unsupported approved archetype fallback")
    records = payload["records"]
    digest = hashlib.sha256(json.dumps(
        records, sort_keys=True, ensure_ascii=True, allow_nan=False).encode()).hexdigest()
    if digest != payload.get("records_sha256"):
        raise ValueError("Historical archetype fallback checksum mismatch")
    frame = pd.DataFrame(records)
    from build_player_archetypes import validate_archetype_labels
    validate_archetype_labels(frame)
    keys = frame.player_name.map(nba_player_name_key)
    if keys.eq("").any() or keys.duplicated().any():
        raise ValueError("Fallback must contain one verified row per canonical player")
    if len(frame) != payload["canonical_players"]:
        raise ValueError("Historical archetype fallback coverage mismatch")
    return _with_additions(frame, Path(path).with_name("nba_archetype_additions.json"))


def _with_additions(frame, path):
    """Append roles for players the approved snapshot lacks; never override it."""
    if not path.exists():
        return frame
    extra = pd.DataFrame(json.loads(path.read_text())["records"])
    from build_player_archetypes import validate_archetype_labels
    validate_archetype_labels(extra)
    keys = extra.player_name.map(nba_player_name_key)
    if keys.duplicated().any():
        raise ValueError("Archetype additions must contain one row per player")
    extra = extra[~keys.isin(set(frame.player_name.map(nba_player_name_key)))]
    return pd.concat([frame, extra], ignore_index=True)


def install_fallback(database="dfs_nba.db", path=FALLBACK_PATH):
    frame = load_fallback(path)
    if frame is None:
        return None
    with sqlite3.connect(database) as connection:
        tables = {r[0] for r in connection.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")}
        if "player_archetypes" in tables:
            previous = {nba_player_name_key(r[0]) for r in connection.execute(
                "SELECT player_name FROM player_archetypes")}
            missing = previous - set(frame.player_name.map(nba_player_name_key))
            if missing:
                raise ValueError(f"Fallback would lose {len(missing)} classified players")
        # Never restore historical teams, player statistics, injuries or picks.
        frame = apply_current_player_teams(
            frame, current_player_team_map_from_sqlite(connection), clear_unmatched=True)
        frame.to_sql("_approved_archetype_stage", connection, if_exists="replace", index=False)
        try:
            connection.execute("BEGIN IMMEDIATE")
            connection.execute("DROP TABLE IF EXISTS player_archetypes")
            connection.execute(
                "ALTER TABLE _approved_archetype_stage RENAME TO player_archetypes")
            connection.commit()
        except Exception:
            connection.rollback()
            raise
    print(f"Using {len(frame)} classifications (approved prior season plus additions). "
          "Automatic refitting is on hold; current teams remain independently refreshed.")
    return frame
