"""Reproduce the portable collector's 30 requests, with no shared circuit breaker."""

from datetime import datetime, timezone
import importlib
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import time
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import pandas as pd
from scripts.collect_archetype_nba_inputs import source_specs
from scrape_play_types import PLAY_TYPES, PLAY_TYPE_LABELS, normalize_team
from scrape_team_defense_zones import transform_team_defense
from utils.archetype_inputs import import_nba_bundle
from utils.player_name_key import nba_player_name_key


def specs(season):
    result = source_specs(season)
    common = dict(season=season, season_type_all_star="Regular Season")
    result["defense"] = (
        "leaguedashteamshotlocations",
        "LeagueDashTeamShotLocations",
        dict(
            common,
            measure_type_simple="Opponent",
            distance_range="By Zone",
            per_mode_detailed="Totals",
        ),
    )
    for group in ("Offensive", "Defensive"):
        for play in PLAY_TYPES:
            result[group + "_" + play] = (
                "synergyplaytypes",
                "SynergyPlayTypes",
                dict(
                    common,
                    league_id="00",
                    per_mode_simple="PerGame",
                    player_or_team_abbreviation="T",
                    play_type_nullable=play,
                    type_grouping_nullable=group,
                ),
            )
    return result


def fetch(module, cls, parameters):
    # Use nba_api's parameter defaults, but the portable collector's HTTP path.
    endpoint = getattr(
        importlib.import_module("nba_api.stats.endpoints." + module), cls
    )
    query = endpoint(get_request=False, **parameters).parameters
    url = (
        "https://stats.nba.com/stats/" + module + "?" + urlencode(sorted(query.items()))
    )
    req = Request(
        url,
        headers={
            "Accept": "application/json",
            "Origin": "https://www.nba.com",
            "Referer": "https://www.nba.com/",
            "User-Agent": "PIRTDICA-Data-Collector/1.0",
        },
    )
    with urlopen(req, timeout=18) as response:
        payload = json.loads(response.read(12000000))
    params = payload.get("parameters") or {}
    for name in ("Season", "SeasonYear", "SeasonType"):
        if (
            isinstance(params, dict)
            and params.get(name)
            and params[name] != query.get(name)
        ):
            raise ValueError("Unexpected season returned by " + module)
    sets = payload.get("resultSets") or payload.get("resultSet")
    table = sets[0] if isinstance(sets, list) else sets
    headers, rows = table["headers"], table["rowSet"]
    if isinstance(headers[0], dict):
        group, fields = headers
        labels = [""] * group["columnsToSkip"] + [
            g for g in group["columnNames"] for _ in range(group["columnSpan"])
        ]
        headers = list(map(list, zip(labels, fields["columnNames"], strict=True)))
    if not rows or not all(len(row) == len(headers) for row in rows):
        raise ValueError("Invalid response from " + module)
    return dict(
        endpoint=module,
        parameters=parameters,
        source_fetched_at=datetime.now(timezone.utc).isoformat(),
        frame=dict(columns=headers, data=rows),
    )


def collect(season):
    records = {}
    for key, args in specs(season).items():
        if records:
            time.sleep(2)
        print("NBA.com:", key, flush=True)
        records[key] = fetch(*args)
    return records


def team_inputs(records, season):
    defense = records["defense"]
    frame = defense["frame"]
    raw = pd.DataFrame(
        frame["data"],
        columns=pd.MultiIndex.from_tuples(list(map(tuple, frame["columns"]))),
    )
    teams = transform_team_defense(raw)
    if len(teams) != 30 or teams.team_id.nunique() != 30 or teams.total_fga.min() <= 0:
        raise ValueError("Incomplete defense")
    teams["scraped_at"] = defense["source_fetched_at"]
    rows = []
    for group in ("Offensive", "Defensive"):
        for play in PLAY_TYPES:
            record = records[group + "_" + play]
            frame = record["frame"]
            data = [dict(zip(frame["columns"], r, strict=True)) for r in frame["data"]]
            if {r["TEAM_ID"] for r in data} != set(teams.team_id) or len(data) != 30:
                raise ValueError("Incomplete synergy report")
            for r in data:
                if (
                    str(r["SEASON_ID"]) != "2" + season[:4]
                    or not 1 <= r["GP"] <= 82
                    or r["TYPE_GROUPING"] != group
                    or r["PLAY_TYPE"].lower() != play.lower()
                ):
                    raise ValueError("Unexpected play type or season")
                row = {
                    col: r[col.upper()]
                    for col in (
                        "gp",
                        "poss_pct",
                        "ppp",
                        "fg_pct",
                        "ft_poss_pct",
                        "tov_poss_pct",
                        "score_poss_pct",
                        "efg_pct",
                        "pts",
                        "fgm",
                        "fga",
                        "percentile",
                    )
                }
                row.update(
                    team=normalize_team(r["TEAM_ABBREVIATION"]),
                    play_type=play,
                    play_type_label=PLAY_TYPE_LABELS[play],
                    type_grouping=group,
                    poss=int(r["POSS"]),
                    scraped_at=record["source_fetched_at"],
                )
                rows.append(row)
    return {
        "team_defense_shot_zones": teams.to_dict("records"),
        "team_play_types": rows,
    }


def prepare(records, season, database):
    if records.keys() != specs(season).keys():
        raise ValueError("Incomplete set of NBA responses")
    for key, (module, _, parameters) in specs(season).items():
        if (
            records[key]["endpoint"] != module
            or records[key]["parameters"] != parameters
        ):
            raise ValueError(f"{key}: request provenance mismatch")
    players = {k: records[k] for k in source_specs(season)}
    ids = {k: sorted(r[0] for r in v["frame"]["data"]) for k, v in players.items()}
    names = {nba_player_name_key(r[1]) for r in players["zones"]["frame"]["data"]}
    with sqlite3.connect(database) as db:
        played = {
            nba_player_name_key(n)
            for (n,) in db.execute(
                "SELECT DISTINCT player_name FROM player_game_logs WHERE game_date>=? AND min>0 AND season_type='REGULAR'",
                (season[:4] + "-10-01",),
            )
        }
    if not played or not played <= names:
        raise ValueError(
            f"Shot data missing {len(played - names)} players with minutes or no game logs"
        )
    tables = team_inputs(records, season)
    with TemporaryDirectory() as directory:
        path = Path(directory) / "players.json"
        path.write_text(
            json.dumps(
                dict(
                    format="pirtdica-archetype-nba-v1",
                    season=season,
                    season_type="Regular Season",
                    status="complete",
                    datasets=players,
                )
            )
        )
        staging = Path(directory) / "inputs.db"
        counts = import_nba_bundle(path, staging, season)
        with sqlite3.connect(staging) as db:
            db.row_factory = sqlite3.Row
            for table in counts:
                tables[table] = [dict(r) for r in db.execute("SELECT * FROM " + table)]
    for rows in tables.values():
        for row in rows:
            for col, value in row.items():
                if isinstance(value, float) and value.is_integer():
                    row[col] = int(value)
    return dict(season=season, players=ids, tables=tables)
