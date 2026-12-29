import os
import sys
import sqlite3
import pandas as pd
from sqlalchemy import text
from utils.nba_snapshot import KEYS as PROTECTED_NBA_FEEDS
from utils.db_connection import create_runtime_engine
from sqlalchemy.orm import sessionmaker

SUPABASE_URL = os.environ.get("SUPABASE_DATABASE_URL")
DATABASE_URL = os.environ.get("DATABASE_URL")

SYNC_URL = SUPABASE_URL or DATABASE_URL
if not SYNC_URL:
    print("ERROR: Neither SUPABASE_DATABASE_URL nor DATABASE_URL is set")
    sys.exit(1)

if SUPABASE_URL:
    print("Syncing to Supabase PostgreSQL")
else:
    print("Syncing to local PostgreSQL (DATABASE_URL)")

engine = create_runtime_engine(SYNC_URL)
Session = sessionmaker(bind=engine)

SQLITE_DB = "dfs_nba.db"
OUTCOME_ARCHIVE_FAILED = False

CSV_TABLE_MAP = {
    "dfs_players.csv": "dfs_players_live",
    "dfs_players_valued.csv": "dfs_players_live",
    "prop_recommendations.csv": "prop_recommendations_live",
    "wnba_prop_recommendations.csv": "wnba_prop_recommendations_live",
    "targeted_plays.csv": "targeted_plays_live",
    "ownership_projections.csv": "ownership_projections_live",
}

SQLITE_TABLE_MAP = {
    "nba_player_teams": "nba_player_teams_live",
    "player_salaries": "player_salaries_live",
    "injury_alerts": "injury_alerts_live",
    "player_archetypes": "player_archetypes_live",
    "player_per100": "player_per100_live",
    "player_positions": "player_positions_live",
    "player_stats": "player_stats_live",
    "player_stats_coverage": "player_stats_coverage_live",
    "player_game_logs": "player_game_logs_live",
    "player_shot_zones": "player_shot_zones_live",
    "player_shot_creation": "player_shot_creation_live",
    "player_hustle_stats": "player_hustle_stats_live",
    "dva_stats": "dva_stats_live",
    "archetype_profiles": "archetype_profiles_live",
    "team_defense_shot_zones": "team_defense_shot_zones_live",
    "team_play_types": "team_play_types_live",
    "player_headshots": "player_headshots_live",
    "game_odds": "game_odds_live",
    "player_measurements": "player_measurements_live",
    "matchup_history": "matchup_history_live",
    "archetype_matchup_profiles": "archetype_matchup_profiles_live",
    "team_standings": "team_standings_live",
    "wnba_games": "wnba_games_live",
    "wnba_props": "wnba_props_live",
    "wnba_standings": "wnba_standings_live",
    "wnba_slump_risk": "wnba_slump_risk_live",
    "wnba_player_shot_zones": "wnba_player_shot_zones_live",
    "wnba_team_defense_shot_zones": "wnba_team_defense_shot_zones_live",
    "wnba_team_offense_shot_zones": "wnba_team_offense_shot_zones_live",
}


def create_tables():
    from backend.models import Base
    Base.metadata.create_all(engine)
    print("PostgreSQL tables created/verified.")


def _pandas_dtype_to_pg(dtype):
    dtype_str = str(dtype)
    if dtype_str in ('float64', 'float32'):
        return 'DOUBLE PRECISION'
    elif dtype_str == 'int64':
        return 'BIGINT'
    elif dtype_str == 'int32':
        return 'INTEGER'
    elif dtype_str in ('bool', 'boolean'):
        return 'BOOLEAN'
    else:
        return 'TEXT'


def _add_missing_columns(conn, pg_table, df, pg_cols, source_cols):
    missing_cols = source_cols - pg_cols
    if not missing_cols:
        return pg_cols
    for col in sorted(missing_cols):
        pg_type = _pandas_dtype_to_pg(df[col].dtype)
        conn.execute(text(f'ALTER TABLE {pg_table} ADD COLUMN IF NOT EXISTS "{col}" {pg_type}'))
    print(f"  Added {len(missing_cols)} new columns to {pg_table}: {sorted(missing_cols)}")
    return pg_cols | missing_cols


def _calc_batch_size(num_cols):
    max_params = 400
    batch = max(1, max_params // max(num_cols, 1))
    return min(batch, 50)


def _insert_rows(conn, pg_table, df, common_cols):
    batch_size = _calc_batch_size(len(common_cols))
    num_cols = len(common_cols)
    col_list = ", ".join(common_cols)
    total = len(df)
    inserted = 0

    for i in range(0, total, batch_size):
        chunk = df.iloc[i:i + batch_size]
        chunk_size = len(chunk)
        value_groups = []
        params = {}
        for row_idx, (_, row) in enumerate(chunk.iterrows()):
            row_placeholders = []
            for j, col in enumerate(common_cols):
                key = f"p{row_idx}_{j}"
                row_placeholders.append(f":{key}")
                val = row[col]
                if pd.isna(val):
                    params[key] = None
                else:
                    params[key] = val
            value_groups.append(f"({', '.join(row_placeholders)})")
        values_sql = ", ".join(value_groups)
        conn.execute(
            text(f"INSERT INTO {pg_table} ({col_list}) VALUES {values_sql}"),
            params
        )
        inserted += chunk_size
        if total > 500 and inserted % 1000 == 0:
            print(f"    ... {inserted}/{total} rows inserted")


def _delete_rows_being_replaced(conn, pg_table, df):
    """Replace only slate dates included in a dated recommendation export."""
    recommendation_tables = {
        "prop_recommendations_live",
        "wnba_prop_recommendations_live",
    }
    if pg_table in recommendation_tables and "game_date" in df.columns:
        dates = sorted({
            str(value).strip()
            for value in df["game_date"].dropna().tolist()
            if str(value).strip()
        })
        for game_date in dates:
            conn.execute(
                text(f"DELETE FROM {pg_table} WHERE game_date = :game_date"),
                {"game_date": game_date},
            )
        return
    conn.execute(text(f"DELETE FROM {pg_table}"))


def sync_csv(csv_path, pg_table):
    global OUTCOME_ARCHIVE_FAILED
    if not os.path.exists(csv_path):
        print(f"  SKIP: {csv_path} not found")
        return 0

    try:
        df = pd.read_csv(csv_path)
        if df.empty:
            if pg_table in {
                "prop_recommendations_live",
                "wnba_prop_recommendations_live",
            }:
                print(f"  Preserved {pg_table}: recommendation export is empty")
            else:
                print(f"  SKIP: {csv_path} is empty")
            return 0

        df.columns = [c.strip().lower() for c in df.columns]

        inf_cols = df.select_dtypes(include=['float64', 'float32']).columns
        for col in inf_cols:
            df[col] = df[col].replace([float('inf'), float('-inf')], None)

        with engine.begin() as conn:
            pg_cols_result = conn.execute(text(
                f"SELECT column_name FROM information_schema.columns WHERE table_name = '{pg_table}' AND column_name NOT IN ('id', 'updated_at')"
            ))
            pg_cols = {row[0] for row in pg_cols_result}

            csv_cols = set(df.columns)
            pg_cols = _add_missing_columns(conn, pg_table, df, pg_cols, csv_cols)
            common_cols = list(csv_cols & pg_cols)

            if not common_cols:
                print(f"  WARN: No matching columns for {csv_path} -> {pg_table}")
                return 0

            df_filtered = df[common_cols]
            df_filtered = df_filtered.where(pd.notnull(df_filtered), None)

            _delete_rows_being_replaced(conn, pg_table, df_filtered)
            _insert_rows(conn, pg_table, df_filtered, common_cols)

        count = len(df_filtered)
        print(f"  OK: {csv_path} -> {pg_table} ({count} rows)")
        if pg_table in {
            "prop_recommendations_live",
            "wnba_prop_recommendations_live",
        }:
            league = "nba" if pg_table == "prop_recommendations_live" else "wnba"
            try:
                from utils.prop_outcome_tracking import archive_recommendations
                archive_recommendations(
                    df_filtered,
                    league,
                    engine,
                    db_path=SQLITE_DB,
                )
            except Exception as archive_error:
                OUTCOME_ARCHIVE_FAILED = True
                print(
                    f"  ERROR: {league.upper()} recommendation outcome archive failed: "
                    f"{archive_error}"
                )
        return count
    except Exception as e:
        print(f"  ERROR syncing {csv_path}: {e}")
        return 0


def sync_sqlite_table(sqlite_table, pg_table):
    if sqlite_table in PROTECTED_NBA_FEEDS or pg_table.removesuffix('_live') in PROTECTED_NBA_FEEDS:
        print(f"  PROTECTED: {sqlite_table} is published only by refresh_nba_snapshot.py")
        return 0
    if not os.path.exists(SQLITE_DB):
        print(f"  SKIP: {SQLITE_DB} not found")
        return 0

    try:
        sconn = sqlite3.connect(SQLITE_DB)
        tables = [r[0] for r in sconn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()]
        if sqlite_table not in tables:
            print(f"  SKIP: SQLite table '{sqlite_table}' not found")
            sconn.close()
            return 0

        df = pd.read_sql_query(f"SELECT * FROM {sqlite_table}", sconn)
        sconn.close()

        if df.empty:
            if sqlite_table == "injury_alerts":
                with engine.begin() as conn:
                    table_exists = conn.execute(text(
                        f"SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_name = '{pg_table}')"
                    )).scalar()
                    if table_exists:
                        conn.execute(text(f"DELETE FROM {pg_table}"))
                        print(f"  OK: {sqlite_table} -> {pg_table} (cleared; no live alerts)")
                return 0
            print(f"  SKIP: SQLite table '{sqlite_table}' is empty")
            return 0

        df.columns = [c.strip().lower() for c in df.columns]

        inf_cols = df.select_dtypes(include=['float64', 'float32']).columns
        for col in inf_cols:
            df[col] = df[col].replace([float('inf'), float('-inf')], None)

        with engine.begin() as conn:
            table_exists = conn.execute(text(
                f"SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_name = '{pg_table}')"
            )).scalar()

            if not table_exists:
                col_defs = []
                for col in df.columns:
                    if col == 'id':
                        continue
                    pg_type = _pandas_dtype_to_pg(df[col].dtype)
                    col_defs.append(f'"{col}" {pg_type}')
                col_defs_str = ", ".join(col_defs)
                conn.execute(text(f'CREATE TABLE {pg_table} (id SERIAL PRIMARY KEY, {col_defs_str})'))
                conn.execute(text(f'ALTER TABLE {pg_table} ENABLE ROW LEVEL SECURITY'))
                # No anon policy: the app reads only through the FastAPI
                # backend (table owner, bypasses RLS). Anon PostgREST access
                # is intentionally blocked (see migrations/drop_anon_policies.sql).
                print(f"  CREATED: {pg_table} table in PostgreSQL (RLS enabled, no anon access)")

            conn.execute(text(f"DELETE FROM {pg_table}"))

            pg_cols_result = conn.execute(text(
                f"SELECT column_name FROM information_schema.columns WHERE table_name = '{pg_table}' AND column_name NOT IN ('id', 'updated_at')"
            ))
            pg_cols = {row[0] for row in pg_cols_result}

            sqlite_cols = set(df.columns)
            if 'id' in sqlite_cols:
                sqlite_cols.discard('id')

            pg_cols = _add_missing_columns(conn, pg_table, df, pg_cols, sqlite_cols)
            common_cols = list(sqlite_cols & pg_cols)

            if not common_cols:
                print(f"  WARN: No matching columns for {sqlite_table} -> {pg_table}")
                return 0

            df_filtered = df[common_cols]
            df_filtered = df_filtered.where(pd.notnull(df_filtered), None)

            _insert_rows(conn, pg_table, df_filtered, common_cols)

        count = len(df_filtered)
        print(f"  OK: {sqlite_table} -> {pg_table} ({count} rows)")
        return count
    except Exception as e:
        print(f"  ERROR syncing {sqlite_table}: {e}")
        return 0


PLATFORM_TABLES = [
    "shop_items",
    "daily_articles",
]


def sync_platform_table(table_name):
    local_url = os.environ.get("DATABASE_URL")
    if not local_url or not SUPABASE_URL:
        print(f"  SKIP: {table_name} (need both DATABASE_URL and SUPABASE_DATABASE_URL)")
        return 0

    try:
        local_engine = create_runtime_engine(local_url)
        with local_engine.connect() as lconn:
            result = lconn.execute(text(f"SELECT * FROM {table_name}"))
            rows = result.fetchall()
            local_cols = list(result.keys())

        if not rows:
            print(f"  SKIP: {table_name} is empty in local PG, preserving Supabase data")
            return 0

        df = pd.DataFrame(rows, columns=local_cols)
        if 'id' in df.columns:
            df = df.drop(columns=['id'])

        with engine.begin() as conn:
            pg_cols_result = conn.execute(text(
                f"SELECT column_name FROM information_schema.columns WHERE table_name = '{table_name}' AND column_name NOT IN ('id', 'updated_at')"
            ))
            target_cols = {row[0] for row in pg_cols_result}

            common_cols = list(set(df.columns) & target_cols)
            if not common_cols:
                print(f"  WARN: No matching columns for {table_name}")
                return 0

            existing_count = conn.execute(text(f"SELECT COUNT(*) FROM {table_name}")).scalar()
            if existing_count > 0 and len(df) < existing_count * 0.5:
                print(f"  WARN: Local has {len(df)} rows but target has {existing_count}. Skipping to avoid data loss.")
                return 0

            df_filtered = df[common_cols]
            df_filtered = df_filtered.where(pd.notnull(df_filtered), None)

            conn.execute(text(f"DELETE FROM {table_name}"))
            _insert_rows(conn, table_name, df_filtered, common_cols)

        count = len(df_filtered)
        print(f"  OK: {table_name} (local PG -> target) ({count} rows)")
        return count
    except Exception as e:
        print(f"  ERROR syncing platform table {table_name}: {e}")
        return 0


def main():
    if len(sys.argv) > 1:
        if len(sys.argv) != 3 or sys.argv[1] != "--only":
            print("Usage: python sync_to_postgres.py [--only SQLITE_TABLE|dfs_players]")
            return 2
        sqlite_table = sys.argv[2]
        if sqlite_table == "dfs_players":
            create_tables()
            valued_path = "dfs_players_valued.csv"
            base_path = "dfs_players.csv"
            if os.path.exists(valued_path):
                rows = sync_csv(valued_path, "dfs_players_live")
            elif os.path.exists(base_path):
                rows = sync_csv(base_path, "dfs_players_live")
            else:
                print("No DFS players CSV found for targeted sync")
                return 1
            return 0 if rows > 0 else 1
        pg_table = SQLITE_TABLE_MAP.get(sqlite_table)
        if not pg_table:
            print(f"Unknown SQLite table for targeted sync: {sqlite_table}")
            return 2
        create_tables()
        rows = sync_sqlite_table(sqlite_table, pg_table)
        return 0 if rows > 0 else 1

    print("=" * 50)
    print("Syncing Pipeline Data to PostgreSQL")
    print("=" * 50)

    create_tables()

    total_rows = 0

    print("\n--- CSV Files ---")
    valued_path = "dfs_players_valued.csv"
    base_path = "dfs_players.csv"
    if os.path.exists(valued_path):
        total_rows += sync_csv(valued_path, "dfs_players_live")
    elif os.path.exists(base_path):
        total_rows += sync_csv(base_path, "dfs_players_live")
    else:
        print("  SKIP: No DFS players CSV found")

    total_rows += sync_csv("prop_recommendations.csv", "prop_recommendations_live")
    total_rows += sync_csv(
        "wnba_prop_recommendations.csv", "wnba_prop_recommendations_live"
    )
    total_rows += sync_csv("targeted_plays.csv", "targeted_plays_live")
    total_rows += sync_csv("ownership_projections.csv", "ownership_projections_live")

    print("\n--- SQLite Tables ---")
    for sqlite_table, pg_table in SQLITE_TABLE_MAP.items():
        if sqlite_table not in PROTECTED_NBA_FEEDS:
            total_rows += sync_sqlite_table(sqlite_table, pg_table)

    if SUPABASE_URL:
        print("\n--- Platform Tables (Local PG -> Supabase) ---")
        for table_name in PLATFORM_TABLES:
            total_rows += sync_platform_table(table_name)

    print(f"\n{'=' * 50}")
    print(f"Sync Complete: {total_rows} total rows synced")
    print("=" * 50)
    if OUTCOME_ARCHIVE_FAILED:
        print(
            "ERROR: Live data synced, but at least one recommendation outcome "
            "archive failed. The next pipeline run will retry."
        )
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
