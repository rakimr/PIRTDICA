import sys
import os
import json
import base64
import threading
import concurrent.futures
import subprocess
from datetime import datetime

REPO = "rakimr/PIRTDICA"
BRANCH = "main"
GITHUB_PROXY_SCRIPT = os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "github_api_proxy.mjs"
)

PIPELINE_OUTPUT_FILES = [
    "dfs_players.csv",
    "dfs_players_valued.csv",
    "ownership_projections.csv",
    "prop_recommendations.csv",
    "targeted_plays.csv",
    "static/images/dvp_heatmap.png",
    "static/images/ref_foul_chart.png",
    "static/images/upside_chart.png",
    "static/images/value_chart.png",
    "wnba_prop_recommendations.csv",
    "static/images/wnba_value_chart.png",
    "static/images/wnba_upside_chart.png",
    "static/images/wnba_dvp_heatmap.png",
    "static/images/wnba_dvp_position_heatmap.png",
    "static/images/wnba_ref_foul_chart.png",
]

def _find_article_headers():
    import glob
    return (glob.glob("static/images/article_header_*.png")
            + glob.glob("static/images/wnba_article_header_*.png"))

SOURCE_CODE_FILES = [
    "scrape_game_odds.py",
    "scrape_player_props.py",
    "scrape_per100_stats.py",
    "utils/player_name_key.py",
    "utils/player_rows.py",
    "matchup_engine.py",
    "utils/odds_acquisition.py",
    "utils/odds_journal.py",
    "utils/pregame_quality.py",
    "tests/test_odds_protection.py",
    "tests/test_pregame_quality.py",
    "tests/test_pregame_odds_refresh.py",
    "scheduler_postgame.py",
    "backend/__init__.py",
    "backend/main.py",
    "backend/models.py",
    "backend/database.py",
    "backend/data_access.py",
    "backend/stripe_billing.py",
    "backend/notifications.py",
    "backend/events.py",
    "backend/email_service.py",
    "backend/email_templates.py",
    "backend/auth.py",
    "backend/ranking.py",
    "backend/profanity_filter.py",
    "backend/achievements.py",
    "score_contest.py",
    "generate_house_lineup.py",
    "generate_article.py",
    "pick_feedback.py",
    "live_wnba_scores.py",
    "generate_header.py",
    "scrape_wnba_props.py",
    "scrape_wnba_standings.py",
    "scrape_wnba_gamelogs.py",
    "scrape_wnba_player_shot_zones.py",
    "scrape_wnba_team_defense_zones.py",
    "scrape_wnba_quarter_splits.py",
    "build_wnba_projections.py",
    "build_wnba_slump_risk.py",
    "scrape_wnba_referee_assignments.py",
    "build_wnba_referee_stats.py",
    "generate_wnba_charts.py",
    "generate_wnba_article.py",
    "grade_wnba_picks.py",
    "run_daily_update.py",
    "push_to_github.py",
    "sync_to_postgres.py",
    "utils/nba_api_helpers.py",
    "utils/shot_zone_import.py",
    "utils/espn_fetch.py",
    "scrape_bref_gamelogs.py",
    "refresh_nba_data.py",
    "refresh_nba_snapshot.py",
    "utils/nba_snapshot.py",
    "utils/nba_collection.py",
    "utils/archetype_inputs.py",
    "scripts/collect_archetype_nba_inputs.py",
    "data/nba_20261229.json.gz",
    "data/nba_archetype_additions.json",
    "utils/injury_status.py",
    "utils/minutes_model.py",
    "utils/dvp_weight.py",
    "tests/test_targeted_plays_live_injury_filter.py",
    "utils/archetype_fallback.py",
    "migrations/protect_nba_feeds.sql",
    "tests/test_nba_snapshot.py",
    "scrape_nba_gamelogs.py",
    "build_player_archetypes.py",
    "calculate_dva.py",
    "calculate_context_engine.py",
    "calculate_projections.py",
    "calculate_player_value.py",
    "dfs_players.py",
    "detect_rotation_changes.py",
    "analysis/__init__.py",
    "analysis/player_value.py",
    "utils/nba_form.py",
    "utils/season_phase.py",
    "utils/nba_season.py",
    "tests/test_nba_form.py",
    "tests/test_season_phase.py",
    "scheduler_props.py",
    "scripts/post-merge.sh",
    "github_api_proxy.mjs",
    "package.json",
    "package-lock.json",
    "pyproject.toml",
    "uv.lock",
    "estimate_ownership.py",
    "scrape_salaries.py",
    "scrape_dvp.py",
    "scrape_depth_charts.py",
    "scrape_odds.py",
    "scrape_per100.py",
    "scrape_referee_stats.py",
    "scrape_injuries.py",
    "scrape_play_types.py",
    "scrape_shot_zones.py",
    "export_shot_zone_refresh.py",
    "scrape_shot_chart_detail.py",
    "scrape_team_defense_zones.py",
    "scrape_hustle_stats.py",
    "scrape_props.py",
    "scrape_fta_ownership.py",
    "requirements.txt",
    "static/js/app.js",
    "static/css/style.css",
    "templates/base.html",
    "templates/home.html",
    "templates/index.html",
    "templates/projections.html",
    "templates/contest.html",
    "templates/login.html",
    "templates/register.html",
    "templates/history.html",
    "templates/leaderboard.html",
    "templates/profile.html",
    "templates/shop.html",
    "templates/articles.html",
    "templates/trends.html",
    "templates/trends_paywall.html",
    "templates/pricing_cards.html",
    "templates/billing.html",
    "templates/no_contest.html",
    "templates/play.html",
    "templates/entry.html",
    "templates/chart_screenshot.html",
    "templates/h2h_lobby.html",
    "templates/h2h_lineup.html",
    "templates/h2h_match.html",
    "templates/admin.html",
    "tests/test_shot_zone_import.py",
    "templates/error.html",
    "migrations/enable_rls.sql",
    "migrations/add_notifications.sql",
    "run_pregame_refresh.py",
    "scheduler_pregame.py",
    "refresh_charts.py",
    "scheduler_charts.py",
    "start_production.sh",
    "replit.md",
    "session_memory.md",
    ".gitignore",
    ".replitignore",
]

NEVER_PUSH = {".odds_private/", "articles/", "conversation_logs/", ".local/", "__pycache__/", ".pythonlibs/"}


def gh_api(path, method="GET", data=None):
    request = json.dumps({"path": path, "method": method, "data": data})
    try:
        result = subprocess.run(
            ["node", GITHUB_PROXY_SCRIPT],
            input=request,
            text=True,
            capture_output=True,
            timeout=45,
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError("GitHub connector request timed out") from exc

    if result.returncode != 0:
        diagnostic = result.stderr.strip().splitlines()
        detail = diagnostic[-1][:200] if diagnostic else "connector request failed"
        raise RuntimeError(f"GitHub connector request failed: {detail}")

    try:
        response = json.loads(result.stdout)
    except json.JSONDecodeError as exc:
        raise RuntimeError("GitHub connector returned an invalid response") from exc

    status = response.get("status")
    body = response.get("body")
    if not isinstance(status, int) or status < 200 or status >= 300:
        message = body.get("message", "request rejected") if isinstance(body, dict) else "request rejected"
        raise RuntimeError(f"GitHub API {status}: {message}")
    return body


def get_existing_tree():
    ref = gh_api(f"/repos/{REPO}/git/ref/heads/{BRANCH}")
    commit_sha = ref["object"]["sha"]
    commit = gh_api(f"/repos/{REPO}/git/commits/{commit_sha}")
    tree_sha = commit["tree"]["sha"]
    return commit_sha, tree_sha


def verify_github_push_access():
    repo = gh_api(f"/repos/{REPO}")
    permissions = repo.get("permissions") or {}
    if permissions.get("push") is not True:
        raise RuntimeError(f"Could not verify push permission for {REPO}.")
    print(f"  Authenticated to {REPO} through Replit's managed GitHub connection")


def create_blob(content_bytes, is_binary=False):
    if is_binary:
        encoded = base64.b64encode(content_bytes).decode()
        data = {"content": encoded, "encoding": "base64"}
    else:
        data = {"content": content_bytes.decode("utf-8", errors="replace"), "encoding": "utf-8"}
    result = gh_api(f"/repos/{REPO}/git/blobs", method="POST", data=data)
    return result["sha"]


def create_blob_with_timeout(content_bytes, is_binary=False, seconds=60, retries=5):
    # Keep a hung connector request from blocking the whole batch. The per-call
    # subprocess timeout plus this worker timeout allow retries on a fresh request.
    last_err = None
    for attempt in range(1, retries + 1):
        result = {}

        def _run():
            try:
                result["sha"] = create_blob(content_bytes, is_binary=is_binary)
            except Exception as e:
                result["err"] = e

        t = threading.Thread(target=_run, daemon=True)
        t.start()
        t.join(seconds)
        if "sha" in result:
            return result["sha"]
        if t.is_alive():
            last_err = TimeoutError(f"blob upload exceeded {seconds}s")
            print(f"    retry {attempt}/{retries} (timeout)", flush=True)
        else:
            last_err = result.get("err")
            print(f"    retry {attempt}/{retries} ({last_err})", flush=True)
    raise Exception(f"blob upload failed after {retries} attempts: {last_err}")


def should_skip(filepath):
    for prefix in NEVER_PUSH:
        if filepath.startswith(prefix):
            return True
    return False


def main():
    print("=" * 50)
    print("Push to GitHub (Replit managed connection)")
    print("=" * 50)

    try:
        verify_github_push_access()
    except Exception as exc:
        print(f"FAILED: {exc}")
        sys.exit(1)

    today = datetime.now().strftime("%Y-%m-%d %H:%M")
    commit_msg = " ".join(sys.argv[1:]).strip() if len(sys.argv) > 1 else ""
    cwd = "/home/runner/workspace"

    all_files = PIPELINE_OUTPUT_FILES + _find_article_headers() + SOURCE_CODE_FILES
    existing = []
    for f in all_files:
        full = os.path.join(cwd, f)
        if os.path.exists(full) and not should_skip(f):
            existing.append(f)

    if not existing:
        print("No files found to push")
        return

    print(f"  Preparing {len(existing)} files...")

    commit_sha, base_tree_sha = get_existing_tree()

    def _make_blob(filepath):
        full = os.path.join(cwd, filepath)
        is_binary = filepath.endswith(('.png', '.jpg', '.jpeg', '.gif', '.ico', '.woff', '.woff2', '.ttf', '.gz'))
        with open(full, 'rb') as f:
            content = f.read()
        blob_sha = create_blob_with_timeout(content, is_binary=is_binary)
        return {
            "path": filepath,
            "mode": "100644",
            "type": "blob",
            "sha": blob_sha,
        }

    # Upload blobs in parallel. Sequential round-trips for every file are too slow
    # for this environment (the process can be reaped before completion); a small
    # pool gets all blobs created in seconds.
    tree_items = []
    done = 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        futures = {pool.submit(_make_blob, fp): fp for fp in existing}
        for fut in concurrent.futures.as_completed(futures):
            fp = futures[fut]
            done += 1
            try:
                tree_items.append(fut.result())
                print(f"  [{done}/{len(existing)}] {fp}", flush=True)
            except Exception as e:
                print(f"  WARN: Skipping {fp}: {e}", flush=True)

    if not tree_items:
        print("No files to commit")
        return

    print(f"  Created {len(tree_items)} blobs, building tree...")

    tree = gh_api(f"/repos/{REPO}/git/trees", method="POST", data={
        "base_tree": base_tree_sha,
        "tree": tree_items,
    })
    new_tree_sha = tree["sha"]

    if commit_msg:
        full_msg = f"{commit_msg} ({today})"
    else:
        full_msg = f"Daily pipeline update ({today})"

    new_commit = gh_api(f"/repos/{REPO}/git/commits", method="POST", data={
        "message": full_msg,
        "tree": new_tree_sha,
        "parents": [commit_sha],
    })
    new_commit_sha = new_commit["sha"]

    gh_api(f"/repos/{REPO}/git/refs/heads/{BRANCH}", method="PATCH", data={
        "sha": new_commit_sha,
        "force": True,
    })

    print(f"  Pushed {len(tree_items)} files to GitHub ({new_commit_sha[:8]})")
    print(f"  Commit: {full_msg}")


if __name__ == "__main__":
    main()
