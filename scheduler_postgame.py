"""
Scheduler for Post-Game Pipeline — runs run_daily_update.py at 1:00 AM ET daily.
Ensures next-day data (salaries, odds, projections, article) is ready by morning.
Designed to run as a persistent Replit workflow.
If the scheduler starts after the target time but within a grace window,
it runs immediately to avoid missing today's pipeline.

Env gate (Task #34): the scheduler exits cleanly unless `SCHEDULERS_ENABLED=1`
is set, so dev workspaces don't double-fire alongside the production
deployment. Pass `--force` to override the gate for one-off testing. The
production launcher (`start_production.sh`) sets the env var automatically.
"""
import argparse
import subprocess
from utils.odds_journal import window_env
import sys
import time
from datetime import datetime, timedelta
import os

try:
    import pytz
    ET = pytz.timezone('US/Eastern')
except ImportError:
    import zoneinfo
    ET = zoneinfo.ZoneInfo('US/Eastern')

TARGET_HOUR = 1
TARGET_MINUTE = 0
GRACE_WINDOW_MINUTES = 120

def get_et_now():
    try:
        return datetime.now(ET)
    except:
        from datetime import timezone
        utc_now = datetime.now(timezone.utc)
        return utc_now.astimezone(ET)

def seconds_until_target():
    now = get_et_now()
    target = now.replace(hour=TARGET_HOUR, minute=TARGET_MINUTE, second=0, microsecond=0)
    if now >= target:
        target += timedelta(days=1)
    delta = (target - now).total_seconds()
    return delta, target

def check_missed_window():
    now = get_et_now()
    target_today = now.replace(hour=TARGET_HOUR, minute=TARGET_MINUTE, second=0, microsecond=0)
    if now >= target_today:
        minutes_late = (now - target_today).total_seconds() / 60
        if minutes_late <= GRACE_WINDOW_MINUTES:
            return True, minutes_late
    return False, 0

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--force", action="store_true",
                        help="Bypass SCHEDULERS_ENABLED gate for manual runs.")
    args = parser.parse_args()

    if os.environ.get("SCHEDULERS_ENABLED", "").strip() != "1" and not args.force:
        print(
            "[scheduler_postgame] SCHEDULERS_ENABLED != 1 — exiting "
            "(set the env var or pass --force to run).",
            flush=True,
        )
        return

    print("=" * 50)
    print("POST-GAME PIPELINE SCHEDULER")
    print(f"Target: {TARGET_HOUR}:{TARGET_MINUTE:02d} AM ET daily")
    print(f"Grace window: {GRACE_WINDOW_MINUTES} minutes")
    print("=" * 50, flush=True)

    missed, minutes_late = check_missed_window()
    if missed:
        print(f"\n[{get_et_now().strftime('%Y-%m-%d %H:%M ET')}] "
              f"Missed target by {int(minutes_late)}m — running immediately", flush=True)
        print(f"\n{'='*50}")
        print(f"TRIGGERING POST-GAME PIPELINE (missed window) at {get_et_now().strftime('%Y-%m-%d %H:%M:%S ET')}")
        print(f"{'='*50}", flush=True)

        try:
            result = subprocess.run(
                [sys.executable, "-u", "run_daily_update.py"],
                cwd="/home/runner/workspace",
                text=True,
                timeout=7200,
                env={**os.environ, "PYTHONUNBUFFERED": "1",
                     **window_env("daily", get_et_now().replace(hour=TARGET_HOUR, minute=TARGET_MINUTE))}
            )
            if result.returncode == 0:
                print(f"\nPost-game pipeline completed successfully at {get_et_now().strftime('%H:%M ET')}")
            else:
                print(f"\nPost-game pipeline finished with errors (exit code {result.returncode})")
        except subprocess.TimeoutExpired:
            print("\nPost-game pipeline timed out after 2 hours")
        except Exception as e:
            print(f"\nPost-game pipeline error: {e}")

        time.sleep(60)

    while True:
        wait_secs, target_time = seconds_until_target()
        hours = int(wait_secs // 3600)
        mins = int((wait_secs % 3600) // 60)
        now = get_et_now()
        print(f"\n[{now.strftime('%Y-%m-%d %H:%M ET')}] "
              f"Next pipeline run at {target_time.strftime('%Y-%m-%d %H:%M ET')} "
              f"({hours}h {mins}m from now)", flush=True)

        time.sleep(wait_secs)

        print(f"\n{'='*50}")
        print(f"TRIGGERING POST-GAME PIPELINE at {get_et_now().strftime('%Y-%m-%d %H:%M:%S ET')}")
        print(f"{'='*50}", flush=True)

        try:
            result = subprocess.run(
                [sys.executable, "-u", "run_daily_update.py"],
                cwd="/home/runner/workspace",
                text=True,
                timeout=7200,
                env={**os.environ, "PYTHONUNBUFFERED": "1",
                     **window_env("daily", get_et_now().replace(hour=TARGET_HOUR, minute=TARGET_MINUTE))}
            )
            if result.returncode == 0:
                print(f"\nPost-game pipeline completed successfully at {get_et_now().strftime('%H:%M ET')}")
            else:
                print(f"\nPost-game pipeline finished with errors (exit code {result.returncode})")
        except subprocess.TimeoutExpired:
            print("\nPost-game pipeline timed out after 2 hours")
        except Exception as e:
            print(f"\nPost-game pipeline error: {e}")

        time.sleep(60)

if __name__ == "__main__":
    main()
