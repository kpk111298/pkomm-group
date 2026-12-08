"""
The Pkomm Motors nightly run, the way a scheduler would run it:

1. The dealer system delivers the business day to the landing zone.
2. The auto loader picks up new deliveries, checks them against their control
   files, and adds them to bronze. Each file loads once. Closed days are refused.
3. dbt build cleans, tests and models. A failed test stops the business tables.
4. If the build passed, every earlier day closes, and its totals are recorded.

The warehouse is a build output. It isn't kept in git: `rebuild` makes it again
from whatever is in the landing zone.

Run it from divisions/pkomm-motors:
    python -m orchestration.nightly history             # deliver the standard history, then rebuild
    python -m orchestration.nightly rebuild             # rebuild the warehouse from the landing zone
    python -m orchestration.nightly day 2026-11-14      # one more night
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import time
from datetime import date, timedelta

import duckdb

DIVISION = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, DIVISION)

from ingestion import autoload, ingest_bronze  # noqa: E402
from landing.store import from_env  # noqa: E402
from sources.dms import dms  # noqa: E402

DBT_DIR = os.path.join(DIVISION, "dbt_project", "pkomm_motors")
GOLD = {f[:-4] for f in os.listdir(os.path.join(DBT_DIR, "models", "marts")) if f.endswith(".sql")}


def dbt(command: str, db_path: str, workdir: str | None = None):
    """Runs dbt in its own process and reads run_results.json for what happened."""
    workdir = workdir or tempfile.mkdtemp(prefix="pkomm_dbt_")
    target = os.path.join(workdir, "target")
    args = [
        sys.executable, "-c", "from dbt.cli.main import cli; cli()",
        command,
        "--project-dir", DBT_DIR,
        "--profiles-dir", DBT_DIR,
        "--target-path", target,
        "--log-path", os.path.join(workdir, "logs"),
        "--no-use-colors",
    ]
    env = dict(os.environ, PKOMM_MOTORS_DB=os.path.abspath(db_path), DBT_SEND_ANONYMOUS_USAGE_STATS="false")
    proc = subprocess.run(args, env=env, capture_output=True, text=True, timeout=600)
    results = []
    path = os.path.join(target, "run_results.json")
    if os.path.exists(path):
        with open(path) as f:
            for r in json.load(f)["results"]:
                results.append({
                    "type": r["unique_id"].split(".")[0],
                    "name": r["unique_id"].split(".")[2],
                    "status": r["status"],
                    "seconds": round(r.get("execution_time") or 0, 2),
                    "failures": r.get("failures") or 0,
                })
    return proc.returncode == 0, results, proc.stdout[-4000:]


def passed(results) -> bool:
    gold_ok = all(r["status"] == "success" for r in results if r["type"] == "model" and r["name"] in GOLD)
    tests_ok = all(r["status"] == "pass" for r in results if r["type"] == "test")
    built = {r["name"] for r in results if r["type"] == "model"}
    return gold_ok and tests_ok and GOLD <= built


def landing_store():
    return from_env(os.path.join(DIVISION, dms.LANDING_ROOT))


def close_after_build(db_path: str) -> list:
    """Closes every loaded day before the latest one. Call only after a passing build."""
    con = duckdb.connect(db_path)
    try:
        last = con.execute("SELECT MAX(batch_date) FROM control.loads").fetchone()[0]
        return ingest_bronze.close_days_before(con, last) if last else []
    finally:
        con.close()


def rebuild(db_path: str, store, workdir: str | None = None) -> dict:
    """Builds the warehouse from nothing, using only what's in the landing zone."""
    t0 = time.time()
    complete, _ = autoload.deliveries(store)
    if dms.REFERENCE_PREFIX not in complete or len(complete) < 2:
        raise RuntimeError(f"The landing zone at {store.uri} has no complete deliveries to rebuild from. "
                           "Deliver the history first: python -m orchestration.nightly history")
    if os.path.exists(db_path):
        os.remove(db_path)
    con = duckdb.connect(db_path)
    loaded = autoload.run(con, store)
    con.close()
    t_load = time.time() - t0

    ok, results, log = dbt("build", db_path, workdir)
    if not passed(results):
        raise RuntimeError("The rebuild did not pass:\n" + log)
    closed = close_after_build(db_path)
    return {"closed": len(closed), "results": results, "load": loaded,
            "seconds": {"load": t_load, "total": time.time() - t0}}


def build_history(db_path: str, store, through: date = dms.HISTORY_END) -> dict:
    """The standard history from nothing: the dealer system delivers every day up to
    `through`, then the warehouse is rebuilt from the landing zone. `through` stays open."""
    dms.deliver_history(store, through)
    return rebuild(db_path, store)


def run_day(db_path: str, store, day: date, export: dict | None = None,
            workdir: str | None = None) -> dict:
    """One nightly run for `day`."""
    if not store.exists(dms.day_prefix(day) + dms.CONTROL):
        dms.deliver_day(store, day, export)

    con = duckdb.connect(db_path)
    loaded = autoload.run(con, store)
    con.close()
    counts = {}
    for o in loaded["outcomes"]:
        if o.status == "loaded" and o.business_date == day:
            counts = {n[:-4]: r for n, r in o.files.items()}

    ok, results, log = dbt("build", db_path, workdir)
    closed = []
    if passed(results):
        con = duckdb.connect(db_path)
        closed = ingest_bronze.close_days_before(con, day)
        con.close()
    return {"loaded": counts, "load": loaded, "results": results, "closed": closed,
            "passed": passed(results), "log": log}


def main(argv=None):
    argv = argv if argv is not None else sys.argv[1:]
    db_path = os.path.join(DIVISION, ingest_bronze.DB_PATH)
    store = landing_store()
    if argv[:1] in (["history"], ["rebuild"]):
        out = build_history(db_path, store) if argv[0] == "history" else rebuild(db_path, store)
        print(autoload.summary(out["load"]))
        print(f"Warehouse rebuilt from {store.uri} in {out['seconds']['total']:.1f}s. {out['closed']} days closed.")
    elif argv[:1] == ["day"] and len(argv) == 2:
        day = date.fromisoformat(argv[1])
        out = run_day(db_path, store, day)
        print(autoload.summary(out["load"]))
        status = "passed" if out["passed"] else "held back"
        print(f"{day}: loaded {out['loaded']}, build {status}, closed {len(out['closed'])} day(s)")
    else:
        print(__doc__)


if __name__ == "__main__":
    main()
