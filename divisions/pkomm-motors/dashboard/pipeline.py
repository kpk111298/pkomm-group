"""
Runs one night of the Pkomm Motors pipeline on demand, for the "How it runs" tab.

When the dashboard starts, it rebuilds the warehouse from the landing zone:
the dealer system's deliveries from August 15 to November 13, 2026. Every day
before November 13 is closed. The warehouse isn't kept in git.

A run copies that warehouse into its own folder in /tmp, with its own private
landing zone, and does what the nightly job does:

    the dealer system delivers the next business day (November 14),
    the auto loader checks it against its control file and adds it to raw,
    dbt build cleans, tests and models it,
    and if the build passed, November 13 closes.

Break it plants bad records into that new day before it's delivered.
Rewrite the past makes the dealer system resend a closed day with different
numbers, which the loader refuses.
Send it twice retries the same night, which the loader skips.
Cut a file short stops a transfer halfway, which the loader quarantines.

Nothing is saved, and visitors never touch each other's data or the real
landing zone.
"""

import os
import random
import shutil
import sys
import tempfile
import threading
import time
from dataclasses import dataclass, field
from datetime import date, timedelta

import duckdb
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
DIVISION = os.path.dirname(HERE)
sys.path.insert(0, DIVISION)

from ingestion import autoload, ingest_bronze  # noqa: E402
from landing.store import LocalStore  # noqa: E402
from orchestration import nightly  # noqa: E402
from sources.dms import dms  # noqa: E402

# Set by build_warehouse() when the dashboard starts
SAMPLE_DB = None
DBT_DIR = nightly.DBT_DIR

# Business tables live in models/marts. If a test on anything upstream fails,
# dbt build skips them, so bad data never reaches what the business reads.
GOLD = nightly.GOLD

# The closed day that Rewrite the past tries to change, and the branch it picks on
REWRITE_DAY = date(2026, 11, 10)
REWRITE_BRANCH = ("LOC002", "Chicago")

# The free server is small. One run at a time keeps memory in check.
_run_lock = threading.Lock()


class PipelineBusy(Exception):
    pass


@dataclass
class Step:
    name: str
    detail: str = ""
    seconds: float = 0.0
    ok: bool = True
    state: str = ""  # overrides Done or Failed, e.g. "Refused"


@dataclass
class RunResult:
    workdir: str
    db_path: str
    seed: int
    broke_it: bool
    mode: str = "run"          # run, break, rewrite, twice or short
    day: date = None           # the business day this run worked on
    steps: list = field(default_factory=list)
    planted: dict = field(default_factory=dict)
    tests: list = field(default_factory=list)
    health: list = field(default_factory=list)
    closed: dict = field(default_factory=dict)   # closed days before and after the run
    rewrite: dict = field(default_factory=dict)  # what Rewrite the past tried and what happened
    delivery: dict = field(default_factory=dict)  # what Send it twice or Cut a file short did
    loads: list = field(default_factory=list)     # the auto loader's outcomes in this run
    finished_at: float = 0.0
    published: bool = False

    @property
    def tests_failed(self):
        return [t for t in self.tests if t["status"] in ("fail", "error")]

    @property
    def tests_skipped(self):
        return [t for t in self.tests if t["status"] == "skipped"]


# ------------------------------------------------------------
# Break it: plant known problems in the raw files
# ------------------------------------------------------------

def plant_problems(sales, vehicles, rng):
    """Adds the kind of mess real source systems send. Returns the counts."""
    dupes = sales.sample(6, random_state=rng.randint(0, 9999))
    sales = pd.concat([sales, dupes], ignore_index=True)

    neg = sales.sample(4, random_state=rng.randint(0, 9999)).index
    sales.loc[neg, "sale_price"] = -sales.loc[neg, "sale_price"]

    missing = sales.drop(neg).sample(3, random_state=rng.randint(0, 9999)).index
    sales.loc[missing, "employee_id"] = None

    odd = vehicles.sample(2, random_state=rng.randint(0, 9999)).index
    vehicles.loc[odd, "status"] = "SOLD - PENDING"

    planted = {
        "duplicate_sales": 6,
        "negative_prices": 4,
        "missing_employee": 3,
        "bad_vehicle_status": 2,
    }
    return sales, vehicles, planted


# ------------------------------------------------------------
# Data health: what was wrong in raw, and what happened to it
# ------------------------------------------------------------

HEALTH_CHECKS = [
    {
        "key": "duplicate_sales",
        "label": "Duplicate sales",
        "raw": """SELECT COUNT(*) - COUNT(DISTINCT transaction_id)
                  FROM bronze.sales_transactions""",
        "clean": """SELECT COUNT(*) - COUNT(DISTINCT transaction_id)
                    FROM main_silver.stg_sales_transactions""",
        "test": "unique_stg_sales_transactions_transaction_id",
    },
    {
        "key": "negative_prices",
        "label": "Zero or negative prices",
        "raw": "SELECT COUNT(*) FROM bronze.sales_transactions WHERE sale_price <= 0",
        "clean": "SELECT COUNT(*) FROM main_silver.stg_sales_transactions WHERE sale_price <= 0",
        "test": None,
    },
    {
        "key": "missing_employee",
        "label": "Sales with no salesperson",
        "raw": "SELECT COUNT(*) FROM bronze.sales_transactions WHERE employee_id IS NULL",
        "clean": "SELECT COUNT(*) FROM main_silver.stg_sales_transactions WHERE employee_id IS NULL",
        "test": None,
    },
    {
        "key": "bad_vehicle_status",
        "label": "Unknown vehicle status",
        "raw": """SELECT COUNT(*) FROM bronze.vehicles
                  WHERE LOWER(status) NOT IN ('available', 'sold', 'reserved')""",
        "clean": """SELECT COUNT(*) FROM main_silver.stg_vehicles
                    WHERE status NOT IN ('available', 'sold', 'reserved')""",
        "test": "accepted_values_stg_vehicles_status__available__sold__reserved",
    },
]


def check_health(db_path, tests):
    failed_tests = {t["name"] for t in tests if t["status"] != "pass"}
    con = duckdb.connect(db_path, read_only=True)
    rows = []
    for c in HEALTH_CHECKS:
        found = con.execute(c["raw"]).fetchone()[0]
        left = con.execute(c["clean"]).fetchone()[0]
        if found == 0:
            outcome = "None found"
        elif left == 0:
            outcome = "Removed by the cleaning step"
        elif c["test"] and c["test"] in failed_tests:
            outcome = "Got through cleaning, stopped by a test"
        else:
            outcome = "Got through unnoticed"
        rows.append({"key": c["key"], "label": c["label"], "found": int(found),
                     "left": int(left), "outcome": outcome})
    con.close()
    return rows


def table_counts(db_path, schema):
    con = duckdb.connect(db_path, read_only=True)
    rows = con.execute(f"""
        SELECT table_name FROM information_schema.tables
        WHERE table_schema = '{schema}' ORDER BY table_name
    """).fetchall()
    counts = {t: con.execute(f'SELECT COUNT(*) FROM {schema}."{t}"').fetchone()[0]
              for (t,) in rows}
    con.close()
    return counts


# ------------------------------------------------------------
# Closed days: their numbers before and after a run
# ------------------------------------------------------------

def closed_snapshot(db_path):
    """Units and revenue per branch for every closed day, as the gold table shows them."""
    con = duckdb.connect(db_path, read_only=True)
    try:
        rows = con.execute("""
            SELECT g.sale_date, g.location_id, g.units_sold, ROUND(g.daily_revenue, 2)
            FROM main_gold.daily_sales_by_location g
            JOIN control.closed_days c ON c.business_date = g.sale_date
            ORDER BY 1, 2""").fetchall()
        days = con.execute("SELECT COUNT(*) FROM control.closed_days").fetchone()[0]
    finally:
        con.close()
    return {"days": days, "rows": rows}


def next_business_day(db_path):
    con = duckdb.connect(db_path, read_only=True)
    try:
        last = con.execute("SELECT MAX(batch_date) FROM control.loads").fetchone()[0]
    finally:
        con.close()
    return last + timedelta(days=1)


def units_on(db_path, day, location_id):
    con = duckdb.connect(db_path, read_only=True)
    try:
        row = con.execute("""SELECT units_sold, ROUND(daily_revenue, 2) FROM main_gold.daily_sales_by_location
                             WHERE sale_date = ? AND location_id = ?""", [day, location_id]).fetchone()
    finally:
        con.close()
    return (int(row[0]), float(row[1])) if row else (0, 0.0)


# ------------------------------------------------------------
# The shared warehouse, rebuilt from the landing zone on start
# ------------------------------------------------------------

def build_warehouse(folder=None):
    """Rebuilds the warehouse from the landing zone. With no bucket set, the dealer
    system first delivers its history to a local landing zone."""
    global SAMPLE_DB
    folder = folder or os.path.join(tempfile.gettempdir(), "pkomm_motors_warehouse")
    os.makedirs(folder, exist_ok=True)
    store = nightly.landing_store() if os.environ.get("PKOMM_LANDING_BUCKET") \
        else LocalStore(os.path.join(folder, "landing"))
    delivered = 0
    t0 = time.time()
    if isinstance(store, LocalStore):
        delivered = len(dms.deliver_history(store))
    t_deliver = time.time() - t0
    db_path = os.path.join(folder, f"warehouse_{int(time.time())}.duckdb")
    out = nightly.rebuild(db_path, store, workdir=os.path.join(folder, "dbt"))
    for old in os.listdir(folder):
        if old.startswith("warehouse_") and os.path.join(folder, old) != db_path:
            try:
                os.remove(os.path.join(folder, old))
            except OSError:
                pass
    SAMPLE_DB = db_path
    keys = store.list(dms.ROOT_PREFIX)
    return {"path": db_path, "uri": store.uri, "bucket": not isinstance(store, LocalStore),
            "delivered": delivered, "deliveries": len(out["load"]["outcomes"]),
            "files": sum(not k.endswith(dms.CONTROL) for k in keys),
            "rows": sum(o.rows for o in out["load"]["outcomes"]),
            "seconds": out["seconds"]["total"], "deliver_seconds": t_deliver,
            "load_seconds": out["seconds"]["load"], "closed": out["closed"]}


def delivery_log(db_path, limit=8):
    con = duckdb.connect(db_path, read_only=True)
    try:
        return con.execute(f"""
            SELECT delivery, status, files, rows, sent_at, processed_at, reason
            FROM control.deliveries ORDER BY processed_at DESC, delivery DESC LIMIT {int(limit)}""").df()
    finally:
        con.close()


def raw_rows(db_path):
    con = duckdb.connect(db_path, read_only=True)
    try:
        return con.execute("""SELECT (SELECT COUNT(*) FROM bronze.sales_transactions)
                                   + (SELECT COUNT(*) FROM bronze.service_jobs)
                                   + (SELECT COUNT(*) FROM bronze.vehicles)""").fetchone()[0]
    finally:
        con.close()


# ------------------------------------------------------------
# The run itself
# ------------------------------------------------------------

def _fmt(day):
    return day.strftime("%A, %B ") + str(day.day)


def run(seed=None, break_it=False, rewrite=False, delivery=None, on_step=None):
    """One night's run, Break it, Rewrite the past, or a bad delivery ("twice" or "short").
    Calls on_step(Step) as it goes."""
    if not _run_lock.acquire(blocking=False):
        raise PipelineBusy()

    seed = seed if seed is not None else random.randint(1, 99999)
    workdir = tempfile.mkdtemp(prefix="pkomm_motors_")
    db_path = os.path.join(workdir, "pkomm_motors.duckdb")
    store = LocalStore(os.path.join(workdir, "landing"))   # this visitor's own landing zone
    mode = delivery or ("rewrite" if rewrite else ("break" if break_it else "run"))
    result = RunResult(workdir=workdir, db_path=db_path, seed=seed, broke_it=mode == "break", mode=mode)

    def record(step):
        result.steps.append(step)
        if on_step:
            on_step(step)

    try:
        shutil.copy(SAMPLE_DB, db_path)
        before = closed_snapshot(db_path)
        result.closed["before_days"] = before["days"]

        if mode == "rewrite":
            _rewrite_the_past(result, store, before, record)
        elif mode in ("twice", "short"):
            _bad_delivery(result, store, record)
        else:
            _one_night(result, store, before, record)
    finally:
        _run_lock.release()

    result.finished_at = time.time()
    return result


def _load(result, store):
    con = duckdb.connect(result.db_path)
    try:
        out = autoload.run(con, store)
    finally:
        con.close()
    result.loads.extend(out["outcomes"])
    return out


def _one_night(result, store, before, record):
    db_path = result.db_path
    day = next_business_day(db_path)
    result.day = day

    # 1. The dealer system builds the day's export. Same day, same numbers, every time.
    t0 = time.time()
    export = dms.export_for(day)
    sales, vehicles = export["sales_transactions"], export["vehicles"]
    export_seconds = time.time() - t0

    if result.broke_it:
        t0 = time.time()
        sales, vehicles, result.planted = plant_problems(sales, vehicles, random.Random(result.seed))
        export = dict(export, sales_transactions=sales, vehicles=vehicles)
        record(Step("Plant problems",
                    f"{sum(result.planted.values())} bad records slipped into {_fmt(day)}, seed {result.seed}",
                    time.time() - t0))

    # 2. It delivers the day to the landing zone, control file last
    t0 = time.time()
    sent = dms.deliver_day(store, day, export)
    record(Step("Deliver the day",
                f"{_fmt(day)}: {len(sales)} cars sold, {len(export['service_jobs'])} service jobs, "
                f"{len(vehicles)} lot changes. {len(sent['files'])} files and a control file",
                export_seconds + time.time() - t0))

    # 3. The auto loader checks the delivery and adds it to raw. Closed days are not touched.
    t0 = time.time()
    out = _load(result, store)
    loaded = [o for o in out["outcomes"] if o.status == "loaded"]
    rows = sum(o.rows for o in loaded)
    record(Step("Load raw layer",
                f"Checksums and row counts match the control file. {rows:,} rows added for "
                f"{day:%B} {day.day}. The {before['days']} closed days before it were not touched",
                time.time() - t0, bool(loaded)))

    # 3. One dbt build: each model, then its tests, then whatever depends on it.
    t0 = time.time()
    _, results, _ = nightly.dbt("build", db_path, result.workdir)
    wall = time.time() - t0
    models = [r for r in results if r["type"] == "model" and r["name"] not in GOLD]
    gold = [r for r in results if r["type"] == "model" and r["name"] in GOLD]
    tests = [r for r in results if r["type"] == "test"]
    result.tests = tests

    t_tests = sum(t["seconds"] for t in tests)
    t_gold = sum(g["seconds"] for g in gold)
    built = sum(1 for m in models if m["status"] == "success")
    record(Step("Clean and model with dbt", f"{built} of {len(models)} cleaned tables built",
                max(wall - t_tests - t_gold, 0), built == len(models)))

    passed = sum(1 for t in tests if t["status"] == "pass")
    failed = len(result.tests_failed)
    skipped = len(result.tests_skipped)
    if failed:
        detail = f"{failed} failed, {passed} passed"
        if skipped:
            detail += f", {skipped} skipped with their held-back tables"
    else:
        detail = f"{passed} of {len(tests)} tests passed, including the closed-days check"
    record(Step("Run data tests", detail, t_tests, failed == 0))

    # 4. What the business sees, and closing yesterday
    t0 = time.time()
    result.health = check_health(db_path, tests)
    ready = sum(1 for g in gold if g["status"] == "success")
    result.published = ready == len(GOLD) and failed == 0
    if result.published:
        con = duckdb.connect(db_path)
        newly = ingest_bronze.close_days_before(con, day)
        con.close()
        after = closed_snapshot(db_path)
        unchanged = after["rows"][:len(before["rows"])] == before["rows"]
        result.closed.update(after_days=after["days"], newly=newly, unchanged=unchanged)
        closed_txt = ", ".join(f"{d:%B} {d.day}" for d in newly) or "nothing new"
        detail = (f"{ready} tables ready. Closed {closed_txt}. "
                  f"{before['days']} earlier closed days checked: "
                  f"{'none changed' if unchanged else 'SOME CHANGED'}")
    else:
        result.closed.update(after_days=before["days"], newly=[], unchanged=True)
        detail = f"Held back: {len(GOLD) - ready} of {len(GOLD)} not rebuilt because tests failed upstream"
    record(Step("Build business tables", detail, t_gold + time.time() - t0, result.published))


def _rewrite_the_past(result, store, before, record):
    """The old problem, on purpose: the dealer system resends a closed day with different numbers."""
    db_path = result.db_path
    day = REWRITE_DAY
    loc_id, city = REWRITE_BRANCH
    result.day = day
    units_before, revenue_before = units_on(db_path, day, loc_id)

    t0 = time.time()
    export = dms.export_for(day)
    sales = export["sales_transactions"]
    branch = sales[sales.location_id == loc_id]
    # The resend loses one of the branch's sales, the way a rebuilt history quietly changes
    resent = sales.drop(branch.index[-1:]) if len(branch) else sales
    export = dict(export, sales_transactions=resent)
    units_resent = int((resent.location_id == loc_id).sum())
    record(Step("Dealer system resends a closed day",
                f"{_fmt(day)} sent again. It now says {city} sold {units_resent} "
                f"{'car' if units_resent == 1 else 'cars'}, not {units_before}", time.time() - t0))

    t0 = time.time()
    dms.deliver_day(store, day, export, resend=True, sent_at=f"{dms.HISTORY_END + timedelta(days=1)}T09:00:00")
    out = _load(result, store)
    outcome = out["outcomes"][0] if out["outcomes"] else None
    refused = bool(outcome and outcome.status == "refused")
    why = outcome.reason if outcome else "The loader saw nothing new"
    record(Step("Load raw layer", why, time.time() - t0, refused, "Refused" if refused else "Accepted"))

    t0 = time.time()
    units_after, revenue_after = units_on(db_path, day, loc_id)
    after = closed_snapshot(db_path)
    record(Step("Check the closed day",
                f"{city}, {day:%B} {day.day}: {units_before} before, {units_after} after. "
                f"All {after['days']} closed days {'unchanged' if after['rows'] == before['rows'] else 'CHANGED'}", time.time() - t0, units_after == units_before))
    result.rewrite = {"day": day, "city": city, "before": units_before, "resent": units_resent,
                      "after": units_after, "revenue": revenue_before, "refused": refused}
    result.closed.update(after_days=after["days"], newly=[], unchanged=after["rows"] == before["rows"])


def _bad_delivery(result, store, record):
    """Send it twice, or Cut a file short: the two ways a nightly transfer goes wrong."""
    db_path = result.db_path
    day = next_business_day(db_path)
    result.day = day
    rows_before = raw_rows(db_path)

    t0 = time.time()
    sent = dms.deliver_day(store, day)
    total = sum(sent["files"].values())
    record(Step("Deliver the day", f"{_fmt(day)}: {len(sent['files'])} files, {total:,} rows, "
                                   f"and a control file", time.time() - t0))

    if result.mode == "twice":
        t0 = time.time()
        first = _load(result, store)["outcomes"]
        rows_mid = raw_rows(db_path)
        record(Step("Load raw layer", f"Checked and loaded: {rows_mid - rows_before:,} rows added",
                    time.time() - t0, bool(first) and first[0].status == "loaded"))

        t0 = time.time()
        dms.deliver_day(store, day, resend=True, sent_at=f"{day}T23:47:00")
        record(Step("Retry sends it again", "A retry on the dealer system's side sends the same night a "
                                            "second time, with a new control file", time.time() - t0))

        t0 = time.time()
        second = _load(result, store)["outcomes"]
        rows_after = raw_rows(db_path)
        skipped = bool(second) and second[0].status == "skipped"
        record(Step("Load raw layer again",
                    f"{second[0].reason if second else 'Nothing new'}. Raw rows: {rows_mid:,} before, "
                    f"{rows_after:,} after", time.time() - t0, skipped and rows_after == rows_mid,
                    "Skipped" if skipped else ""))
        result.delivery = {"kind": "twice", "day": day, "added": rows_mid - rows_before,
                           "before": rows_mid, "after": rows_after, "ok": skipped and rows_after == rows_mid}
        return

    t0 = time.time()
    key = dms.day_prefix(day) + "sales_transactions.csv"
    data = store.get(key)
    store.put(key, data[: len(data) // 2])
    record(Step("Transfer cut short", f"sales_transactions.csv stopped at {len(data) // 2:,} of "
                                      f"{len(data):,} bytes, but the control file still arrived",
                time.time() - t0, False, "Broken"))

    t0 = time.time()
    out = _load(result, store)["outcomes"]
    quarantined = bool(out) and out[0].status == "quarantined"
    record(Step("Load raw layer", out[0].reason if out else "Nothing new", time.time() - t0,
                quarantined, "Quarantined" if quarantined else ""))

    t0 = time.time()
    rows_after = raw_rows(db_path)
    not_loaded = next_business_day(db_path) == day
    record(Step("Check the warehouse",
                f"Nothing from {day:%B} {day.day} loaded, not even the two good files. Raw rows: "
                f"{rows_before:,} before, {rows_after:,} after. "
                f"{(dms.HISTORY_END):%B} {dms.HISTORY_END.day} stays open until a complete delivery arrives",
                time.time() - t0, rows_after == rows_before and not_loaded))
    result.delivery = {"kind": "short", "day": day, "before": rows_before, "after": rows_after,
                       "reason": out[0].reason if out else "", "ok": quarantined and rows_after == rows_before,
                       "bytes": (len(data) // 2, len(data))}


def cleanup(result):
    if result and result.workdir.startswith(tempfile.gettempdir()):
        shutil.rmtree(result.workdir, ignore_errors=True)
