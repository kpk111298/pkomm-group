"""
The auto loader: picks up the dealer system's deliveries from the landing zone
and loads each file exactly once. It does the job Snowpipe does for files in S3.

For every delivery folder with a control file (oldest business date first):

1. Seen this exact control file before?  Nothing new, move on silently.
2. Check every file against the control file: present, same SHA-256, same
   row count. One bad file and the whole delivery goes to quarantine.
   Half a day is worse than no day.
3. Every file already loaded with the same checksum?  It's a resend of the
   same night. Skip it, and say so.
4. The business date is closed and a file changed?  Refuse it (problem 001).
5. Otherwise load it into bronze, and record every file in the load history.

A delivery without a control file isn't finished yet, so it's left alone.

Two tables keep the record:
    control.deliveries   one row per control file the loader acted on
    control.file_loads   one row per file, with checksum, rows and outcome

Run it from divisions/pkomm-motors:
    python -m ingestion.autoload
"""

from __future__ import annotations

import hashlib
import json
import os
import sys
import time
import uuid
from dataclasses import dataclass, field
from datetime import date, datetime

DIVISION = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, DIVISION)

from ingestion import ingest_bronze  # noqa: E402
from sources.dms import dms  # noqa: E402

CONTROL = dms.CONTROL
QUARANTINE = "quarantine/"
REFERENCE_TABLES = ("locations", "employees")


@dataclass
class Outcome:
    prefix: str
    business_date: date | None
    status: str                  # loaded, skipped, quarantined, refused
    reason: str = ""
    files: dict = field(default_factory=dict)   # file name -> rows
    seconds: float = 0.0

    @property
    def rows(self):
        return sum(self.files.values())


def setup(con) -> None:
    ingest_bronze.setup(con)
    con.execute("""
        CREATE TABLE IF NOT EXISTS control.deliveries (
            delivery VARCHAR, control_sha256 VARCHAR, business_date DATE, sent_at TIMESTAMP,
            status VARCHAR, reason VARCHAR, files INTEGER, rows BIGINT,
            processed_at TIMESTAMP, run_id VARCHAR)""")
    con.execute("""
        CREATE TABLE IF NOT EXISTS control.file_loads (
            file_key VARCHAR, sha256 VARCHAR, rows BIGINT, bytes BIGINT, business_date DATE,
            status VARCHAR, processed_at TIMESTAMP, run_id VARCHAR)""")


def deliveries(store, prefix: str = dms.ROOT_PREFIX) -> tuple:
    """(complete, waiting): folders with a control file, and folders without one yet."""
    folders = {}
    for key in store.list(prefix):
        folder, _, name = key.rpartition("/")
        folders.setdefault(folder + "/", set()).add(name)
    complete = sorted((f for f, names in folders.items() if CONTROL in names), key=_order)
    waiting = sorted(f for f, names in folders.items() if CONTROL not in names)
    return complete, waiting


def _order(prefix: str):
    # Reference data first, then business dates in order
    return ("0" if prefix == dms.REFERENCE_PREFIX else "1") + prefix


def _business_date(control: dict):
    return date.fromisoformat(control["business_date"]) if control.get("business_date") else None


def _seen(con, control_sha: str) -> bool:
    return con.execute("SELECT COUNT(*) FROM control.deliveries WHERE control_sha256 = ?",
                       [control_sha]).fetchone()[0] > 0


def _last_loaded_sha(con, key: str):
    row = con.execute("""SELECT sha256 FROM control.file_loads WHERE file_key = ? AND status = 'loaded'
                         ORDER BY processed_at DESC LIMIT 1""", [key]).fetchone()
    return row[0] if row else None


def _check(store, prefix: str, control: dict) -> tuple:
    """Reads every file the control file lists. Returns (files, problems)."""
    files, problems = {}, []
    for entry in control.get("files", []):
        name, key = entry["name"], prefix + entry["name"]
        if not store.exists(key):
            problems.append(f"{name} is listed in the control file but missing")
            continue
        data = store.get(key)
        rows = max(data.count(b"\n") - 1, 0)
        if hashlib.sha256(data).hexdigest() != entry["sha256"]:
            problems.append(f"{name} does not match its checksum ({len(data):,} bytes, expected {entry['bytes']:,})")
        elif rows != entry["rows"]:
            problems.append(f"{name} has {rows:,} rows, the control file says {entry['rows']:,}")
        files[name] = {"key": key, "data": data, "rows": rows, "sha256": entry["sha256"], "bytes": len(data)}
    return files, problems


def _quarantine(store, prefix: str, reason: list) -> None:
    for key in store.list(prefix):
        store.put(QUARANTINE + key, store.get(key))
    store.put(QUARANTINE + prefix + "_reason.json",
              json.dumps({"delivery": prefix, "quarantined_at": datetime.now().isoformat(timespec="seconds"),
                          "problems": reason}, indent=2).encode())


def _record(con, outcome: Outcome, control_sha: str, control: dict, files: dict, run_id: str) -> None:
    now = datetime.now()
    status_by_file = {"loaded": "loaded", "skipped": "skipped", "refused": "refused", "quarantined": "quarantined"}
    for f in files.values():
        con.execute("INSERT INTO control.file_loads VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    [f["key"], hashlib.sha256(f["data"]).hexdigest(), f["rows"], f["bytes"],
                     outcome.business_date, status_by_file[outcome.status], now, run_id])
    con.execute("INSERT INTO control.deliveries VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [outcome.prefix, control_sha, outcome.business_date, control.get("sent_at"),
                 outcome.status, outcome.reason, len(files), sum(f["rows"] for f in files.values()), now, run_id])


def load_delivery(con, store, prefix: str, run_id: str) -> Outcome | None:
    """Acts on one delivery. Returns None when there's nothing new in it."""
    t0 = time.time()
    raw = store.get(prefix + CONTROL)
    control_sha = hashlib.sha256(raw).hexdigest()
    if _seen(con, control_sha):
        return None
    control = json.loads(raw)
    day = _business_date(control)
    files, problems = _check(store, prefix, control)
    expected = set(REFERENCE_TABLES) if day is None else set(ingest_bronze.DAILY_TABLES)
    missing = expected - {e["name"][:-4] for e in control.get("files", [])}
    if missing:
        problems.append("the control file doesn't list " + ", ".join(sorted(f"{m}.csv" for m in missing)))

    outcome = Outcome(prefix, day, "", files={n: f["rows"] for n, f in files.items()})
    if problems:
        _quarantine(store, prefix, problems)
        outcome.status, outcome.reason = "quarantined", "; ".join(problems)
    elif all(_last_loaded_sha(con, f["key"]) == f["sha256"] for f in files.values()):
        outcome.status, outcome.reason = "skipped", "Every file in it was already loaded with the same checksum"
    elif day is not None and ingest_bronze.is_closed(con, day):
        changed = [n for n, f in files.items() if _last_loaded_sha(con, f["key"]) != f["sha256"]]
        outcome.status = "refused"
        outcome.reason = (f"{day:%B} {day.day}, {day.year} is closed, and "
                          f"{', '.join(changed)} changed. Closed days can't change.")
    else:
        tables = {n[:-4]: (f["key"], f["data"]) for n, f in files.items()}
        if day is None:
            ingest_bronze.load_reference(con, tables)
        else:
            ingest_bronze.load_day(con, day, tables)
        outcome.status = "loaded"

    outcome.seconds = time.time() - t0
    _record(con, outcome, control_sha, control, files, run_id)
    return outcome


def run(con, store, run_id: str | None = None) -> dict:
    """Loads every new delivery in the landing zone. Safe to run as often as you like."""
    setup(con)
    run_id = run_id or uuid.uuid4().hex[:12]
    t0 = time.time()
    complete, waiting = deliveries(store)
    outcomes = [o for o in (load_delivery(con, store, p, run_id) for p in complete) if o]
    return {"run_id": run_id, "seen": len(complete), "waiting": waiting, "outcomes": outcomes,
            "seconds": time.time() - t0}


def summary(result: dict) -> str:
    by = {}
    for o in result["outcomes"]:
        by[o.status] = by.get(o.status, 0) + 1
    parts = [f"{n} {s}" for s, n in sorted(by.items())] or ["nothing new"]
    text = f"{result['seen']} deliveries in the landing zone: " + ", ".join(parts)
    if result["waiting"]:
        text += f". {len(result['waiting'])} not finished yet (no control file)"
    return text + f". {result['seconds']:.1f}s"


def main():
    import duckdb
    from landing.store import from_env

    store = from_env(os.path.join(DIVISION, dms.LANDING_ROOT))
    con = duckdb.connect(os.path.join(DIVISION, ingest_bronze.DB_PATH))
    result = run(con, store)
    con.close()
    print(summary(result))
    for o in result["outcomes"]:
        if o.status != "loaded":
            print(f"  {o.status}: {o.prefix} {o.reason}")


if __name__ == "__main__":
    main()
