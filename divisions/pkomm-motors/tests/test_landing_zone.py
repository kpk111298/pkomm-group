"""
Tests for problem 002: dealer files land in a bucket, load exactly once, and the
warehouse can be rebuilt from them.

These run against the real S3 API, served by moto inside the test process. The
same S3Store code talks to AWS S3 or Cloudflare R2 in production.

Run from divisions/pkomm-motors:  python -m pytest -q
"""

import json
import os
import shutil
import subprocess
import sys
from datetime import timedelta

import boto3
import duckdb
import pytest
from moto import mock_aws

DIVISION = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, DIVISION)

from ingestion import autoload  # noqa: E402
from landing.store import LocalStore, S3Store  # noqa: E402
from orchestration import nightly  # noqa: E402
from sources.dms import dms  # noqa: E402

BUCKET = "pkomm-landing-test"
NEXT = dms.HISTORY_END + timedelta(days=1)
CLOSED_DAY = dms.HISTORY_END - timedelta(days=3)   # Tuesday, November 10


def query(db, sql, params=None):
    con = duckdb.connect(db, read_only=True)
    try:
        return con.execute(sql, params or []).fetchall()
    finally:
        con.close()


def load(db, store):
    con = duckdb.connect(db)
    try:
        return autoload.run(con, store)
    finally:
        con.close()


def bronze_counts(db):
    return query(db, """SELECT (SELECT COUNT(*) FROM bronze.sales_transactions),
                               (SELECT COUNT(*) FROM bronze.service_jobs),
                               (SELECT COUNT(*) FROM bronze.vehicles)""")[0]


@pytest.fixture(scope="module", autouse=True)
def aws_env():
    # Fake credentials, so nothing here can ever reach a real account
    old = {k: os.environ.get(k) for k in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_DEFAULT_REGION")}
    os.environ.update(AWS_ACCESS_KEY_ID="testing", AWS_SECRET_ACCESS_KEY="testing", AWS_DEFAULT_REGION="us-east-1")
    yield
    for k, v in old.items():
        if v is None:
            os.environ.pop(k, None)
        else:
            os.environ[k] = v


@pytest.fixture(scope="module")
def landed(tmp_path_factory, aws_env):
    """The standard history delivered once, and a warehouse rebuilt from it."""
    root = tmp_path_factory.mktemp("landed")
    with mock_aws():
        boto3.client("s3").create_bucket(Bucket=BUCKET)
        s3 = S3Store(BUCKET)
        dms.deliver_history(s3)
        db = str(root / "warehouse.duckdb")
        out = nightly.rebuild(db, s3)
        objects = {k: s3.get(k) for k in s3.list()}
    return root, db, out, objects


@pytest.fixture
def s3(landed):
    """A fresh bucket holding the delivered history, for each test."""
    _, _, _, objects = landed
    with mock_aws():
        boto3.client("s3").create_bucket(Bucket=BUCKET)
        store = S3Store(BUCKET)
        for k, v in objects.items():
            store.put(k, v)
        yield store


@pytest.fixture
def db(landed, tmp_path):
    target = str(tmp_path / "warehouse.duckdb")
    shutil.copy(landed[1], target)
    return target


def test_the_warehouse_rebuilds_from_the_bucket_alone(landed):
    _, db, out, objects = landed
    statuses = {o.status for o in out["load"]["outcomes"]}
    assert statuses == {"loaded"}
    # reference + opening lot + every business day, each closed by a control file
    days = (dms.HISTORY_END - dms.HISTORY_START).days + 1
    assert len(out["load"]["outcomes"]) == days + 2
    assert sum(k.endswith(dms.CONTROL) for k in objects) == days + 2
    assert out["closed"] == days   # the opening lot and every day but the last
    assert nightly.passed(out["results"])
    # Every file that built the warehouse is in the load history, once
    assert query(db, "SELECT COUNT(*), COUNT(DISTINCT file_key) FROM control.file_loads")[0] == (2 + 3 * (days + 1),) * 2


def test_a_rebuild_from_a_local_folder_gives_the_same_numbers(landed, tmp_path):
    _, db, _, objects = landed
    local = LocalStore(str(tmp_path / "landing"))
    for k, v in objects.items():
        local.put(k, v)
    other = str(tmp_path / "local.duckdb")
    nightly.rebuild(other, local)
    sql = """SELECT sale_date, location_id, units_sold, ROUND(daily_revenue, 2)
             FROM main_gold.daily_sales_by_location ORDER BY 1, 2"""
    assert query(other, sql) == query(db, sql)


def test_running_the_loader_again_loads_nothing(s3, db):
    before = bronze_counts(db)
    out = load(db, s3)
    assert out["outcomes"] == []
    assert bronze_counts(db) == before


def test_a_delivery_without_its_control_file_waits(s3, db):
    export = dms.export_for(NEXT)
    prefix = dms.day_prefix(NEXT)
    for name, df in export.items():
        s3.put(prefix + f"{name}.csv", dms.to_csv_bytes(df))   # files arrive, control file not yet
    before = bronze_counts(db)
    out = load(db, s3)
    assert out["outcomes"] == [] and out["waiting"] == [prefix]
    assert bronze_counts(db) == before


def test_the_same_night_sent_twice_loads_once(s3, db):
    dms.deliver_day(s3, NEXT)
    first = load(db, s3)["outcomes"]
    assert [o.status for o in first] == ["loaded"]
    after_first = bronze_counts(db)

    dms.deliver_day(s3, NEXT, resend=True, sent_at=f"{NEXT}T23:45:00")   # a retry sends it again
    second = load(db, s3)["outcomes"]
    assert [o.status for o in second] == ["skipped"]
    assert bronze_counts(db) == after_first


def test_a_file_cut_short_in_transit_is_quarantined(s3, db):
    dms.deliver_day(s3, NEXT)
    key = dms.day_prefix(NEXT) + "sales_transactions.csv"
    data = s3.get(key)
    s3.put(key, data[: len(data) // 2])        # the transfer stopped halfway
    before = bronze_counts(db)

    out = load(db, s3)["outcomes"]
    assert [o.status for o in out] == ["quarantined"]
    assert "sales_transactions.csv does not match its checksum" in out[0].reason
    # Nothing from that night loaded, not even the good files
    assert bronze_counts(db) == before
    assert query(db, "SELECT COUNT(*) FROM control.loads WHERE batch_date = ?", [NEXT])[0][0] == 0
    # The delivery is kept in quarantine with the reason
    reason = json.loads(s3.get(autoload.QUARANTINE + dms.day_prefix(NEXT) + "_reason.json"))
    assert reason["problems"] == [out[0].reason]

    # The dealer system sends it again, complete, and it loads
    dms.deliver_day(s3, NEXT, resend=True, sent_at=f"{NEXT}T23:55:00")
    assert [o.status for o in load(db, s3)["outcomes"]] == ["loaded"]


def test_a_control_file_with_a_wrong_row_count_is_quarantined(s3, db):
    dms.deliver_day(s3, NEXT)
    key = dms.day_prefix(NEXT) + dms.CONTROL
    control = json.loads(s3.get(key))
    data = s3.get(dms.day_prefix(NEXT) + "service_jobs.csv")
    # Same bytes, but the dealer system promised one more job than it sent
    for f in control["files"]:
        if f["name"] == "service_jobs.csv":
            f["rows"] += 1
    s3.put(key, json.dumps(control).encode())
    out = load(db, s3)["outcomes"]
    assert [o.status for o in out] == ["quarantined"]
    assert f"service_jobs.csv has {data.count(b'\n') - 1} rows" in out[0].reason


def test_a_changed_file_for_a_closed_day_is_refused(s3, db):
    export = dms.export_for(CLOSED_DAY)
    sales = export["sales_transactions"]
    export["sales_transactions"] = sales.drop(sales.index[-1:])
    before = query(db, "SELECT COUNT(*) FROM bronze.sales_transactions WHERE _batch_date = ?", [CLOSED_DAY])
    dms.deliver_day(s3, CLOSED_DAY, export, resend=True, sent_at=f"{NEXT}T09:00:00")

    out = load(db, s3)["outcomes"]
    assert [o.status for o in out] == ["refused"]
    assert "sales_transactions.csv changed" in out[0].reason
    after = query(db, "SELECT COUNT(*) FROM bronze.sales_transactions WHERE _batch_date = ?", [CLOSED_DAY])
    assert after == before
    # And it's on record
    assert query(db, "SELECT status FROM control.deliveries WHERE delivery = ? ORDER BY processed_at DESC LIMIT 1",
                 [dms.day_prefix(CLOSED_DAY)])[0][0] == "refused"


def test_the_warehouse_is_not_in_git():
    tracked = subprocess.run(["git", "ls-files", "*.duckdb", "data/"], cwd=DIVISION,
                             capture_output=True, text=True).stdout.split()
    assert tracked == []
    ignored = subprocess.run(["git", "check-ignore", "-q", "pkomm_motors.duckdb"], cwd=DIVISION)
    assert ignored.returncode == 0
