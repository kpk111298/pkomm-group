# 002: The warehouse lives in the code repo

**Division:** Pkomm Motors
**Domain:** File landing and loading
**Level:** 2
**Status:** Fixed, tested and written up

*Pkomm Group and its businesses are fictional. The data is simulated, the engineering is real.*

## The everyday version
A restaurant gets its groceries at the back door every morning. They go into the storage room, get checked against the delivery slip, and the kitchen cooks from there. Nobody keeps the vegetables in the office filing cabinet, and nobody cooks from whatever is in the chef's car. That's what Pkomm Motors was doing with its data.

## Where I've seen this on the job
At a national trucking company, source files landed in S3 and loaded into Snowflake with Glue and Snowpipe. The code repo only held code, and every file that loaded left a record. This problem moves Pkomm Motors to the same split.

## The problem

### The ticket
From the data team lead:

> If your laptop dies tonight, can we rebuild the dashboard? Which dealer files is it built from, and how do we know none of them loaded twice?

### What is actually wrong
1. **The warehouse file is committed to git.** `pkomm_motors.duckdb` sits next to the code, and the dashboard reads it straight from the repo. Every rebuild adds another full copy to git history. There are three so far, and an earlier version of this project had a bot that committed the database every day.
2. **The dealer files only exist on one machine.** The nightly export lands in `data/source/`, which is (rightly) kept out of git. So it's kept nowhere. If that disk is gone, the raw history is gone.
3. **Nothing checks a delivery.** The loader reads whatever CSVs are in a folder. A file that arrives half written, or arrives twice, or is missing rows, loads anyway. Nothing records which file built which number.

### Why it matters
Raw files are the one thing you can't recreate. Everything downstream (cleaned tables, business tables, the dashboard) can be rebuilt from them, but only if they're kept safely and loaded exactly once.

### Constraints
Free tools only. Same code has to run on AWS S3 or Cloudflare R2 by changing settings, not code. The live dashboard must keep working, and its numbers must not move by a cent.

## The solution

### 1. The fix in plain words
- **The dealer system delivers to a landing zone,** laid out like an S3 bucket: `dms/business_date=YYYY-MM-DD/`, one CSV per table, and a control file written last. The control file lists every file with its row count and SHA-256 checksum. If there's no control file, the delivery isn't finished.
- **An auto loader picks up deliveries,** the way Snowpipe does. It only takes complete deliveries, checks every file against the control file, and keeps a load history keyed by file and checksum. The same file never loads twice. A file that doesn't match goes to quarantine and nothing from that delivery loads. A changed file for a closed day is refused (problem 001).
- **The warehouse is a build output, not a file in git.** The dashboard rebuilds it from the landing zone when it starts.
- **Storage is a setting.** With `PKOMM_LANDING_BUCKET` set, the code talks to S3 (AWS, R2 or anything with the S3 API) through boto3. Without it, a local folder with the same layout.

### 2. Why this way
See [the design note](../../docs/decisions/0001-dealer-files-land-in-a-bucket.md).

### 3. Proof
See the write-up. Tests: `divisions/pkomm-motors/tests/test_landing_zone.py`, run against a real S3 API (moto).

### 4. Runbook
See [runbook.md](runbook.md).

## Write-up
[Every file loads once, and only when it's all there](https://pkomm.com/blog/every-file-loads-once/). Real numbers from the rebuild, the fingerprints that prove nothing moved, and the Send it twice and Cut a file short buttons.

Live dashboard: [pkomm-group.streamlit.app](https://pkomm-group.streamlit.app)
