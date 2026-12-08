# 0001: Dealer files land in a bucket, and the warehouse is rebuilt from them

**Status:** Accepted
**Problem:** [002](../../problems/002-database-in-git/README.md)
**Division:** Pkomm Motors

## Context
The Pkomm Motors dealer system (DMS) sends one batch of flat files per business day: sales, service jobs and lot changes, plus branch and staff reference files. Today those files land on one machine, the loader reads whatever is in the folder, and the warehouse that comes out is committed to git so the dashboard can read it.

Real DMS feeds misbehave in a few known ways. A file arrives half written because the transfer was cut off. The same night is sent twice after a retry. A file is short on rows. A day that already closed is sent again with different numbers. The loader has to handle all four without anyone watching.

## Options

### A. Keep committing the warehouse (today)
Simple, and the dashboard starts instantly. But git keeps every copy forever, nobody can tell which files built it, and the raw files are still on one disk.

### B. Commit the raw files instead of the warehouse
Raw history would be safe and versioned. But it's still data in the code repo, it grows every night, and git can't tell a complete delivery from a half written one.

### C. Rebuild everything from the DMS code on every start
The DMS here is deterministic, so this would work for the demo. A real DMS can't regenerate last August on request. It skips the actual practice.

### D. Land files in object storage, load with a manifest check and a load history, rebuild the warehouse from storage (picked)
This is how teams run it with S3 and Snowpipe, ADLS and Auto Loader, or GCS and BigQuery load jobs.

## Decision
Option D.

- **Layout:** `dms/business_date=YYYY-MM-DD/<table>.csv` and `dms/reference/<table>.csv`, each folder closed by `_control.json`. Partitioning by business date (not arrival date) makes a resend of a day land on top of the same day.
- **Done signal:** the DMS writes the control file last. It lists every file with rows, bytes and SHA-256. No control file means the delivery isn't finished, and the loader leaves it alone.
- **Load history:** `control.file_loads` records every file the loader touched, with its checksum, rows and outcome (`loaded`, `skipped`, `quarantined`, `refused`). A file whose key and checksum already loaded is skipped. This is the job Snowpipe's load history and `COPY INTO`'s load metadata do.
- **Validation before load:** each file's checksum and row count must match the control file. One bad file quarantines the whole delivery, because half a day is worse than no day.
- **Quarantine:** the delivery is copied to `quarantine/dms/business_date=.../` with a note saying why. The original stays where it is, so a corrected resend can replace it.
- **Closed days:** a delivery for a closed day whose files changed is refused and recorded, and nothing loads (problem 001's rule, now at the file level).
- **Storage behind one small interface,** with S3 (boto3) and local folder versions. Credentials come from the environment or Streamlit secrets, never from code.
- **The warehouse is a build output.** It's rebuilt from the landing zone on start, and it's no longer in git.

## What I didn't pick, and why
- **Event notifications (S3 to SQS to loader).** That's how Snowpipe auto-ingest is triggered. At one delivery a night, listing the prefix on a schedule is simpler and does the same job. The loader doesn't care how it was woken up.
- **Parquet in the landing zone.** Landing keeps files exactly as the source sent them, and the DMS sends CSV. Converting belongs to the next layer.
- **Git LFS for the database.** It moves the file out of the normal history but keeps data in the code repo's workflow, and it has bandwidth limits.

## Consequences
- The dashboard takes longer to start the first time, because it rebuilds the warehouse. Measured and reported in the write-up.
- Anyone can rebuild the numbers from the landing zone, and every number can be traced to the files and checksums that built it.
- Old copies of the database remain in git history. Rewriting public history to remove about 0.3 MB isn't worth breaking every clone. Noted, not done.
