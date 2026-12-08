# Runbook: a dealer delivery didn't load

For whoever is on call when the Pkomm Motors numbers for last night are missing.

## 1. Find out what the loader did

Every delivery the loader acted on is in `control.deliveries`, newest first:

```sql
SELECT delivery, status, reason, files, rows, sent_at, processed_at
FROM control.deliveries
ORDER BY processed_at DESC
LIMIT 10;
```

And file by file:

```sql
SELECT file_key, status, rows, sha256, processed_at
FROM control.file_loads
WHERE business_date = DATE '2026-11-14'
ORDER BY processed_at;
```

No row for last night at all? Go to step 2. Otherwise, go by `status`.

## 2. No row: the delivery isn't complete

The loader only picks up a folder once its `_control.json` is there.

```bash
python -m ingestion.autoload
```

The last line lists deliveries that are "not finished yet (no control file)".

- **Files there, no control file:** the transfer is still running or died before the end. Wait for the next delivery window. If it's past the cutoff, ask the dealer system team to resend the night. Don't write a control file by hand: it's the dealer system's promise about what it sent, and the loader can't check anything without it.
- **Nothing there at all:** the export never ran. That's the dealer system team's side.

## 3. `quarantined`

The reason says which file and what was wrong: a checksum that doesn't match (file cut short or changed after the control file was written), a row count that doesn't match, or a file missing from the folder.

1. Read `quarantine/dms/business_date=YYYY-MM-DD/_reason.json`. The bad files are kept next to it for the dealer system team.
2. Nothing from that night loaded, so the warehouse is consistent. Yesterday stays open.
3. Ask for a resend. A complete resend writes a new control file, and the next loader run picks it up and loads it normally. No manual load, no cleanup.

## 4. `refused`

A file for a closed day arrived with different contents. That is never loaded automatically (problem 001).

1. Find out why the dealer system changed a closed day. Usually it's a correction someone made in the dealer system after the fact.
2. If the correction is real, it goes in as an adjustment on the next open day, so the closed day stays as it was reported. Don't reopen the closed day.

## 5. `skipped`

The same files were sent again, so nothing new loaded. No action needed. If this happens every night, the dealer system's retry is firing when it shouldn't, so tell their team.

## 6. Rebuilding the warehouse

The warehouse can always be rebuilt from the landing zone. Nothing else is needed:

```bash
python -m orchestration.nightly rebuild
```

It loads every delivery from scratch, runs every dbt test, and closes every day before the last one. It took 8.8s for 92 deliveries. If the numbers after a rebuild don't match what was reported, the closed-days test fails and the business tables are held back, which is the signal that something in the landing zone changed that shouldn't have.

## 7. Where the landing zone is

| Setting | Value |
|---|---|
| `PKOMM_LANDING_BUCKET` set | That bucket (S3 API). `PKOMM_LANDING_ENDPOINT` says whose: empty for AWS, the R2 address for Cloudflare |
| Not set | `divisions/pkomm-motors/data/landing/` |

The live dashboard reads these from its Streamlit secrets.
