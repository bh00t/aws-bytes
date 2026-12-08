# Lambda approach

Code: [`lambda_checker.py`](lambda_checker.py), deployed as the Lambda function `aws-bytes-dq-footer-checker`.

An **AWS Lambda** function that checks each **Parquet** file as it lands in `raw/`, in two tiers, then sorts it:
- clean → `validated/`
- bad rows split out → `validated/` + `rejected/`
- whole file unsafe → `quarantine/`

All rules are own code (**pyarrow**). Every result goes to a **DynamoDB** file log.

## How it works

<img src="../images/lambda_flow.png" alt="Lambda flow" width="420">

- **Tier 1** = file-level checks: never reads rows → same cost for a 1 MB or a 1 GB file
- **Tier 2** = row-level checks: only if Tier 1 passed; run on whole batches (`pyarrow.compute`), no loop over rows

## Reading only the footer

<img src="../images/lambda_footer.png" alt="Parquet file layout and the 2 footer reads" width="420">

- `PAR1` = the 4-byte marker every Parquet file starts and ends with
- 2 small range reads per file
- no `PAR1` at the end → cut-off file or not Parquet → quarantine

## Why pyarrow

**pyarrow** = the Python library of **Apache Arrow**, an open standard for holding table data in memory column by column ([Arrow overview](https://arrow.apache.org/overview/)).
- reads and writes Parquet, CSV, JSON and ORC, and can read just one part of a file (only the footer, or a batch of rows)
- runs calculations on whole columns at once, in compiled C++ code, not in a Python loop
- the same in-memory format is used by pandas, Spark, DuckDB and others, so data passes between them at little or no cost

| Used for | pyarrow call | Why it helps |
|---|---|---|
| Tier 1: read the footer | `pq.read_metadata` | parses only the footer bytes, no rows |
| Tier 2: read the rows | `ParquetFile.iter_batches` | 250,000 rows at a time → memory stays flat |
| Tier 2: run the row-level checks | `pyarrow.compute` | checks a whole column at once (C++), no Python loop over rows |
| Tier 2: write good / bad rows | `ParquetWriter` | streams rows into 2 new Parquet files (gzip) |

- comes ready-made in the **AWS SDK for pandas** Lambda layer → nothing to package
- limit: that layer's pyarrow has snappy + gzip only (no zstd)

## Expected schema

- what a good file must look like: 19 columns, fixed names, exact types
- stored in one place: the **AWS Glue Data Catalog**, table `aws_bytes_lake.yellow_raw` (also lists allowed spellings like `Airport_fee`)
- read on every call (`glue:GetTable`) → a change there needs no redeploy

## Data quality rules and issue handling

| Rule | Tier | Action |
|---|---|---|
| File is readable (footer readable, row groups add up) | 1 | quarantine |
| Size = what the source sent (`source-bytes`) | 1 | quarantine |
| Same file not delivered twice | before Tier 1 | skip (`skipped_duplicate`) |
| File has rows | 1 | quarantine |
| Every expected column present | 1 | quarantine |
| No column twice | 1 | quarantine |
| Column types = expected schema | 1 | quarantine |
| Column spellings = expected schema | 1 | quarantine |
| New column | 1 | note only |
| Unusual row count | - | not checked here |
| Negative trip duration (dropoff before pickup) | 2 | reject row |
| Pickup outside the file's month | 2 | reject row |

- the code comments start with the same rule names, e.g. search `File has rows` in `lambda_checker.py`
- column with no values fits any type
- Same file not delivered twice = same path + same S3 checksum, already copied → skipped before the footer is read; a changed or unfinished file is checked again
- NULL time → row kept. Negative fares, zero distance, empty meter fields → kept on purpose

> Note: for testing, the same function can also re-check old files when started by **Step Functions** (compare mode); re-runs skip the duplicate check and log as `lambda#compare`.

## Output

| Result | validated/lambda | rejected/lambda | quarantine/lambda |
|---|---|---|---|
| passed | raw file copy | - | - |
| passed_with_rejects | good rows | bad rows + `dq_reasons` | - |
| quarantined | - | - | raw file copy |
| skipped_duplicate | - | - | - |

- file log row: status, reasons, notes, row counts, timings, `max_rss_mb`, `run_id` (Lambda request ID)
- `alert_status = pending` for quarantined / with rejects
- `status = checking` = the duplicate check passed but the run stopped before the end (crash or timeout); the next delivery of the file redoes it
- result changed on re-publish → old copy in the other zone deleted

## Function setup (infra)

| | |
|---|---|
| runtime | Python 3.12, pyarrow from the AWS SDK for pandas layer |
| memory | 2,048 MB |
| `/tmp` | 2,048 MB |
| timeout | 300 s |
| trigger | EventBridge rule on `raw/nyc-taxi/`, failures → SQS |
| env | `FILE_LOG_TABLE`, `GLUE_DATABASE`, `GLUE_TABLE`, `OUTPUT_COMPRESSION` |
| output codec | gzip, set by the template parameter `LambdaOutputCompression` (the layer's pyarrow has snappy + gzip only) |


## Strengths and limits

Strengths
- file-level checks read only the Parquet footer → a bad file is judged in seconds, at the same cost for 1 MB or 1 GB
- pay per millisecond, no cluster to start → checking many small and medium files costs close to nothing
- any rule can be written in plain Python, including checks a rule language can't express
- rows read in batches → memory stays flat however many rows the file has

Limits
- very large files are not a good fit: one run gets at most 10,240 MB memory, 10,240 MB `/tmp` and 30 minutes, and can't spread one file over several machines ([Lambda quotas](https://docs.aws.amazon.com/lambda/latest/dg/gettingstarted-limits.html))
- every rule is own code: to write, test and maintain; no rule library
- no built-in results history or anomaly detection → own log and own history needed
- no built-in "Same file not delivered twice" → own file log needed to recognise a repeat
