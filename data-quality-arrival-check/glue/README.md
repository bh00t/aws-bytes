# Glue ETL + Glue Data Quality approach

Code: [`glue_etl_job.py`](glue_etl_job.py), deployed as the Glue job `aws-bytes-dq-glue-etl`.

An **AWS Glue ETL job** (**Spark**) that checks one landed **Parquet** file per run with **AWS Glue Data Quality** rules, then sorts it:
- clean → `validated/`
- bad rows split out → `validated/` + `rejected/`
- whole file unsafe → `quarantine/`

Rules are written in **DQDL** (Data Quality Definition Language); own code only where DQDL has no rule. Every result goes to a **DynamoDB** file log.

## How it works

<img src="../images/glue_flow.png" alt="Glue job flow" width="420">

## Read once, check many

<img src="../images/glue_read_once.png" alt="Read once, check many" width="560">

- `persist(MEMORY_AND_DISK)` + `count()` = the only S3 read of the data
- Spark reads each file as 4 parallel tasks, one per core of the executor
- the script runs on the **driver** and only plans the work; Spark's **workers** read and check the rows (no Python UDF)
- Glue DQ's own caching off (`CACHE_NOTHING`), input is already cached
- `files` rules look at the S3 object, not the rows, so they run before the read; one fails → quarantine, the file is never read

## Expected schema

- what a good file must look like: 19 columns, fixed names, exact types
- stored in one place: the **AWS Glue Data Catalog**, table `aws_bytes_lake.yellow_raw` (also lists allowed spellings like `Airport_fee`)
- the job reads the S3 file directly, case-sensitive, so it sees the file's own names and types
- the 19 columns are also written in the stored rulesets; the job stops if the two lists differ
- `get_table` → empty table with that schema → `SchemaMatch "expected_schema" = 1.0` (name + type, order ignored)

## Data quality rules and issue handling

| Rule | Done by | Ruleset | Action |
|---|---|---|---|
| File is readable | own code | - | quarantine |
| Size = what the source sent | `FileSize` | files (per file) | quarantine |
| Same file not delivered twice | `FileUniqueness` | files (per file) | quarantine |
| File has rows | `RowCount > 0` | schema | quarantine |
| Every expected column present | `ColumnExists` × 19 | schema | quarantine |
| No column twice | own code (no DQDL rule) | - | quarantine |
| Column types = expected schema | `SchemaMatch` | schema | quarantine |
| Column spellings = expected schema | `ColumnNamesMatchPattern` | names | quarantine |
| New column | `ColumnCount <= 19` | notes | note only |
| Unusual row count | `DetectAnomalies` | notes | note only |
| Negative trip duration (dropoff before pickup) | `CustomSql`, row level | rows | reject row |
| Pickup outside the file's month | `CustomSql`, row level | rows | reject row |

- the code comments and the ruleset descriptions use the same rule names, e.g. search `File has rows`
- results published per ruleset (`glue-etl-files`, `-schema`, `-names`, `-notes`, `-rows`) → history in the Glue console
- rule can't be evaluated → job stops (notes excepted)
- column with no values (Spark reads it as `int`) → cast to the expected type before `SchemaMatch`
- NULL time → row kept. Negative fares, zero distance, empty meter fields → kept on purpose

## Rulesets

| Ruleset | Rules | Defined in |
|---|---|---|
| schema (`aws-bytes-dq-schema`) | 21: `RowCount`, `ColumnExists` × 19, `SchemaMatch` | stored ruleset |
| names (`aws-bytes-dq-names`) | 1: `ColumnNamesMatchPattern` | stored ruleset |
| notes (`aws-bytes-dq-notes`) | 2: `ColumnCount`, `DetectAnomalies` | stored ruleset |
| rows (`aws-bytes-dq-rows`) | 2: `CustomSql` × 2, row level | stored ruleset |
| files | 2: `FileSize`, `FileUniqueness` | built by the job for each file (`files_ruleset()`) |
| - | File is readable, No column twice | own code in `glue_etl_job.py` |

- **stored rulesets**: listed in the Glue console under Data Quality, loaded by name on every run, deployed with the stack
- **files** ruleset: not stored, because its rules name the exact S3 file and folder and DQDL has no variables
- why not one Tier 1 ruleset: one evaluation checks one dataset, and the Tier 1 rules need different ones: `schema` checks a copy with empty columns cast to the expected types, `names` checks the file's own column names, and `notes` only warns (Glue scores each ruleset, so warnings stay apart from real failures)
- 9 of Glue Data Quality's 33 rule types are used (31 rules + 2 analyzers, [reference](https://docs.aws.amazon.com/glue/latest/dg/dqdl-rule-types.html))

## Row rules

- each row gets a temporary `dq_row_id`, cached so it stays the same in every step
- the month bounds are added as two columns (`dq_month_start`, `dq_month_end`), so the stored rule is the same for every file
- `CustomSql` returns ids of rows that **pass**, the rest fail
- `DataQualityRulesFail` per row → one flag per row-level check → good and bad rows split
- unknown failed-rule text → job stops (no wrong labels)

## Output

| Result | validated/glue-etl | rejected/glue-etl | quarantine/glue-etl |
|---|---|---|---|
| passed | raw file copy | - | - |
| passed_with_rejects | good rows | bad rows + `dq_reasons` | - |
| quarantined | - | - | raw file copy |

- file log row: status, reasons, notes, row counts, `dq_rules` (every rule + outcome), `step_ms`, `read_partitions`, `run_id`
- `alert_status = pending` for quarantined / with rejects
- result changed on re-run → old copy in the other zone deleted

## Job setup (infra)

| | |
|---|---|
| version | Glue 5.0 (Spark 3.5, Python 3.11) |
| workers | G.1X × 2 = 1 driver + 1 executor (4 vCPU, 16 GB each), 2 DPU minimum ([AWS Glue pricing](https://aws.amazon.com/glue/pricing/)) |
| limits | 15 min timeout; up to 40 runs at a time (the measuring run starts 10) |
| writes | `coalesce(1)` → one part file in `_tmp/glue-etl/<key>/` → copied to final key → scratch deleted |
| Spark UI | on, logs in `_spark-ui/glue-etl/` |
| output codec | zstd, set by the template parameter `GlueOutputCompression` |
| arguments | `--file_key` (under `raw/`), `--bucket`, `--file_log_table`, `--glue_database`, `--glue_table`, `--output_compression`, `--dq_ruleset_prefix` |


## Strengths and limits

Strengths
- rules are declarative (DQDL): short, readable, changed without touching job code
- Glue keeps every run's rule results → an audit trail and a quality history per ruleset
- row-level results tag each row with the rules it failed → good and bad rows split without own code
- Spark spreads a big file over many workers → large files are handled by adding workers
- built-in anomaly detection on metrics such as row count, learned from past runs

Limits
- fixed cost per run: start-up time + a 2-DPU, 1-minute billing minimum ([AWS Glue pricing](https://aws.amazon.com/glue/pricing/)) → costly for many small files, unless several files share a run
- not every check fits DQDL: some still need code (unreadable file, duplicate column names), and per-file values need the ruleset written at run time
- anomaly detection needs history in date order before its flags can be trusted
- each separate ruleset evaluation adds its own overhead; row-level rules are the most expensive part
- many runs at once can hit Glue's API rate limit (each run loads the stored rulesets) → cap concurrency and retry with backoff
