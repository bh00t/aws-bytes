# How do you stop a bad Parquet file at the door of your S3 data lake, before it breaks pipelines or skews your numbers?

A Parquet file lands every month from a source you don't control. Before anyone uses it, two questions need an answer: can the whole file be trusted, and which rows are wrong? Here both are answered two ways, with a small Lambda and with AWS Glue Data Quality inside a Glue ETL job, on the same files with the same checks.

**Findings:**
- Both approaches gave the same verdict on all 93 files and found the same 82,309 bad rows, so the choice is about cost, scale and upkeep, not accuracy.
- Every file-level check can be answered from the Parquet footer alone: the Lambda read 0.9 MB to judge 5.45 GB of files.
- For files of this size (~60 MB on average), the Lambda was faster and cheaper: 24 s per file with bad rows (median) and about 4 cents for all 93 files, against 257 s and $4.57 for Glue.
- Glue pays a fixed cost on every run (start-up + a 1-minute billing minimum); on files with bad rows, more than half of the job time went to the row rules.
- Glue Data Quality gives rules as configuration, row-level results and a score history out of the box; with Lambda, each of these is your own code.
- **Architectural verdict:** reach for AWS Glue + Glue Data Quality when file size or row-rule complexity outgrows Lambda, or when you want e.g. declarative DQDL rules, published evaluation history, ordered anomaly tracking. Keep Lambda for fast, low-cost arrival checks on smaller files—or use the hybrid path where Lambda gates the file cheaply first and Glue Data Quality evaluates rows only when needed.

## PoC scenario

| | |
|---|---|
| Source | NYC TLC Yellow trip records: 93 monthly Parquet files, Jan-2019 → Sep-2026, 5.45 GB, 341,589,889 rows |
| Planted files | Small test files for problems the real feed never had: damaged footer, cut-off copy, zero rows, missing column, column twice, fare as text, size mismatch, same file twice, 14 known bad rows |
| Goal | Check every landed file before use: block untrustworthy files, split bad rows from good ones, send an alert, log every result |

## Data quality checks

| Level | Check | Action |
|---|---|---|
| File | File is readable | Quarantine the file |
| File | Size = what the source sent | Quarantine the file |
| File | Same file not delivered twice | Stop the repeat (Lambda skips it, Glue quarantines it) |
| File | File has rows | Quarantine the file |
| File | Every expected column present | Quarantine the file |
| File | No column twice | Quarantine the file |
| File | Column types = expected schema | Quarantine the file |
| File | Column spellings = expected schema | Quarantine the file |
| File | New column | Note only |
| File | Unusual row count | Note only |
| Row | Negative trip duration (dropoff before pickup) | Reject the row |
| Row | Pickup outside the file's month | Reject the row |

Expected schema = the feed's original 2019 schema, kept as a table in the AWS Glue Data Catalog (`aws_bytes_lake.yellow_raw`). Row checks run only on files that passed the file checks.

## Options considered

Two of these are built here and compared on the same files: approach 1 (Lambda) and approach 2 (Glue).

| # | Option | How it works | Best for | Built here |
|---|---|---|---|---|
| 1 | Lambda | Own Python code: reads the Parquet footer (the file's small summary), then rows in batches | Files up to a few hundred MB, checked as they land | Yes |
| 2 | Glue ETL job + Glue Data Quality | Checks written as DQDL rules, run by Spark | Large files, CSV/JSON, many datasets, rules as configuration | Yes |
| 3 | Glue Data Quality on a catalog table | Scores a whole table on a schedule | Health of a curated table, not a gate for one landed file | No (met 6 of this PoC's 16 needs) |
| 4 | EMR Serverless + Amazon EMR Data Quality | Spark on EMR with the same data quality engine as Glue | Teams already running Spark on EMR | No |
| 5 | Hybrid: Lambda file gate → Glue Data Quality row rules | Cheap file checks first, Spark only for trusted files | Recommended for this kind of feed | No (design only) |

---

## Architecture

![Architecture](images/architecture.png)

Both approaches read the same `raw/` files and write only to their own folders (`validated/<approach>/`, …) and their own log rows, so both can run at the same time.

---

## Setup (once)

**You need:** an AWS account · an IAM user with admin rights (to deploy) · AWS CLI v2 (your terminal or AWS CloudShell) · this repo cloned · an S3 bucket for deployment files (`<DEPLOY_BUCKET>`).

**1. Package and deploy** with the admin user. Run `package` from inside `infra/`:
```bash
cd infra
aws cloudformation package --template-file template.yaml --s3-bucket <DEPLOY_BUCKET> --s3-prefix data-quality-arrival-check --output-template-file packaged.yaml --region ap-south-1
aws cloudformation deploy --template-file packaged.yaml --stack-name aws-bytes-dq-arrival-check --capabilities CAPABILITY_NAMED_IAM --parameter-overrides AlertEmail=<YOUR_EMAIL> --region ap-south-1
cd ..
```
Then click the link in the "AWS Notification - Subscription Confirmation" email.

**2. Use the runner role** for everything below. Add to `~/.aws/config`:
```ini
[profile dqrunner]
role_arn = arn:aws:iam::<ACCOUNT_ID>:role/poc-dq-runner
source_profile = default
region = ap-south-1
```

**3. Land the data** (93 months; `to` pins the last month so your counts match ours):
```bash
aws stepfunctions start-execution --state-machine-arn arn:aws:states:ap-south-1:<ACCOUNT_ID>:stateMachine:aws-bytes-dq-land --input '{"to":"2026-09"}' --query executionArn --output text --profile dqrunner
```

---

## Approach 1: Lambda

How it works: one Python function (pyarrow) checks each file. The file checks read only the S3 metadata and the Parquet footer; the row checks read 250,000 rows at a time. In daily use it runs on every new file as it lands (S3 → EventBridge → Lambda).
Details: [lambda/README.md](lambda/README.md) · code: [lambda/lambda_checker.py](lambda/lambda_checker.py)

To measure it on all 93 files, a Step Functions run sends each file to the function, 5 at a time:

![Lambda measuring run](images/stepfunctions_lambda.png)

**Run:**
```bash
aws stepfunctions start-execution --state-machine-arn arn:aws:states:ap-south-1:<ACCOUNT_ID>:stateMachine:aws-bytes-dq-compare --query executionArn --output text --profile dqrunner
aws stepfunctions describe-execution --execution-arn <ExecutionArn> --query "[status, startDate, stopDate, output]" --profile dqrunner
```
**Output** (our run):
```text
"SUCCEEDED", "2026-12-08T20:47:25+05:30", "2026-12-08T20:51:42+05:30",
{"files":93,"passed":0,"passed_with_rejects":49,"quarantined":44,"errors":0,"rows":341589889,
 "rows_rejected":82309,"rejected_negative_trip_duration":72484,"rejected_pickup_outside_file_month":9825,
 "bytes_in_files":5450358081,"footer_bytes_read":920617,"max_duration_ms":40129,"max_rss_mb":604}
```
**Result:**
- ⏱️ 4 min 16 s for 93 files (5 at a time): 0.24 s per quarantined file, 24 s median (40 s max) per file with bad rows.
- ➕ File checks read 0.9 MB for 5.45 GB of files; no start-up time.
- ➖ Every rule is code you write and maintain; no built-in history.
- ⚠️ Lambda limits: 10,240 MB memory and `/tmp`, 30 minutes per run ([Lambda quotas](https://docs.aws.amazon.com/lambda/latest/dg/gettingstarted-limits.html)). Our largest file used 604 MB and 40 s.

---

## Approach 2: Glue ETL job + Glue Data Quality

How it works: one Glue ETL job run (Glue 5.0, 2 workers) checks one file, to match the Lambda's one file per call. The job reads the file with Spark, so it sees the file's own columns and types, and runs the checks as 5 Glue Data Quality rulesets.
Details: [glue/README.md](glue/README.md) · code: [glue/glue_etl_job.py](glue/glue_etl_job.py)

| Results under (job's Data quality tab) | Rules | Checks |
|---|---|---|
| `glue-etl-files` | `FileSize`, `FileUniqueness` | size = what the source sent · same file not delivered twice |
| `glue-etl-schema` | `RowCount > 0`, `ColumnExists` (×19), `SchemaMatch` | file has rows · expected columns present · types = expected schema |
| `glue-etl-names` | `ColumnNamesMatchPattern` | spellings = expected schema |
| `glue-etl-notes` | `ColumnCount`, `DetectAnomalies` | new column · unusual row count (notes only) |
| `glue-etl-rows` | 2 row-level `CustomSql` | negative trip duration · pickup outside the month |

4 are stored rulesets (`aws-bytes-dq-schema`, `-names`, `-notes`, `-rows`), deployed with the stack and loaded by name; the job stops if they disagree with the expected schema. The `files` rules name the exact S3 file, so the job writes them for each file. Own code only for: file readable, no column twice.

To measure it on all 93 files, a Step Functions run starts one job run per file, 10 at a time, and writes each Glue run ID to the file's log row:

![Glue measuring run](images/stepfunctions_glue_etl.png)

> ⚠️ **Many Glue jobs in parallel can hit AWS's API request-rate limit ("Rate exceeded").** Glue throttles API calls per account and per Region, and the limit for each API isn't published; it can be lower on some (e.g. new) accounts. Each run here loads its 4 stored rulesets from the Glue API, so 40 runs starting together were throttled and failed. Cap the concurrency (10 worked here), let the client retry with backoff, or ask AWS Support for a higher limit.

**Glue Data Quality features used:**

| Feature | What it gives |
|---|---|
| DQDL rules | Each check is one line of configuration, kept in stored rulesets |
| Reference datasets | `SchemaMatch` compares each file with the expected schema, passed in as a second dataset |
| Row-level results | Every row comes back labelled with the rules it failed; that label splits good rows from bad |
| Results history | Every evaluation is published; the console keeps a score history per ruleset |
| Anomaly detection | `DetectAnomalies` learns a metric's normal range from earlier runs |
| Spark scale | Big files spread over more workers; Parquet, CSV, JSON and table formats |

![Glue Data Quality: glue-etl-notes, new column found](images/glue_dq_notes_new_column.png)

*`glue-etl-notes` on 2025-01: `ColumnCount` failed (20 columns, new `cbd_congestion_fee`), a note only.*

![Glue Data Quality: row rules on the planted file P7](images/glue_dq_rows.png)

*`glue-etl-rows` on planted file P7 (1,000 rows, 14 known bad rows): both row rules failed, `Compliance: 0.99`.*

> ⚠️ **Check the bad-row count, not just the "Compliance" number.** In the Glue console, Compliance = the share of rows that passed a rule (1 = 100%). It is rounded, so a file with a few dozen bad rows out of ~3 million still shows 1 and looks clean, even though the rule failed.

**Run:**
```bash
aws stepfunctions start-execution --state-machine-arn arn:aws:states:ap-south-1:<ACCOUNT_ID>:stateMachine:aws-bytes-dq-compare-glue-etl --query executionArn --output text --profile dqrunner
aws stepfunctions describe-execution --execution-arn <ExecutionArn> --query "[status, startDate, stopDate, output]" --profile dqrunner
```
**Output** (our run):
```text
"SUCCEEDED", "2026-12-08T21:43:28+05:30", "2026-12-08T22:22:49+05:30",
{"files":93,"passed":0,"passed_with_rejects":49,"quarantined":44,"errors":0,"rows":341589889,
 "rows_rejected":82309,"rejected_negative_trip_duration":72484,"rejected_pickup_outside_file_month":9825,
 "bytes_in_files":5450358081,"job_execution_s_total":18679,"job_execution_s_max":568,"billed_dpu_hours":10.3772}
```
**Result:**
- ⏱️ 39 min 21 s for 93 files (10 at a time): 86 s median per quarantined file, 257 s median (568 s max) per file with bad rows.
- 💰 10.38 DPU-hours ≈ $4.57 at $0.44 per DPU-hour ([AWS Glue pricing](https://aws.amazon.com/glue/pricing/)).
- ➕ Rules as configuration, labelled rows, score history, scales with workers.
- ➖ Each run needs ~47 s to start (median); on a file with bad rows, 56% of the time goes to the row rules.

---

## Alerts

At a configured frequency, the alert notifier picks up the issues found and sends one email notification per approach.

![Alert email: glue-etl](images/alert_email_glue_etl.png)

---

## Results

| | Lambda | Glue ETL + Glue Data Quality |
|---|---|---|
| Verdict on the 93 files | 44 blocked, 82,309 bad rows | identical |
| Planted test files caught | 8 of 9 (not "same file twice") | 9 of 9 |
| Time per file with bad rows (median) | 24 s | 257 s |
| Time for 93 files | 4 min 16 s (5 at a time) | 39 min 21 s (10 at a time) |
| Cost for 93 files | ≈ $0.04 (estimate) | $4.57 (measured) |
| Size limit | 10 GB memory, 30 minutes per file | scales with workers (Spark) |
| Rules as configuration, row labels, history | own code | built in |

The 44 blocked files are every month from Feb-2023 on: the feed changed some column types and the spelling of `airport_fee` then. Both approaches block them until the expected schema is updated on purpose.

**Gotchas found on the way:**
- **Spark reads an all-empty Parquet column as `int`.** Early-2019 files have an empty `airport_fee`; a strict type check would block them. Both approaches treat a column with no values as fitting any type.
- **`DetectAnomalies` needs history in order.** Checking 40 months at once gave it no usable history. It also needs `glue:GetDataQualityResult` on the job's role. Use it on the live feed, one month after another. Monthly counts are noisy (seasons, COVID months), so it stays a note.
- **Parallel Glue runs need their own scratch folder.** Ours collided and 2 runs failed; the fix is one folder per landed file.
- **Set the output compression.** With the default Snappy, the files rewritten without their bad rows came out bigger than the originals (Glue 3.92 GB, Lambda 3.41 GB, originals 2.76 GB). With Lambda gzip and Glue zstd they are now slightly smaller (2.73 GB and 2.71 GB).
- **Compression costs time in Lambda.** After the switch from Snappy to gzip (the only change in that step), the Lambda's row step went from 2.6 s to 24 s per file with bad rows (median). Pick the codec for what matters more: storage or speed.
- **The AWS SDK for pandas layer's pyarrow can't write zstd** (only snappy and gzip), so the Lambda writes gzip. Test codecs in the exact runtime, not a local pip install.

## Hybrid path

Lambda checks the file cheaply first; Glue Data Quality checks rows only for files that pass (option 5, design only):

![Hybrid: Lambda file gate, then Glue Data Quality row rules](images/hybrid.png)

## Options not built

| Option | Why it would help |
|---|---|
| Several files per Glue job run | pays Glue's start-up and 1-minute minimum once, not per file |
| Glue Flex | lower price ($0.29 vs $0.44 per DPU-hour) for runs that can wait ([AWS Glue pricing](https://aws.amazon.com/glue/pricing/)) |
| Lambda reads row groups straight from S3 | no `/tmp` copy, so bigger files fit |
| Alerts from Glue Data Quality's own results event | no polling notifier |
| Load the stored rulesets once per measuring run and pass them to each job | no per-job API calls, so no rate limit at high concurrency |

## Clean up

Run with your admin user:
```bash
# 1. Empty the lake bucket (CloudFormation can't delete a bucket that has files)
aws s3 rm s3://aws-bytes-lake-<ACCOUNT_ID>-ap-south-1 --recursive

# 2. Delete everything the stack created
aws cloudformation delete-stack --stack-name aws-bytes-dq-arrival-check --region ap-south-1

# 3. Glue creates its job log groups itself (not part of the stack): list, then delete each
aws logs describe-log-groups --log-group-name-prefix /aws-glue/jobs --region ap-south-1 --query "logGroups[].logGroupName" --output text
```

[`runbook.ps1`](runbook.ps1) has every command, one per line, with the expected output after each, including the planted test files.