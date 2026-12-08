"""
glue_etl_job.py - data quality check of one landed TLC Yellow Parquet file with AWS Glue Data Quality
(one file per job run).

Rules: 4 stored rulesets (infra/template.yaml) loaded by name, plus FileSize / FileUniqueness written per file.
Result: validated/ | rejected/ | quarantine/ (folder "glue-etl") + one row in the DynamoDB file log.
How it works: glue/README.md

Job arguments: --file_key, --bucket, --file_log_table, --glue_database, --glue_table,
               --output_compression (default zstd), --dq_ruleset_prefix
"""

import datetime as dt                          # log timestamps
import re                                      # read the file's year/month from its S3 key
import sys                                     # job arguments
import time                                    # timings written to the file log (tier1_ms, duration_ms, step_ms)

import boto3                                   # AWS SDK: S3, Glue Data Catalog, DynamoDB
from botocore.config import Config               # retry settings for the Glue client
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark import StorageLevel

from awsglue.context import GlueContext                # Glue's wrapper around the Spark session
from awsglue.dynamicframe import DynamicFrame          # Glue's table type: Glue Data Quality takes this, not a Spark DataFrame
from awsglue.transforms import SelectFromCollection    # picks one part of Glue DQ's output: per-rule or per-row results
from awsglue.utils import getResolvedOptions           # reads --name value job arguments
from awsgluedq.transforms import EvaluateDataQuality   # Glue Data Quality inside an ETL job

APPROACH = "glue-etl"                          # folder under validated/ rejected/ quarantine/
SK = f"{APPROACH}#compare"                     # name in the file log; this job runs only from the Step Functions run
ZONES = ("validated", "rejected", "quarantine")
PICKUP, DROPOFF = "tpep_pickup_datetime", "tpep_dropoff_datetime"
# the 2 row checks, as named in dq_reasons and rejects_by_rule
NEGATIVE_TRIP, OUTSIDE_MONTH = "negative_trip_duration", "pickup_outside_file_month"
ROW_ID = "dq_row_id"                           # temporary row number; the row-level CustomSql rules return it for passing rows
MONTH_START, MONTH_END = "dq_month_start", "dq_month_end"   # month bounds for Pickup outside the file's month
RULESETS = ("schema", "names", "notes", "rows")           # stored rulesets: <prefix>-schema, <prefix>-names, ...
# How each row check is recognised in DataQualityRulesFail: a piece of text that only that rule contains
RULE_MARKS = {f"{DROPOFF} >= {PICKUP}": NEGATIVE_TRIP, MONTH_START: OUTSIDE_MONTH}

s3 = boto3.client("s3")
# Up to 40 job runs start together and each loads 4 stored rulesets: without retries Glue answers
# "Rate exceeded" and the run fails. Standard retries wait with a random, growing pause and try again (up to 10 times).
glue = boto3.client("glue", config=Config(retries={"max_attempts": 10, "mode": "standard"}))


# ---------------------------------------------------------------------------
# Spark / Glue setup
# ---------------------------------------------------------------------------
def start_glue():
    """Glue context + Spark settings this checker depends on."""
    sc = SparkContext.getOrCreate()
    glue_ctx = GlueContext(sc)
    spark = glue_ctx.spark_session
    spark.conf.set("spark.sql.caseSensitive", "true")       # keep airport_fee and Airport_fee apart
    spark.conf.set("spark.sql.session.timeZone", "UTC")     # times compared exactly as written in the file, no time-zone shift
    spark.conf.set("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")  # same precision as the source
    return glue_ctx, spark


def job_args():
    """Required job arguments. The run ID is not one of them: the Step Functions run writes the real Glue
    run ID onto the log row after the job ends (JOB_RUN_ID did not reach the script on Glue 5.0)."""
    return getResolvedOptions(sys.argv, ["file_key", "bucket", "file_log_table", "glue_database", "glue_table",
                                         "output_compression", "dq_ruleset_prefix"])


def s3_uri(bucket, key):
    """Where Spark reads and writes (kept in one place so a laptop test can point it elsewhere)."""
    return f"s3://{bucket}/{key}"


# ---------------------------------------------------------------------------
# Expected schema: the Glue table yellow_raw (columns + types, dq.known_spellings)
# ---------------------------------------------------------------------------
def get_expected_schema_from_glue(db, table):
    """Reads the expected schema (columns, types, allowed spellings) from the Glue Data Catalog table
    given in the job arguments --glue_database / --glue_table (read on every run, no cache)."""
    table_def = glue.get_table(DatabaseName=db, Name=table)["Table"]
    spellings = table_def.get("Parameters", {}).get("dq.known_spellings", "")
    return {
        "types": {c["Name"].lower(): c["Type"].lower() for c in table_def["StorageDescriptor"]["Columns"]},
        "known_spellings": {x.strip() for x in spellings.split(",") if x.strip()},
    }


# ---------------------------------------------------------------------------
# Stored rulesets: the fixed DQDL rules, deployed with the stack (infra/template.yaml)
# ---------------------------------------------------------------------------
def load_rulesets(prefix):
    """Fetch the 4 stored rulesets by name -> {"schema": "Rules = [ ... ]", "names": ..., ...}."""
    return {name: glue.get_data_quality_ruleset(Name=f"{prefix}-{name}")["Ruleset"] for name in RULESETS}


def check_rulesets_match(rulesets, expected):
    """
    The column list exists twice: in the expected schema table and in the stored rulesets. Stop the job if
    they differ, so an expected-schema change without a ruleset change can never pass a file by mistake.
      schema ruleset: one ColumnExists per expected column, no more, no less
      names ruleset:  the allowed spellings = expected columns + dq.known_spellings
      notes ruleset:  ColumnCount <= number of expected columns
      rows ruleset:   both row checks can still be told apart (see RULE_MARKS)
    """
    in_ruleset = set(re.findall(r'ColumnExists\s+"([^"]+)"', rulesets["schema"]))
    in_expected = set(expected["types"])
    if in_ruleset != in_expected:
        raise RuntimeError(f"stored ruleset schema does not match the expected schema: only in ruleset "
                           f"{sorted(in_ruleset - in_expected)}, only in expected {sorted(in_expected - in_ruleset)}")
    pattern = re.search(r'ColumnNamesMatchPattern\s+"\^\(([^)]*)\)\$"', rulesets["names"])
    if not pattern or set(pattern.group(1).split("|")) != set(allowed_spellings(expected)):
        raise RuntimeError("stored ruleset names: allowed spellings differ from the expected schema")
    count = re.search(r"ColumnCount\s*<=\s*(\d+)", rulesets["notes"])
    if not count or int(count.group(1)) != len(in_expected):
        raise RuntimeError(f"stored ruleset notes: ColumnCount bound differs from the {len(in_expected)} expected columns")
    for mark in RULE_MARKS:                                   # row rules must still be recognisable
        if mark not in rulesets["rows"]:
            raise RuntimeError(f"stored ruleset rows: no rule contains '{mark}'")


# ---------------------------------------------------------------------------
# Glue Data Quality: one helper for every ruleset
# ---------------------------------------------------------------------------
def evaluate(glue_ctx, df, ruleset, context, references=None, strict=True):
    """
    Runs a DQDL ruleset on a Spark DataFrame with Glue Data Quality.
    references = {alias: DataFrame} for rules that compare with another dataset (SchemaMatch).
    Returns (rule_outcomes, row_outcomes): rule_outcomes = list of {ruleset, rule, outcome, failure_reason};
    row_outcomes = the DataFrame with the 4 row-level columns added (DataQualityRulesPass / Fail / Skip /
    DataQualityEvaluationResult). Results are published, so every run shows in the Glue console's
    Data quality history (each evaluation context keeps its own history).
    strict=True: a rule that could not be evaluated stops the job (it must never look like a pass).
    strict=False (note-only rules): it is returned with its own outcome and becomes a note.
    """
    extra = {}
    if references:
        extra["additional_data_sources"] = {alias: DynamicFrame.fromDF(ref, glue_ctx, alias)
                                            for alias, ref in references.items()}
    frames = EvaluateDataQuality().process_rows(
        frame=DynamicFrame.fromDF(df, glue_ctx, context),
        ruleset=ruleset,
        publishing_options={
            "dataQualityEvaluationContext": context,          # name shown in the results history
            "enableDataQualityCloudWatchMetrics": False,      # no CloudWatch metrics (no alarms use them)
            "enableDataQualityResultsPublishing": True,       # keep each run's scores in Glue
        },
        additional_options={"performanceTuning.caching": "CACHE_NOTHING"},   # input already cached by run_checks(); caching again only uses memory
        **extra,
    )
    rules = SelectFromCollection.apply(dfc=frames, key="ruleOutcomes").toDF().collect()
    rows = SelectFromCollection.apply(dfc=frames, key="rowLevelOutcomes").toDF()
    outcomes = [{"ruleset": context, "rule": r["Rule"], "outcome": r["Outcome"],
                 "failure_reason": r["FailureReason"] if "FailureReason" in r.asDict() else None}
                for r in rules]
    for o in outcomes:
        if strict and o["outcome"] not in ("Passed", "Failed"):
            raise RuntimeError(f"Glue Data Quality could not evaluate rule {o['rule']}: {o}")
    return outcomes, rows


def failed_rules(outcomes):
    """The rules of one evaluation that failed."""
    return [o for o in outcomes if o["outcome"] == "Failed"]


# ---------------------------------------------------------------------------
# Tier 1: file-level checks
# ---------------------------------------------------------------------------
def head(bucket, key):
    """S3 HeadObject (reads no data): size, a checksum to recognise the same file again, and the
    metadata the Lander (lander_lambda.py) wrote when it copied the file in: source-url, source-bytes."""
    info = s3.head_object(Bucket=bucket, Key=key, ChecksumMode="ENABLED")
    # the checksum key's name depends on the uploader (ChecksumCRC32, ChecksumCRC64NVME, ...);
    # no checksum stored -> use the ETag, S3's fingerprint of the upload
    alg = next((k for k in info if k.startswith("Checksum") and k != "ChecksumType"), None)
    identity = f"{alg}:{info.get('ChecksumType', '')}:{info[alg]}" if alg else f"ETag:{info['ETag'].strip(chr(34))}"
    return {"size": info["ContentLength"], "checksum": identity,
            "landed_at": info["LastModified"].isoformat(), "meta": info.get("Metadata", {})}


def root_cause(e):
    """Spark errors reach Python wrapped in a generic message; dig out the real cause for the quarantine reason."""
    java_err = getattr(e, "java_exception", None)
    if java_err is None:
        return str(e).strip().splitlines()[0] if str(e).strip() else type(e).__name__
    while java_err.getCause() is not None:
        java_err = java_err.getCause()
    return f"{java_err.getClass().getSimpleName()}: {java_err.getMessage()}"


def dq_str(text):
    """Escape double quotes so an S3 path can sit inside a DQDL rule's quotes."""
    return text.replace('"', '\\"')


def files_ruleset(bucket, key, source_bytes):
    """The per-file ruleset: Size = what the source sent (FileSize) and Same file not delivered twice
    (FileUniqueness). Both look at the S3 object, not the rows, and name this exact file / folder,
    which is why they cannot be stored rulesets."""
    folder = key.rsplit("/", 1)[0] + "/"
    rules = [f'FileUniqueness "{dq_str(s3_uri(bucket, folder))}" = 1.0']
    if source_bytes is not None:
        rules.insert(0, f'FileSize "{dq_str(s3_uri(bucket, key))}" = {int(source_bytes)} B')
    return "Rules = [ " + ", ".join(rules) + " ]"


def duplicate_columns(df):
    """No column twice (own code, DQDL has no rule for it): the same name in different case,
    e.g. airport_fee and Airport_fee. Spark runs case-sensitive, so both columns are visible."""
    seen, dups = {}, []
    for c in df.columns:
        if c.lower() in seen:
            dups.append(f"{seen[c.lower()]} / {c}")
        seen.setdefault(c.lower(), c)
    return dups


def spark_type(hive, file_type):
    """Expected-schema type -> Spark type, so the reference table for SchemaMatch can be built.
    Spark has two timestamp types (with / without time zone); "timestamp" accepts either."""
    if hive == "timestamp" and file_type in (T.TimestampType(), T.TimestampNTZType()):
        return file_type
    return {"bigint": T.LongType(), "int": T.IntegerType(), "smallint": T.ShortType(), "tinyint": T.ByteType(),
            "double": T.DoubleType(), "float": T.FloatType(), "string": T.StringType(),
            "boolean": T.BooleanType(), "timestamp": T.TimestampType()}[hive]


def expected_frames(spark, df, expected):
    """
    The DataFrames the schema rules check:
      checked   = the file's expected columns, lower-case names, all-empty columns cast to the expected schema type
      named     = the file's expected columns as spelled in the file (for the spelling rule)
      reference = empty DataFrame with the expected schema's columns and types (SchemaMatch alias "expected_schema")
    New columns are left out of these DataFrames (New column is a note, not a quarantine reason).
    Also returns which columns differ in type (non-empty columns only), for the reason text.
    """
    file_types = {f.name.lower(): f.dataType for f in df.schema.fields}
    cols = [c for c in df.columns if c.lower() in expected["types"]]
    ref_schema = T.StructType([T.StructField(c, spark_type(t, file_types.get(c)), True)
                               for c, t in expected["types"].items()])
    want = {f.name: f.dataType for f in ref_schema.fields}
    checked, differs = [], []
    for c in cols:
        name_lower, got = c.lower(), file_types[c.lower()]
        if got != want[name_lower]:
            # a type differs: does the column hold any value at all? (limit(1) stops at the first one)
            has_value = df.select(F.col(f"`{c}`")).where(F.col(f"`{c}`").isNotNull()).limit(1).count() > 0
            if not has_value:                                 # no values -> fits any type (same as Lambda)
                checked.append(F.col(f"`{c}`").cast(want[name_lower]).alias(name_lower))
                continue
            differs.append(f"{c}: {got.simpleString()} (expected {want[name_lower].simpleString()})")
        checked.append(F.col(f"`{c}`").alias(name_lower))
    return (df.select(checked), df.select([F.col(f"`{c}`") for c in cols]),
            spark.createDataFrame([], ref_schema), differs)


def allowed_spellings(expected):
    """Each expected column may be written lower-case or as one of dq.known_spellings."""
    return sorted(set(expected["types"]) | {s for s in expected["known_spellings"] if s.lower() in expected["types"]})


# ---------------------------------------------------------------------------
# Tier 2: row-level checks
# ---------------------------------------------------------------------------
def file_month(key):
    """The month a file is for, from its key: .../year=YYYY/month=MM/... or ..._YYYY-MM.parquet."""
    m = re.search(r"year=(\d{4})/month=(\d{2})/", key) or re.search(r"_(\d{4})-(\d{2})\.parquet$", key)
    return (int(m.group(1)), int(m.group(2))) if m else None


def with_month_bounds(df, year_month):
    """
    Adds the bounds for Pickup outside the file's month as two columns, so the stored rule is the same text for every file:
      dq_month_start = first moment of the file's month, dq_month_end = first moment of the next month.
    Same timestamp kind as the pickup column (a string cast keeps the wall-clock time, no time zone shift).
    Month unknown -> both NULL -> the rule lets every row pass (a note says the check was skipped).
    """
    kind = df.schema[PICKUP].dataType
    if not year_month:
        return (df.withColumn(MONTH_START, F.lit(None).cast(kind))
                  .withColumn(MONTH_END, F.lit(None).cast(kind)))
    y, m = year_month
    ny, nm = (y + 1, 1) if m == 12 else (y, m + 1)
    return (df.withColumn(MONTH_START, F.lit(f"{y:04d}-{m:02d}-01 00:00:00").cast(kind))
              .withColumn(MONTH_END, F.lit(f"{ny:04d}-{nm:02d}-01 00:00:00").cast(kind)))


def rule_name(rule_text, marks=RULE_MARKS):
    """Which row check a failed-rule text belongs to; anything else stops the job (never mislabel a row)."""
    hits = [name for mark, name in marks.items() if mark in rule_text]
    if len(hits) != 1:
        raise RuntimeError(f"cannot tell which rule this is: {rule_text}")
    return hits[0]


# ---------------------------------------------------------------------------
# Outputs: S3 zones + file log
# ---------------------------------------------------------------------------
def zone_key(zone, key):
    """raw/nyc-taxi/... -> validated/glue-etl/nyc-taxi/... (zone first, then this approach's folder)."""
    return f"{zone}/{APPROACH}/" + key.split("/", 1)[1]


def spark_write_parquet(df, uri, codec):
    """Writes one Parquet file into the folder uri: coalesce(1) puts all rows in one partition, so one task
    writes one file (fine at these file sizes; a very large file would be slow on one task)."""
    df.coalesce(1).write.mode("overwrite").option("compression", codec).parquet(uri)


def write_one_file(df, bucket, staging, final_key, source_key, codec):
    """Spark always writes a folder (part-00000-....parquet + _SUCCESS), not one named file:
    copy its single part file to final_key, then delete the staging objects."""
    spark_write_parquet(df, s3_uri(bucket, staging), codec)
    objs = s3.list_objects_v2(Bucket=bucket, Prefix=staging).get("Contents", [])
    parts = [o["Key"] for o in objs if o["Key"].rsplit("/", 1)[-1].startswith("part-")]
    if len(parts) != 1:
        raise RuntimeError(f"expected 1 part file under {staging}, found {len(parts)}")
    s3.copy_object(Bucket=bucket, Key=final_key, CopySource={"Bucket": bucket, "Key": parts[0]},
                   Metadata={"source-key": source_key}, MetadataDirective="REPLACE")
    for o in objs:                                            # _tmp is scratch space only
        s3.delete_object(Bucket=bucket, Key=o["Key"])


def publish(bucket, key, res, good_rows, bad_rows, codec):
    """Puts the file in the folder for its result: validated/ (passed), quarantine/ (quarantined), or
    validated/ + rejected/ (passed with bad rows). Then deletes any old copy that an earlier check of the
    same file left in another folder. Returns {folder: key written}."""
    written = {}
    if res["status"] in ("passed", "quarantined"):
        zone = "validated" if res["status"] == "passed" else "quarantine"
        # file unchanged: copy inside S3, no download
        s3.copy_object(Bucket=bucket, Key=zone_key(zone, key), CopySource={"Bucket": bucket, "Key": key})
        written[zone] = zone_key(zone, key)
    else:                                                     # passed_with_rejects
        tmp = f"_tmp/{APPROACH}/{key}"                       # one scratch folder per landed file
        write_one_file(good_rows, bucket, f"{tmp}/validated/", zone_key("validated", key), key, codec)
        write_one_file(bad_rows, bucket, f"{tmp}/rejected/", zone_key("rejected", key), key, codec)
        written["validated"] = zone_key("validated", key)
        written["rejected"] = zone_key("rejected", key)
    for zone in ZONES:                                        # re-published file changed result
        if zone not in written:
            s3.delete_object(Bucket=bucket, Key=zone_key(zone, key))   # no error if it does not exist
    return written


def log_row(table, res):
    """Writes the file's result row (always). alert_status = pending when quarantined or with bad rows,
    so the alert notifier emails it. run_id is added by the Step Functions run after the job ends."""
    alert_status = "pending" if res["status"] in ("quarantined", "passed_with_rejects") else "not_needed"
    table.put_item(Item=dict(res, checker=SK, alert_status=alert_status,
                             checked_at=dt.datetime.now(dt.timezone.utc).isoformat()))


def mark_copied(table, key, written, publish_ms):
    """Marks the log row done: copied = true + where each output file went + how long writing took."""
    table.update_item(Key={"file": key, "checker": SK},
                      UpdateExpression="SET copied = :yes, copied_to = :to, step_ms.publish = :p",
                      ExpressionAttributeValues={":yes": True, ":to": written, ":p": publish_ms})


# ---------------------------------------------------------------------------
# One file, end to end
# ---------------------------------------------------------------------------
def run_checks(glue_ctx, spark, args):
    """Runs the file-level checks (Tier 1), then the row-level checks (Tier 2) only if Tier 1 passed.
    Returns (result, good rows, bad rows); the two DataFrames are None when the file is quarantined.
    Runs once on the driver and only plans the Spark work; rows are read and checked on the workers,
    at count / collect / first / write."""
    bucket, key = args["bucket"], args["file_key"]
    t0 = time.time()
    steps, clock = {}, [t0]

    def lap(name):                                            # time since the previous step, in ms
        now = time.time()
        steps[name] = int((now - clock[0]) * 1000)
        clock[0] = now
    # the expected schema + the stored rules, checked against each other before any data is read
    expected = get_expected_schema_from_glue(args["glue_database"], args["glue_table"])
    rulesets = load_rulesets(args["dq_ruleset_prefix"])
    check_rulesets_match(rulesets, expected)

    info = head(bucket, key)
    reasons, notes = [], []
    # res = this file's result, written to the file log
    res = {"file": key, "size_bytes": info["size"], "checksum": info["checksum"], "landed_at": info["landed_at"],
           "source_url": info["meta"].get("source-url"), "reasons": reasons, "notes": notes, "dq_rules": [],
           "step_ms": steps}

    # Size = what the source sent + Same file not delivered twice (Glue DQ, per-file ruleset).
    # They read only the S3 object, so they run first, before Spark reads the file.
    src_bytes = info["meta"].get("source-bytes")
    if src_bytes is None:
        notes.append("no source-bytes metadata; FileSize rule skipped")
    rules, _ = evaluate(glue_ctx, spark.range(1).toDF("file_rules"), files_ruleset(bucket, key, src_bytes),
                        "glue-etl-files")
    res["dq_rules"] += rules
    for r in failed_rules(rules):
        detail = f" (landed {info['size']} B)" if r["rule"].startswith("FileSize") else ""
        reasons.append(f"Glue DQ rule failed: {r['rule']}{detail}")
    lap("dq_files")
    # failed = not what the source sent, or a copy of another file: quarantine now, so Spark never reads it
    if reasons:
        res.update(status="quarantined", tier1_ms=int((time.time() - t0) * 1000))
        return res, None, None

    # File is readable (own code): Spark can open the file.
    # persist() + count() is the only read of the file from S3: count() fills the cache,
    # and every ruleset below reads the cached copy.
    try:
        df = spark.read.parquet(s3_uri(bucket, key)).persist(StorageLevel.MEMORY_AND_DISK)
        res["num_rows"] = df.count()
        res["read_partitions"] = df.rdd.getNumPartitions()   # how many pieces Spark split the file into (= parallel tasks)
        lap("read")
    except Exception as e:                                    # any read error = not readable; root_cause() finds the real message
        reasons.append(f"not readable Parquet: {root_cause(e)[:300]}")
        res.update(status="quarantined", tier1_ms=int((time.time() - t0) * 1000))
        return res, None, None

    # No column twice (own code): if it fails, the name-based rules below cannot run
    dups = duplicate_columns(df)
    if dups:
        reasons += [f"ambiguous columns {d}" for d in dups]
        notes.append("duplicate column names; Glue DQ schema rules not run")
        res.update(status="quarantined", tier1_ms=int((time.time() - t0) * 1000))
        return res, None, None

    # File has rows, Every expected column present, Column types = expected schema (Glue DQ, ruleset "schema")
    # Column spellings = expected schema (Glue DQ, ruleset "names")
    checked, named, reference, differs = expected_frames(spark, df, expected)
    lap("prepare")
    rules, _ = evaluate(glue_ctx, checked, rulesets["schema"], "glue-etl-schema",
                        references={"expected_schema": reference})
    res["dq_rules"] += rules
    for r in failed_rules(rules):
        detail = f" ({'; '.join(differs)})" if r["rule"].startswith("SchemaMatch") and differs else ""
        reasons.append(f"Glue DQ rule failed: {r['rule']}{detail}")
    lap("dq_schema")
    rules, _ = evaluate(glue_ctx, named, rulesets["names"], "glue-etl-names")
    res["dq_rules"] += rules
    if failed_rules(rules):
        odd = [c for c in named.columns if c not in allowed_spellings(expected)]
        reasons.append(f"Glue DQ rule failed: ColumnNamesMatchPattern (not in the expected schema: {', '.join(odd)})")
    lap("dq_names")

    # New column + Unusual row count (Glue DQ, ruleset "notes"): notes only, they never quarantine a file.
    # If one of these rules cannot run, that becomes a note too.
    try:
        rules, _ = evaluate(glue_ctx, df.toDF(*[c.lower() for c in df.columns]), rulesets["notes"],
                            "glue-etl-notes", strict=False)
        res["dq_rules"] += rules
        for r in rules:
            if r["outcome"] == "Failed" and r["rule"].startswith("ColumnCount"):
                new = [c for c in df.columns if c.lower() not in expected["types"]]
                notes.append(f"new column(s) not in the expected schema: {', '.join(new)}")
            elif r["outcome"] == "Failed":                     # an anomaly, or the rule could not run (reason says which)
                notes.append(f"Glue DQ note rule failed: {r['rule']}: {r['failure_reason']}")
            elif r["outcome"] != "Passed":
                notes.append(f"Glue DQ note rule not evaluated: {r['rule']} ({r['outcome']})")
    except Exception as e:
        notes.append(f"Glue DQ note rules not run: {root_cause(e)[:200]}")
    lap("dq_notes")

    res["tier1_ms"] = int((time.time() - t0) * 1000)
    if reasons:
        res["status"] = "quarantined"
        return res, None, None

    # ---- Tier 2: row-level checks ----
    # Number the rows. monotonically_increasing_id() is built from the partition number + the row's place in it,
    # so the numbers stay the same only while the partitions don't change. Cache the numbered rows now
    # (count() fills the cache): the row checks and the split below then see the same numbers.
    numbered = (df.toDF(*[c.lower() for c in df.columns])
           .withColumn(ROW_ID, F.monotonically_increasing_id())
           .persist(StorageLevel.MEMORY_AND_DISK))
    numbered.count()                                          # fills the cache
    df.unpersist()
    lap("number_rows")
    year_month = file_month(key)
    if not year_month:
        notes.append(f"file month not found in the key; rule {OUTSIDE_MONTH} skipped")
    # Negative trip duration (dropoff before pickup) + Pickup outside the file's month (Glue DQ, ruleset "rows").
    # The month's bounds come from the two columns added by with_month_bounds().
    rules, rows = evaluate(glue_ctx, with_month_bounds(numbered, year_month), rulesets["rows"], "glue-etl-rows")
    res["dq_rules"] += rules

    # DataQualityRulesFail (the rules each row failed) -> one true/false column per row check
    failed = F.coalesce(F.col("DataQualityRulesFail"), F.array().cast("array<string>"))
    # F.exists is a built-in Spark function: the lambda only builds the test once, so every row is checked
    # inside Spark, not by a slow Python UDF. A function per mark: a plain lambda in the loop would only see the last mark
    def failed_rule_matches(mark):
        return lambda x: x.contains(mark)
    flagged = rows
    for mark, name in RULE_MARKS.items():
        flagged = flagged.withColumn(f"_bad_{name}", F.exists(failed, failed_rule_matches(mark)))
    bad = F.lit(False)
    for name in RULE_MARKS.values():
        bad = bad | F.col(f"_bad_{name}")
    flagged = flagged.withColumn("_bad", bad).persist(StorageLevel.MEMORY_AND_DISK)   # cached: counting, good rows and bad rows all read it

    # every failed-rule text must belong to one of the 2 row checks (never a wrong label)
    for (text,) in flagged.select(F.explode(failed).alias("t")).distinct().collect():
        rule_name(text)

    totals = flagged.agg(F.count(F.lit(1)).alias("n"),
                      F.sum(F.col("_bad").cast("long")).alias("bad"),
                      *[F.sum(F.col(f"_bad_{n}").cast("long")).alias(n) for n in RULE_MARKS.values()]).first()
    counts = {NEGATIVE_TRIP: int(totals[NEGATIVE_TRIP] or 0), OUTSIDE_MONTH: int(totals[OUTSIDE_MONTH] or 0)}
    n_rejected = int(totals["bad"] or 0)
    res.update(rows_valid=int(totals["n"]) - n_rejected, rows_rejected=n_rejected, rejects_by_rule=counts)
    numbered.unpersist()                                      # flagged is fully cached now; the writes read it
    lap("dq_rows")

    # back to the file's own column names and order; bad rows get dq_reasons (failed checks joined with ";")
    original = [F.col(c.lower()).alias(c) for c in df.columns]
    good_rows = flagged.filter(~F.col("_bad")).select(original)
    why = F.concat_ws(";", *[F.when(F.col(f"_bad_{n}"), F.lit(n)) for n in RULE_MARKS.values()])
    bad_rows = flagged.filter(F.col("_bad")).select(original + [why.alias("dq_reasons")])
    res["status"] = "passed_with_rejects" if n_rejected else "passed"
    return res, good_rows, bad_rows


def main():
    """Glue job entry point: check the file, write the log row, write the outputs."""
    glue_ctx, spark = start_glue()
    args = job_args()
    if not args["file_key"].startswith("raw/"):               # only files under raw/, never our own outputs
        raise ValueError(f"file_key must be under raw/: {args['file_key']}")
    t0 = time.time()
    res, good_rows, bad_rows = run_checks(glue_ctx, spark, args)
    res["duration_ms"] = int((time.time() - t0) * 1000)
    table = boto3.resource("dynamodb").Table(args["file_log_table"])
    log_row(table, dict(res, copied=False))
    t1 = time.time()
    written = publish(args["bucket"], args["file_key"], res, good_rows, bad_rows, args["output_compression"])
    mark_copied(table, args["file_key"], written, int((time.time() - t1) * 1000))
    print({k: res.get(k) for k in ("file", "status", "num_rows", "rows_rejected", "rejects_by_rule", "reasons")})


if __name__ == "__main__":
    main()
