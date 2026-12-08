"""
lambda_checker.py - data quality check of one landed TLC Yellow Parquet file.

Tier 1 = file-level checks (S3 metadata + the Parquet footer); Tier 2 = row-level checks.
Result: validated/ | rejected/ | quarantine/ (folder "lambda") + one row in the DynamoDB file log.
How it works: lambda/README.md

Env vars: FILE_LOG_TABLE, GLUE_DATABASE, GLUE_TABLE, OUTPUT_COMPRESSION (default gzip).
pyarrow comes from the AWS SDK for pandas layer.
"""

import datetime as dt          # log timestamps; month bounds for Pickup outside the file's month
import os                      # env vars + removing temp files
import re                      # read the file's year/month from its S3 key
import resource                # peak memory, written to the file log (max_rss_mb)
import struct                  # read the footer length stored in the last bytes of the file
import time                    # timings written to the file log (tier1_ms, duration_ms)
import urllib.parse            # S3 event keys arrive URL-encoded

import boto3                   # AWS SDK: S3, Glue, DynamoDB
# pyarrow (Apache Arrow for Python): reads the Parquet footer without the rows (Tier 1), reads rows in
# batches, checks whole columns at once in C++, and writes the output files (Tier 2)
import pyarrow as pa
import pyarrow.compute as pc   # row checks on a whole column at once, no Python loop over rows
import pyarrow.parquet as pq

# Clients are created once per Lambda container and reused across calls
s3 = boto3.client("s3")
glue = boto3.client("glue")

PATH_NAME = "lambda"                       # folder under validated/ rejected/ quarantine/ + name in the file log
ZONES = ("validated", "rejected", "quarantine")
PICKUP, DROPOFF = "tpep_pickup_datetime", "tpep_dropoff_datetime"
TMP = "/tmp"                               # the Lambda's local disk (size set in template.yaml); Tier 2 downloads here
BATCH_ROWS = 250_000                       # Tier 2 reads this many rows at a time -> memory stays flat
# the 2 row checks, as named in dq_reasons and rejects_by_rule
NEGATIVE_TRIP, OUTSIDE_MONTH = "negative_trip_duration", "pickup_outside_file_month"
# Parquet codec for the rewritten files (good rows / bad rows). gzip = the codec of the source files that
# get rewritten. The AWS SDK for pandas layer's pyarrow has only snappy + gzip, so zstd is not possible here.
CODEC = os.environ.get("OUTPUT_COMPRESSION", "gzip")
if CODEC != "none" and not pa.Codec.is_available(CODEC):     # fail at start-up, not half-way through a file
    raise RuntimeError(f"OUTPUT_COMPRESSION={CODEC}: this pyarrow build has no such codec")


class NotParquet(Exception):
    """Raised when the file has no valid Parquet footer (File is readable fails)."""


# ---------------------------------------------------------------------------
# Expected schema: the Glue table yellow_raw (columns + types, dq.known_spellings).
# Read on every call, so a change there needs no redeploy.
# ---------------------------------------------------------------------------
def get_expected_schema_from_glue():
    """Reads the expected schema (columns, types, allowed spellings) from the Glue Data Catalog table
    set in the env vars GLUE_DATABASE / GLUE_TABLE (aws_bytes_lake.yellow_raw)."""
    table = glue.get_table(DatabaseName=os.environ["GLUE_DATABASE"],
                           Name=os.environ["GLUE_TABLE"])["Table"]
    spellings = table.get("Parameters", {}).get("dq.known_spellings", "")
    return {
        # Glue keeps column names in lower case and uses its own type names
        "types": {c["Name"].lower(): c["Type"].lower() for c in table["StorageDescriptor"]["Columns"]},
        "known_spellings": {x.strip() for x in spellings.split(",") if x.strip()},
    }


# ---------------------------------------------------------------------------
# S3 reads for Tier 1 (metadata + footer only)
# ---------------------------------------------------------------------------
def head(bucket, key):
    """S3 HeadObject (reads no data): size, a checksum to recognise the same file again, and the
    metadata the Lander (lander_lambda.py) wrote when it copied the file in: source-url, source-bytes.
    Why: these answer Size = what the source sent and Same file not delivered twice for free."""
    info = s3.head_object(Bucket=bucket, Key=key, ChecksumMode="ENABLED")
    # Which checksum S3 stored: ChecksumCRC32 / ChecksumCRC64NVME / ... (depends on the uploader)
    alg = next((k for k in info if k.startswith("Checksum") and k != "ChecksumType"), None)
    if alg:
        # keep algorithm + type + value: the same file uploaded in different part sizes gets a different checksum
        identity = f"{alg}:{info.get('ChecksumType', '')}:{info[alg]}"
    else:
        identity = f"ETag:{info['ETag'].strip(chr(34))}"     # no checksum stored: use the ETag, S3's fingerprint of the upload
    return {
        "size": info["ContentLength"],
        "checksum": identity,
        "landed_at": info["LastModified"].isoformat(),
        "meta": info.get("Metadata", {}),                      # source-url / source-etag / source-bytes
    }


def ranged(bucket, key, start, end):
    """Download only part of the file: bytes start to end (both included, counting from 0).
    Why: the checks in Tier 1 need only the footer at the end of the file, so a bad file can be
    quarantined without downloading its data, and a 1 GB file costs the same as a 1 MB one."""
    return s3.get_object(Bucket=bucket, Key=key, Range=f"bytes={start}-{end}")["Body"].read()


def read_footer(bucket, key, size):
    """
    Reads only the footer: the small part at the end of a Parquet file that lists its columns,
    types and row counts. Layout: [PAR1][row groups ...][footer][footer length, 4 bytes][PAR1].
    2 small reads: the last 8 bytes (footer length + PAR1), then the footer itself.
    Why: the footer alone answers File is readable, File has rows and every column check,
    so Tier 1 needs a few KB instead of the whole file.
    Returns (footer metadata, bytes downloaded).
    """
    if size < 12:                                           # smallest possible Parquet file: PAR1 + footer length + PAR1
        raise NotParquet(f"file too small ({size} B)")
    tail = ranged(bucket, key, size - 8, size - 1)          # last 8 bytes: footer length + PAR1
    # File is readable: a Parquet file always ends with "PAR1"; if not, it was cut off or isn't Parquet
    if tail[4:] != b"PAR1":
        raise NotParquet("last 4 bytes are not PAR1 (cut-off or not Parquet)")
    flen = struct.unpack("<I", tail[:4])[0]                 # footer length in bytes
    if flen + 12 > size:                                    # a footer bigger than the file = the end of the file is damaged
        raise NotParquet(f"footer length {flen} B larger than the file")
    footer_block = ranged(bucket, key, size - 8 - flen, size - 1)   # footer + its length + PAR1
    try:
        # pyarrow reads "PAR1" + footer_block as if it were a whole file (it only needs the metadata)
        footer_meta = pq.read_metadata(pa.BufferReader(b"PAR1" + footer_block))
    except Exception as e:                                  # any parse error = damaged footer
        raise NotParquet(f"footer does not parse: {e}")
    return footer_meta, 8 + len(footer_block)               # bytes downloaded, kept in the file log (footer_bytes_read)


# ---------------------------------------------------------------------------
# Tier 1: file-level checks
# ---------------------------------------------------------------------------
def hive_name(arrow_type):
    """Translate a column type from pyarrow's name (int64, float64, ...) to the Glue table's name
    (bigint, double, ...), so the file's types can be compared with the expected schema."""
    if pa.types.is_null(arrow_type):
        return "null"           # all-empty column: holds no values, so it fits any type
    for test, name in [(pa.types.is_int64, "bigint"), (pa.types.is_int32, "int"),
                       (pa.types.is_int16, "smallint"), (pa.types.is_int8, "tinyint"),
                       (pa.types.is_float64, "double"), (pa.types.is_float32, "float"),
                       (pa.types.is_timestamp, "timestamp"), (pa.types.is_boolean, "boolean")]:
        if test(arrow_type):
            return name
    if pa.types.is_string(arrow_type) or pa.types.is_large_string(arrow_type):
        return "string"
    return str(arrow_type)      # any other type keeps pyarrow's name, so it never matches -> type difference


def check_schema(footer_meta, reasons, notes, expected):
    """Compares the file's columns (read from the footer) with the expected schema.
    A problem found here either quarantines the file (added to reasons)
    or lets it pass with a message for a person (added to notes)."""
    schema = footer_meta.schema.to_arrow_schema()
    seen = {}                                               # lower-case name -> name as written in the file
    for col in schema:
        name_lower = col.name.lower()

        # No column twice: the same name in different case, e.g. airport_fee and Airport_fee
        if name_lower in seen:
            reasons.append(f"ambiguous columns {seen[name_lower]} / {col.name}")
            continue
        seen[name_lower] = col.name

        # New column: not in the expected schema -> only a note, the file still passes
        if name_lower not in expected["types"]:
            notes.append(f"new column {col.name} ({col.type}) not in the expected schema")
            continue

        # Column spellings = expected schema: lower case, or a spelling listed in dq.known_spellings
        if col.name != name_lower and col.name not in expected["known_spellings"]:
            reasons.append(f"column spelling {col.name} not in the expected schema")

        # Column types = expected schema: exact match; a column with no values (type "null") fits any type
        want, got = expected["types"][name_lower], hive_name(col.type)
        if got != "null" and got != want:
            reasons.append(f"type {col.name}: {got} differs from the expected schema ({want})")

    # Every expected column present
    for expected_col in expected["types"]:
        if expected_col not in seen:
            reasons.append(f"missing required column {expected_col}")


def tier1(bucket, key, info):
    """Tier 1 = the file-level checks, from S3 metadata (info, from head) + the footer only (no rows read).
    Returns this file's result (status passed / quarantined). Writes nothing."""
    reasons, notes = [], []
    res = {
        "file": key,
        "size_bytes": info["size"],
        "checksum": info["checksum"],
        "landed_at": info["landed_at"],
        "source_url": info["meta"].get("source-url"),
        "reasons": reasons,
        "notes": notes,
    }
    # Size = what the source sent: the Lander stamps the source's byte count on the object (source-bytes)
    source_bytes = info["meta"].get("source-bytes")
    if source_bytes is None:
        notes.append("no source-bytes metadata; size check skipped")
    elif int(source_bytes) != info["size"]:
        reasons.append(f"size {info['size']} B != source {source_bytes} B")
    # File is readable: the footer can be read and parsed
    try:
        footer_meta, bytes_read = read_footer(bucket, key, info["size"])
    except NotParquet as e:
        reasons.append(f"not readable Parquet: {e}")
        res.update(status="quarantined", footer_bytes_read=None)
        return res
    res.update(num_rows=footer_meta.num_rows, footer_bytes_read=bytes_read)
    # File is readable: the row counts of the row groups add up to the file's row count (if not, the file is damaged)
    if sum(footer_meta.row_group(i).num_rows for i in range(footer_meta.num_row_groups)) != footer_meta.num_rows:
        reasons.append("row groups do not add up to footer num_rows")
    # File has rows
    if footer_meta.num_rows == 0:
        reasons.append("0 rows")
    # the column checks: No column twice, New column, spellings, types, Every expected column present
    check_schema(footer_meta, reasons, notes, get_expected_schema_from_glue())
    res["status"] = "quarantined" if reasons else "passed"
    return res


# ---------------------------------------------------------------------------
# Tier 2: row-level checks
# ---------------------------------------------------------------------------
def file_month(key):
    """The month a file is for, from its key: .../year=YYYY/month=MM/... or ..._YYYY-MM.parquet."""
    m = re.search(r"year=(\d{4})/month=(\d{2})/", key) or re.search(r"_(\d{4})-(\d{2})\.parquet$", key)
    return (int(m.group(1)), int(m.group(2))) if m else None


def find_col(schema, name_lower):
    """How this file spells a column. name_lower = the column name in lower case, as the expected schema has it."""
    return next((f.name for f in schema if f.name.lower() == name_lower), None)


def tier2(bucket, key, res):
    """
    Tier 2 = the row-level checks. Downloads the file to the Lambda's local disk (/tmp) and reads it
    BATCH_ROWS rows at a time, so memory stays flat. In each batch the 2 row checks mark the bad rows,
    and good rows and bad rows (+ dq_reasons) are written to two local Parquet files.
    Returns the paths of those 2 files (the bad-rows path is None when no row failed) and adds the counts to res.
    """
    local_file, good_path, bad_path = f"{TMP}/source.parquet", f"{TMP}/good_rows.parquet", f"{TMP}/bad_rows.parquet"
    s3.download_file(bucket, key, local_file)
    parquet_file = pq.ParquetFile(local_file)
    schema = parquet_file.schema_arrow
    pickup_name, dropoff_name = find_col(schema, PICKUP), find_col(schema, DROPOFF)   # both exist: Tier 1 checked that

    # Pickup outside the file's month: bounds = first moment of the month up to (not incl.) the next month,
    # in the same timestamp type as the column
    year_month = file_month(key)
    if year_month:
        y, m = year_month
        next_y, next_m = (y + 1, 1) if m == 12 else (y, m + 1)
        ts_type = schema.field(pickup_name).type
        start = pa.scalar(dt.datetime(y, m, 1), type=ts_type)
        end = pa.scalar(dt.datetime(next_y, next_m, 1), type=ts_type)
    else:
        res["notes"].append("file month not found in the key; rule pickup_outside_file_month skipped")

    # labels written into dq_reasons
    neg_txt, month_txt = pa.scalar(NEGATIVE_TRIP), pa.scalar(OUTSIDE_MONTH)
    no_txt = pa.scalar(None, type=pa.string())                # empty label for a check the row passed
    good_writer = pq.ParquetWriter(good_path, schema, compression=CODEC)
    bad_writer = None                                         # opened only when the first bad row appears (no empty file)
    counts = {NEGATIVE_TRIP: 0, OUTSIDE_MONTH: 0}
    n_good = n_bad_total = 0
    try:
        for batch in parquet_file.iter_batches(batch_size=BATCH_ROWS):
            chunk = pa.Table.from_batches([batch], schema=schema)
            pickup, dropoff = chunk.column(pickup_name), chunk.column(dropoff_name)
            # Negative trip duration (dropoff before pickup).
            # fill_null(False): a missing time can't be judged, so the row is kept (same in both checks)
            bad_negative_trip = pc.fill_null(pc.less(dropoff, pickup), False)
            # Pickup outside the file's month (not checked when the key has no month)
            if year_month:
                bad_outside_month = pc.fill_null(pc.or_(pc.less(pickup, start), pc.greater_equal(pickup, end)), False)
            else:
                bad_outside_month = pa.chunked_array([pa.array([False] * chunk.num_rows)])   # month unknown: no row fails
            bad = pc.or_(bad_negative_trip, bad_outside_month)
            # count the bad rows: True counts as 1
            n_bad = pc.sum(pc.cast(bad, pa.int64())).as_py() or 0
            counts[NEGATIVE_TRIP] += pc.sum(pc.cast(bad_negative_trip, pa.int64())).as_py() or 0
            counts[OUTSIDE_MONTH] += pc.sum(pc.cast(bad_outside_month, pa.int64())).as_py() or 0
            n_bad_total += n_bad
            n_good += chunk.num_rows - n_bad
            good_writer.write_table(chunk.filter(pc.invert(bad)))
            if n_bad:
                bad_rows = chunk.filter(bad)
                # dq_reasons: every check the row failed, joined with ";"
                why = pc.binary_join_element_wise(
                    pc.if_else(pc.filter(bad_negative_trip, bad), neg_txt, no_txt),
                    pc.if_else(pc.filter(bad_outside_month, bad), month_txt, no_txt),
                    ";", null_handling="skip")
                bad_rows = bad_rows.append_column("dq_reasons", why)
                if bad_writer is None:
                    bad_writer = pq.ParquetWriter(bad_path, bad_rows.schema, compression=CODEC)
                bad_writer.write_table(bad_rows)
    finally:
        good_writer.close()
        if bad_writer:
            bad_writer.close()
        os.remove(local_file)                                 # the container is reused: free /tmp now

    res.update(rows_valid=n_good, rows_rejected=n_bad_total, rejects_by_rule=counts,
               bytes_read_tier2=res["size_bytes"])
    if n_bad_total:
        res["status"] = "passed_with_rejects"
    return good_path, (bad_path if bad_writer else None)


def run_checks(bucket, key, gate=None):
    """
    Reads the S3 metadata, runs gate (live mode: Same file not delivered twice), then the file-level
    checks (Tier 1), then the row-level checks (Tier 2) only if Tier 1 passed.
    Returns (result, good-rows file, bad-rows file); the two paths are None when Tier 2 did not run.
    If gate returns False everything stops before any check and (None, None, None) comes back,
    so a duplicate costs one metadata call: no footer and no rows are read.
    """
    t0 = time.time()
    info = head(bucket, key)                                  # size + checksum, reads no data
    if gate and not gate(info):
        return None, None, None
    res = tier1(bucket, key, info)                            # res = this file's result, written to the file log
    res["tier1_ms"] = int((time.time() - t0) * 1000)
    good_path = bad_path = None
    if res["status"] == "passed":
        good_path, bad_path = tier2(bucket, key, res)
    res["duration_ms"] = int((time.time() - t0) * 1000)
    # peak memory of this container so far, in MB (Linux reports KB): shows whether the memory setting fits
    res["max_rss_mb"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024
    return res, good_path, bad_path


# ---------------------------------------------------------------------------
# Writes: zone outputs (S3) + file log (DynamoDB)
# ---------------------------------------------------------------------------
def zone_key(zone, key):
    """raw/nyc-taxi/... -> validated/lambda/nyc-taxi/... (zone first, then this approach's folder)."""
    return f"{zone}/{PATH_NAME}/" + key.split("/", 1)[1]


def publish(bucket, key, res, good_path, bad_path):
    """Puts the file in the folder for its result: validated/ (passed), quarantine/ (quarantined), or
    validated/ + rejected/ (passed with bad rows). Then deletes any old copy that an earlier check of the
    same file left in another folder. Returns {folder: key written}."""
    written = {}
    try:
        if res["status"] in ("passed", "quarantined"):
            zone = "validated" if res["status"] == "passed" else "quarantine"
            s3.copy_object(Bucket=bucket, Key=zone_key(zone, key),
                           CopySource={"Bucket": bucket, "Key": key})   # file unchanged: copy inside S3, no download
            written[zone] = zone_key(zone, key)
        else:                                                            # passed_with_rejects
            meta = {"Metadata": {"source-key": key}}
            s3.upload_file(good_path, bucket, zone_key("validated", key), ExtraArgs=meta)
            s3.upload_file(bad_path, bucket, zone_key("rejected", key), ExtraArgs=meta)
            written["validated"] = zone_key("validated", key)
            written["rejected"] = zone_key("rejected", key)
        for zone in ZONES:                                               # re-published file changed result
            if zone not in written:
                s3.delete_object(Bucket=bucket, Key=zone_key(zone, key))  # no error if it does not exist
    finally:
        for p in (good_path, bad_path):                                       # free /tmp for the next call
            if p and os.path.exists(p):
                os.remove(p)
    return written


def log_row(table, res, sk, conditional, run_id):
    """
    Writes the file's result row. conditional=True (live mode) is the check Same file not delivered twice:
    the row is written only if there is none yet, the checksum changed (file re-published), or the last
    run did not finish (copied = false). Returns False when blocked = this file was already processed.
    (Two deliveries at the same moment can both get through; harmless, the outputs are the same.)
    """
    # alert_status = is this file still owed a notification?
    #   "pending"    -> quarantined, or passed with bad rows (live and compare mode)
    #   "not_needed" -> passed clean
    #   "sent"       -> written by the alert notifier after it emailed this row
    alert_status = "pending" if res["status"] in ("quarantined", "passed_with_rejects") else "not_needed"
    item = dict(res, checker=sk, checked_at=dt.datetime.now(dt.timezone.utc).isoformat(),
                alert_status=alert_status,
                run_id=run_id)                 # which checker execution wrote this row (Lambda request ID)
    kwargs = {"Item": item}
    if conditional:
        # no row yet  OR  checksum changed (re-published)  OR  last run did not finish
        kwargs["ConditionExpression"] = "attribute_not_exists(#f) OR checksum <> :c OR copied = :no"
        kwargs["ExpressionAttributeNames"] = {"#f": "file"}
        kwargs["ExpressionAttributeValues"] = {":c": res["checksum"], ":no": False}
    try:
        table.put_item(**kwargs)
        return True
    except table.meta.client.exceptions.ConditionalCheckFailedException:
        return False


def mark_copied(table, key, sk, written):
    """Marks the log row done: copied = true + where each output file went."""
    table.update_item(Key={"file": key, "checker": sk},
                      UpdateExpression="SET copied = :yes, copied_to = :to",
                      ExpressionAttributeValues={":yes": True, ":to": written})


# ---------------------------------------------------------------------------
# Handler
# ---------------------------------------------------------------------------
def handler(event, context=None):
    """
    Entry point. The event decides the mode:
      live     EventBridge "Object Created" for a new file under raw/ (with the duplicate guard)
      compare  {"bucket", "key", "mode": "compare"} from the Step Functions run over many files
    """
    if "detail" in event:                                   # EventBridge S3 "Object Created"
        bucket = event["detail"]["bucket"]["name"]
        key = urllib.parse.unquote_plus(event["detail"]["object"]["key"])
        mode = "live"
    else:                                                   # Step Functions
        bucket, key, mode = event["bucket"], event["key"], "compare"
    # only files under raw/: our own outputs (validated/, rejected/, ...) also create S3 events,
    # and checking them would start an endless loop
    if not key.startswith("raw/"):
        return {"file": key, "status": "ignored", "reason": "not under raw/"}

    table = boto3.resource("dynamodb").Table(os.environ["FILE_LOG_TABLE"])
    run_id = getattr(context, "aws_request_id", "local")   # this execution's ID, stamped on the log row
    if mode == "compare":
        # compare mode: always write the row (no duplicate check), same outputs as live mode;
        # a re-run sets quarantined / passed_with_rejects files to "pending" again, so they are reported again
        sk = f"{PATH_NAME}#compare"
        res, good_path, bad_path = run_checks(bucket, key)
        log_row(table, dict(res, copied=False), sk, conditional=False, run_id=run_id)
        res["copied_to"] = publish(bucket, key, res, good_path, bad_path)
        mark_copied(table, key, sk, res["copied_to"])
        return dict(res, run_id=run_id)

    # live mode: claim the log row (Same file not delivered twice) -> Tier 1 -> Tier 2
    #            -> final log row -> outputs -> mark copied
    sk = PATH_NAME

    def claim(info):
        """Same file not delivered twice, before any check: False = this exact file was already processed.
        Needs only the checksum from head, so a duplicate stops before the footer is read."""
        # status "checking" until the full result row replaces it after the checks
        first_row = {"file": key, "checksum": info["checksum"], "status": "checking", "copied": False}
        if log_row(table, first_row, sk, conditional=True, run_id=run_id):
            return True
        table.update_item(Key={"file": key, "checker": sk},                 # count the skip
                          UpdateExpression="ADD duplicate_count :one SET last_duplicate_at = :t, "
                                           "duplicate_run_ids = list_append(if_not_exists(duplicate_run_ids, :none), :r)",
                          ExpressionAttributeValues={":one": 1,
                                                     ":t": dt.datetime.now(dt.timezone.utc).isoformat(),
                                                     ":none": [], ":r": [run_id]})   # every duplicate run's ID
        return False

    res, good_path, bad_path = run_checks(bucket, key, gate=claim)
    if res is None:
        return {"file": key, "status": "skipped_duplicate", "run_id": run_id}
    log_row(table, dict(res, copied=False), sk, conditional=False, run_id=run_id)   # replace the claim row with the full result
    res["copied_to"] = publish(bucket, key, res, good_path, bad_path)
    mark_copied(table, key, sk, res["copied_to"])
    return dict(res, run_id=run_id)

