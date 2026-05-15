"""
=============================================================================
OrderCompletion ETL — JSON → Parquet
=============================================================================
Reads newline-delimited JSON files written by the Kafka Connect HDFS Sink
under /user/hive/warehouse/OrderCompletion/, flattens the nested structure,
applies an explicit PyArrow schema, and writes partitioned Parquet files to
/user/hive/warehouse/OrderCompletionParquet/.

Run from Windows host — DataNode redirect URLs are rewritten automatically.

Dependencies:
    pip install hdfs pyarrow pandas requests
=============================================================================
"""

import io
import json
import logging
import os
import sys
import tempfile
from datetime import datetime, timezone
from urllib.parse import urlparse, urlunparse

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import requests
from hdfs import InsecureClient

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
HDFS_URL      = "http://localhost:9870"   # NameNode WebHDFS (host-exposed port)
HDFS_USER     = "root"

# DataNode hostname → (host-accessible host, port) mapping
# datanode1 is exposed on host port 9864, datanode2 on 9865
DATANODE_MAP  = {
    "datanode1": ("localhost", 9864),
    "datanode2": ("localhost", 9865),
    "namenode":  ("localhost", 9870),
}

SRC_DIR       = "/user/hive/warehouse/OrderCompletion"
DST_DIR       = "/user/hive/warehouse/OrderCompletionParquet"
PROCESSED_DIR = "/user/hive/warehouse/OrderCompletionProcessed"

BATCH_SIZE    = 10_000
PARTITION_COL = "event_date"


# ---------------------------------------------------------------------------
# Custom Session — rewrites DataNode redirect URLs for Windows host access
# ---------------------------------------------------------------------------
class DataNodeRedirectSession(requests.Session):
    """
    When WebHDFS reads a file, the NameNode redirects to the DataNode using
    its internal Docker hostname (e.g. datanode1:9864). From Windows this
    hostname doesn't resolve. This session intercepts every request and
    rewrites matching hostnames to localhost with the correct mapped port.
    """

    def rebuild_url(self, url: str) -> str:
        parsed = urlparse(url)
        if parsed.hostname in DATANODE_MAP:
            host, port = DATANODE_MAP[parsed.hostname]
            netloc = f"{host}:{port}"
            rewritten = urlunparse(parsed._replace(netloc=netloc))
            log.debug("Redirect rewrite: %s → %s", url, rewritten)
            return rewritten
        return url

    def send(self, request, **kwargs):
        request.url = self.rebuild_url(request.url)
        return super().send(request, **kwargs)


# ---------------------------------------------------------------------------
# PyArrow schema
# ---------------------------------------------------------------------------
SCHEMA = pa.schema([
    pa.field("kafka_key",                pa.string()),
    pa.field("event_id",                 pa.string()),
    pa.field("event_time",               pa.string()),
    pa.field("event_type",               pa.string()),
    pa.field("domain",                   pa.string()),
    pa.field("title",                    pa.string()),
    pa.field("description",              pa.string()),
    pa.field("order_id",                 pa.string()),
    pa.field("primary_intent",           pa.string()),
    pa.field("secondary_intent",         pa.string()),
    pa.field("order_type_id",            pa.int32()),
    pa.field("create_who",               pa.string()),
    pa.field("creator_store_id",         pa.string()),
    pa.field("create_dt",                pa.string()),
    pa.field("customer_preferred_date",  pa.string()),
    pa.field("account_internal_id",      pa.int64()),
    pa.field("account_category_id",      pa.int32()),
    pa.field("account_segment_id",       pa.int32()),
    pa.field("service_internal_id",      pa.int64()),
    pa.field("service_internal_id_resets", pa.int32()),
    pa.field("offer_id",                 pa.int64()),
    pa.field("product_offering_ids",     pa.string()),
    pa.field("service_order_id",         pa.string()),
    pa.field("msisdn",                   pa.string()),
    pa.field("iccid",                    pa.string()),
    pa.field("imsi",                     pa.string()),
    pa.field("event_date",               pa.string()),
    pa.field("processed_at",             pa.string()),
])


# ---------------------------------------------------------------------------
# Flattening logic
# ---------------------------------------------------------------------------
def extract_service_ids(service_list: list) -> dict:
    ids = {"MSISDN": None, "ICCID": None, "IMSI": None}
    for entry in service_list or []:
        id_type = entry.get("externalIdType")
        if id_type in ids:
            ids[id_type] = entry.get("externalIdTypeValue")
    return ids


def flatten_record(raw: dict) -> dict | None:
    try:
        order       = raw.get("event", {}).get("order", {})
        svc_order   = order.get("serviceOrder", {})
        service_ids = extract_service_ids(svc_order.get("service", []))
        event_time  = raw.get("eventTime", "")
        event_date  = event_time[:10] if event_time else "unknown"

        return {
            "kafka_key":                  raw.get("kafka_key", ""),
            "event_id":                   raw.get("eventId"),
            "event_time":                 event_time,
            "event_type":                 raw.get("eventType"),
            "domain":                     raw.get("domain"),
            "title":                      raw.get("title"),
            "description":                raw.get("description"),
            "order_id":                   order.get("orderId"),
            "primary_intent":             order.get("primaryIntent"),
            "secondary_intent":           order.get("secondaryIntent"),
            "order_type_id":              _to_int32(order.get("orderTypeId")),
            "create_who":                 order.get("createWho"),
            "creator_store_id":           order.get("creatorStoreId"),
            "create_dt":                  order.get("createDt"),
            "customer_preferred_date":    order.get("customerPreferredDate"),
            "account_internal_id":        _to_int64(order.get("accountInternalId")),
            "account_category_id":        _to_int32(order.get("accountCategoryId")),
            "account_segment_id":         _to_int32(order.get("accountSegmentId")),
            "service_internal_id":        _to_int64(order.get("serviceInternalId")),
            "service_internal_id_resets": _to_int32(order.get("serviceInternalIdResets")),
            "offer_id":                   _to_int64(order.get("offerId")),
            "product_offering_ids":       json.dumps(order.get("productOfferingId", [])),
            "service_order_id":           svc_order.get("serviceOrderId"),
            "msisdn":                     service_ids["MSISDN"],
            "iccid":                      service_ids["ICCID"],
            "imsi":                       service_ids["IMSI"],
            "event_date":                 event_date,
            "processed_at":               datetime.now(timezone.utc).isoformat(),
        }
    except Exception as exc:
        log.warning("Skipping malformed record: %s | error: %s", str(raw)[:120], exc)
        return None


def _to_int32(val):
    try:
        return int(val) if val is not None else None
    except (ValueError, TypeError):
        return None


def _to_int64(val):
    try:
        return int(val) if val is not None else None
    except (ValueError, TypeError):
        return None


# ---------------------------------------------------------------------------
# HDFS helpers
# ---------------------------------------------------------------------------
def hdfs_join(*parts) -> str:
    """Join HDFS path parts using forward slashes (safe on Windows)."""
    return "/".join(p.strip("/") for p in parts if p)


def list_json_files(client: InsecureClient, directory: str) -> list:
    files = []
    try:
        for root, dirs, filenames in client.walk(directory):
            for fname in filenames:
                if fname.endswith(".json"):
                    # Always use forward slash for HDFS paths
                    files.append(root.rstrip("/") + "/" + fname)
    except Exception as exc:
        log.warning("Could not list %s: %s", directory, exc)
    return files


def read_json_lines(client: InsecureClient, path: str) -> list:
    records = []
    try:
        with client.read(path, encoding="utf-8") as reader:
            for line in reader:
                line = line.strip()
                if not line:
                    continue
                try:
                    records.append(json.loads(line))
                except json.JSONDecodeError as exc:
                    log.warning("Bad JSON line in %s: %s", path, exc)
    except Exception as exc:
        log.error("Failed to read %s: %s", path, exc)
    return records


def write_parquet_to_hdfs(
    client: InsecureClient,
    records: list,
    dst_dir: str,
    batch_id: str,
) -> int:
    if not records:
        return 0

    df = pd.DataFrame(records)

    for field in SCHEMA:
        if field.name not in df.columns:
            df[field.name] = None

    for field in SCHEMA:
        if field.name in df.columns:
            if pa.types.is_int32(field.type):
                df[field.name] = pd.to_numeric(df[field.name], errors="coerce").astype("Int32")
            elif pa.types.is_int64(field.type):
                df[field.name] = pd.to_numeric(df[field.name], errors="coerce").astype("Int64")

    total_rows = 0

    # Partition by event_date using pandas groupby — pa.Table.group_by()
    # returns a TableGroupBy aggregation object and is not iterable.
    for date_val, group_df in df.groupby(PARTITION_COL, dropna=False):
        date_str  = str(date_val) if date_val and str(date_val) != "nan" else "unknown"
        partition = f"event_date={date_str}"
        hdfs_path = f"{dst_dir}/{partition}/{batch_id}.parquet"

        group_table = pa.Table.from_pandas(group_df, schema=SCHEMA, safe=False)

        with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as tmp:
            tmp_path = tmp.name

        try:
            pq.write_table(group_table, tmp_path, compression="snappy")
            client.makedirs(f"{dst_dir}/{partition}", permission=755)
            client.upload(hdfs_path, tmp_path, overwrite=True)
            total_rows += group_table.num_rows
            log.info("  Written %d rows → %s", group_table.num_rows, hdfs_path)
        finally:
            os.unlink(tmp_path)

    return total_rows


def move_to_processed(client: InsecureClient, src_path: str):
    """Move a processed JSON file to PROCESSED_DIR, preserving sub-path."""
    try:
        # Strip SRC_DIR prefix and rebuild with forward slashes
        rel      = src_path.replace(SRC_DIR, "").replace("\\", "/").lstrip("/")
        dst_path = f"{PROCESSED_DIR}/{rel}"
        parent   = "/".join(dst_path.split("/")[:-1])
        client.makedirs(parent, permission=755)
        client.rename(src_path, dst_path)
        log.info("  Archived → %s", dst_path)
    except Exception as exc:
        log.warning("  Could not archive %s: %s", src_path, exc)


# ---------------------------------------------------------------------------
# Main ETL loop
# ---------------------------------------------------------------------------
def run_etl():
    log.info("=" * 60)
    log.info(" OrderCompletion ETL — JSON → Parquet")
    log.info(" Source : %s", SRC_DIR)
    log.info(" Dest   : %s", DST_DIR)
    log.info("=" * 60)

    session = DataNodeRedirectSession()
    client  = InsecureClient(HDFS_URL, user=HDFS_USER, session=session)

    client.makedirs(DST_DIR,       permission=755)
    client.makedirs(PROCESSED_DIR, permission=755)

    json_files = list_json_files(client, SRC_DIR)
    log.info("Found %d JSON file(s) to process.", len(json_files))

    if not json_files:
        log.info("Nothing to do.")
        return

    total_files   = 0
    total_records = 0
    total_written = 0
    buffer        = []

    for file_path in json_files:
        log.info("Reading: %s", file_path)
        raw_records = read_json_lines(client, file_path)
        log.info("  %d raw lines read.", len(raw_records))

        for raw in raw_records:
            flat = flatten_record(raw)
            if flat:
                buffer.append(flat)

            if len(buffer) >= BATCH_SIZE:
                batch_id      = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%f")
                written       = write_parquet_to_hdfs(client, buffer, DST_DIR, batch_id)
                total_written += written
                total_records += len(buffer)
                buffer         = []

        move_to_processed(client, file_path)
        total_files += 1

    if buffer:
        batch_id      = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%f")
        written       = write_parquet_to_hdfs(client, buffer, DST_DIR, batch_id)
        total_written += written
        total_records += len(buffer)

    log.info("=" * 60)
    log.info(" ETL complete.")
    log.info(" Files processed : %d", total_files)
    log.info(" Records read    : %d", total_records)
    log.info(" Rows written    : %d", total_written)
    log.info("=" * 60)


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="OrderCompletion JSON → Parquet ETL")
    parser.add_argument("--schedule",         action="store_true",
                        help="Run on a schedule instead of once")
    parser.add_argument("--interval-minutes", type=int, default=60,
                        help="Scheduler interval in minutes (default: 60)")
    args = parser.parse_args()

    if args.schedule:
        import time
        interval_secs = args.interval_minutes * 60
        log.info("Scheduler started — running every %d minute(s).", args.interval_minutes)
        while True:
            try:
                run_etl()
            except Exception as exc:
                log.error("ETL run failed: %s", exc, exc_info=True)
            log.info("Sleeping %d seconds until next run...", interval_secs)
            time.sleep(interval_secs)
    else:
        run_etl()