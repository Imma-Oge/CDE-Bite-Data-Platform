"""
Detect business data changes in the S3 data lake.

Airbyte metadata is excluded from business record comparisons.
The processing baseline is committed only after successful
downstream loading and transformation.
"""

import argparse
import hashlib
import json
import os
import tempfile

from datetime import datetime, timezone
from pathlib import Path

import boto3
import pyarrow.parquet as pq

from source_config import (
    GOOGLE_SPREADSHEETS,
    POSTGRES_TABLES,
    POSTGRES_SCHEMA,
    S3_BUCKET_NAME
)


# ============================================================
# 01. CONFIGURATION
# ============================================================

S3_REGION = "us-east-2"

s3 = boto3.client("s3", region_name=S3_REGION)


# ============================================================
# 02. FINGERPRINT GENERATION
# ============================================================

def fingerprint(value):

    serialized = json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        default=str
    )

    return hashlib.sha256(
        serialized.encode("utf-8")
    ).hexdigest()


def business_record(record):

    return {
        key: value
        for key, value in record.items()
        if not key.startswith("_airbyte_")
    }


def as_utc(value):

    if value is None:
        raise ValueError("Required incremental timestamp is null")

    if not isinstance(value, datetime):
        value = datetime.fromisoformat(
            str(value).replace("Z", "+00:00")
        )

    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)

    return value.astimezone(timezone.utc)


# ============================================================
# 03. S3 FILE DISCOVERY
# ============================================================

def list_parquet_files(prefix):

    paginator = s3.get_paginator("list_objects_v2")

    files = []

    for page in paginator.paginate(
        Bucket=S3_BUCKET_NAME,
        Prefix=prefix
    ):

        files.extend(
            obj for obj in page.get("Contents", [])
            if obj["Key"].endswith(".parquet")
        )

    return files


# ============================================================
# 04. READ PARQUET RECORDS IN BATCHES
# ============================================================

def read_records(object_key):

    with tempfile.TemporaryDirectory() as directory:

        file_path = Path(directory) / "data.parquet"

        s3.download_file(
            S3_BUCKET_NAME,
            object_key,
            str(file_path)
        )

        parquet_file = pq.ParquetFile(file_path)

        for batch in parquet_file.iter_batches(
            batch_size=4096
        ):

            yield from batch.to_pylist()


# ============================================================
# 05. FULL-REFRESH SNAPSHOT FINGERPRINT
# ============================================================

def snapshot_fingerprint(files):

    if not files:
        raise RuntimeError("No snapshot Parquet files found")

    batches = {}

    for obj in files:

        filename = Path(obj["Key"]).stem

        # Airbyte naming pattern:
        # YYYY_MM_DD_EPOCH_PART.parquet
        batch_name, part = filename.rsplit("_", 1)

        epoch = int(batch_name.rsplit("_", 1)[1])

        batches.setdefault(epoch, []).append(obj)

    latest_batch = batches[max(batches)]

    record_hashes = []

    for obj in latest_batch:

        for record in read_records(obj["Key"]):

            record_hashes.append(
                fingerprint(business_record(record))
            )

    return fingerprint(sorted(record_hashes))


# ============================================================
# 06. INCREMENTAL DATASET FINGERPRINT
# ============================================================

def incremental_fingerprint(files, primary_key, cursor):

    if not files:
        raise RuntimeError("No incremental Parquet files found")

    latest_records = {}

    for obj in sorted(files, key=lambda item: item["Key"]):

        for index, record in enumerate(
            read_records(obj["Key"])
        ):

            record_id = record[primary_key]

            rank = (
                as_utc(record[cursor]),
                as_utc(record["_airbyte_extracted_at"]),
                obj["Key"],
                index
            )

            existing = latest_records.get(record_id)

            if existing is None or rank > existing[0]:

                latest_records[record_id] = (
                    rank,
                    fingerprint(business_record(record))
                )

    return fingerprint(
        sorted(
            record[1]
            for record in latest_records.values()
        )
    )


# ============================================================
# 07. CLICKSTREAM OBJECT FINGERPRINT
# ============================================================

def clickstream_fingerprint():

    files = list_parquet_files("raw/clickstream/")

    inventory = sorted(
        (
            obj["Key"],
            obj["Size"],
            obj.get("ETag")
        )
        for obj in files
    )

    return fingerprint(inventory)


# ============================================================
# 08. DATASET DISCOVERY
# ============================================================

def get_datasets(target):

    base_prefix = (
        "raw"
        if target == "raw"
        else "_pyairbyte_test/refactor"
    )

    datasets = []

    for config in POSTGRES_TABLES:

        dataset = config["source_dataset"]

        datasets.append({
            "name": f"supabase/{dataset}",
            "prefix": (
                f"{base_prefix}/supabase/"
                f"{POSTGRES_SCHEMA}/{dataset}/"
            ),
            "mode": config["ingestion_mode"],
            "primary_key": config["primary_key"],
            "cursor": config["watermark_column"]
        })

    for config in GOOGLE_SPREADSHEETS:

        dataset = config["source_dataset"]

        datasets.append({
            "name": f"google_sheets/{dataset}",
            "prefix": (
                f"{base_prefix}/google_sheets/"
                f"{dataset}/Sheet1/"
            ),
            "mode": "full_snapshot"
        })

    return datasets


# ============================================================
# 09. PERSISTENT PROCESSING BASELINE
# ============================================================

def read_json(path):

    if not path.exists():
        return {}

    return json.loads(path.read_text())


def write_json(path, data):

    temporary_path = path.with_suffix(".tmp")

    temporary_path.write_text(
        json.dumps(data, indent=2)
    )

    temporary_path.replace(path)


def get_state_directory(target):

    directory = (
        Path(os.environ["AIRBYTE_PROJECT_DIR"]).parent
        / "state"
        / target
        / "pipeline_change_detection"
    )

    directory.mkdir(parents=True, exist_ok=True)

    return directory


# ============================================================
# 10. PRE-INGESTION SNAPSHOT INVENTORY
# ============================================================

def prepare(target, run_id):

    directory = get_state_directory(target)

    inventory = {}

    for dataset in get_datasets(target):

        if dataset["mode"] == "full_snapshot":

            inventory[dataset["name"]] = [
                obj["Key"]
                for obj in list_parquet_files(
                    dataset["prefix"]
                )
            ]

    write_json(
        directory / "before.json",
        {
            "run_id": run_id,
            "inventory": inventory
        }
    )

    print("PRE_INGESTION_INVENTORY_SAVED")


# ============================================================
# 11. DETECT DATA CHANGES
# ============================================================

def check(target, run_id):

    directory = get_state_directory(target)

    baseline = read_json(
        directory / "baseline.json"
    )

    before = read_json(
        directory / "before.json"
    )

    prepared = before.get("run_id") == run_id

    if target == "raw" and not prepared:
        raise RuntimeError(
            "Pre-ingestion inventory is missing for this run"
        )

    current = {}

    for dataset in get_datasets(target):

        name = dataset["name"]

        files = list_parquet_files(dataset["prefix"])

        if dataset["mode"] == "incremental":

            current[name] = incremental_fingerprint(
                files,
                dataset["primary_key"],
                dataset["cursor"]
            )

        else:

            if prepared:

                previous_keys = set(
                    before["inventory"][name]
                )

                files = [
                    obj for obj in files
                    if obj["Key"] not in previous_keys
                ]

            current[name] = snapshot_fingerprint(files)

    current["clickstream"] = clickstream_fingerprint()

    changed = [
        name
        for name, value in current.items()
        if baseline.get(name) != value
    ]

    print("\nBUSINESS DATA CHANGE DETECTION")
    print("=" * 60)

    for name in current:

        status = (
            "CHANGED" if name in changed else "UNCHANGED"
        )

        print(f"{name}: {status}")

    write_json(
        directory / "pending.json",
        {
            "run_id": run_id,
            "fingerprints": current
        }
    )

    print("\nChanged datasets or source groups:", len(changed))

    print("CHANGED" if changed else "NO_NEW_DATA")


# ============================================================
# 12. COMMIT SUCCESSFUL PROCESSING BASELINE
# ============================================================

def commit(target, run_id):

    directory = get_state_directory(target)

    pending = read_json(directory / "pending.json")

    if pending.get("run_id") != run_id:
        raise RuntimeError(
            "No matching pending baseline for this run"
        )

    write_json(
        directory / "baseline.json",
        pending["fingerprints"]
    )

    print("BASELINE_COMMITTED")


# ============================================================
# 13. MAIN EXECUTION
# ============================================================

def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "action",
        choices=["prepare", "check", "commit"]
    )

    parser.add_argument(
        "--target",
        choices=["test", "raw"],
        default="test"
    )

    parser.add_argument(
        "--run-id",
        required=True
    )

    args = parser.parse_args()

    actions = {
        "prepare": prepare,
        "check": check,
        "commit": commit
    }

    actions[args.action](
        args.target,
        args.run_id
    )


if __name__ == "__main__":
    main()