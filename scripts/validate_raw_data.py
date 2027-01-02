#!/usr/bin/env python3
"""Validate the local Citi Bike raw CSV folder BEFORE loading it into HDFS.

Checks (no Spark needed, streams every file, low memory):
  * only the 7 required months (202501..202507) are present
  * no Jersey City files (names starting with "JC-")
  * every file has the same 13-column header
  * exact byte count per file / month / total
  * exact record count (CSV-aware, so quoted newlines are handled) and
    physical line count, so a difference between the two is visible
  * rows whose column count is not 13 (malformed rows)
  * min / max started_at per month (shows trips that start in the previous month)

Output: a JSON report (default reports/ingestion/raw_validation_local.json)
Usage : python3 scripts/validate_raw_data.py --raw-dir ~/Desktop/citibike-data/raw
Exit  : 0 if all checks pass, 1 otherwise.
"""
from __future__ import annotations

import argparse
import csv
import json
import logging
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

EXPECTED_MONTHS = [f"2025{m:02d}" for m in range(1, 8)]
EXPECTED_HEADER = [
    "ride_id", "rideable_type", "started_at", "ended_at",
    "start_station_name", "start_station_id", "end_station_name",
    "end_station_id", "start_lat", "start_lng", "end_lat", "end_lng",
    "member_casual",
]
FILE_PATTERN = re.compile(r"^(\d{6})-citibike-tripdata(?:_\d+)?\.csv$")

log = logging.getLogger("validate_raw_data")


def scan_file(path: Path) -> dict:
    """Stream one CSV file and return its statistics."""
    size = path.stat().st_size
    with path.open("rb") as fb:
        physical_lines = sum(chunk.count(b"\n") for chunk in iter(lambda: fb.read(1 << 24), b""))

    records = 0
    bad_width = 0
    bad_width_examples: list[int] = []
    min_start = max_start = None
    with path.open("r", encoding="utf-8", newline="") as fh:
        reader = csv.reader(fh)
        header = next(reader)
        for row in reader:
            records += 1
            if len(row) != len(EXPECTED_HEADER):
                bad_width += 1
                if len(bad_width_examples) < 5:
                    bad_width_examples.append(reader.line_num)
                continue
            s = row[2]
            if s:
                if min_start is None or s < min_start:
                    min_start = s
                if max_start is None or s > max_start:
                    max_start = s
    return {
        "file": path.name,
        "bytes": size,
        "physical_lines_incl_header": physical_lines,
        "records_excl_header": records,
        "header_ok": header == EXPECTED_HEADER,
        "header": header if header != EXPECTED_HEADER else None,
        "rows_with_wrong_column_count": bad_width,
        "wrong_column_count_line_examples": bad_width_examples,
        "min_started_at": min_start,
        "max_started_at": max_start,
    }


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--raw-dir", required=True, type=Path)
    ap.add_argument("--report", type=Path, default=Path("reports/ingestion/raw_validation_local.json"))
    ap.add_argument("--reference-bytes", type=int, default=4_903_092_709,
                    help="team reference value, only compared, never forced")
    ap.add_argument("--reference-rows", type=int, default=25_121_550)
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    raw_dir = args.raw_dir.expanduser()
    if not raw_dir.is_dir():
        log.error("raw dir not found: %s", raw_dir)
        return 1

    all_entries = sorted(p for p in raw_dir.iterdir() if not p.name.startswith("."))
    problems: list[str] = []
    files: list[Path] = []
    for p in all_entries:
        if p.name.upper().startswith("JC-"):
            problems.append(f"Jersey City file present (must not be used): {p.name}")
            continue
        m = FILE_PATTERN.match(p.name)
        if not m:
            problems.append(f"unexpected entry: {p.name}")
            continue
        if m.group(1) not in EXPECTED_MONTHS:
            problems.append(f"file from a month outside the scope: {p.name}")
            continue
        files.append(p)

    t0 = time.time()
    per_file = []
    for p in files:
        log.info("scanning %s", p.name)
        per_file.append(scan_file(p))

    months: dict[str, dict] = {}
    for f in per_file:
        mo = f["file"][:6]
        d = months.setdefault(mo, {"files": 0, "bytes": 0, "records": 0,
                                   "min_started_at": None, "max_started_at": None})
        d["files"] += 1
        d["bytes"] += f["bytes"]
        d["records"] += f["records_excl_header"]
        for k, fn in (("min_started_at", min), ("max_started_at", max)):
            if f[k]:
                d[k] = f[k] if d[k] is None else fn(d[k], f[k])
        if not f["header_ok"]:
            problems.append(f"header mismatch in {f['file']}: {f['header']}")
        if f["rows_with_wrong_column_count"]:
            problems.append(f"{f['rows_with_wrong_column_count']} malformed rows in {f['file']}")

    for mo in EXPECTED_MONTHS:
        if mo not in months:
            problems.append(f"month missing: {mo}")

    total_bytes = sum(f["bytes"] for f in per_file)
    total_records = sum(f["records_excl_header"] for f in per_file)
    total_lines = sum(f["physical_lines_incl_header"] for f in per_file)
    report = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "raw_dir": str(raw_dir),
        "csv_files": len(per_file),
        "total_bytes": total_bytes,
        "total_decimal_gb": round(total_bytes / 1e9, 3),
        "under_5gb_limit": total_bytes <= 5_000_000_000,
        "total_records_excl_headers": total_records,
        "total_physical_lines_incl_headers": total_lines,
        "reference": {
            "bytes": args.reference_bytes, "bytes_match": total_bytes == args.reference_bytes,
            "rows": args.reference_rows, "rows_match": total_records == args.reference_rows,
        },
        "months": months,
        "files": per_file,
        "problems": problems,
        "passed": not problems,
        "scan_seconds": round(time.time() - t0, 1),
    }
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, indent=2), encoding="utf-8")

    log.info("files=%d bytes=%d records=%d (reference bytes match=%s, rows match=%s)",
             len(per_file), total_bytes, total_records,
             report["reference"]["bytes_match"], report["reference"]["rows_match"])
    for mo, d in sorted(months.items()):
        log.info("  %s: files=%d bytes=%d records=%d started_at %s .. %s",
                 mo, d["files"], d["bytes"], d["records"], d["min_started_at"], d["max_started_at"])
    for p in problems:
        log.error("PROBLEM: %s", p)
    log.info("report written to %s", args.report)
    return 0 if not problems else 1


if __name__ == "__main__":
    sys.exit(main())
