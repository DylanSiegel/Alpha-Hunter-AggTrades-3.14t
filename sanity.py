#!/usr/bin/env python3.14
"""
sanity.py – Production-ready, Windows-compatible, free-threaded validator
            for AGG3 + Index v1 format (matches data.py v3.3)

Checks:
- Index coverage per month (missing days, truncated blobs).
- Zstd decompression of each stored day blob.
- Checksum over uncompressed AGG3 blob (header + rows).
- Header vs body consistency (row_count, min_ts, max_ts).
- Monotone trade_id and timestamp (no regressions).
- Intra-day time gaps (max gap and count of "large" gaps).
"""

import sys, threading
from concurrent.futures import ThreadPoolExecutor
import os
import struct
import datetime as dt
import hashlib
from pathlib import Path
from typing import NamedTuple, Literal

# ---------------------------------------------------------------------------
# 0. Free-threaded enforcement (Python 3.14t, -X gil=0)
# ---------------------------------------------------------------------------

if sys._is_gil_enabled():
    raise RuntimeError("CRITICAL: Must run with Python 3.14t and -X gil=0")

CPU_THREADS = 24

try:
    import compression.zstd as zstd
except ImportError as exc:
    raise RuntimeError(
        "compression.zstd (PEP 784) is required. "
        "Use Python 3.14+ with the standard 'compression' package."
    ) from exc

# ---------------------------------------------------------------------------
# Schema (must match data.py v3.3)
# ---------------------------------------------------------------------------

PX_SCALE = 100_000_000

# Row: trade_id(Q), px(Q), qt(Q), fi(Q), count(I), flags(H), ts(q), pad(2x)
AGG_ROW_STRUCT = struct.Struct("<QQQQIHq2x")
AGG_ROW_SIZE = AGG_ROW_STRUCT.size
assert AGG_ROW_SIZE == 48

# Header: magic(4s), ver(B), day(B), z_lvl(H), count(Q), min_ts(q), max_ts(q), pad(16x)
AGG_HDR_STRUCT = struct.Struct("<4sBBHQqq16x")
AGG_HDR_SIZE = AGG_HDR_STRUCT.size
AGG_HDR_MAGIC = b"AGG3"

# Index: v1 header + rows (or legacy v0)
INDEX_MAGIC = b"QIDX"
INDEX_VERSION = 1
INDEX_HDR_STRUCT = struct.Struct("<4sIQ")
INDEX_HDR_SIZE = INDEX_HDR_STRUCT.size

INDEX_ROW_STRUCT_V0 = struct.Struct("<HQQ")    # day, offset, length
INDEX_ROW_STRUCT_V1 = struct.Struct("<HQQQ")   # day, offset, length, checksum
INDEX_ROW_SIZE_V0 = INDEX_ROW_STRUCT_V0.size
INDEX_ROW_SIZE_V1 = INDEX_ROW_STRUCT_V1.size

# Gap warning threshold: gaps larger than this are counted in diagnostics
GAP_WARN_MS = 5 * 60_000  # 5 minutes

# ---------------------------------------------------------------------------
# Diagnostics
# ---------------------------------------------------------------------------

class DayReport(NamedTuple):
    date: dt.date
    status: Literal[
        "OK",
        "CORRUPT",
        "CHECKSUM_MISMATCH",
        "EMPTY",
        "TIMESTAMP_REGRESSION",
        "TRADEID_REGRESSION",
        "MISSING_DAY",
    ]
    details: str = ""


class SymbolReport(NamedTuple):
    symbol: str
    days_checked: int
    days_ok: int
    issues: list[DayReport]

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def blake2b_checksum(data: bytes) -> int:
    """64-bit checksum over uncompressed AGG3 blob (header + rows)."""
    h = hashlib.blake2b(digest_size=8)
    h.update(data)
    return int.from_bytes(h.digest(), "little")

# ---------------------------------------------------------------------------
# Core validation for a single uncompressed AGG3 blob
# ---------------------------------------------------------------------------

def validate_day_blob(agg_blob: bytes, expected_day: int) -> DayReport:
    """
    Validate a single **uncompressed** AGG3 blob:
        agg_blob = header(48b) + row_count * 48b
    Returns a DayReport with:
    - status "OK" or specific failure code
    - details containing row_count and gap diagnostics for OK days.
    """

    if len(agg_blob) < AGG_HDR_SIZE:
        return DayReport(dt.date(1900, 1, 1), "CORRUPT", "Blob < header")

    magic, ver, day, zlvl, row_count, min_ts_hdr, max_ts_hdr = AGG_HDR_STRUCT.unpack(
        agg_blob[:AGG_HDR_SIZE]
    )

    if magic != AGG_HDR_MAGIC or ver != 1 or day != expected_day:
        return DayReport(
            dt.date(1900, 1, 1),
            "CORRUPT",
            f"Bad header: magic={magic} ver={ver} day={day} expected={expected_day}",
        )

    if row_count == 0:
        return DayReport(dt.date(1900, 1, 1), "EMPTY", "Zero rows in header")

    body = agg_blob[AGG_HDR_SIZE:]
    if len(body) != row_count * AGG_ROW_SIZE:
        return DayReport(
            dt.date(1900, 1, 1),
            "CORRUPT",
            f"Row misalignment: {len(body)} vs {row_count * AGG_ROW_SIZE}",
        )

    prev_tid = -1
    prev_ts = -1
    actual_min_ts = None
    actual_max_ts = None

    max_gap = 0
    large_gap_count = 0

    # Iterate rows
    for i in range(row_count):
        off = i * AGG_ROW_SIZE
        trade_id, px, qt, first_id, cnt, flags, ts = AGG_ROW_STRUCT.unpack_from(body, off)

        if actual_min_ts is None:
            actual_min_ts = ts
        actual_max_ts = ts

        if i > 0:
            if ts < prev_ts:
                return DayReport(
                    dt.date.fromtimestamp(ts // 1000),
                    "TIMESTAMP_REGRESSION",
                    f"ts {prev_ts} → {ts} at row {i}",
                )
            if trade_id <= prev_tid:
                return DayReport(
                    dt.date.fromtimestamp(ts // 1000),
                    "TRADEID_REGRESSION",
                    f"tid {prev_tid} → {trade_id} at row {i}",
                )

            gap = ts - prev_ts
            if gap > max_gap:
                max_gap = gap
            if gap > GAP_WARN_MS:
                large_gap_count += 1

        # Simple price sanity (BTC > $10M is treated as corrupt)
        if px > 10_000_000 * PX_SCALE:
            return DayReport(
                dt.date.fromtimestamp(ts // 1000),
                "CORRUPT",
                f"Price {px / PX_SCALE:.2f} looks insane",
            )

        prev_tid = trade_id
        prev_ts = ts

    # Header min/max timestamp consistency
    if actual_min_ts is None or actual_max_ts is None:
        return DayReport(dt.date(1900, 1, 1), "CORRUPT", "No timestamps found")

    if min_ts_hdr != actual_min_ts or max_ts_hdr != actual_max_ts:
        return DayReport(
            dt.date(1900, 1, 1),
            "CORRUPT",
            f"Header min/max mismatch: hdr=({min_ts_hdr},{max_ts_hdr}) "
            f"actual=({actual_min_ts},{actual_max_ts})",
        )

    # OK: include basic integrity + gap diagnostics in details
    details = (
        f"{row_count:,} rows | "
        f"max_gap_ms={max_gap} | "
        f"large_gaps_>={GAP_WARN_MS}ms={large_gap_count}"
    )
    return DayReport(dt.date(1900, 1, 1), "OK", details)

# ---------------------------------------------------------------------------
# Month validator (Windows-safe file size check)
# ---------------------------------------------------------------------------

def validate_month(symbol: str, year: int, month: int) -> list[DayReport]:
    """
    Validate all days for a given (symbol, year, month):
    - Iterate index.quantdev rows (v0/v1).
    - For each entry: read compressed blob from data.quantdev.
    - Decompress entire blob to AGG3 (header + rows).
    - Validate checksum (v1) over uncompressed AGG3 blob.
    - Call validate_day_blob for structural checks + gap diagnostics.
    - Emit MISSING_DAY for any day in month with no index row.
    """

    base = Path("data") / symbol / f"{year:04d}" / f"{month:02d}"
    data_path = base / "data.quantdev"
    index_path = base / "index.quantdev"

    if not data_path.is_file() or not index_path.is_file():
        return []

    file_size = data_path.stat().st_size

    # Detect index version
    with index_path.open("rb") as f:
        head = f.read(INDEX_HDR_SIZE)

    is_v1 = (
        len(head) >= INDEX_HDR_SIZE
        and head[:4] == INDEX_MAGIC
        and struct.unpack("<I", head[4:8])[0] == INDEX_VERSION
    )

    row_struct = INDEX_ROW_STRUCT_V1 if is_v1 else INDEX_ROW_STRUCT_V0
    row_size = INDEX_ROW_SIZE_V1 if is_v1 else INDEX_ROW_SIZE_V0
    offset_start = INDEX_HDR_SIZE if is_v1 else 0

    entries: list[tuple[int, int, int, int | None]] = []
    with index_path.open("rb") as f:
        f.seek(offset_start)
        while True:
            raw = f.read(row_size)
            if len(raw) < row_size:
                break
            if is_v1:
                day, off, length, csum = row_struct.unpack(raw)
                entries.append((day, off, length, csum))
            else:
                day, off, length = row_struct.unpack(raw)
                entries.append((day, off, length, None))

    # Sort by day_of_month
    entries.sort(key=lambda x: x[0])

    results: list[DayReport] = []
    expected_day = 1

    with data_path.open("rb") as f:
        for day, off, length, expected_csum in entries:
            date = dt.date(year, month, day)

            # Fill gaps before this day as MISSING_DAY
            while expected_day < day:
                results.append(
                    DayReport(
                        dt.date(year, month, expected_day),
                        "MISSING_DAY",
                        "No index entry",
                    )
                )
                expected_day += 1
            expected_day = day + 1

            if off < 0 or length <= 0 or off + length > file_size:
                results.append(
                    DayReport(date, "CORRUPT", "Index points beyond EOF or invalid offset/length")
                )
                continue

            f.seek(off)
            comp_blob = f.read(length)
            if len(comp_blob) != length:
                results.append(
                    DayReport(date, "CORRUPT", "Truncated blob read")
                )
                continue

            # Decompress entire blob to AGG3 (header + rows)
            try:
                agg_blob = zstd.decompress(comp_blob)
            except Exception as exc:
                results.append(
                    DayReport(date, "CORRUPT", f"Zstd decompression failed: {exc}")
                )
                continue

            # v1: checksum over uncompressed AGG3 blob
            if expected_csum is not None:
                actual_csum = blake2b_checksum(agg_blob)
                if actual_csum != expected_csum:
                    results.append(
                        DayReport(
                            date,
                            "CHECKSUM_MISMATCH",
                            f"expected={expected_csum:#x}, actual={actual_csum:#x}",
                        )
                    )
                    continue

            # Structural and gap validation
            day_report = validate_day_blob(agg_blob, day)
            results.append(day_report._replace(date=date))

    # Trailing missing days within the calendar month
    days_in_month = (
        dt.date(year + (month // 12), (month % 12) + 1, 1) - dt.timedelta(days=1)
    ).day
    while expected_day <= days_in_month:
        results.append(
            DayReport(
                dt.date(year, month, expected_day),
                "MISSING_DAY",
                "No index entry",
            )
        )
        expected_day += 1

    return results

# ---------------------------------------------------------------------------
# Parallel driver
# ---------------------------------------------------------------------------

def scan_symbol(symbol: str = "BTCUSDT") -> SymbolReport:
    root = Path("data") / symbol
    if not root.exists():
        print(f"No data for symbol: {symbol}")
        sys.exit(1)

    months: list[tuple[int, int]] = []
    for ydir in root.iterdir():
        if ydir.is_dir() and ydir.name.isdigit():
            y = int(ydir.name)
            for mdir in ydir.iterdir():
                if mdir.is_dir() and mdir.name.isdigit():
                    months.append((y, int(mdir.name)))

    months.sort()
    print(f"[sanity] {symbol}: {len(months)} months → validating with {CPU_THREADS} threads")

    all_reports: list[DayReport] = []
    lock = threading.Lock()

    def worker(chunk: list[tuple[int, int]]) -> None:
        local: list[DayReport] = []
        for y, m in chunk:
            local.extend(validate_month(symbol, y, m))
        with lock:
            all_reports.extend(local)

    # Exact 24-way round-robin, some chunks may be empty
    chunks: list[list[tuple[int, int]]] = [months[i::CPU_THREADS] for i in range(CPU_THREADS)]

    with ThreadPoolExecutor(max_workers=CPU_THREADS) as exe:
        exe.map(worker, chunks)

    ok = sum(1 for r in all_reports if r.status == "OK")
    return SymbolReport(symbol, len(all_reports), ok, all_reports)

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> None:
    symbol = sys.argv[1] if len(sys.argv) > 1 else "BTCUSDT"
    report = scan_symbol(symbol)

    print("\n" + "=" * 80)
    print(f"SANITY REPORT – {report.symbol}")
    print("=" * 80)
    print(f"Days checked : {report.days_checked}")
    print(f"Healthy      : {report.days_ok}")
    print(f"Issues       : {report.days_checked - report.days_ok}")
    print("-" * 80)

    issues = [r for r in report.issues if r.status != "OK"]
    if not issues:
        print("All data passed validation – dataset is structurally clean.")
        print(f"Gap diagnostics are available in details for each OK day.")
    else:
        for r in sorted(issues, key=lambda x: x.date):
            print(f"{r.date} | {r.status:20} | {r.details}")
        sys.exit(1)

if __name__ == "__main__":
    main()
