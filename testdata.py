#!/usr/bin/env python3.14t
"""
testdata.py — In-RAM AGG3 writer diagnostic (no disk, no index)

Workflow:
- For a configurable recent window (e.g. last 30 days):
  * Download Binance UM futures aggTrades daily ZIP.
  * Parse CSV into logical rows.
  * Transform into AGG3 binary blob (header + packed rows).
  * Checksum.
  * Compress/Decompress (zstd).
  * Parse AGG3 blob back into rows.
  * Compare original logical rows vs decoded AGG3 rows.
- All operations are done in memory.

Target runtime:
- Python 3.14t, GIL disabled (-X gil=0)
- Windows 11
- Ryzen 9 7900X (12C / 24T)
"""

import os
import sys
import time
import struct
import datetime as dt
import http.client
import ssl
import zipfile
import hashlib
import threading
from io import BytesIO, TextIOWrapper
from csv import reader as csv_reader
from concurrent.futures import ThreadPoolExecutor, as_completed

# ---------------------------------------------------------------------------
# 0. Mandatory 3.14t / Free-threaded boilerplate
# ---------------------------------------------------------------------------

if sys._is_gil_enabled():
    raise RuntimeError("GIL must be disabled")

CPU_THREADS = 24

try:
    import compression.zstd as zstd
except ImportError as exc:
    raise RuntimeError("Native 'compression.zstd' (PEP 784) is required.") from exc

# ---------------------------------------------------------------------------
# 1. Configuration
# ---------------------------------------------------------------------------

CONFIG: dict[str, object] = {
    "SYMBOL": "BTCUSDT",
    "DAYS_BACK": 30,
    "ROWS_PER_CHUNK": 50_000,
    "TIMEOUT": 10,
    "RETRIES": 5,
    "BACKOFF": 0.5,
    "VERIFY_SSL": True,
    "USER_AGENT": "QuantEngine/3.14t testdata.py",
    "ZSTD_LEVEL": 3,
    "HOST_DATA": "data.binance.vision",
    "S3_PREFIX": "data/futures/um",
    "DATASET": "aggTrades",
}

# ---------------------------------------------------------------------------
# 2. AGG3 Schema (must match data.py)
# ---------------------------------------------------------------------------

PX_SCALE = 100_000_000
QT_SCALE = 100_000_000

AGG_ROW_STRUCT = struct.Struct("<QQQQIHq2x")
AGG_ROW_SIZE = AGG_ROW_STRUCT.size
assert AGG_ROW_SIZE == 48

AGG_HDR_STRUCT = struct.Struct("<4sBBHQqq16x")
AGG_HDR_MAGIC = b"AGG3"
AGG_HDR_SIZE = AGG_HDR_STRUCT.size

FLAG_IS_BUYER_MAKER = 1 << 0

# ---------------------------------------------------------------------------
# 3. Thread-local state and networking
# ---------------------------------------------------------------------------

_thread_local = threading.local()

_ssl_context = ssl.create_default_context()
if not CONFIG["VERIFY_SSL"]:
    _ssl_context.check_hostname = False
    _ssl_context.verify_mode = ssl.CERT_NONE

def _checksum64(data: bytes) -> int:
    h = hashlib.blake2b(digest_size=8)
    h.update(data)
    return int.from_bytes(h.digest(), "little")

def _get_connection(host: str) -> http.client.HTTPSConnection:
    conns = getattr(_thread_local, "conns", None)
    if conns is None:
        conns = {}
        _thread_local.conns = conns
    
    conn = conns.get(host)
    if conn is None or conn.sock is None:
        conn = http.client.HTTPSConnection(
            host, context=_ssl_context, timeout=float(CONFIG["TIMEOUT"])
        )
        conns[host] = conn
    else:
        conn.timeout = float(CONFIG["TIMEOUT"])
    return conn

def _close_connection(host: str) -> None:
    conns = getattr(_thread_local, "conns", None)
    if not conns: return
    conn = conns.pop(host, None)
    if conn is not None:
        try: conn.close()
        except Exception: pass

def _http_request(host: str, method: str, path: str) -> bytes | None:
    headers = {
        "User-Agent": str(CONFIG["USER_AGENT"]),
        "Accept-Encoding": "identity",
    }
    retries = int(CONFIG["RETRIES"])
    backoff = float(CONFIG["BACKOFF"])

    for attempt in range(1, retries + 1):
        conn = _get_connection(host)
        try:
            conn.request(method, path, headers=headers)
            resp = conn.getresponse()
            try:
                if resp.status == 200:
                    return resp.read()
                if resp.status == 404:
                    resp.read()
                    return None
                resp.read()
            finally:
                resp.close()
        except (http.client.HTTPException, OSError, ssl.SSLError):
            _close_connection(host)

        if attempt < retries:
            time.sleep(backoff * (2 ** (attempt - 1)))
    return None

# ---------------------------------------------------------------------------
# 4. Raw CSV -> logical rows
# ---------------------------------------------------------------------------

class Row:
    __slots__ = ("trade_id", "px_scaled", "qty_scaled", "first_id", "trade_count", "flags", "ts_ms")
    def __init__(self, trade_id: int, px_scaled: int, qty_scaled: int, first_id: int, 
                 trade_count: int, flags: int, ts_ms: int) -> None:
        self.trade_id = trade_id
        self.px_scaled = px_scaled
        self.qty_scaled = qty_scaled
        self.first_id = first_id
        self.trade_count = trade_count
        self.flags = flags
        self.ts_ms = ts_ms

def _download_day_zip(day: dt.date) -> bytes | None:
    sym = str(CONFIG["SYMBOL"])
    dataset = str(CONFIG["DATASET"])
    prefix = str(CONFIG["S3_PREFIX"])
    path = f"/{prefix}/daily/{dataset}/{sym}/{sym}-{dataset}-{day.year}-{day.month:02d}-{day.day:02d}.zip"
    return _http_request(str(CONFIG["HOST_DATA"]), "GET", path)

def _parse_csv_to_rows(zip_bytes: bytes) -> list[Row]:
    rows: list[Row] = []
    with zipfile.ZipFile(BytesIO(zip_bytes)) as zf:
        csv_names = [n for n in zf.namelist() if n.endswith(".csv")]
        if not csv_names: return rows
        
        with zf.open(csv_names[0], "r") as f_in:
            wrapper = TextIOWrapper(f_in, encoding="utf-8", newline="")
            reader = csv_reader(wrapper)
            header = next(reader, None)
            if not header: return rows
            
            h_map = {h.replace("_", "").lower().strip(): i for i, h in enumerate(header)}
            idx_id = h_map.get("aggtradeid", h_map.get("id", 0))
            idx_px = h_map.get("price", 1)
            idx_qt = h_map.get("quantity", 2)
            idx_fi = h_map.get("firsttradeid", 3)
            idx_li = h_map.get("lasttradeid", 4)
            idx_ts = h_map.get("transacttime", 5)
            idx_bm = h_map.get("isbuyermaker", 6)
            
            for row in reader:
                if not row: continue
                try:
                    ts = int(row[idx_ts])
                    fi = int(row[idx_fi])
                    li = int(row[idx_li])
                    cnt = li - fi + 1
                    if cnt <= 0: continue
                    if cnt > 0xFFFFFFFF: cnt = 0xFFFFFFFF
                    
                    px_scaled = int(round(float(row[idx_px]) * PX_SCALE))
                    qty_scaled = int(round(float(row[idx_qt]) * QT_SCALE))
                    is_maker = row[idx_bm].lower() in ("true", "1", "t")
                    flags = FLAG_IS_BUYER_MAKER if is_maker else 0
                    
                    rows.append(Row(int(row[idx_id]), px_scaled, qty_scaled, fi, cnt, flags, ts))
                except (ValueError, IndexError):
                    continue
    return rows

# ---------------------------------------------------------------------------
# 5. Rows -> AGG3 blob -> rows (round-trip)
# ---------------------------------------------------------------------------

def _rows_to_agg3_blob(day: dt.date, rows: list[Row], zstd_level: int) -> bytes:
    if not rows: return b""
    ts_min = min(r.ts_ms for r in rows)
    ts_max = max(r.ts_ms for r in rows)
    row_count = len(rows)
    
    header = AGG_HDR_STRUCT.pack(AGG_HDR_MAGIC, 1, day.day, zstd_level, row_count, ts_min, ts_max)
    body = bytearray(row_count * AGG_ROW_SIZE)
    mv = memoryview(body)
    offset = 0
    for r in rows:
        AGG_ROW_STRUCT.pack_into(mv, offset, r.trade_id, r.px_scaled, r.qty_scaled, r.first_id, r.trade_count, r.flags, r.ts_ms)
        offset += AGG_ROW_SIZE
    return header + body

def _agg3_blob_to_rows(blob: bytes, expected_day: int) -> tuple[dict[str, int], list[Row]]:
    if len(blob) < AGG_HDR_SIZE: raise RuntimeError("AGG3 blob too small")
    hdr = blob[:AGG_HDR_SIZE]
    magic, ver, day, z_lvl, count, tmin, tmax = AGG_HDR_STRUCT.unpack(hdr)
    if magic != AGG_HDR_MAGIC: raise RuntimeError("Magic mismatch")
    
    payload = blob[AGG_HDR_SIZE:]
    if len(payload) != count * AGG_ROW_SIZE: raise RuntimeError("Length mismatch")
    
    rows: list[Row] = []
    pos = 0
    mv = memoryview(payload)
    for _ in range(count):
        sl = mv[pos:pos+AGG_ROW_SIZE]
        pos += AGG_ROW_SIZE
        tid, px, qt, fi, cnt, flg, ts = AGG_ROW_STRUCT.unpack(sl)
        rows.append(Row(tid, px, qt, fi, cnt, flg, ts))
    
    return {"row_count": count}, rows

# ---------------------------------------------------------------------------
# 6. Per-day test + stats
# ---------------------------------------------------------------------------

class DayStats:
    __slots__ = ("date", "ok", "rows", "csv_dl_ms", "csv_parse_ms", "enc_ms", "chk_ms", "cmp_ms", "dec_ms", "agg_parse_ms", "cmp_log_ms", "mismatches", "error")
    def __init__(self, date: dt.date):
        self.date = date
        self.ok = False
        self.rows = 0
        self.csv_dl_ms = 0.0
        self.csv_parse_ms = 0.0
        self.enc_ms = 0.0
        self.chk_ms = 0.0
        self.cmp_ms = 0.0
        self.dec_ms = 0.0
        self.agg_parse_ms = 0.0
        self.cmp_log_ms = 0.0
        self.mismatches = 0
        self.error = ""

def _test_day(day: dt.date) -> DayStats:
    s = DayStats(day)
    
    # 1. Download
    t0 = time.perf_counter()
    zip_bytes = _download_day_zip(day)
    s.csv_dl_ms = (time.perf_counter() - t0) * 1000.0
    if zip_bytes is None:
        s.error = "no_zip"
        return s

    # 2. Parse CSV
    t1 = time.perf_counter()
    rows_csv = _parse_csv_to_rows(zip_bytes)
    s.csv_parse_ms = (time.perf_counter() - t1) * 1000.0
    if not rows_csv:
        s.error = "no_rows"
        return s
    s.rows = len(rows_csv)

    # 3. Encode
    t2 = time.perf_counter()
    agg_blob = _rows_to_agg3_blob(day, rows_csv, int(CONFIG["ZSTD_LEVEL"]))
    s.enc_ms = (time.perf_counter() - t2) * 1000.0

    # 4. Checksum
    t3 = time.perf_counter()
    _ = _checksum64(agg_blob)
    s.chk_ms = (time.perf_counter() - t3) * 1000.0

    # 5. Compress/Decompress
    t4 = time.perf_counter()
    compressed = zstd.compress(agg_blob, level=int(CONFIG["ZSTD_LEVEL"]))
    s.cmp_ms = (time.perf_counter() - t4) * 1000.0

    t5 = time.perf_counter()
    roundtrip = zstd.decompress(compressed)
    s.dec_ms = (time.perf_counter() - t5) * 1000.0
    if roundtrip != agg_blob:
        s.error = "roundtrip_mismatch"
        return s

    # 6. Decode
    t6 = time.perf_counter()
    h_info, rows_decoded = _agg3_blob_to_rows(roundtrip, day.day)
    s.agg_parse_ms = (time.perf_counter() - t6) * 1000.0
    if h_info["row_count"] != len(rows_csv):
        s.error = "rowcount_mismatch"
        return s

    # 7. Compare
    t7 = time.perf_counter()
    mismatches = 0
    for i in range(len(rows_csv)):
        a, b = rows_decoded[i], rows_csv[i]
        if (a.trade_id != b.trade_id or a.px_scaled != b.px_scaled or 
            a.qty_scaled != b.qty_scaled or a.first_id != b.first_id or 
            a.trade_count != b.trade_count or a.flags != b.flags or 
            a.ts_ms != b.ts_ms):
            mismatches += 1
    s.cmp_log_ms = (time.perf_counter() - t7) * 1000.0
    s.mismatches = mismatches
    
    if mismatches == 0: s.ok = True
    else: s.error = "mismatch"
    return s

# ---------------------------------------------------------------------------
# 7. Orchestration
# ---------------------------------------------------------------------------

def _split_into_chunks(seq: list[dt.date], n: int) -> list[list[dt.date]]:
    if n <= 0: return [seq]
    base, rem = divmod(len(seq), n)
    chunks = []
    idx = 0
    for i in range(n):
        size = base + (1 if i < rem else 0)
        chunks.append(seq[idx:idx+size] if size > 0 else [])
        idx += size
    return chunks

def _worker_chunk(days: list[dt.date]) -> list[DayStats]:
    return [_test_day(d) for d in days]

def main() -> None:
    days_back = int(CONFIG["DAYS_BACK"])
    today_utc = dt.datetime.now(dt.timezone.utc).date()
    end_date = today_utc - dt.timedelta(days=1)
    start_date = end_date - dt.timedelta(days=days_back - 1)
    dates = [start_date + dt.timedelta(days=i) for i in range(days_back)]

    print(f"=== AGG3 in-RAM Writer Diagnostic ===")
    print(f"Symbol: {CONFIG['SYMBOL']}\nWindow: {start_date} -> {end_date} [{len(dates)} days]")
    print(f"Threads: {CPU_THREADS}")

    chunks = _split_into_chunks(dates, CPU_THREADS)
    all_stats = []
    t0 = time.perf_counter()

    with ThreadPoolExecutor(max_workers=CPU_THREADS) as exe:
        futs = [exe.submit(_worker_chunk, c) for c in chunks]
        done = 0
        for f in as_completed(futs):
            all_stats.extend(f.result())
            done += 1
            print(f"[progress] {done}/{CPU_THREADS} chunks completed", end="\r")
            
    elapsed = time.perf_counter() - t0
    print("\nPer-day summary:")
    
    valid = [x for x in all_stats if x.rows > 0]
    valid.sort(key=lambda x: x.date)
    
    for s in valid:
        st = "OK" if s.ok else f"FAIL({s.error})"
        print(f"{s.date}: {st} | rows={s.rows:7d} | csv_dl={s.csv_dl_ms:5.1f} ms, csv_parse={s.csv_parse_ms:5.1f} ms, "
              f"encode={s.enc_ms:5.1f} ms, comp={s.cmp_ms:5.1f} ms, decomp={s.dec_ms:5.1f} ms, "
              f"agg_parse={s.agg_parse_ms:5.1f} ms, cmp={s.cmp_log_ms:5.1f} ms, err={s.mismatches}")

    print("\n=== Aggregate Stats ===")
    total_rows = sum(s.rows for s in valid)
    print(f"Total tested: {len(valid)} | Total rows: {total_rows} | Time: {elapsed:.2f} s")
    if elapsed > 0: print(f"Effective rows/sec: {total_rows / elapsed:,.0f}")
    if any(not s.ok for s in valid): print("RESULT: FAIL")
    else: print("RESULT: PASS")

if __name__ == "__main__":
    main()