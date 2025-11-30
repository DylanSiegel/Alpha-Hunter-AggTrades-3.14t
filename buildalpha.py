#!/usr/bin/env python3.14t
import sys, threading
from concurrent.futures import ThreadPoolExecutor

if sys._is_gil_enabled():
    raise RuntimeError("GIL must be disabled")

CPU_THREADS = 24

import struct
import math
from pathlib import Path

# ==============================================================================
# 1. CONFIGURATION
# ==============================================================================

CONFIG = {
    "BASE_DIR": "data",
    "SYMBOL": "BTCUSDT",
    "YEAR": 2024,
    "MONTH": 1,
    "START_DAY": 1,
    "END_DAY": 31,

    # WARMUP FOR RECURSIVE STATE
    "WARMUP_TICKS": 5_000,  # Lookback to converge recursive state
}

# ==============================================================================
# 2. COMPRESSION BACKEND (PEP 784)
# ==============================================================================

try:
    import compression.zstd as zstd
except ImportError as exc:
    raise RuntimeError(
        "compression.zstd (PEP 784) is required. "
        "Use Python 3.14+ with the standard 'compression' package."
    ) from exc

# ==============================================================================
# 3. AGG3 FORMATS (HEADER + ROWS)
# ==============================================================================

# AGG3 Header: "<4sBBHQqq16x" (48 bytes)
AGG_HDR_STRUCT = struct.Struct("<4sBBHQqq16x")
HEADER_SIZE = AGG_HDR_STRUCT.size  # 48

# AGG3 Row: "<QQQQIHq2x" (48 bytes)
# trade_id(Q), px_scaled(Q), qty_scaled(Q), first_id(Q),
# trade_count(I), flags(H), ts_ms(q), pad(2x)
ROW_STRUCT = struct.Struct("<QQQQIHq2x")
ROW_SIZE = ROW_STRUCT.size  # 48

# Output: TS(q), Price(d), Signal(d)
FEATURE_STRUCT = struct.Struct("<qdd")
FEATURE_SIZE = FEATURE_STRUCT.size  # 24

PX_SCALE = 1e-8
QY_SCALE = 1e-8

# ==============================================================================
# 4. PRECOMPUTED KERNELS / CONSTANTS (READ-ONLY, THREAD-SAFE)
# ==============================================================================

# PropRes kernel: 1 / (k+12)^0.41   for k in [0, 2047]
PROPRES_KERNEL = [1.0 / math.pow(k + 12, 0.41) for k in range(2048)]

# Godflow count power: min(c^0.63, 8.8) for c in [0, 255]
COUNT_POW_LOOKUP = [min(math.pow(c, 0.63), 8.8) for c in range(256)]

# FragSnap decay
FRAG_DECAY = math.exp(-0.09)

# Vol clock reset threshold
VOL_THRESHOLD = 1.0

# ==============================================================================
# 5. CHUNKING HELPER (EXACTLY 24 CHUNKS)
# ==============================================================================

def build_chunks(total_rows: int, chunks: int) -> list[tuple[int, int]]:
    """
    Split [0, total_rows) into exactly `chunks` contiguous ranges.
    Some ranges may be empty if total_rows < chunks, but the list
    always has length == chunks.
    """
    if total_rows < 0:
        raise ValueError("total_rows must be non-negative")

    ranges: list[tuple[int, int]] = []

    if total_rows == 0:
        for _ in range(chunks):
            ranges.append((0, 0))
        return ranges

    base = total_rows // chunks
    rem = total_rows % chunks

    start = 0
    for i in range(chunks):
        length = base + (1 if i < rem else 0)
        end = start + length
        ranges.append((start, end))
        start = end

    return ranges

# ==============================================================================
# 6. CORE KERNEL (CPU-BOUND, NO I/O)
# ==============================================================================

def process_chunk_kernel(
    blob_view: memoryview,
    start_row: int,
    end_row: int,
    warmup: int
) -> bytearray:
    """
    Hot loop:
    - Reads raw bytes via memoryview (zero copy).
    - Runs recursive math with cold-start state.
    - 'warmup' rows before start_row are used only to converge state.
    - Writes TS/Price/Signal starting at start_row up to end_row (exclusive).
    """

    if end_row < start_row:
        raise ValueError("end_row must be >= start_row")

    if start_row == end_row:
        return bytearray()

    # 1. Determine actual starting row for warmup
    actual_start_row = max(0, start_row - warmup)

    # Byte offsets
    byte_start = actual_start_row * ROW_SIZE
    byte_end = end_row * ROW_SIZE

    # Slice view (zero-copy)
    chunk_data = blob_view[byte_start:byte_end]

    # 2. Initialize recursive state
    state_god = 0.0
    state_frag = 0.0
    state_cnt_ema = 0.0
    state_lam_ema = 0.0

    lam_prop = 0.00005
    cum_dx = 0.0
    cum_flow = 0.0
    trade_ctr = 0

    vol_clock = 0.0

    buf_s = [0.0] * 2048
    buf_q = [0.0] * 2048
    head = 0

    prev_ts = 0
    prev_px = 0.0

    # 3. Output buffer
    valid_count = end_row - start_row
    out_buffer = bytearray(valid_count * FEATURE_SIZE)
    out_offset = 0

    # 4. Bind locals
    iter_rows = ROW_STRUCT.iter_unpack
    p_kern = PROPRES_KERNEL
    c_pow_look = COUNT_POW_LOOKUP
    frag_decay = FRAG_DECAY
    pack_into = FEATURE_STRUCT.pack_into
    vol_threshold = VOL_THRESHOLD

    valid_threshold = start_row - actual_start_row
    current_idx = 0

    # 5. Main execution loop
    for (tid, px_r, qty_r, first_id, cnt, flags, ts) in iter_rows(chunk_data):
        # --- A. Decode ---
        px = px_r * PX_SCALE
        qty = qty_r * QY_SCALE

        raw_c = cnt
        if raw_c < 1:
            c_idx = 1
        elif raw_c > 255:
            c_idx = 255
        else:
            c_idx = raw_c

        sign = -1.0 if (flags & 1) else 1.0

        # --- B. Derived metrics ---
        dt = 0
        if prev_ts > 0:
            dt = ts - prev_ts
            if dt < 0:
                dt = 0

        ret = 0.0
        if prev_px > 0.0 and px > 0.0:
            ret = math.log(px / prev_px)

        prev_ts = ts
        prev_px = px

        # --- C. Vol clock adjustment ---
        vol_clock += qty
        if vol_clock > vol_threshold:
            state_god *= 0.5
            state_frag *= 0.5
            vol_clock = 0.0

        # --- D. Godflow (recursive) ---
        c_pow = c_pow_look[c_idx]
        gf_in = sign * qty * c_pow
        gf_decay = math.exp(-0.0008 * dt)
        state_god = (state_god * gf_decay) + gf_in

        # --- E. FragSnap (recursive, volatility gated) ---
        gate = 1.0 / (1.0 + 12_000.0 * abs(ret))
        fs_in = math.pow(c_idx, 1.1) * qty * gate
        state_frag = (state_frag * frag_decay) + fs_in

        # --- F. PropRes (convolution over ring buffer) ---
        head = (head + 1) & 2047
        buf_s[head] = sign
        buf_q[head] = qty

        k_prop = 0.0
        for k in range(2000):
            idx = (head - k) & 2047
            k_prop += buf_s[idx] * buf_q[idx] * p_kern[k]

        cum_dx += abs(px * ret)
        cum_flow += abs(sign * qty)
        trade_ctr += 1

        if trade_ctr >= 4000:
            if cum_flow > 1e-9:
                lam_prop = 0.9 * lam_prop + 0.1 * (cum_dx / cum_flow)
            cum_dx = 0.0
            cum_flow = 0.0
            trade_ctr = 0

        k_prop = -lam_prop * k_prop

        # --- G. CountSurge ---
        surge = max(c_idx - state_cnt_ema, 0.0)
        k_surge = sign * math.pow(qty, 0.77) * math.pow(surge, 1.45)
        state_cnt_ema = (c_idx * 0.002496) + (state_cnt_ema * 0.997504)

        # --- H. LambdaSpike ---
        denom = math.pow(qty, 0.84)
        if denom < 1e-9:
            denom = 1.0
        imp = abs(ret) / denom
        k_lam = sign * qty * (imp - state_lam_ema)
        state_lam_ema = (imp * 0.001665) + (state_lam_ema * 0.998335)

        # --- I. Output write after warmup ---
        if current_idx >= valid_threshold:
            final_sig = (
                0.31 * state_god +
                0.26 * -state_frag +
                0.20 * k_prop +
                0.13 * k_surge +
                0.10 * k_lam
            )
            pack_into(out_buffer, out_offset, ts, px, final_sig)
            out_offset += FEATURE_SIZE

        current_idx += 1

    return out_buffer

# ==============================================================================
# 7. INDEX / DATA ACCESS HELPERS (AGG3, v0 + v1 INDEX)
# ==============================================================================

INDEX_MAGIC = b"QIDX"
INDEX_HDR_STRUCT = struct.Struct("<4sIQ")      # magic, version, count
IDX_STRUCT_V0 = struct.Struct("<HQQ")          # day, offset, length
IDX_STRUCT_V1 = struct.Struct("<HQQQ")         # day, offset, length, checksum


def find_valid_day_blob(
    idx_path: Path,
    data_path: Path,
    target_day: int
) -> tuple[int, int] | tuple[None, None]:
    """
    Scan index.quantdev and return the last valid (offset, length) for target_day.
    Supports:
      - v0: legacy (no header, rows "<HQQ")
      - v1: header "QIDX" + rows "<HQQQ"
    """
    if not data_path.exists():
        return None, None

    data_size = data_path.stat().st_size
    if data_size <= 0:
        return None, None

    try:
        with idx_path.open("rb") as f:
            head = f.read(INDEX_HDR_STRUCT.size)
            if len(head) == INDEX_HDR_STRUCT.size:
                magic, version, count = INDEX_HDR_STRUCT.unpack(head)
                if magic == INDEX_MAGIC and version == 1:
                    layout = 1
                else:
                    layout = 0
            else:
                layout = 0

            if layout == 1:
                row_struct = IDX_STRUCT_V1
                row_size = row_struct.size
                # read exactly 'count' rows; file may have more but writer keeps it consistent
                best_offset: int | None = None
                best_length: int | None = None
                for _ in range(count):
                    raw = f.read(row_size)
                    if len(raw) != row_size:
                        break
                    day_of_month, offset, length, checksum = row_struct.unpack(raw)
                    if day_of_month != target_day:
                        continue
                    end = offset + length
                    if end <= data_size and offset >= 0 and length > 0:
                        best_offset = offset
                        best_length = length
            else:
                # Legacy v0 layout
                f.seek(0)
                row_struct = IDX_STRUCT_V0
                row_size = row_struct.size
                best_offset = None
                best_length = None
                while True:
                    raw = f.read(row_size)
                    if not raw:
                        break
                    if len(raw) != row_size:
                        break
                    day_of_month, offset, length = row_struct.unpack(raw)
                    if day_of_month != target_day:
                        continue
                    end = offset + length
                    if end <= data_size and offset >= 0 and length > 0:
                        best_offset = offset
                        best_length = length
    except OSError:
        return None, None

    if best_offset is None or best_length is None:
        return None, None

    return best_offset, best_length


def decompress_and_validate_blob(
    comp_bytes: bytes,
    expected_day: int
) -> tuple[memoryview, int]:
    """
    Decompresses a zstd blob, validates AGG3 header, and returns:
        (body_view, total_rows)
    Raises RuntimeError if validation fails.
    """
    try:
        raw_blob = zstd.decompress(comp_bytes)
    except Exception as exc:
        raise RuntimeError("Zstd decompression failed") from exc

    if len(raw_blob) < HEADER_SIZE:
        raise RuntimeError("AGG3 blob is too short (no full header)")

    magic, version, h_day, z_level, row_count, ts_min_ms, ts_max_ms = \
        AGG_HDR_STRUCT.unpack_from(raw_blob, 0)

    if magic != b"AGG3":
        raise RuntimeError("Invalid AGG3 magic")
    if version != 1:
        raise RuntimeError(f"Unsupported AGG3 version: {version}")
    if h_day != expected_day:
        raise RuntimeError(
            f"Header day_of_month ({h_day}) does not match requested day ({expected_day})"
        )
    if row_count <= 0:
        raise RuntimeError("AGG3 row_count is non-positive")

    body_len = len(raw_blob) - HEADER_SIZE
    if body_len % ROW_SIZE != 0:
        raise RuntimeError("AGG3 body size is not a multiple of ROW_SIZE")

    expected_body_len = row_count * ROW_SIZE
    if body_len != expected_body_len:
        raise RuntimeError(
            f"AGG3 body length mismatch: header={expected_body_len}, actual={body_len}"
        )

    full_view = memoryview(raw_blob)
    body_view = full_view[HEADER_SIZE:]
    return body_view, row_count

# ==============================================================================
# 8. ORCHESTRATION (PER DAY)
# ==============================================================================

def process_day(args: tuple[str, str, int, int, int]) -> str:
    """
    Day-level orchestration:
    1) Locates the correct day blob via index.quantdev.
    2) Decompresses and validates AGG3 header.
    3) Splits into exactly CPU_THREADS chunks.
    4) Processes each chunk in parallel.
    5) Writes binary features.
    """
    base_dir, sym, y, m, d = args

    day_path = Path(base_dir) / sym / f"{y:04d}" / f"{m:02d}"
    idx_file = day_path / "index.quantdev"
    data_file = day_path / "data.quantdev"

    if not idx_file.exists():
        return f"MISSING_INDEX {y}-{m:02d}-{d:02d}"

    if not data_file.exists():
        return f"MISSING_DATA {y}-{m:02d}-{d:02d}"

    offset, length = find_valid_day_blob(idx_file, data_file, d)
    if offset is None or length is None:
        return f"NO_VALID_DATA {y}-{m:02d}-{d:02d}"

    with data_file.open("rb") as f:
        f.seek(offset)
        comp_data = f.read(length)

    if len(comp_data) != length:
        return f"TRUNCATED_BLOB {y}-{m:02d}-{d:02d}"

    try:
        body_view, total_rows = decompress_and_validate_blob(comp_data, d)
    except RuntimeError as exc:
        return f"BAD_BLOB {y}-{m:02d}-{d:02d} | {exc}"

    if total_rows <= 0:
        return f"EMPTY {y}-{m:02d}-{d:02d}"

    ranges = build_chunks(total_rows, CPU_THREADS)
    warmup = CONFIG["WARMUP_TICKS"]

    tasks: list[tuple[memoryview, int, int, int]] = []
    for start, end in ranges:
        tasks.append((body_view, start, end, warmup))

    merged_output = bytearray()

    # Parallel execution; results returned in submission order
    with ThreadPoolExecutor(max_workers=CPU_THREADS) as executor:
        for res in executor.map(lambda p: process_chunk_kernel(*p), tasks):
            merged_output.extend(res)

    out_dir = Path(base_dir) / "features" / sym / f"{y:04d}" / f"{m:02d}"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"{d:02d}.bin"

    with out_path.open("wb") as f:
        f.write(merged_output)

    return f"DONE {y}-{m:02d}-{d:02d} | {total_rows} ticks | {CPU_THREADS} chunks"

# ==============================================================================
# 9. MAIN
# ==============================================================================

def main() -> None:
    sym = CONFIG["SYMBOL"]
    y = CONFIG["YEAR"]
    m = CONFIG["MONTH"]

    print(f"--- BUILDALPHA HYPER 2025 ---")
    print(f"Symbol={sym} Year={y} Month={m} Threads={CPU_THREADS}")

    for d in range(CONFIG["START_DAY"], CONFIG["END_DAY"] + 1):
        msg = process_day((CONFIG["BASE_DIR"], sym, y, m, d))
        print(msg)


if __name__ == "__main__":
    main()
