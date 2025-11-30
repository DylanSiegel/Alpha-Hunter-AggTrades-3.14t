import sys, threading
from concurrent.futures import ThreadPoolExecutor

if sys._is_gil_enabled():
    raise RuntimeError("GIL must be disabled")
CPU_THREADS = 24

import struct
import math
import random
import statistics

# ==============================================================================
# AGG2 FORMATS
# ==============================================================================

AGG_HDR_STRUCT = struct.Struct("<4sBBHQqq16x")  # magic, ver, day, res, row_count, ts_min, ts_max
HEADER_SIZE = AGG_HDR_STRUCT.size  # 48

ROW_STRUCT = struct.Struct("<QQQQHHqB3x")       # trade_id, px, qty, first_id, count, flags, ts, side, pad
ROW_SIZE = ROW_STRUCT.size  # 48

FEATURE_STRUCT = struct.Struct("<qdd")          # ts, price, signal
FEATURE_SIZE = FEATURE_STRUCT.size  # 24

try:
    import compression.zstd as zstd
except ImportError as exc:
    raise RuntimeError(
        "compression.zstd (PEP 784) is required. "
        "Use Python 3.14+ with the standard 'compression' package."
    ) from exc

# ==============================================================================
# PRECOMPUTED KERNELS / CONSTANTS
# ==============================================================================

PROPRES_KERNEL = [1.0 / math.pow(k + 12, 0.41) for k in range(2048)]
COUNT_POW_LOOKUP = [min(math.pow(c, 0.63), 8.8) for c in range(256)]
FRAG_DECAY = math.exp(-0.09)
VOL_THRESHOLD = 1.0

WARMUP_TICKS = 5_000
HORIZON = 100
YEAR = 2024
MONTH = 1
DAYS_IN_MONTH = 31
ROWS_PER_DAY = 10_000

# ==============================================================================
# HELPERS
# ==============================================================================

def build_chunks(total_rows: int, chunks: int) -> list[tuple[int, int]]:
    """
    Split [0, total_rows) into exactly `chunks` contiguous ranges.
    Some ranges may be empty if total_rows < chunks, but list length is always `chunks`.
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


def decompress_and_validate_blob(comp_bytes: bytes, expected_day: int) -> tuple[memoryview, int]:
    """
    Decompress zstd blob, validate AGG2 header, return (body_view, row_count).
    """
    try:
        raw_blob = zstd.decompress(comp_bytes)
    except Exception as exc:
        raise RuntimeError("Zstd decompression failed") from exc

    if len(raw_blob) < HEADER_SIZE:
        raise RuntimeError("AGG2 blob too short (no header)")

    magic, version, h_day, reserved, row_count, ts_min_ms, ts_max_ms = \
        AGG_HDR_STRUCT.unpack_from(raw_blob, 0)

    if magic != b"AGG2":
        raise RuntimeError("Invalid AGG2 magic")
    if version != 1:
        raise RuntimeError(f"Unsupported AGG2 version: {version}")
    if h_day != expected_day:
        raise RuntimeError(f"Header day_of_month {h_day} != expected {expected_day}")
    if row_count <= 0:
        raise RuntimeError("Non-positive row_count in AGG2 header")

    body_len = len(raw_blob) - HEADER_SIZE
    if body_len % ROW_SIZE != 0:
        raise RuntimeError("Body size not multiple of ROW_SIZE")

    expected_body_len = row_count * ROW_SIZE
    if body_len != expected_body_len:
        raise RuntimeError(
            f"Body length mismatch: header={expected_body_len}, actual={body_len}"
        )

    full_view = memoryview(raw_blob)
    body_view = full_view[HEADER_SIZE:]
    return body_view, row_count

# ==============================================================================
# SYNTHETIC DATA GENERATION (AGG2 DAY BLOBS IN RAM)
# ==============================================================================

def generate_synthetic_day_blob(year: int, month: int, day: int, n_rows: int) -> bytes:
    """
    Build a single AGG2 day blob (uncompressed) entirely in memory.
    """
    if n_rows <= 0:
        raise ValueError("n_rows must be positive")

    base_ts = 1700000000000 + (day - 1) * 86_400_000
    ts_min = base_ts
    ts_max = base_ts + n_rows * 1000

    header = AGG_HDR_STRUCT.pack(
        b"AGG2",
        1,          # version
        day,        # day_of_month
        0,          # reserved
        n_rows,     # row_count
        ts_min,
        ts_max
    )

    rows = bytearray(n_rows * ROW_SIZE)
    offset = 0

    px = 20_000.0
    trade_id = 0
    first_trade_base = 0
    ts = base_ts

    for _ in range(n_rows):
        trade_id += 1
        first_trade_base += random.randint(1, 3)

        px += random.uniform(-5.0, 5.0)
        if px <= 0.0:
            px = 20_000.0

        qty = random.uniform(0.001, 0.01)

        px_scaled = int(px * 1e8)
        qty_scaled = int(qty * 1e8)

        first_id = first_trade_base
        count = random.randint(1, 128)
        if count > 65535:
            count = 65535

        is_maker = bool(random.getrandbits(1))
        flags = 1 if is_maker else 0
        side = 0 if is_maker else 1

        ts += random.randint(50, 200)

        ROW_STRUCT.pack_into(
            rows,
            offset,
            trade_id,
            px_scaled,
            qty_scaled,
            first_id,
            count,
            flags,
            ts,
            side
        )
        offset += ROW_SIZE

    return header + rows

# ==============================================================================
# ENGINE KERNEL (SHARED BY SERIAL + PARALLEL)
# ==============================================================================

def process_chunk_kernel(
    blob_view: memoryview,
    start_row: int,
    end_row: int,
    warmup: int
) -> bytearray:
    if end_row < start_row:
        raise ValueError("end_row must be >= start_row")

    actual_start_row = max(0, start_row - warmup)
    byte_start = actual_start_row * ROW_SIZE
    byte_end = end_row * ROW_SIZE
    chunk_data = blob_view[byte_start:byte_end]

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

    valid_count = end_row - start_row
    out_buffer = bytearray(valid_count * FEATURE_SIZE)
    out_offset = 0

    iter_rows = ROW_STRUCT.iter_unpack
    p_kern = PROPRES_KERNEL
    c_pow_look = COUNT_POW_LOOKUP
    frag_decay = FRAG_DECAY
    pack_into = FEATURE_STRUCT.pack_into
    vol_threshold = VOL_THRESHOLD

    valid_threshold = start_row - actual_start_row
    current_idx = 0

    for (tid, px_r, qty_r, first_id, cnt, flags, ts, side) in iter_rows(chunk_data):
        px = px_r * 1e-8
        qty = qty_r * 1e-8

        raw_c = cnt
        if raw_c < 1:
            c_idx = 1
        elif raw_c > 255:
            c_idx = 255
        else:
            c_idx = raw_c

        sign = -1.0 if (flags & 1) else 1.0

        dt = 0
        if prev_ts > 0:
            dt = ts - prev_ts
            if dt < 0:
                dt = 0

        ret = 0.0
        if prev_px > 0.0:
            ret = math.log(px / prev_px)

        prev_ts = ts
        prev_px = px

        vol_clock += qty
        if vol_clock > vol_threshold:
            state_god *= 0.5
            state_frag *= 0.5
            vol_clock = 0.0

        c_pow = c_pow_look[c_idx]
        gf_in = sign * qty * c_pow
        gf_decay = math.exp(-0.0008 * dt)
        state_god = (state_god * gf_decay) + gf_in

        gate = 1.0 / (1.0 + 12_000.0 * abs(ret))
        fs_in = math.pow(c_idx, 1.1) * qty * gate
        state_frag = (state_frag * frag_decay) + fs_in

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

        surge = max(c_idx - state_cnt_ema, 0.0)
        k_surge = sign * math.pow(qty, 0.77) * math.pow(surge, 1.45)
        state_cnt_ema = (c_idx * 0.002496) + (state_cnt_ema * 0.997504)

        denom = math.pow(qty, 0.84)
        if denom < 1e-9:
            denom = 1.0
        imp = abs(ret) / denom
        k_lam = sign * qty * (imp - state_lam_ema)
        state_lam_ema = (imp * 0.001665) + (state_lam_ema * 0.998335)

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
# ANALYZER CORE + REFERENCE MATH
# ==============================================================================

def calc_ic_reference(sig: list[float], ret: list[float]) -> float:
    n = len(sig)
    if n == 0:
        return 0.0
    mu_s = sum(sig) / n
    mu_r = sum(ret) / n

    cov = 0.0
    var_s = 0.0
    var_r = 0.0
    for s, r in zip(sig, ret):
        ds = s - mu_s
        dr = r - mu_r
        cov += ds * dr
        var_s += ds * ds
        var_r += dr * dr

    if var_s <= 1e-12 or var_r <= 1e-12:
        return 0.0
    return cov / math.sqrt(var_s * var_r)


def calc_sharpe_reference(pnl: list[float]) -> float:
    n = len(pnl)
    if n == 0:
        return 0.0
    avg = sum(pnl) / n
    if n == 1:
        std = 1.0
    else:
        std = statistics.stdev(pnl)
    scale = math.sqrt(365.0 * 24.0 * 60.0 * 6.0)
    return (avg / std) * scale


def analyze_features_bytes(data: bytes, horizon: int) -> dict | None:
    """
    Analyzer with internal reference checks for IC / Sharpe.
    """
    if not data:
        return None

    prices: list[float] = []
    signals: list[float] = []

    for _, px, sig in struct.iter_unpack("<qdd", data):
        prices.append(px)
        signals.append(sig)

    n = len(prices)
    if n < horizon + 500:
        return None

    valid_sig: list[float] = []
    fwd_ret: list[float] = []
    pnl_curve: list[float] = []

    hits = 0
    count = 0

    for i in range(n - horizon):
        s = signals[i]
        if s == 0.0:
            continue

        ret = (prices[i + horizon] - prices[i]) / prices[i] * 10_000.0

        valid_sig.append(s)
        fwd_ret.append(ret)

        pnl = s * ret
        pnl_curve.append(pnl)

        if pnl > 0.0:
            hits += 1
        count += 1

    if count == 0:
        return None

    # Primary IC
    mu_s = sum(valid_sig) / count
    mu_r = sum(fwd_ret) / count

    cov = 0.0
    var_s = 0.0
    var_r = 0.0

    for s, r in zip(valid_sig, fwd_ret):
        ds = s - mu_s
        dr = r - mu_r
        cov += ds * dr
        var_s += ds * ds
        var_r += dr * dr

    ic = 0.0
    if var_s > 1e-12 and var_r > 1e-12:
        ic = cov / math.sqrt(var_s * var_r)

    # Reference IC check
    ic_ref = calc_ic_reference(valid_sig, fwd_ret)
    if abs(ic - ic_ref) > 1e-12:
        raise RuntimeError(
            f"IC mismatch: primary={ic}, reference={ic_ref}"
        )

    # Primary Sharpe
    avg_pnl = sum(pnl_curve) / count
    std_pnl = statistics.stdev(pnl_curve) if count > 1 else 1.0
    sharpe_scale = math.sqrt(365.0 * 24.0 * 60.0 * 6.0)
    sharpe = (avg_pnl / std_pnl) * sharpe_scale

    # Reference Sharpe check
    sh_ref = calc_sharpe_reference(pnl_curve)
    if abs(sharpe - sh_ref) > 1e-12:
        raise RuntimeError(
            f"Sharpe mismatch: primary={sharpe}, reference={sh_ref}"
        )

    # Lag-1 autocorr
    ac = 0.0
    if count > 2:
        s0 = valid_sig[:-1]
        s1 = valid_sig[1:]
        m0 = sum(s0) / len(s0)
        m1 = sum(s1) / len(s1)

        cov_a = 0.0
        var_a = 0.0
        var_b = 0.0
        for a, b in zip(s0, s1):
            da = a - m0
            db = b - m1
            cov_a += da * db
            var_a += da * da
            var_b += db * db

        if var_a > 0.0 and var_b > 0.0:
            ac = cov_a / math.sqrt(var_a * var_b)

    return {
        "ticks": n,
        "ic": ic,
        "sharpe": sharpe,
        "hit_rate": hits / count,
        "autocorr": ac,
        "avg_bps_per_trade": avg_pnl,
    }

# ==============================================================================
# ANALYZER UNIT TEST: KNOWN SIGNAL == FORWARD RETURN
# ==============================================================================

def test_analyzer_known_signal(horizon: int) -> None:
    """
    Build a synthetic feature buffer where Signal == exact forward return.
    Then IC should be extremely close to 1.0.
    """
    n = 20_000
    ts = 0

    prices: list[float] = []
    for i in range(n + horizon):
        px = 100.0 + 0.01 * i + math.sin(i * 0.01)
        prices.append(px)

    buf = bytearray(n * FEATURE_SIZE)
    offset = 0

    for i in range(n):
        ts = i
        px = prices[i]
        if i + horizon < len(prices):
            fwd = (prices[i + horizon] - prices[i]) / prices[i] * 10_000.0
        else:
            fwd = 0.0
        FEATURE_STRUCT.pack_into(buf, offset, ts, px, fwd)
        offset += FEATURE_SIZE

    stats = analyze_features_bytes(bytes(buf), horizon)
    if stats is None:
        raise RuntimeError("Analyzer returned None for known-signal test")

    ic = stats["ic"]
    if ic < 0.999:
        raise RuntimeError(f"Known-signal IC too low: {ic}")

    print(f"[CHECK] Known-signal test: IC={ic:.6f} (expected ~1.0)")

# ==============================================================================
# TEST HARNESS
# ==============================================================================

def run_engine_for_day(year: int, month: int, day: int, rows_per_day: int) -> bytes:
    """
    Generate synthetic AGG2 blob for one day, build 24 chunks, then:
      - Run chunk tasks serially (baseline).
      - Run the same tasks in parallel (ThreadPoolExecutor).
      - Assert outputs are identical.
    Return the features (parallel version).
    """
    blob = generate_synthetic_day_blob(year, month, day, rows_per_day)
    comp_data = zstd.compress(blob)
    body_view, total_rows = decompress_and_validate_blob(comp_data, day)

    # Build chunk ranges and task list ONCE
    ranges = build_chunks(total_rows, CPU_THREADS)
    tasks: list[tuple[memoryview, int, int, int]] = []
    for start, end in ranges:
        tasks.append((body_view, start, end, WARMUP_TICKS))

    # Serial baseline (no threads, same warmup + chunking)
    serial_out = bytearray()
    for t in tasks:
        serial_out.extend(process_chunk_kernel(*t))
    baseline = bytes(serial_out)

    # Parallel execution
    merged_output = bytearray()
    with ThreadPoolExecutor(max_workers=CPU_THREADS) as executor:
        for res in executor.map(lambda p: process_chunk_kernel(*p), tasks):
            merged_output.extend(res)
    parallel = bytes(merged_output)

    if baseline != parallel:
        # Diagnose first mismatch
        len_min = min(len(baseline), len(parallel))
        mismatch_index = None
        for i in range(len_min):
            if baseline[i] != parallel[i]:
                mismatch_index = i
                break
        raise RuntimeError(
            f"Engine mismatch on day {day}: serial vs parallel differ at byte {mismatch_index}"
        )

    return parallel


def main() -> None:
    print("--- IN-MEMORY MONTH TEST (ENGINE + ANALYZER + MATH CHECKS) ---")
    print(f"Year={YEAR} Month={MONTH} Days={DAYS_IN_MONTH} Rows/day={ROWS_PER_DAY}")
    print(f"Threads={CPU_THREADS}, Warmup={WARMUP_TICKS}, Horizon={HORIZON}")
    print()

    random.seed(42)

    day_features: list[bytes] = []

    # ENGINE: month build + internal parity checks
    for d in range(1, DAYS_IN_MONTH + 1):
        feats = run_engine_for_day(YEAR, MONTH, d, ROWS_PER_DAY)
        day_features.append(feats)
        ticks = len(feats) // FEATURE_SIZE
        print(f"DAY {d:02d}: engine OK (serial == parallel) | {ticks} feature rows")

    print("\nDAY  |   IC     |  SHARPE   |  HIT%  |  AC(1)  | TICKS")
    print("-" * 60)

    agg_ic = 0.0
    agg_sharpe = 0.0
    agg_ticks = 0
    days_used = 0

    # ANALYZER on engine output
    for i, feats in enumerate(day_features, start=1):
        stats = analyze_features_bytes(feats, HORIZON)
        if stats is None:
            continue

        ticks = stats["ticks"]
        ic = stats["ic"]
        sh = stats["sharpe"]
        hit = stats["hit_rate"]
        ac = stats["autocorr"]

        print(
            f"{i:02d}   | "
            f"{ic: .4f} | "
            f"{sh: .2f}   | "
            f"{hit: .2f} | "
            f"{ac: .3f} | "
            f"{ticks // 1000}k"
        )

        agg_ic += ic * ticks
        agg_sharpe += sh * ticks
        agg_ticks += ticks
        days_used += 1

    print("-" * 60)
    if agg_ticks > 0:
        fin_ic = agg_ic / agg_ticks
        fin_sh = agg_sharpe / agg_ticks
        print(f"GLOBAL SUMMARY ({days_used} days)")
        print(f"Weighted IC:     {fin_ic:.5f}")
        print(f"Weighted Sharpe: {fin_sh:.2f}")
    print()

    # ANALYZER unit test with known signal
    test_analyzer_known_signal(HORIZON)


if __name__ == "__main__":
    main()
