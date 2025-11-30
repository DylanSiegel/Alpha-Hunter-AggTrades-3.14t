#!/usr/bin/env python3.14t
import sys, threading
from concurrent.futures import ThreadPoolExecutor
import struct
import math
import statistics
import json
from pathlib import Path

# =============================================================================
# 0. RUNTIME CONTRACT (FREE-THREADED, GIL OFF)
# =============================================================================

if sys._is_gil_enabled():
    raise RuntimeError(
        "Python must be running in free-threaded (GIL-disabled) mode. "
        "Use Python 3.14t with -X gil=0."
    )

CPU_THREADS = 24  # Ryzen 9 7900X logical threads

FEATURE_STRUCT = struct.Struct("<qdd")  # (ts_ms, price, signal)
FEATURE_SIZE = FEATURE_STRUCT.size

# =============================================================================
# 1. CONFIGURATION
# =============================================================================

CONFIG = {
    "BASE_DIR": "data",
    "SYMBOL": "BTCUSDT",
    "YEAR": 2024,
    "MONTH": 1,

    # Forward horizons in ticks for IC term structure
    "HORIZONS": [20, 50, 100, 200],

    # Minimum ticks per day to consider it usable
    "MIN_TICKS": 50_000,

    # Threshold for "near zero" signal
    "NEAR_ZERO_EPS": 1e-9,
}

# =============================================================================
# 2. BASIC STATS HELPERS (PURE STDLIB, NO NUMPY)
# =============================================================================

def _percentile(sorted_vals, p):
    n = len(sorted_vals)
    if n == 0:
        return 0.0
    if p <= 0.0:
        return sorted_vals[0]
    if p >= 100.0:
        return sorted_vals[-1]
    k = (p / 100.0) * (n - 1)
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return sorted_vals[int(k)]
    d0 = sorted_vals[f] * (c - k)
    d1 = sorted_vals[c] * (k - f)
    return d0 + d1

def _basic_stats(vals):
    n = len(vals)
    if n == 0:
        return {
            "n": 0.0,
            "mean": 0.0,
            "std": 0.0,
            "median": 0.0,
            "p1": 0.0,
            "p5": 0.0,
            "p95": 0.0,
            "p99": 0.0,
            "iqr": 0.0,
            "skew": 0.0,
            "kurt": 0.0,
        }

    mu = sum(vals) / n
    if n > 1:
        var = sum((x - mu) * (x - mu) for x in vals) / (n - 1)
        std = math.sqrt(var) if var > 0.0 else 0.0
    else:
        std = 0.0

    sorted_vals = sorted(vals)
    median = _percentile(sorted_vals, 50.0)
    p1 = _percentile(sorted_vals, 1.0)
    p5 = _percentile(sorted_vals, 5.0)
    p95 = _percentile(sorted_vals, 95.0)
    p99 = _percentile(sorted_vals, 99.0)
    q25 = _percentile(sorted_vals, 25.0)
    q75 = _percentile(sorted_vals, 75.0)
    iqr = q75 - q25

    if n > 2 and std > 0.0:
        m3 = sum((x - mu) ** 3 for x in vals) / n
        m4 = sum((x - mu) ** 4 for x in vals) / n
        skew = m3 / (std ** 3)
        kurt = m4 / (std ** 4) - 3.0
    else:
        skew = 0.0
        kurt = 0.0

    return {
        "n": float(n),
        "mean": mu,
        "std": std,
        "median": median,
        "p1": p1,
        "p5": p5,
        "p95": p95,
        "p99": p99,
        "iqr": iqr,
        "skew": skew,
        "kurt": kurt,
    }

def _corr(x, y):
    n = len(x)
    if n == 0 or n != len(y):
        return 0.0
    mx = sum(x) / n
    my = sum(y) / n
    sxx = 0.0
    syy = 0.0
    sxy = 0.0
    for a, b in zip(x, y):
        dx = a - mx
        dy = b - my
        sxx += dx * dx
        syy += dy * dy
        sxy += dx * dy
    if sxx <= 0.0 or syy <= 0.0:
        return 0.0
    return sxy / math.sqrt(sxx * syy)

def _rankdata(vals):
    n = len(vals)
    if n == 0:
        return []
    order = sorted(range(n), key=lambda i: vals[i])
    ranks = [0.0] * n
    i = 0
    r = 1.0
    while i < n:
        j = i + 1
        while j < n and vals[order[j]] == vals[order[i]]:
            j += 1
        span = j - i
        avg_rank = (2.0 * r + (span - 1.0)) / 2.0
        for k in range(i, j):
            ranks[order[k]] = avg_rank
        r += span
        i = j
    return ranks

def _acf_lag1(vals):
    n = len(vals)
    if n < 2:
        return 0.0
    return _corr(vals[:-1], vals[1:])

# =============================================================================
# 3. FEATURE FILE READING
# =============================================================================

def _read_feature_file(path: Path):
    """
    Reads a TS/Price/Signal .bin file written by the engine:
        struct: "<qdd" = (ts_ms: int64, price: float64, signal: float64)
    Returns three aligned Python lists: [ts_ms], [price], [signal].
    """
    with path.open("rb") as f:
        data = f.read()
    if not data:
        return [], [], []
    ts_list = []
    px_list = []
    sig_list = []
    for ts, px, sig in FEATURE_STRUCT.iter_unpack(data):
        ts_list.append(ts)
        px_list.append(px)
        sig_list.append(sig)
    return ts_list, px_list, sig_list

# =============================================================================
# 4. PER-FILE SCORECARD (DAY-LEVEL)
# =============================================================================

def _compute_per_file_scorecard(ts, px, sig, horizons, near_zero_eps):
    n = len(px)
    result = {}

    result["meta"] = {
        "ticks": n,
        "ts_first": int(ts[0]) if n > 0 else 0,
        "ts_last": int(ts[-1]) if n > 0 else 0,
    }

    if n < CONFIG["MIN_TICKS"]:
        result["data_quality_microstructure"] = {
            "usable": False,
            "reason": "too_few_ticks",
        }
        # Keep meta but skip further expensive metrics
        return result

    # -------------------------------------------------------------------------
    # Data quality / microstructure-lite
    # -------------------------------------------------------------------------
    nonmono = 0
    last_ts = ts[0]
    for t in ts[1:]:
        if t <= last_ts:
            nonmono += 1
        last_ts = t

    zero_sig = 0
    for v in sig:
        if abs(v) <= near_zero_eps:
            zero_sig += 1

    data_q = {
        "usable": True,
        "pct_nonmonotonic_timestamps": float(nonmono) / float(n),
        "pct_zero_nearzero_signal": float(zero_sig) / float(n),
    }
    result["data_quality_microstructure"] = data_q

    # -------------------------------------------------------------------------
    # Signal distribution & simple stationarity
    # -------------------------------------------------------------------------
    sig_stats = _basic_stats(sig)

    sign_flips = 0
    prev_sign = 0
    for v in sig:
        sgn = 1 if v > near_zero_eps else (-1 if v < -near_zero_eps else 0)
        if prev_sign != 0 and sgn != 0 and sgn != prev_sign:
            sign_flips += 1
        if sgn != 0:
            prev_sign = sgn
    sign_flip_rate = float(sign_flips) / float(max(n - 1, 1))

    ac1 = _acf_lag1(sig)

    result["signal_distribution_stationarity"] = {
        "signal_mean": sig_stats["mean"],
        "signal_std": sig_stats["std"],
        "signal_median": sig_stats["median"],
        "signal_pct_1": sig_stats["p1"],
        "signal_pct_5": sig_stats["p5"],
        "signal_pct_95": sig_stats["p95"],
        "signal_pct_99": sig_stats["p99"],
        "signal_iqr": sig_stats["iqr"],
        "signal_skew": sig_stats["skew"],
        "signal_kurtosis": sig_stats["kurt"],
        "acf_lag1_signal": ac1,
        "pct_zero_nearzero_signal": data_q["pct_zero_nearzero_signal"],
        "signal_sign_flip_rate": sign_flip_rate,
    }

    # -------------------------------------------------------------------------
    # Forward returns in bps for each horizon
    # -------------------------------------------------------------------------
    max_h = max(horizons)
    if n <= max_h + 1:
        result["signal_predictive_power"] = {}
        result["strategy_returns"] = {}
        result["signal_term_structure"] = {}
        return result

    fwd_returns_by_h = {}
    valid_idx_by_h = {}

    for h in horizons:
        rets = []
        idxs = []
        limit = n - h
        for i in range(limit):
            p0 = px[i]
            p1 = px[i + h]
            if p0 > 0.0 and p1 > 0.0:
                r_bps = (p1 - p0) / p0 * 10_000.0
                rets.append(r_bps)
                idxs.append(i)
        fwd_returns_by_h[h] = rets
        valid_idx_by_h[h] = idxs

    # -------------------------------------------------------------------------
    # Signal predictive power: ICs, decile spread, hit rate
    # -------------------------------------------------------------------------
    signal_pred = {}
    ic_term_structure = {}

    for h in horizons:
        idxs = valid_idx_by_h[h]
        rets = fwd_returns_by_h[h]
        if not idxs or not rets:
            ic_term_structure[str(h)] = 0.0
            continue

        sig_used = [sig[i] for i in idxs]
        ic_lin = _corr(sig_used, rets)
        ranks_s = _rankdata(sig_used)
        ranks_r = _rankdata(rets)
        ic_spear = _corr(ranks_s, ranks_r)

        if h == horizons[0]:
            # Main horizon: record headline ICs + decile metrics
            signal_pred["ic_pearson"] = ic_lin
            signal_pred["ic_spearman"] = ic_spear

            pairs = list(zip(sig_used, rets))
            pairs.sort(key=lambda x: x[0])
            m = len(pairs)
            if m >= 100:
                decile_size = m // 10
                bottom = pairs[:decile_size]
                top = pairs[-decile_size:]

                avg_bottom = sum(r for _, r in bottom) / decile_size
                avg_top = sum(r for _, r in top) / decile_size
                decile_spread = avg_top - avg_bottom

                hits_top = 0
                for _, r in top:
                    if r > 0.0:
                        hits_top += 1
                hit_rate_top = float(hits_top) / float(decile_size)
            else:
                decile_spread = 0.0
                hit_rate_top = 0.0

            signal_pred["decile_spread_top_bottom_bps"] = decile_spread
            signal_pred["hit_rate_top_quantile"] = hit_rate_top

        ic_term_structure[str(h)] = ic_lin

    # IC distribution / stability via rolling segments on main horizon
    main_h = horizons[0]
    main_idxs = valid_idx_by_h[main_h]
    main_rets = fwd_returns_by_h[main_h]
    ic_samples = []
    if main_idxs:
        window = 5_000
        start = 0
        m = len(main_idxs)
        while start + window <= m:
            sub_sig = [sig[main_idxs[i]] for i in range(start, start + window)]
            sub_ret = main_rets[start:start + window]
            ic_samples.append(_corr(sub_sig, sub_ret))
            start += window

    if ic_samples:
        ic_mu = sum(ic_samples) / len(ic_samples)
        ic_std = statistics.pstdev(ic_samples) if len(ic_samples) > 1 else 0.0
        ic_ir = ic_mu / ic_std if ic_std > 1e-12 else 0.0
        signal_pred["ic_information_ratio"] = ic_ir
        signal_pred["ic_volatility"] = ic_std
    else:
        signal_pred["ic_information_ratio"] = 0.0
        signal_pred["ic_volatility"] = 0.0

    signal_pred["ic_term_structure"] = ic_term_structure
    result["signal_predictive_power"] = signal_pred

    # -------------------------------------------------------------------------
    # Strategy-level returns (position ∝ signal at main horizon)
    # -------------------------------------------------------------------------
    strat = {}
    if main_idxs:
        pnl = []
        for i, r in zip(main_idxs, main_rets):
            s_val = sig[i]
            if s_val == 0.0:
                continue
            pnl.append(s_val * r)

        m = len(pnl)
        if m >= 2:
            mu = sum(pnl) / m
            std = statistics.stdev(pnl)
            sharpe_scale = math.sqrt(365.0 * 24.0 * 60.0 * 6.0)
            sharpe = (mu / std) * sharpe_scale if std > 1e-12 else 0.0

            # cumulative PnL curve for drawdowns
            cum = 0.0
            curve = []
            for x in pnl:
                cum += x
                curve.append(cum)
            peak = curve[0]
            max_dd = 0.0
            max_dd_duration = 0
            dd_duration = 0
            for v in curve:
                if v > peak:
                    peak = v
                    dd_duration = 0
                drawdown = peak - v
                if drawdown > max_dd:
                    max_dd = drawdown
                    max_dd_duration = dd_duration
                if drawdown > 0.0:
                    dd_duration += 1
                else:
                    dd_duration = 0

            wins = 0
            for x in pnl:
                if x > 0.0:
                    wins += 1
            hit_rate = float(wins) / float(m)

            st = _basic_stats(pnl)

            strat["gross_mean_return_bps_per_bar"] = mu
            strat["return_vol_bps_per_bar"] = std
            strat["sharpe_annualized"] = sharpe
            strat["max_drawdown_bps"] = max_dd
            strat["max_drawdown_duration_bars"] = float(max_dd_duration)
            strat["hit_rate"] = hit_rate
            strat["pnl_skewness"] = st["skew"]
            strat["pnl_kurtosis"] = st["kurt"]
        else:
            strat["sharpe_annualized"] = 0.0

    result["strategy_returns"] = strat

    # -------------------------------------------------------------------------
    # Term structure: ICs + crude half-life in bars
    # -------------------------------------------------------------------------
    term = {
        "ic_term_structure": ic_term_structure,
    }

    ic0 = ic_term_structure.get(str(main_h), 0.0)
    if ic0 != 0.0:
        target = 0.5 * abs(ic0)
        prev_h = main_h
        prev_ic = abs(ic0)
        half_life = 0.0
        for h in horizons[1:]:
            val = abs(ic_term_structure.get(str(h), 0.0))
            if val <= target:
                if prev_ic != val:
                    ratio = (prev_ic - target) / (prev_ic - val)
                    half_life = prev_h + ratio * (h - prev_h)
                else:
                    half_life = float(h)
                break
            prev_h = h
            prev_ic = val
        term["ic_half_life_bars"] = half_life
    else:
        term["ic_half_life_bars"] = 0.0

    result["signal_term_structure"] = term

    return result

# =============================================================================
# 5. WORKER + CHUNKING (EXACTLY 24 CHUNKS)
# =============================================================================

def _split_into_chunks(seq, n):
    length = len(seq)
    if n <= 0:
        return [seq]
    base = length // n
    rem = length % n
    chunks = []
    idx = 0
    for i in range(n):
        size = base + (1 if i < rem else 0)
        if size > 0:
            chunk = seq[idx:idx + size]
        else:
            chunk = []
        chunks.append(chunk)
        idx += size
    return chunks

def _worker_chunk(files):
    out = []
    horizons = [int(h) for h in CONFIG["HORIZONS"]]
    eps = float(CONFIG["NEAR_ZERO_EPS"])
    for path in files:
        ts, px, sig = _read_feature_file(path)
        score = _compute_per_file_scorecard(ts, px, sig, horizons, eps)
        out.append((path, score))
    return out

# =============================================================================
# 6. MAIN ORCHESTRATION: TERMINAL SUMMARY + SINGLE JSON FILE
# =============================================================================

def main():
    print("--- STUDYALPHA HYPER (single JSON) ---")

    base = Path(CONFIG["BASE_DIR"])
    sym = CONFIG["SYMBOL"]
    year = int(CONFIG["YEAR"])
    month = int(CONFIG["MONTH"])

    feat_root = base / "features" / sym / f"{year:04d}" / f"{month:02d}"
    rep_root = base / "reports" / sym / f"{year:04d}" / f"{month:02d}"
    rep_root.mkdir(parents=True, exist_ok=True)

    if not feat_root.exists():
        print(f"Feature directory not found: {feat_root}")
        return

    files = sorted(feat_root.glob("*.bin"))
    if not files:
        print("No .bin feature files found.")
        return

    chunks = _split_into_chunks(files, CPU_THREADS)

    all_results = []

    with ThreadPoolExecutor(max_workers=CPU_THREADS) as executor:
        futures = [executor.submit(_worker_chunk, ch) for ch in chunks]
        for fut in futures:
            all_results.extend(fut.result())

    # Sort by filename (e.g. "01.bin", "02.bin", ...)
    all_results.sort(key=lambda x: x[0].name)

    main_h = CONFIG["HORIZONS"][0]

    print(f"{'DAY':<5} | {'TICKS':>10} | {'IC(main)':>8} | {'Sharpe':>8} | {'Hit%':>6} | {'ACF1(sig)':>9}")
    print("-" * 72)

    total_ticks = 0
    w_ic_sum = 0.0
    w_sharpe_sum = 0.0
    days_count = 0

    # Single JSON summary structure
    master = {
        "symbol": sym,
        "year": year,
        "month": month,
        "horizons": list(CONFIG["HORIZONS"]),
        "days": {},          # "YYYY-MM-DD" -> per-day scorecard
        "global_summary": {},# filled after loop
    }

    for path, score in all_results:
        day_str = path.stem  # "01", "02", ...
        meta = score.get("meta", {})
        ticks = int(meta.get("ticks", 0))

        sig_pred = score.get("signal_predictive_power", {})
        ic_term = sig_pred.get("ic_term_structure", {})
        ic_main = float(ic_term.get(str(main_h), 0.0))

        strat = score.get("strategy_returns", {})
        sharpe = float(strat.get("sharpe_annualized", 0.0))
        hit_rate = float(strat.get("hit_rate", 0.0))

        sig_stat = score.get("signal_distribution_stationarity", {})
        ac1 = float(sig_stat.get("acf_lag1_signal", 0.0))

        if ticks > 0:
            total_ticks += ticks
            w_ic_sum += ic_main * ticks
            w_sharpe_sum += sharpe * ticks
            days_count += 1

        print(
            f"{day_str:<5} | "
            f"{ticks:10d} | "
            f"{ic_main:8.4f} | "
            f"{sharpe:8.2f} | "
            f"{hit_rate:6.2f} | "
            f"{ac1:9.3f}"
        )

        # Use ISO-like key: YYYY-MM-DD
        iso_key = f"{year:04d}-{month:02d}-{day_str}"
        master["days"][iso_key] = score

    print("-" * 72)
    if total_ticks > 0 and days_count > 0:
        w_ic = w_ic_sum / float(total_ticks)
        w_sharpe = w_sharpe_sum / float(total_ticks)

        master["global_summary"] = {
            "days": days_count,
            "total_ticks": total_ticks,
            "weighted_ic_main": w_ic,
            "weighted_sharpe": w_sharpe,
            "main_horizon": main_h,
        }

        print(f"GLOBAL SUMMARY ({days_count} days, {total_ticks} ticks)")
        print(f"Weighted IC (main horizon={main_h}): {w_ic:.5f}")
        print(f"Weighted Sharpe:                    {w_sharpe:.2f}")
    else:
        master["global_summary"] = {
            "days": days_count,
            "total_ticks": total_ticks,
            "weighted_ic_main": 0.0,
            "weighted_sharpe": 0.0,
            "main_horizon": main_h,
        }
        print("No usable days for global summary.")

    # Single compact JSON file with everything
    out_path = rep_root / "alpha_summary.json"
    with out_path.open("w") as f:
        json.dump(master, f, indent=2)

    print(f"\nJSON written: {out_path}")


if __name__ == "__main__":
    main()
