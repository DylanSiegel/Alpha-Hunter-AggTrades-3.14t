import sys, threading
from concurrent.futures import ThreadPoolExecutor  # imported to match boilerplate
import struct
import math
import statistics
import json
from pathlib import Path

# ==============================================================================
# 0. RUNTIME CONTRACT (CONSISTENT WITH ENGINE)
# ==============================================================================

if sys._is_gil_enabled():
    raise RuntimeError(
        "Python must be running in free-threaded (GIL-disabled) mode. "
        "Use Python 3.14t or equivalent."
    )

CPU_THREADS = 24  # kept for consistency, though this script is single-threaded

# ==============================================================================
# 1. CONFIGURATION
# ==============================================================================

CONFIG = {
    "BASE_DIR": "data",
    "SYMBOL": "BTCUSDT",
    "YEAR": 2024,
    "MONTH": 1,
    "HORIZON": 100,  # Forward ticks for return calculation
}

# ==============================================================================
# 2. ANALYZER
# ==============================================================================

def analyze_file(feat_path: Path, report_path: Path) -> dict | None:
    """
    Reads TS/Price/Signal binary file and computes:
    - IC (Information Coefficient)
    - Sharpe (scaled)
    - Hit Rate
    - Lag-1 autocorrelation of signal
    - Average bps per trade
    Writes a JSON report and returns the stats dict, or None if not enough data.
    """
    try:
        with feat_path.open("rb") as f:
            data = f.read()
    except FileNotFoundError:
        return None

    if not data:
        return None

    prices: list[float] = []
    signals: list[float] = []

    # Records are <qdd: (timestamp, price, signal)>
    for _, px, sig in struct.iter_unpack("<qdd", data):
        prices.append(px)
        signals.append(sig)

    n = len(prices)
    h = CONFIG["HORIZON"]

    # Require minimum data: at least horizon + some buffer
    if n < h + 500:
        return None

    valid_sig: list[float] = []
    fwd_ret: list[float] = []
    pnl_curve: list[float] = []

    hits = 0
    count = 0

    # Loop up to n - h (inclusive of start, exclusive of end)
    for i in range(n - h):
        s = signals[i]

        # Filter obvious zeros (cold-start artifacts)
        if s == 0.0:
            continue

        # Forward return in bps over horizon
        ret = (prices[i + h] - prices[i]) / prices[i] * 10_000.0

        valid_sig.append(s)
        fwd_ret.append(ret)

        pnl = s * ret  # naïve position ~ signal
        pnl_curve.append(pnl)

        if pnl > 0.0:
            hits += 1
        count += 1

    if count == 0:
        return None

    # --- IC (Pearson correlation) ---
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

    # --- Sharpe (scaled) ---
    avg_pnl = sum(pnl_curve) / count
    std_pnl = statistics.stdev(pnl_curve) if count > 1 else 1.0

    # Scaling heuristic:
    # Assume ~6 independent trade decisions per minute over a 24h session.
    # Annualization factor ~ sqrt(365 * 24 * 60 * 6).
    sharpe_scale = math.sqrt(365.0 * 24.0 * 60.0 * 6.0)
    sharpe = (avg_pnl / std_pnl) * sharpe_scale

    # --- Lag-1 autocorrelation of signal ---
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

    stats = {
        "ticks": n,
        "ic": ic,
        "sharpe": sharpe,
        "hit_rate": hits / count,
        "autocorr": ac,
        "avg_bps_per_trade": avg_pnl,
    }

    with report_path.open("w") as f:
        json.dump(stats, f, indent=2)

    return stats

# ==============================================================================
# 3. MAIN
# ==============================================================================

def main() -> None:
    print("--- STUDYALPHA HYPER 2025 ---")

    base = Path(CONFIG["BASE_DIR"])
    sym = CONFIG["SYMBOL"]
    y = CONFIG["YEAR"]
    m = CONFIG["MONTH"]

    feat_root = base / "features" / sym / f"{y:04d}" / f"{m:02d}"
    rep_root = base / "reports" / sym / f"{y:04d}" / f"{m:02d}"
    rep_root.mkdir(parents=True, exist_ok=True)

    if not feat_root.exists():
        print("Feature directory not found. Run buildalpha_hyper.py first.")
        return

    files = sorted(feat_root.glob("*.bin"))
    if not files:
        print("No .bin files found.")
        return

    agg = {
        "ic": 0.0,
        "sharpe": 0.0,
        "total_ticks": 0,
        "days": 0,
    }

    print(f"{'DAY':<5} | {'IC':<8} | {'SHARPE':<10} | {'HIT%':<8} | {'AC(1)':<8} | {'TICKS':<10}")
    print("-" * 72)

    for f in files:
        out_json = rep_root / f.with_suffix(".json").name
        stats = analyze_file(f, out_json)

        if stats is None:
            continue

        print(
            f"{f.stem:<5} | "
            f"{stats['ic']:.4f}   | "
            f"{stats['sharpe']:.2f}     | "
            f"{stats['hit_rate']:.2f}   | "
            f"{stats['autocorr']:.3f}   | "
            f"{stats['ticks'] // 1000}k"
        )

        w = stats["ticks"]
        agg["ic"] += stats["ic"] * w
        agg["sharpe"] += stats["sharpe"] * w
        agg["total_ticks"] += w
        agg["days"] += 1

    print("-" * 72)

    if agg["total_ticks"] > 0:
        fin_ic = agg["ic"] / agg["total_ticks"]
        fin_sh = agg["sharpe"] / agg["total_ticks"]
        print(f"GLOBAL SUMMARY ({agg['days']} days)")
        print(f"Weighted IC:     {fin_ic:.5f}")
        print(f"Weighted Sharpe: {fin_sh:.2f}")


if __name__ == "__main__":
    main()
