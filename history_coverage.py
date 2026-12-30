"""
history_coverage.py — how far back does equity option / IV history go?

READ-ONLY. The Postgres session is opened readonly; parquet stores are only
read; nothing is written anywhere.

  1. Postgres   date ranges of every equity IV table, daily_features IV
                coverage by year, and the splits a longer history would cross.
  2. Parquet    chain_snapshots and chain_eod coverage by year. Footers only.
  3. Refit      for a few tickers, one session per stored year is put through
                clean_chain + build_snapshot IN MEMORY and discarded: can the
                current method fit that year's chains?

Section 2 counts files and months, not sessions. For session-level gaps use
    python audit_chain_snapshots.py --no-enumerate --tickers AAPL

Usage:
    python history_coverage.py
    python history_coverage.py --tickers AAPL,SPY,T     # refit sample
    python history_coverage.py --skip-db | --skip-refit
"""
from __future__ import annotations

import argparse
import logging
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor

import pyarrow.parquet as pq

PLAIN = ["daily_features", "option_iv_daily", "underlying_ohlc",
         "earnings_calendar"]
PARTITIONED = ["equity_surface", "equity_atm", "equity_metrics",
               "equity_metrics_z"]


# --- 1. Postgres ------------------------------------------------------------

def db_report() -> None:
    from db import get_connection
    conn = get_connection()
    try:
        conn.set_session(readonly=True, autocommit=True)
        with conn.cursor() as cur:
            cur.execute("SET statement_timeout = '120s'")
            print("\n=== 1. Postgres ===")
            print(f"{'table':<30}{'first':<12}{'last':<12}{'tickers':>8}")
            for t in PLAIN + ["equity_surface_diagnostics"]:
                col = "earnings_date" if t == "earnings_calendar" else "trade_date"
                cur.execute(f"SELECT min({col}), max({col}), "
                            f"count(DISTINCT ticker) FROM {t}")
                a, b, n = cur.fetchone()
                print(f"{t:<30}{str(a):<12}{str(b):<12}{n:>8}")
            for t in PARTITIONED:
                # Partition by partition from each end. equity_surface and
                # equity_atm have no index leading with trade_date and a live
                # month is ~10 GB, so they are read for one ticker (indexed).
                one = t in ("equity_surface", "equity_atm")
                where = " WHERE ticker = 'AAPL'" if one else ""
                cur.execute(
                    "SELECT c.relname FROM pg_inherits i "
                    "JOIN pg_class c ON c.oid = i.inhrelid "
                    "WHERE i.inhparent = %s::regclass ORDER BY 1", (t,))
                parts = [r[0] for r in cur.fetchall()]
                ends = []
                for seq, fn in ((parts, "min"), (parts[::-1], "max")):
                    val = None
                    for p in seq:
                        cur.execute(f'SELECT {fn}(trade_date) FROM "{p}"{where}')
                        val = cur.fetchone()[0]
                        if val:
                            break
                    ends.append(val)
                print(f"{t:<30}{str(ends[0]):<12}{str(ends[1]):<12}"
                      f"{'AAPL' if one else 'all':>8}  ({len(parts)} partitions)")

            print("\ndaily_features, rows with a value, by year")
            print(f"{'year':<6}{'rows':>9}{'tickers':>9}{'atm_30d':>9}"
                  f"{'atm_7d':>9}{'25d_put_30d':>13}")
            cur.execute(
                "SELECT extract(year FROM trade_date)::int, count(*), "
                "count(DISTINCT ticker), count(atm_iv_30d), count(atm_iv_7d), "
                "count(iv_25d_put_30d) FROM daily_features GROUP BY 1 ORDER BY 1")
            for y, n, tk, a, b, c in cur.fetchall():
                print(f"{y:<6}{n:>9,}{tk:>9}{a:>9,}{b:>9,}{c:>13,}")

            print("\nsplits in underlying_ohlc, by year")
            cur.execute(
                "SELECT extract(year FROM trade_date)::int, count(*), "
                "string_agg(ticker, ', ' ORDER BY ticker) FROM underlying_ohlc "
                "WHERE splits IS NOT NULL AND splits NOT IN (0, 1) "
                "GROUP BY 1 ORDER BY 1")
            for y, n, names in cur.fetchall():
                print(f"{y:<6}{n:>4}  {names}")
    finally:
        conn.close()


# --- 2. Parquet -------------------------------------------------------------

def _footer(p):
    """(rows, first trade_date, last trade_date) from the footer alone."""
    try:
        md = pq.ParquetFile(p).metadata
        i = md.schema.names.index("trade_date")
        lo = hi = None
        for g in range(md.num_row_groups):
            st = md.row_group(g).column(i).statistics
            if st is not None and st.has_min_max:
                lo = st.min if lo is None else min(lo, st.min)
                hi = st.max if hi is None else max(hi, st.max)
        return md.num_rows, lo, hi
    except Exception as exc:                                  # noqa: BLE001
        return exc


def store_report(name: str, root, stem_len: int) -> None:
    print(f"\n{name}: {root}")
    if not root.exists():
        print("  directory does not exist")
        return
    files = [p for d in root.iterdir() if d.is_dir() and d.name[0] not in "._"
             for p in d.glob("*.parquet")]
    odd = [p for p in files
           if not (p.stem.isdigit() and len(p.stem) == stem_len)]
    files = [p for p in files if p not in set(odd)]
    if odd:
        print(f"  {len(odd)} file(s) with an unexpected name, not counted, "
              f"e.g. {odd[0]}")
    with ThreadPoolExecutor(8) as pool:
        foot = list(pool.map(_footer, files))
    bad = [(p, f) for p, f in zip(files, foot) if isinstance(f, Exception)]
    for p, f in bad[:5]:
        print(f"  UNREADABLE {p}: {f}")

    years = defaultdict(lambda: {"tk": set(), "n": 0, "rows": 0, "mb": 0.0,
                                 "lo": None, "hi": None})
    for p, f in zip(files, foot):
        if isinstance(f, Exception):
            continue
        y = years[p.stem[:4]]
        y["tk"].add(p.parent.name)
        y["n"] += 1
        y["rows"] += f[0]
        y["mb"] += p.stat().st_size / 1e6
        if f[1] is not None:
            y["lo"] = f[1] if y["lo"] is None else min(y["lo"], f[1])
            y["hi"] = f[2] if y["hi"] is None else max(y["hi"], f[2])
    universe = set().union(*(y["tk"] for y in years.values())) if years else set()
    unit = "ticker-months" if stem_len == 6 else "ticker-years"
    print(f"  {'year':<6}{'tickers':>8}{unit:>15}{'rows':>16}{'GB':>7}"
          f"  {'first':<12}{'last':<12}")
    for k in sorted(years):
        y = years[k]
        print(f"  {k:<6}{len(y['tk']):>8}{y['n']:>15,}{y['rows']:>16,}"
              f"{y['mb'] / 1e3:>7.1f}  {str(y['lo']):<12}{str(y['hi']):<12}")
        gone = sorted(universe - y["tk"])
        if gone:
            print(f"         no files: {', '.join(gone[:12])}"
                  f"{f' ... {len(gone)} total' if len(gone) > 12 else ''}")


# --- 3. Refit ---------------------------------------------------------------

def refit_report(tickers: list) -> None:
    from lib.chain_snapshot_store import list_months, month_path
    from lib.clean_chain import clean_chain
    from lib.metrics_config import TENORS
    from lib.surface_fit import build_snapshot
    logging.disable(logging.WARNING)

    print("\n=== 3. In-memory refit, one session per stored year ===")
    print(f"tenors = how many of {list(TENORS)} DTE have an ATM IV;  "
          f"nodes = inside-quote-range surface nodes")
    print(f"{'ticker':<8}{'session':<12}{'snap':<6}{'quotes':>8}{'bid>0':>7}"
          f"{'iv>0':>7}{'expiries':>10}{'tenors':>8}{'nodes':>11}"
          f"{'atm_30d':>9}")
    for tk in tickers:
        by_year = defaultdict(list)
        for ym in list_months(tk):
            by_year[ym // 100].append(ym)
        if not by_year:
            print(f"{tk:<8}no chain_snapshots files")
        for y in sorted(by_year):
            # June where it exists, so years compare like with like.
            ym = min(by_year[y], key=lambda m: abs(m % 100 - 6))
            try:
                p = month_path(tk, ym)
                day = _footer(p)[1]
                raw = pq.read_table(
                    p, filters=[("trade_date", "==", day)]).to_pandas()
                for snap, sub in clean_chain(raw).groupby("snapshot"):
                    res = build_snapshot(sub, tk, day, str(snap))
                    atm = {r["dte"]: r["atm_iv"] for r in res["atm"]}
                    ok = sum(1 for d in res["diagnostics"] if not d["skipped"])
                    inside = sum(1 for r in res["surface"]
                                 if not r["extrapolated"])
                    iv30 = atm.get(30)
                    print(f"{tk:<8}{str(day):<12}{snap:<6}{len(sub):>8,}"
                          f"{(sub['bid'] > 0).mean():>7.0%}"
                          f"{(sub['implied_vol'] > 0).mean():>7.0%}"
                          f"{f'{ok}/' + str(len(res['diagnostics'])):>10}"
                          f"{sum(t in atm for t in TENORS):>8}"
                          f"{f'{inside}/' + str(len(res['surface'])):>11}"
                          f"{(f'{iv30:.4f}' if iv30 else 'NULL'):>9}")
            except Exception as exc:                          # noqa: BLE001
                print(f"{tk:<8}{ym:<12}FAILED {type(exc).__name__}: {exc}")


def main() -> None:
    ap = argparse.ArgumentParser(description="Read-only history coverage.")
    ap.add_argument("--tickers", default="AAPL,JPM,T",
                    help="refit sample (default AAPL,JPM,T)")
    ap.add_argument("--skip-db", action="store_true")
    ap.add_argument("--skip-refit", action="store_true")
    args = ap.parse_args()

    from config import CHAIN_EOD_DIR, CHAIN_SNAPSHOTS_DIR
    if not args.skip_db:
        db_report()
    print("\n=== 2. Parquet stores ===")
    store_report("chain_snapshots (0945/1545, bid/ask)", CHAIN_SNAPSHOTS_DIR, 6)
    store_report("chain_eod (EOD IV + delta, no quotes)", CHAIN_EOD_DIR, 4)
    if not args.skip_refit:
        refit_report([t.strip().upper() for t in args.tickers.split(",")
                      if t.strip()])


if __name__ == "__main__":
    main()
