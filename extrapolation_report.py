"""
extrapolation_report.py — how often the IV nodes behind the skew metrics are
extrapolated. READ-ONLY: Postgres rejects any write on this connection.

Reads only the extrap_{node}_{tenor}d flags in equity_metrics, which survive
the surface purge. Two populations:

    recent     every snapshot of the last N sessions (default 20)
    baseline   the 15:45 rows of the last 252 sessions, i.e. the observations
               the z-score means and standard deviations are built from

Percentages are of nodes that EXIST; a node with no value has a NULL flag and
is counted under 'missing'. The ATM flag is the 50-delta node's, a proxy:
equity_atm carries no flag of its own.

    python extrapolation_report.py
    python extrapolation_report.py --sessions 20 --worst 15
"""
from __future__ import annotations

import argparse
import sys

from db import get_connection
from lib.metrics_config import BASELINE_SNAPSHOT, DELTA_LABELS, TENORS

BASELINE_SESSIONS = 252
PAIRS = [("10p", "25p"), ("25p", "atm"), ("10p", "atm"), ("25c", "atm"),
         ("10c", "atm"), ("25p", "25c"), ("10p", "10c")]
# A ticker that is nearly always or never extrapolated has a consistent
# baseline. One in between mixes the two inside its own z-score window.
MIXED = (0.05, 0.95)


def load(conn, sessions: int, snapshot: str | None) -> tuple:
    """(dates, {ticker: {key: count}}), aggregated in Postgres."""
    where = "snapshot = %s" if snapshot else "TRUE"
    params = [snapshot] if snapshot else []
    # Bounded by date so old partitions are never touched: 2 calendar days per
    # session comfortably covers weekends and holidays.
    span = f"trade_date > current_date - {int(sessions) * 2 + 10}"
    keys, exprs = [], []

    def add(key, cond):
        keys.append(key)
        exprs.append(f"count(*) FILTER (WHERE {cond})")

    for t in TENORS:
        for d in DELTA_LABELS:
            add(("x", t, d), f"extrap_{d}_{t}d")
            add(("n", t, d), f"extrap_{d}_{t}d IS NOT NULL")
        for a, b in PAIRS:
            fa, fb = f"extrap_{a}_{t}d", f"extrap_{b}_{t}d"
            both = f"{fa} IS NOT NULL AND {fb} IS NOT NULL"
            add(("px", t, a, b), f"{both} AND ({fa} OR {fb})")
            add(("pn", t, a, b), both)
    with conn.cursor() as cur:
        cur.execute(f"SELECT DISTINCT trade_date FROM equity_metrics "
                    f"WHERE {where} AND {span} ORDER BY 1 DESC LIMIT %s",
                    params + [sessions])
        dates = sorted(r[0] for r in cur.fetchall())
        if not dates:
            return [], {}
        cur.execute(f"SELECT ticker, count(*), {', '.join(exprs)} "
                    f"FROM equity_metrics WHERE {where} "
                    f"AND trade_date BETWEEN %s AND %s GROUP BY ticker",
                    params + [dates[0], dates[-1]])
        return dates, {r[0]: dict(zip(["rows"] + keys, r[1:]))
                       for r in cur.fetchall()}


def rate(counts, num, den):
    n = sum(c[den] for c in counts)
    return sum(c[num] for c in counts) / n if n else None


def pct(v, w=9):
    return f"{'-' if v is None else f'{v:.1%}':>{w}}"


def report(title, dates, data, worst) -> None:
    if not data:
        print(f"\n{title}: no rows")
        return
    every = list(data.values())
    rows = sum(c["rows"] for c in every)
    print(f"\n{'=' * 72}\n{title}\n{dates[0]} .. {dates[-1]}   {len(dates)} "
          f"session(s)   {len(data)} tickers   {rows:,} rows\n{'=' * 72}")

    print("\n% of existing nodes that are extrapolated")
    print("  tenor " + "".join(f"{d:>9}" for d in DELTA_LABELS))
    for t in TENORS:
        print(f"  {t:>3}d  " + "".join(
            pct(rate(every, ("x", t, d), ("n", t, d))) for d in DELTA_LABELS))
    print("\n% of rows where the node is missing altogether")
    for t in TENORS:
        print(f"  {t:>3}d  " + "".join(
            pct(1 - sum(c[("n", t, d)] for c in every) / rows)
            for d in DELTA_LABELS))

    print("\n% of skew values with at least one extrapolated leg")
    print("  tenor " + "".join(f"{a + '/' + b:>9}" for a, b in PAIRS))
    for t in TENORS:
        print(f"  {t:>3}d  " + "".join(
            pct(rate(every, ("px", t, a, b), ("pn", t, a, b)))
            for a, b in PAIRS))

    print(f"\ntickers that MIX extrapolated and real values "
          f"({MIXED[0]:.0%}-{MIXED[1]:.0%} of their rows)")
    for t in TENORS:
        cells = []
        for d in DELTA_LABELS:
            r = [rate([c], ("x", t, d), ("n", t, d)) for c in every]
            cells.append(sum(v is not None and MIXED[0] <= v <= MIXED[1]
                             for v in r))
        print(f"  {t:>3}d  " + "".join(f"{n:>9}" for n in cells))

    by = sorted(((sum(c[("x", t, d)] for t in TENORS for d in DELTA_LABELS)
                  / max(1, sum(c[("n", t, d)] for t in TENORS
                               for d in DELTA_LABELS)), tk)
                 for tk, c in data.items()), reverse=True)
    print(f"\nmost affected tickers, all 30 nodes: "
          + ", ".join(f"{tk} {v:.0%}" for v, tk in by[:worst]))
    clean = sum(v < 0.01 for v, _ in by)
    print(f"tickers under 1% overall: {clean} of {len(by)}")


def main() -> int:
    ap = argparse.ArgumentParser(description="Extrapolated IV node frequency.")
    ap.add_argument("--sessions", type=int, default=20)
    ap.add_argument("--worst", type=int, default=12)
    args = ap.parse_args()

    conn = get_connection()
    conn.set_session(readonly=True, autocommit=True)
    with conn.cursor() as cur:
        cur.execute("SET statement_timeout = '120s'")
    report("RECENT, ALL SNAPSHOTS", *load(conn, args.sessions, None),
           args.worst)
    report(f"Z-SCORE BASELINE, {BASELINE_SNAPSHOT} ONLY",
           *load(conn, BASELINE_SESSIONS, BASELINE_SNAPSHOT), args.worst)
    conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
