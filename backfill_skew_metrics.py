"""
backfill_skew_metrics.py — fill the raw / relative skew columns and their
z-scores for rows written before those columns existed.

DRY-RUN BY DEFAULT; nothing is written without --apply.

    python backfill_skew_metrics.py baseline --apply    # 1. before any session
    python backfill_skew_metrics.py base     --apply    # 2. all other rows
    python backfill_skew_metrics.py z        --apply    # 3. z-scores

Reads only equity_metrics, never the surface, so purged months are covered.
Writes only the 72 columns in SKEW_SPREADS and their 144 z columns. Never
inserts a row, never touches another column, built_at included.

THE BASELINE STAGE IS ONE TRANSACTION, all 15:45 history at once. Live z-scores
read that history. Committed month by month, an interrupted run would leave a
252-session window that passes the minimum-observation test on part of its
history and yields a wrong score that looks right. In one transaction the live
pipeline sees either no baseline (z is NULL) or all of it. For the same reason
this stage takes --tickers but refuses --start / --end.

RESTART: run the same command again. There is no progress table. Every stage
compares what is stored with what it should be and writes only the difference,
so finished rows cost a read, a repeat run writes nothing, and rows the live
pipeline wrote before the baseline was ready are corrected.

DISK. An UPDATE writes a whole new row and leaves the old one dead, and dead
space in a past month's partition is never reused, because new rows go to the
current month. So stages 2 and 3 commit in chunks and VACUUM the partition
after each one; the next chunk then fills the space the last one freed. A
session elsewhere holding a transaction open for hours defeats that; the
per-month sizes printed at the end of each month show whether it is working.
Every chunk first checks free space on the Postgres volume and that the live
window (weekdays 09:00-16:30 ET) is closed.
"""
from __future__ import annotations

import argparse
import io
import logging
import os
import shutil
import sys
import time
from bisect import bisect_left
from collections import defaultdict
from datetime import date, datetime, time as dtime, timedelta
from pathlib import Path

from lib.market_hours import ET
from lib.metrics_config import (
    BASELINE_SNAPSHOT, MIN_IV_DENOMINATOR, SKEW_SPREADS, Z_WINDOWS,
)
from lib.metrics_store import window_stats
from lib.surface_retention import list_partitions, maintenance_connection

log = logging.getLogger("backfill_skew_metrics")

BASE, Z = "equity_metrics", "equity_metrics_z"
NEW_BASE = [n for n, *_ in SKEW_SPREADS]
NEW_Z = [f"{n}_z_{w}" for w in Z_WINDOWS for n in NEW_BASE]
LOCK_KEY = 0x534B4557                       # 'SKEW'; one backfill at a time
PG_PATH = os.environ.get("SCALP_PG_HOST_DATA_DIR",
                         "/mnt/trading_volume_4/pgdata")
GIB = 1024 ** 3


class Stop(Exception):
    """A clean, resumable stop: everything already committed stays."""


def value_sql(kind: str, t: int, a: str, b: str, alias: str = "m") -> str:
    """The SQL twin of metrics_compute._skew_spread."""
    x, y = f"{alias}.iv_{t}d_{a}", f"{alias}.iv_{t}d_{b}"
    if kind == "raw":
        return f"({x} - {y})"
    return (f"(CASE WHEN {y} >= {MIN_IV_DENOMINATOR!r}::float8 "
            f"THEN {x} / {y} - 1.0::float8 END)")


VALUES = [value_sql(k, t, a, b) for _, k, t, a, b in SKEW_SPREADS]
PENDING = (f"ROW({', '.join('m.' + n for n in NEW_BASE)}) "
           f"IS DISTINCT FROM ROW({', '.join(VALUES)})")
SET_BASE = ", ".join(f"{n} = {v}" for n, v in zip(NEW_BASE, VALUES))


# =============================================================================
# Guards
# =============================================================================
def in_live_window(now: datetime) -> bool:
    return now.weekday() < 5 and dtime(9) <= now.time() <= dtime(16, 30)


def guard(args) -> None:
    if not args.apply:
        return
    if in_live_window(datetime.now(ET)) and not args.force:
        raise Stop("the live window (weekdays 09:00-16:30 ET) is open")
    if args.min_free_gb > 0:
        path = Path(args.pg_path)
        if not path.is_dir():
            # No fall-back to a parent: that measures the wrong disk.
            raise SystemExit(
                f"--pg-path {path} does not exist. It must be the HOST path of "
                f"the Postgres data directory (SCALP_PG_HOST_DATA_DIR).")
        free = shutil.disk_usage(path).free / GIB
        if free < args.min_free_gb:
            raise Stop(f"{free:.1f} GB free at {path}, below --min-free-gb "
                       f"{args.min_free_gb:g}")


# =============================================================================
# Shared pieces
# =============================================================================
def scope(args, alias: str = "m") -> tuple:
    """Extra WHERE for --tickers."""
    if not args.tickers:
        return "", []
    return f" AND {alias}.ticker = ANY(%s)", [args.tickers]


def query(conn, sql, params=()):
    with conn.cursor() as cur:
        cur.execute(sql, params or None)
        return cur.fetchall()


def months(conn, table: str, args) -> list:
    """[(partition, first day, last day)], newest first, clipped to the range."""
    out = []
    for name, lo, hi, _ in list_partitions(conn, table):
        lo, hi = max(lo, args.start), min(hi - timedelta(days=1), args.end)
        if lo <= hi:
            out.append((name, lo, hi))
    conn.commit()
    return out[::-1]


def pending_by_day(conn, lo, hi, args, extra: str = "") -> list:
    """[(trade_date, rows, rows whose stored values are not yet right)]"""
    sc, p = scope(args)
    got = query(conn, f"SELECT m.trade_date, count(*), count(*) FILTER "
                      f"(WHERE {PENDING}) FROM {BASE} m WHERE m.trade_date "
                      f"BETWEEN %s AND %s{extra}{sc} GROUP BY 1 ORDER BY 1",
                [lo, hi] + p)
    conn.commit()
    return got


def chunks(days: list, limit: int) -> list:
    """[(first, last, rows)] over [(day, rows)]; whole days, ~limit rows each.
    A small month is still split, so its later chunks reuse earlier space."""
    limit = min(limit, max(1000, sum(n for _, n in days) // 8))
    out = []
    for d, n in days:
        if n == 0:
            continue
        if out and out[-1][2] + n <= limit:
            out[-1] = (out[-1][0], d, out[-1][2] + n)
        else:
            out.append((d, d, n))
    return out


def vacuum(partition: str) -> None:
    """Make dead rows reusable. No ANALYZE: autovacuum does that once."""
    conn = maintenance_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(f'VACUUM "{partition}"')
    except Exception as exc:                                  # noqa: BLE001
        log.warning("VACUUM %s failed (%s); its dead rows stay until the next "
                    "vacuum", partition, exc)
    finally:
        conn.close()


def state(conn, partition: str) -> tuple:
    """(partition bytes, WAL position in bytes)"""
    r = query(conn, "SELECT pg_total_relation_size(to_regclass(%s)), "
                    "pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')",
              (partition,))[0]
    conn.commit()
    return int(r[0]), int(r[1])


def close_month(conn, partition, before, n, t0) -> None:
    after = state(conn, partition)
    log.info("%s done: %d row(s), %.2f -> %.2f GB, WAL %.2f GB, %.0fs",
             partition, n, before[0] / GIB, after[0] / GIB,
             (after[1] - before[1]) / GIB, time.monotonic() - t0)


def limit_reached(done: int, args) -> bool:
    return args.max_months is not None and done >= args.max_months


# =============================================================================
# Stage 1: baseline
# =============================================================================
def run_baseline(conn, args) -> int:
    only = f" AND m.snapshot = '{BASELINE_SNAPSHOT}'"
    todo, total = [], 0
    for part, lo, hi in months(conn, BASE, args):
        n = sum(r[2] for r in pending_by_day(conn, lo, hi, args, only))
        if n:
            todo.append((part, lo, hi, n))
            total += n
    log.info("%d %s row(s) to fill in %d month(s)", total, BASELINE_SNAPSHOT,
             len(todo))
    if not args.apply or not todo:
        return total
    sc, p = scope(args)
    with conn.cursor() as cur:
        for part, lo, hi, n in todo:
            guard(args)                     # raising here rolls all of it back
            cur.execute(f"UPDATE {BASE} m SET {SET_BASE} WHERE m.trade_date "
                        f"BETWEEN %s AND %s{only}{sc} AND {PENDING}",
                        [lo, hi] + p)
            log.info("  %s  %d row(s), uncommitted", part, cur.rowcount)
    conn.commit()
    log.info("baseline committed")
    for part, *_ in todo:
        vacuum(part)
    return total


# =============================================================================
# Stage 2: the remaining base rows
# =============================================================================
def run_base(conn, args) -> int:
    total = done = 0
    sc, p = scope(args)
    for part, lo, hi in months(conn, BASE, args):
        days = pending_by_day(conn, lo, hi, args)
        n = sum(r[2] for r in days)
        if not n:
            log.info("%s  nothing to do", part)
            continue
        if limit_reached(done, args):
            raise Stop(f"--max-months {args.max_months} reached")
        done += 1
        total += n
        log.info("%s  %d of %d row(s) to fill", part, n,
                 sum(r[1] for r in days))
        if not args.apply:
            continue
        before, t0, k = state(conn, part), time.monotonic(), 0
        for a, b, _ in chunks([(d, m) for d, _, m in days], args.chunk_rows):
            guard(args)
            with conn.cursor() as cur:
                cur.execute(f"UPDATE {BASE} m SET {SET_BASE} WHERE "
                            f"m.trade_date BETWEEN %s AND %s{sc} "
                            f"AND {PENDING}", [a, b] + p)
                k += cur.rowcount
            conn.commit()
            vacuum(part)
            log.info("  %s .. %s  %d/%d  %.0fs", a, b, k, n,
                     time.monotonic() - t0)
        close_month(conn, part, before, k, t0)
    return total


# =============================================================================
# Stage 3: z-scores
# =============================================================================
class Baselines:
    """Per ticker-day window statistics, computed once and shared by every
    snapshot of that day. Same rows, order and arithmetic as zscore_rows."""

    def __init__(self, conn):
        self.conn, self.hist, self.stats = conn, {}, {}

    def _history(self, ticker):
        if ticker not in self.hist:
            rows = query(self.conn,
                         f"SELECT trade_date, {', '.join(NEW_BASE)} "
                         f"FROM {BASE} WHERE ticker = %s AND snapshot = %s "
                         f"ORDER BY trade_date", (ticker, BASELINE_SNAPSHOT))
            self.hist[ticker] = ([r[0] for r in rows],
                                 list(zip(*rows))[1:] if rows else [])
        return self.hist[ticker]

    def get(self, ticker, day):
        """[stats per NEW_Z column], or None with no prior baseline row."""
        key = (ticker, day)
        if key not in self.stats:
            dates, cols = self._history(ticker)
            end = bisect_left(dates, day)
            self.stats[key] = None if end == 0 else [
                window_stats(c[max(0, end - w): end], w)
                for w in Z_WINDOWS for c in cols]
        return self.stats[key]


def score(values, stats) -> tuple:
    if stats is None:
        return (None,) * len(NEW_Z)
    return tuple((v - s[0]) / s[1] if v is not None and s else None
                 for v, s in zip(values * len(Z_WINDOWS), stats))


def changed_z(conn, base: Baselines, lo, hi, args) -> tuple:
    """(rows read, [(ticker, date, snapshot, z...)] that differ from stored)"""
    sc, p = scope(args, "z")
    sel = ", ".join([f"m.{n}" for n in NEW_BASE] + [f"z.{n}" for n in NEW_Z])
    rows = query(conn, f"SELECT z.ticker, z.trade_date, z.snapshot, {sel} "
                       f"FROM {Z} z JOIN {BASE} m ON m.ticker = z.ticker "
                       f"AND m.trade_date = z.trade_date "
                       f"AND m.snapshot = z.snapshot "
                       f"WHERE z.trade_date BETWEEN %s AND %s "
                       f"AND m.trade_date BETWEEN %s AND %s{sc}",
                 [lo, hi, lo, hi] + p)
    base.stats.clear()
    cut, out = 3 + len(NEW_BASE), []
    for r in rows:
        z = score(r[3:cut], base.get(r[0], r[1]))
        if z != r[cut:]:
            out.append(r[:3] + z)
    return len(rows), out


def write_z(conn, rows, lo, hi) -> None:
    buf = io.StringIO()
    for r in rows:
        buf.write("\t".join([str(v) for v in r[:3]]
                            + ["\\N" if v is None else repr(v)
                               for v in r[3:]]) + "\n")
    buf.seek(0)
    with conn.cursor() as cur:
        cur.execute("CREATE TEMP TABLE IF NOT EXISTS skew_z_load (ticker text, "
                    "trade_date date, snapshot text, "
                    + ", ".join(f"{n} float8" for n in NEW_Z)
                    + ") ON COMMIT DELETE ROWS")
        cur.copy_expert("COPY skew_z_load FROM STDIN", buf)
        cur.execute("ANALYZE skew_z_load (ticker, trade_date, snapshot)")
        cur.execute(f"UPDATE {Z} z SET "
                    + ", ".join(f"{n} = t.{n}" for n in NEW_Z)
                    + " FROM skew_z_load t WHERE z.ticker = t.ticker "
                      "AND z.trade_date = t.trade_date "
                      "AND z.snapshot = t.snapshot "
                      "AND z.trade_date BETWEEN %s AND %s", (lo, hi))
        if cur.rowcount != len(rows):
            raise RuntimeError(f"updated {cur.rowcount} of {len(rows)} rows")
    conn.commit()


def run_z(conn, args) -> int:
    sc, p = scope(args)
    n = query(conn, f"SELECT count(*) FROM {BASE} m WHERE m.snapshot = %s "
                    f"AND m.trade_date <= %s{sc} AND {PENDING}",
              [BASELINE_SNAPSHOT, args.end] + p)[0][0]
    conn.commit()
    if n:
        raise SystemExit(f"{n} {BASELINE_SNAPSHOT} row(s) are not filled yet. "
                         f"Run the baseline stage with --apply first.")
    base, total, done = Baselines(conn), 0, 0
    zc, zp = scope(args, "z")
    for part, lo, hi in months(conn, Z, args):
        short = sum(r[2] for r in pending_by_day(conn, lo, hi, args))
        if short:
            raise SystemExit(f"{part}: {short} {BASE} row(s) are not filled "
                             f"yet. Run the base stage for this month first.")
        days = query(conn, f"SELECT z.trade_date, count(*) FROM {Z} z WHERE "
                           f"z.trade_date BETWEEN %s AND %s{zc} GROUP BY 1 "
                           f"ORDER BY 1", [lo, hi] + zp)
        conn.commit()
        if limit_reached(done, args):
            raise Stop(f"--max-months {args.max_months} reached")
        size, k, seen, t0 = sum(r[1] for r in days), 0, 0, time.monotonic()
        before = state(conn, part)
        for a, b, _ in chunks(days, args.chunk_rows):
            guard(args)
            got, rows = changed_z(conn, base, a, b, args)
            conn.commit()
            seen, k = seen + got, k + len(rows)
            if rows and args.apply:
                write_z(conn, rows, a, b)
                vacuum(part)
            log.info("  %s .. %s  %d/%d checked, %d %s  %.0fs", a, b, seen,
                     size, k, "written" if args.apply else "to write",
                     time.monotonic() - t0)
        if k:
            done, total = done + 1, total + k
        if k and args.apply:
            close_month(conn, part, before, k, t0)
        else:
            log.info("%s  %s", part, f"{k} row(s) to write" if k
                     else "nothing to do")
    return total


STAGES = {"baseline": run_baseline, "base": run_base, "z": run_z}


# =============================================================================
# CLI
# =============================================================================
def _day(s: str) -> date:
    return datetime.strptime(s, "%Y%m%d").date()


def parse(argv=None):
    ap = argparse.ArgumentParser(
        description="Backfill raw / relative skew. Dry-run without --apply.")
    ap.add_argument("stage", choices=list(STAGES))
    ap.add_argument("--apply", action="store_true", help="write")
    ap.add_argument("--tickers", help="comma-separated; default = all")
    ap.add_argument("--start", type=_day, help="YYYYMMDD (not for baseline)")
    ap.add_argument("--end", type=_day, help="YYYYMMDD (not for baseline)")
    ap.add_argument("--max-months", type=int,
                    help="stop after this many months that needed work")
    ap.add_argument("--chunk-rows", type=int, default=10_000,
                    help="rows per transaction (default 10000, about one "
                         "live session)")
    ap.add_argument("--min-free-gb", type=float, default=10.0,
                    help="stop below this free space; 0 disables")
    ap.add_argument("--pg-path", default=PG_PATH,
                    help="host path of the Postgres data directory")
    ap.add_argument("--force", action="store_true",
                    help="allow writing in the live window")
    args = ap.parse_args(argv)
    if args.stage == "baseline" and (args.start or args.end or args.max_months):
        ap.error("baseline is all-or-nothing over dates; see the docstring")
    if args.chunk_rows < 1:
        ap.error("--chunk-rows must be positive")
    args.start = args.start or date.min
    args.end = args.end or date.max - timedelta(days=1)
    args.tickers = ([t.strip().upper() for t in args.tickers.split(",")]
                    if args.tickers else None)
    return args


def run(conn, args) -> int:
    """One stage. Returns the rows written, or that a dry run would write."""
    guard(args)
    with conn.cursor() as cur:
        # A 72-expression statement is JIT-compiled for seconds, to no gain.
        cur.execute("SET jit = off")
        cur.execute("SELECT pg_try_advisory_lock(%s)", (LOCK_KEY,))
        locked = cur.fetchone()[0]
    conn.commit()
    if not locked:
        raise SystemExit("another backfill_skew_metrics.py is running")
    try:
        return STAGES[args.stage](conn, args)
    finally:
        conn.rollback()
        query(conn, "SELECT pg_advisory_unlock(%s)", (LOCK_KEY,))
        conn.commit()


def main() -> int:
    args = parse()
    logging.basicConfig(level=logging.INFO, datefmt="%H:%M:%S",
                        format="%(asctime)s  %(levelname)-7s  %(message)s")
    from db import get_connection
    t0, conn = time.monotonic(), get_connection()
    log.info("%s  %s", args.stage, "APPLY" if args.apply else "DRY RUN")
    try:
        n = run(conn, args)
    except Stop as exc:
        log.warning("stopped: %s. Re-run the same command to continue.", exc)
        return 3
    except KeyboardInterrupt:
        log.warning("interrupted. Committed work is kept; re-run the same "
                    "command to continue.")
        return 130
    finally:
        conn.close()
    log.info("%s finished: %d row(s) %s  %.0fs", args.stage, n,
             "written" if args.apply else "to write", time.monotonic() - t0)
    return 0


if __name__ == "__main__":
    sys.exit(main())
