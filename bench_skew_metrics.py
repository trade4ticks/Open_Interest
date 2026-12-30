"""
bench_skew_metrics.py — cost of adding raw / relative skew to equity_metrics.

READ-ONLY. Every connection is opened with default_transaction_read_only = on,
so Postgres itself rejects a write. The new metrics exist only in this
process: no table, column, catalog row or registry entry is touched. The upsert
statements are BUILT, to measure their client cost and size, and never sent.

Runs the production functions (compute_metrics, zscore_rows, _upsert), one
ticker at a time as run_live_pipeline.run_metrics does, over the whole universe
at one stored snapshot. Four workloads:

    current   what each five-minute cycle does today
    stored    + the new metrics, with their history SELECTed as extra columns
    derived   + the new metrics, with their history computed in Python from the
              iv_* history the current query already returns
    bounded   'stored', reading only the 253 newest baseline rows, which is all
              a 252-session window can use, instead of the full history

For 'stored', the missing columns are SQL expressions over iv_* in the same
SELECT. That reproduces the extra values Postgres formats and Python parses.
It does not reproduce reading physically wider rows.

    python bench_skew_metrics.py                       # full 84 + 168
    python bench_skew_metrics.py --no-redundant        # 72 + 144
    python bench_skew_metrics.py --tickers SPY,T --iterations 1    # smoke test
"""
from __future__ import annotations

import argparse
import math
import multiprocessing as mp
import re
import statistics as st
import sys
import time
from contextlib import contextmanager
from datetime import datetime, time as dtime
from pathlib import Path

import psycopg2.extensions

import lib.metrics_store as ms
from db import get_connection
from lib.market_hours import ET
from lib.metrics_compute import compute_metrics
from lib.metrics_config import BASE_NAMES, TENORS, Z_NAMES, Z_WINDOWS

CYCLE_SECS = 300.0
BUCKETS_PER_DAY = 78                     # 09:35 .. 16:00, one per 5 minutes
DAYS_PER_MONTH, DAYS_PER_YEAR = 21, 252
VARIANTS = ("current", "stored", "derived", "bounded")
GIB = 1024 ** 3
MEMORY_TICKERS = 24

PAIRS = [("10p", "25p"), ("25p", "atm"), ("10p", "atm"), ("25c", "atm"),
         ("10c", "atm"), ("25p", "25c"), ("10p", "10c")]
# Raw skew on these pairs is exactly -rr_{t}d_25 / -rr_{t}d_10, z included.
REDUNDANT_RAW = {("25p", "25c"), ("10p", "10c")}

# The production values, before any variant swaps them.
_BASES = list(ms._Z_BASES)
_TABLE = ms.METRICS_TABLE
_LOAD_HISTORY = ms._load_metric_history
_LOAD_SCORED = ms._load_scored_values


# =============================================================================
# The proposed metrics
# =============================================================================
def new_metrics(no_redundant: bool) -> list:
    """[(name, kind, iv column A, iv column B)]"""
    out = []
    for t in TENORS:
        for a, b in PAIRS:
            ia, ib = f"iv_{t}d_{a}", f"iv_{t}d_{b}"
            if not (no_redundant and (a, b) in REDUNDANT_RAW):
                out.append((f"skew_raw_{t}d_{a}_{b}", "raw", ia, ib))
            out.append((f"skew_rel_{t}d_{a}_{b}", "rel", ia, ib))
    return out


def new_value(kind, a, b):
    if a is None or b is None:
        return None
    if kind == "raw":
        return a - b
    return a / b - 1.0 if b > 0 else None


def new_sql(kind, a, b) -> str:
    return (f"{a} - {b}" if kind == "raw"
            else f"CASE WHEN {b} > 0 THEN {a} / {b} - 1 END")


# =============================================================================
# Instrumented, read-only connection
# =============================================================================
class TimedCursor:
    def __init__(self, cur, owner):
        self._cur, self._o = cur, owner

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self._cur.close()
        return False

    def execute(self, *a):
        t0 = time.perf_counter()
        try:
            return self._cur.execute(*a)
        finally:
            self._o.exec_s += time.perf_counter() - t0
            self._o.queries += 1

    def fetchall(self):
        t0 = time.perf_counter()
        rows = self._cur.fetchall()
        self._o.fetch_s += time.perf_counter() - t0
        self._o.values += sum(len(r) for r in rows)
        return rows

    def __getattr__(self, k):
        return getattr(self._cur, k)


class TimedConn:
    """Splits database time out of functions that mix reading and computing."""

    def __init__(self, conn):
        self._conn = conn
        self.exec_s = self.fetch_s = 0.0
        self.queries = self.values = 0

    def cursor(self):
        return TimedCursor(self._conn.cursor(), self)

    @property
    def db_s(self):
        return self.exec_s + self.fetch_s


class _DryCursor(TimedCursor):
    """Lets _upsert build its statement; execute() records it, sends nothing."""

    def execute(self, sql, *a):
        self._o.payload += len(sql)


class DryConn:
    def __init__(self, conn):
        self._conn, self.payload = conn, 0

    def cursor(self):
        return _DryCursor(self._conn.cursor(), self)


def connect():
    conn = get_connection()
    conn.set_session(readonly=True, autocommit=True)
    with conn.cursor() as cur:
        cur.execute("SET application_name = 'bench_skew_metrics'")
        cur.execute("SET statement_timeout = '120s'")
        cur.execute("SHOW transaction_read_only")
        if cur.fetchone()[0] != "on":
            raise RuntimeError("connection is not read-only; refusing to run")
    return conn


# =============================================================================
# Workloads
# =============================================================================
@contextmanager
def workload(variant: str, new: list):
    """Swap metrics_store's module globals, in this process only, so the
    production zscore_rows runs the chosen workload."""
    if variant == "current":
        yield
        return
    names = _BASES + [n for n, *_ in new]
    pos = {c: i for i, c in enumerate(_BASES)}
    plan = [(k, pos[a], pos[b]) for _, k, a, b in new]

    def widen(vals):
        return tuple(vals) + tuple(new_value(k, vals[i], vals[j])
                                   for k, i, j in plan)

    def as_current(fn, *args):
        saved, ms._Z_BASES = ms._Z_BASES, _BASES
        try:
            return fn(*args)
        finally:
            ms._Z_BASES = saved

    def derived_history(conn, ticker, upto):
        return [(d, widen(v))
                for d, v in as_current(_LOAD_HISTORY, conn, ticker, upto)]

    def derived_scored(conn, ticker, snapshot, dates):
        got = as_current(_LOAD_SCORED, conn, ticker, snapshot, dates)
        return {d: widen(v) for d, v in got.items()}

    def bounded_history(conn, ticker, upto):
        # +1: at the baseline bucket the scored date is itself in the result.
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT trade_date, {', '.join(ms._Z_BASES)} "
                f"FROM {ms.METRICS_TABLE} WHERE ticker = %s AND snapshot = %s "
                f"AND trade_date <= %s ORDER BY trade_date DESC LIMIT %s",
                (ticker, ms.BASELINE_SNAPSHOT, upto, max(Z_WINDOWS) + 1))
            return [(r[0], r[1:]) for r in reversed(cur.fetchall())]

    try:
        ms._Z_BASES = names
        if variant == "derived":
            ms._load_metric_history = derived_history
            ms._load_scored_values = derived_scored
        else:
            exprs = ", ".join(f"{new_sql(k, a, b)} AS {n}"
                              for n, k, a, b in new)
            ms.METRICS_TABLE = f"(SELECT *, {exprs} FROM {_TABLE}) m"
            if variant == "bounded":
                ms._load_metric_history = bounded_history
        yield
    finally:
        ms._Z_BASES, ms.METRICS_TABLE = _BASES, _TABLE
        ms._load_metric_history = _LOAD_HISTORY
        ms._load_scored_values = _LOAD_SCORED


FIELDS = ("db_base", "db_z", "calc_base", "calc_z", "build_sql", "total",
          "queries", "values", "payload_base", "payload_z")


def run_iteration(conn, variants, new, tickers, day, snap, kept=None) -> dict:
    """One full universe pass per workload: {variant: {field: value}}.

    Workloads are interleaved ticker by ticker, so a slow moment on the box
    lands on all of them. The base-metric read is identical in every workload,
    so it runs once per ticker and is counted in each.
    """
    out = {v: dict.fromkeys(FIELDS, 0.0) for v in variants}
    clock = time.perf_counter
    for i, tk in enumerate(tickers):
        c1 = TimedConn(conn)
        t0 = clock()
        base_row = compute_metrics(c1, tk, day, snap)
        calc_base = clock() - t0 - c1.db_s
        if base_row is None:
            continue
        k = i % len(variants)            # rotate, so no variant always leads
        for v in variants[k:] + variants[:k]:
            o, extra = out[v], [] if v == "current" else new
            base_names = BASE_NAMES + [n for n, *_ in extra]
            z_names = Z_NAMES + [f"{n}_z_{w}" for w in Z_WINDOWS
                                 for n, *_ in extra]
            c2, row = TimedConn(conn), dict(base_row)
            dry_b, dry_z = DryConn(conn), DryConn(conn)
            with workload(v, new):
                t0 = clock()
                for n, kind, a, b in extra:
                    row[n] = new_value(kind, row.get(a), row.get(b))
                t1 = clock()
                zrows = ms.zscore_rows(c2, tk, snap, [day])
                t2 = clock()
                ms._upsert(dry_b, "equity_metrics", base_names, [row])
                ms._upsert(dry_z, "equity_metrics_z", z_names, zrows)
                t3 = clock()
            for f, x in (("db_base", c1.db_s), ("db_z", c2.db_s),
                         ("calc_base", calc_base + t1 - t0),
                         ("calc_z", t2 - t1 - c2.db_s),
                         ("build_sql", t3 - t2),
                         ("queries", c1.queries + c2.queries),
                         ("values", c1.values + c2.values),
                         ("payload_base", dry_b.payload),
                         ("payload_z", dry_z.payload)):
                o[f] += x
            if kept is not None:
                kept[v][tk] = (row, zrows[0] if zrows else None)
    for o in out.values():
        o["total"] = sum(o[f] for f in ("db_base", "db_z", "calc_base",
                                        "calc_z", "build_sql"))
    return out


# =============================================================================
# Memory: one process per workload, so peaks do not mask each other
# =============================================================================
def _vm(field: str):
    try:
        text = Path("/proc/self/status").read_text()
    except OSError:
        return None
    m = re.search(rf"^{field}:\s+(\d+) kB", text, re.M)
    return int(m.group(1)) / 1024 if m else None


def _memory_child(q, variant, new, tickers, day, snap):
    try:
        conn = connect()
        before = _vm("VmRSS")
        run_iteration(conn, (variant,), new, tickers, day, snap)
        q.put((before, _vm("VmHWM")))
    except Exception as exc:                                  # noqa: BLE001
        q.put(f"{type(exc).__name__}: {exc}")


def measure_memory(new, tickers, day, snap) -> dict:
    """Run side by side: each process reports only its own peak."""
    ctx = mp.get_context("spawn")
    jobs = {}
    for v in VARIANTS:
        q = ctx.Queue()
        p = ctx.Process(target=_memory_child,
                        args=(q, v, new, tickers, day, snap))
        p.start()
        jobs[v] = (p, q)
    out = {}
    for v, (p, q) in jobs.items():
        try:
            out[v] = q.get(timeout=300)
        except Exception as exc:                              # noqa: BLE001
            out[v] = f"no result ({type(exc).__name__})"
        p.join(10)
        if p.is_alive():
            p.terminate()
    return out


# =============================================================================
# Cold versus warm reads
# =============================================================================
def explain_history(conn, new, tickers, day) -> dict:
    """Server-side cost and block counts of the baseline-history SELECT."""
    tot = {"ms": 0.0, "hit": 0, "read": 0, "rows": 0}
    exprs = [new_sql(k, a, b) for _, k, a, b in new]
    sql = (f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "
           f"SELECT trade_date, {', '.join(_BASES + exprs)} FROM {_TABLE} "
           f"WHERE ticker = %s AND snapshot = %s AND trade_date <= %s "
           f"ORDER BY trade_date")
    with conn.cursor() as cur:
        for tk in tickers:
            cur.execute(sql, (tk, ms.BASELINE_SNAPSHOT, day))
            top = cur.fetchone()[0][0]
            plan = top["Plan"]
            tot["ms"] += top["Planning Time"] + top["Execution Time"]
            tot["hit"] += plan["Shared Hit Blocks"]
            tot["read"] += plan["Shared Read Blocks"]
            tot["rows"] += plan["Actual Rows"]
    return tot


# =============================================================================
# Storage
# =============================================================================
def pack(sizes) -> int:
    """Heap pages for these tuple sizes: 8 KB page, 24-byte header, 4-byte line
    pointer, tuples 8-byte aligned and never split across pages. DOUBLE
    PRECISION cannot be TOASTed, so the whole row has to fit in one page."""
    pages, free = 0, 0
    for s in sizes:
        need = (s + 7) // 8 * 8 + 4
        if need > free:
            pages += 1
            free = 8192 - 24
        free -= need
    return pages


def widened(size, natts, has_null, n_new, n_filled) -> int:
    def header(n, nulls):
        return (23 + ((n + 7) // 8 if nulls else 0) + 7) // 8 * 8
    data = (size - header(natts, has_null) + 7) // 8 * 8
    return (header(natts + n_new, has_null or n_filled < n_new)
            + data + 8 * n_filled)


def table_stats(conn, table) -> dict:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT sum(greatest(c.reltuples, 0))::bigint, "
            "       sum(pg_table_size(c.oid))::bigint, "
            "       sum(pg_total_relation_size(c.oid))::bigint "
            "FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid "
            "WHERE i.inhparent = to_regclass(%s)", (table,))
        rows, heap, total = cur.fetchone()
        cur.execute("SELECT count(*) FROM pg_attribute WHERE attrelid = "
                    "to_regclass(%s) AND attnum > 0", (table,))
        return {"rows": rows or 0, "heap": heap or 0, "total": total or 0,
                "natts": cur.fetchone()[0]}


def storage(conn, table, day, n_new, filled) -> dict:
    """Pack one whole session's real rows, as they are and widened."""
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM pg_attribute WHERE attrelid = "
                    "to_regclass(%s) AND attnum > 0", (table,))
        natts = cur.fetchone()[0]
        cur.execute(f"SELECT m.ticker, pg_column_size(m), "
                    f"NOT (m IS NOT NULL) FROM {table} m "
                    f"WHERE m.trade_date = %s ORDER BY m.snapshot, m.ticker",
                    (day,))
        rows = cur.fetchall()
    default = round(st.mean(filled.values())) if filled else n_new
    old = [r[1] for r in rows]
    new = [widened(s, natts, nul, n_new, filled.get(tk, default))
           for tk, s, nul in rows]
    n = len(rows)
    return {"n": n, "natts": natts, "old": st.mean(old), "new": st.mean(new),
            "old_max": max(old), "new_max": max(new),
            "old_disk": pack(old) * 8192 / n, "new_disk": pack(new) * 8192 / n}


# =============================================================================
# Live log
# =============================================================================
def live_log(path: Path, last: int = 78):
    """Median (capture, metrics, total) seconds of recent full live cycles."""
    if not path.exists():
        return None
    with path.open("rb") as f:
        f.seek(max(0, path.stat().st_size - 4_000_000))
        text = f.read().decode("utf-8", "replace")
    got = re.findall(
        r"=== pipeline ===\s+capture\s+(\d+) ticker\(s\)\s+(\d+)s\s+"
        r"metrics\s+\d+ row\(s\)\s+(\d+)s[^\n]*\n\s+total\s+(\d+)s", text)
    if not got:
        return None
    most = max(int(g[0]) for g in got)
    got = [g for g in got if int(g[0]) >= 0.9 * most][-last:]
    return (len(got), *(st.median(int(g[i]) for g in got) for i in (1, 2, 3)),
            max(int(g[3]) for g in got))


# =============================================================================
# Checks
# =============================================================================
def _close(a, b, tol=1e-9):
    if a is None or b is None:
        return a is None and b is None
    return math.isclose(a, b, rel_tol=tol, abs_tol=tol)


def checks(conn, kept, new, day, snap) -> None:
    def compare(x, y, cols):
        bad = n = 0
        for tk in x:
            za, zb = x[tk][1], y.get(tk, (None, None))[1]
            if za is None or zb is None:
                bad += (za is None) != (zb is None)
                continue
            for c in cols:
                n += 1
                bad += not _close(za[c], zb[c], 1e-7)
        return f"{n:,} compared, {bad} differ"

    print("\nCHECKS")
    allz = Z_NAMES + [f"{n}_z_{w}" for w in Z_WINDOWS for n, *_ in new]
    print(f"  existing z, current vs stored    "
          f"{compare(kept['current'], kept['stored'], Z_NAMES)}")
    for v in ("derived", "bounded"):
        print(f"  all z, stored vs {v:<15} "
              f"{compare(kept['stored'], kept[v], allz)}")

    names = {n for n, *_ in new}
    if f"skew_raw_{TENORS[0]}d_25p_25c" in names:
        bad = n = 0
        for _, z in kept["stored"].values():
            for t in TENORS if z else []:
                for a, b, r in (("25p", "25c", 25), ("10p", "10c", 10)):
                    for w in Z_WINDOWS:
                        x = z[f"skew_raw_{t}d_{a}_{b}_z_{w}"]
                        y = z[f"rr_{t}d_{r}_z_{w}"]
                        n += 1
                        bad += not _close(x, None if y is None else -y, 1e-7)
        print(f"  raw 25p/25c, 10p/10c z = -rr z   {n:,} compared, "
              f"{bad} differ")

    # Not a pass/fail: a baseline row rebuilt since then moves the stored z.
    with conn.cursor() as cur:
        cur.execute(f"SELECT ticker, {', '.join(Z_NAMES)} FROM "
                    f"equity_metrics_z WHERE trade_date = %s AND snapshot = %s",
                    (day, snap))
        prod = {r[0]: r[1:] for r in cur.fetchall()}
    n = same = 0
    for tk, (_, z) in kept["current"].items():
        for c, v in zip(Z_NAMES, prod.get(tk, ()) if z else ()):
            n += 1
            same += _close(z[c], v, 1e-7)
    if n:
        print(f"  recomputed z = production z      {same:,} of {n:,} "
              f"({same / n:.1%}); history rebuilt since would explain a gap")


# =============================================================================
# Report
# =============================================================================
def _pct(new, old):
    return f"{(new / old - 1) * 100:+.0f}%" if old else "n/a"


def pick_slice(conn, day, snap):
    with conn.cursor() as cur:
        if day is None:
            cur.execute("SELECT max(trade_date) FROM equity_metrics "
                        "WHERE snapshot = %s AND trade_date < %s",
                        (snap, datetime.now(ET).date()))
            day = cur.fetchone()[0]
        cur.execute("SELECT DISTINCT ticker FROM equity_metrics WHERE "
                    "trade_date = %s AND snapshot = %s ORDER BY 1",
                    (day, snap))
        return day, [r[0] for r in cur.fetchall()]


def main() -> int:
    ap = argparse.ArgumentParser(
        description="Read-only cost benchmark for the proposed skew metrics.")
    ap.add_argument("--iterations", type=int, default=3)
    ap.add_argument("--date", help="YYYYMMDD; default = latest past session")
    ap.add_argument("--snapshot", default="1230")
    ap.add_argument("--tickers", help="comma-separated; default = all")
    ap.add_argument("--no-redundant", action="store_true",
                    help="omit raw 25p/25c and 10p/10c, which equal -rr")
    ap.add_argument("--no-memory", action="store_true")
    ap.add_argument("--live-log", default=str(
        Path(__file__).resolve().parent / "logs" / "live_pipeline.log"))
    ap.add_argument("--force", action="store_true",
                    help="allow running on a weekday 09:00-16:30 ET")
    args = ap.parse_args()
    if args.iterations < 1:
        ap.error("--iterations must be at least 1")

    if new_metrics(True)[0][0] in BASE_NAMES:
        print("The skew metrics are implemented; this pre-implementation "
              "benchmark no longer applies. Run it from commit 5a76038.")
        return 2

    now = datetime.now(ET)
    if (now.weekday() < 5 and dtime(9) <= now.time() <= dtime(16, 30)
            and not args.force):
        print(f"Refusing: {now:%a %H:%M} ET is inside the live window. "
              f"Run after 16:30 ET or at a weekend (--force overrides).")
        return 2

    new = new_metrics(args.no_redundant)
    conn = connect()
    day = (datetime.strptime(args.date, "%Y%m%d").date() if args.date
           else None)
    day, tickers = pick_slice(conn, day, args.snapshot)
    if args.tickers:
        want = {t.strip().upper() for t in args.tickers.split(",")}
        tickers = [t for t in tickers if t in want]
        print("SUBSET RUN: storage and backfill figures below extrapolate from "
              "these tickers.\nUse a full run for those.")
    if not tickers:
        print(f"no equity_metrics rows for {day} {args.snapshot}")
        return 1

    n_z = len(new) * len(Z_WINDOWS)
    print(f"SKEW METRICS BENCHMARK   {now:%Y-%m-%d %H:%M} ET   read-only")
    print(f"slice {day} {args.snapshot}   {len(tickers)} tickers   "
          f"+{len(new)} base, +{n_z} z columns "
          f"(today {len(BASE_NAMES)} base, {len(Z_NAMES)} z)")

    # --- cold / warm: must come first, before anything warms the cache -------
    cold = explain_history(conn, [], tickers, day)
    warm = explain_history(conn, [], tickers, day)
    wide = explain_history(conn, new, tickers, day)
    print("\nBASELINE-HISTORY QUERY, SERVER SIDE   [measured, all tickers]")
    print(f"  {'':<26}{'ms':>9}{'blocks hit':>13}{'blocks read':>13}")
    for lbl, e in (("first touch", cold), ("repeat (warm)", warm),
                   ("warm, + new expressions", wide)):
        print(f"  {lbl:<26}{e['ms']:>9,.0f}{e['hit']:>13,}{e['read']:>13,}")
    per = cold["rows"] / len(tickers)
    print(f"  {per:,.0f} history rows per ticker read; a 252-session window "
          f"uses at most 252.")
    print("  'read' = not in Postgres' buffers; it may still be in the OS "
          "cache.\n  If first touch reads 0 blocks, the cache was already "
          "warm.")

    # --- timed iterations ----------------------------------------------------
    runs = {v: [] for v in VARIANTS}
    kept = {v: {} for v in VARIANTS}
    for i in range(args.iterations):
        got = run_iteration(conn, VARIANTS, new, tickers, day, args.snapshot,
                            kept if i == 0 else None)
        for v in VARIANTS:
            runs[v].append(got[v])
        if not any(z for _, z in kept["current"].values()):
            print(f"\nNothing computed for {day} {args.snapshot}: its surface "
                  f"rows are gone (retention) or it has no {ms.BASELINE_SNAPSHOT} "
                  f"history. Choose a recent --date and --snapshot.")
            return 1
        print(f"  iteration {i + 1}/{args.iterations} done", file=sys.stderr)
    med = {v: {f: st.median(r[f] for r in runs[v]) for f in FIELDS}
           for v in VARIANTS}
    cur = med["current"]

    print(f"\nPER CYCLE, SECONDS   [measured, warm, median of "
          f"{args.iterations}]")
    print(f"  {'':<27}" + "".join(f"{v:>16}" for v in VARIANTS))
    for f, lbl in (("db_base", "database: base inputs"),
                   ("db_z", "database: z history"),
                   ("calc_base", "Python: base metrics"),
                   ("calc_z", "Python: z-scores"),
                   ("build_sql", "Python: build upserts"),
                   ("total", "TOTAL (excl. DB writes)")):
        cells = f"{cur[f]:>16.2f}" + "".join(
            f"{f'{med[v][f]:.2f} {_pct(med[v][f], cur[f]):>6}':>16}"
            for v in VARIANTS[1:])
        print(f"  {lbl:<27}{cells}")
    print(f"  {'queries':<27}" + "".join(f"{med[v]['queries']:>16,.0f}"
                                         for v in VARIANTS))
    print(f"  {'values fetched':<27}" + "".join(f"{med[v]['values']:>16,.0f}"
                                                for v in VARIANTS))
    print(f"  {'total, min - max':<27}" + "".join(
        f"{min(r['total'] for r in runs[v]):>9.2f} -"
        f"{max(r['total'] for r in runs[v]):>5.2f}" for v in VARIANTS))
    print(f"  base inputs, first pass (tables not yet touched): "
          f"{runs['current'][0]['db_base']:.2f}s")

    print(f"\nSHARE OF THE {CYCLE_SECS:.0f}s INTERVAL   [measured, excl. DB "
          f"writes]")
    for v in VARIANTS:
        d = med[v]["total"] - cur["total"]
        print(f"  {v:<9}{med[v]['total'] / CYCLE_SECS:>7.2%}"
              + ("" if v == "current"
                 else f"   incremental {d:+.2f}s = {d / CYCLE_SECS:+.2%}"))

    # --- memory --------------------------------------------------------------
    if not args.no_memory:
        print("\nPEAK MEMORY   [measured, one fresh process per workload, "
              "sample of tickers]")
        # One ticker is held at a time, so a spread of them finds the peak.
        some = tickers[::max(1, len(tickers) // MEMORY_TICKERS)]
        mem = measure_memory(new, some, day, args.snapshot)
        for v, m in mem.items():
            if isinstance(m, str):
                print(f"  {v:<9} failed: {m}")
            elif None in m:
                print(f"  {v:<9} unavailable (needs Linux /proc)")
            else:
                print(f"  {v:<9}{m[1]:>7.0f} MB peak   ({m[1] - m[0]:.0f} MB "
                      f"above start-up)")

    # --- writes --------------------------------------------------------------
    pay = {v: med[v]["payload_base"] + med[v]["payload_z"]
           for v in ("current", "stored")}
    print("\nDATABASE WRITES PER CYCLE")
    print(f"  upsert SQL, base   {med['current']['payload_base'] / 1e6:.2f} -> "
          f"{med['stored']['payload_base'] / 1e6:.2f} MB   [measured; built, "
          f"not sent]")
    print(f"  upsert SQL, z      {med['current']['payload_z'] / 1e6:.2f} -> "
          f"{med['stored']['payload_z'] / 1e6:.2f} MB   [measured; built, "
          f"not sent]")
    log = live_log(Path(args.live_log))
    if log:
        n, cap, met, tot, worst = log
        print(f"  live log, last {n} full cycles, median: capture {cap:.0f}s, "
              f"metrics {met:.0f}s, total {tot:.0f}s (max {worst}s)")
        if args.tickers:
            print("  write-time estimate skipped: needs the full universe")
        else:
            wr = max(0.0, met - cur["total"])
            add = wr * (pay["stored"] / pay["current"] - 1)
            inc = med["stored"]["total"] - cur["total"] + add
            print(f"  write time today ~{wr:.1f}s, expanded +{add:.1f}s   "
                  f"[ESTIMATE: live metrics time minus measured time, scaled "
                  f"by SQL size]")
            print(f"  whole cycle ~{tot + inc:.0f}s of {CYCLE_SECS:.0f}s; "
                  f"slowest seen ~{worst + inc:.0f}s   [ESTIMATE]")
    else:
        print(f"  no cycle summaries in {args.live_log}; write time not "
              f"estimated")

    # --- storage -------------------------------------------------------------
    f_base, f_z = {}, {}
    for tk, (row, z) in kept["stored"].items():
        f_base[tk] = sum(row[n] is not None for n, *_ in new)
        if z:
            f_z[tk] = sum(z[f"{n}_z_{w}"] is not None
                          for n, *_ in new for w in Z_WINDOWS)
    # Whole universe, whatever --tickers says; unlisted tickers use the mean.
    sb = storage(conn, "equity_metrics", day, len(new), f_base)
    sz = storage(conn, "equity_metrics_z", day, n_z, f_z)
    tb = table_stats(conn, "equity_metrics")
    tz = table_stats(conn, "equity_metrics_z")
    print(f"\nSTORAGE   [row sizes measured over {sb['n']:,} rows of {day}; "
          f"widened sizes ESTIMATED]")
    print(f"  {'':<18}{'row bytes':>18}{'largest row':>18}"
          f"{'disk bytes/row':>20}")
    for lbl, s in (("equity_metrics", sb), ("equity_metrics_z", sz)):
        cells = [f"{s['old' + k]:,.0f} -> {s['new' + k]:,.0f}"
                 for k in ("", "_max", "_disk")]
        print(f"  {lbl:<18}{cells[0]:>18}{cells[1]:>18}{cells[2]:>20}")
    print(f"  Postgres row limit 8,160 bytes; columns "
          f"{sb['natts']} -> {sb['natts'] + len(new)} and "
          f"{sz['natts']} -> {sz['natts'] + n_z} of 1,600.")
    for lbl, t in (("equity_metrics", tb), ("equity_metrics_z", tz)):
        if t["rows"]:
            print(f"  {lbl} today: {t['total'] / GIB:.2f} GiB, "
                  f"~{t['rows']:,} rows, {t['heap'] / t['rows']:,.0f} heap "
                  f"bytes/row   [measured]")
    with conn.cursor() as c:
        c.execute("SELECT count(DISTINCT ticker) FROM equity_metrics "
                  "WHERE trade_date = %s", (day,))
        universe = c.fetchone()[0]
    rpd = universe * BUCKETS_PER_DAY
    gb, gz = sb["new_disk"] - sb["old_disk"], sz["new_disk"] - sz["old_disk"]
    print(f"  incremental growth at {rpd:,} rows/session   [ESTIMATE; indexes "
          f"do not grow]")
    for lbl, d in (("month", DAYS_PER_MONTH), ("year", DAYS_PER_YEAR)):
        k = rpd * d / GIB
        print(f"    per {lbl:<6} base +{gb * k:.2f}   z +{gz * k:.2f}   "
              f"total +{(gb + gz) * k:.2f} GiB")

    # --- backfill ------------------------------------------------------------
    n_t = len(tickers)
    z_row = max(0.0, (med["derived"]["calc_z"] - cur["calc_z"]) / n_t)
    ticker_days = cold["rows"] / n_t * universe
    print("\nONE-TIME BACKFILL   [ESTIMATE; separate from the live cycle]")
    print(f"  rows: ~{tb['rows']:,} base, ~{tz['rows']:,} z; of these "
          f"~{ticker_days:,.0f} are {ms.BASELINE_SNAPSHOT} baseline rows")
    print(f"  z calculation, every row on its own: "
          f"{tz['rows'] * z_row / 60:,.0f} min; one window per ticker-day "
          f"shared by all its buckets: ~{ticker_days * z_row / 60:,.0f} min")
    print(f"  permanent growth: "
          f"{(tb['rows'] * gb + tz['rows'] * gz) / GIB:.1f} GiB; an in-place "
          f"UPDATE also needs up to "
          f"{(tb['rows'] * sb['new_disk'] + tz['rows'] * sz['new_disk']) / GIB:.1f}"
          f" GiB for the rewritten rows")

    checks(conn, kept, new, day, args.snapshot)
    conn.close()
    print("\nNothing was written to the database.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
