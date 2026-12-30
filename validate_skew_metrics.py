"""
validate_skew_metrics.py — READ-ONLY checks for each step of the raw / relative
skew rollout. Postgres rejects any write on this connection. Exit 1 on failure.

    python validate_skew_metrics.py save        # before anything else
    python validate_skew_metrics.py schema      # after the column sync
    python validate_skew_metrics.py bounded     # bounded history = old history
    python validate_skew_metrics.py baseline    # after backfill 'baseline'
    python validate_skew_metrics.py base        # after backfill 'base'
    python validate_skew_metrics.py z           # after backfill 'z'
    python validate_skew_metrics.py compare     # existing values unchanged
    python validate_skew_metrics.py live        # after the first live cycles

save / compare hash every pre-existing column, built_at included, per month at
0945, 1230 and 1545 (--all for every snapshot, which is much slower).
"""
from __future__ import annotations

import argparse
import json
import random
import sys
from pathlib import Path

import lib.metrics_store as ms
from backfill_skew_metrics import BASE, NEW_BASE, NEW_Z, PENDING, Z, query
from db import get_connection
from lib.metrics_config import (
    BASE_NAMES, BASELINE_SNAPSHOT, KEY_COLUMNS, Z_NAMES,
)

STATE = Path(__file__).resolve().parent / "logs" / "skew_fingerprint.json"
SNAPS = ["0945", "1230", BASELINE_SNAPSHOT]
OLD = {BASE: [c for c in BASE_NAMES if c not in set(NEW_BASE)],
       Z: [c for c in Z_NAMES if c not in set(NEW_Z)]}
_bad = []


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"  [{'ok' if ok else 'FAIL'}] {name}" + (f"  {detail}" if detail
                                                   else ""))
    if not ok:
        _bad.append(name)


# --- existing values ----------------------------------------------------------
def fingerprint(conn, every: bool, last=None) -> dict:
    last = last or str(query(conn, f"SELECT max(trade_date) FROM {BASE}")[0][0])
    out = {"last": last, "every": every}
    where = "" if every else " AND snapshot = ANY(%s)"
    for table, cols in OLD.items():
        row = ", ".join(KEY_COLUMNS + ["built_at"] + cols)
        out[table] = {str(m): [n, str(h)] for m, n, h in query(
            conn, f"SELECT date_trunc('month', trade_date)::date, count(*), "
                  f"sum(hashtextextended(ROW({row})::text, 0)::numeric) "
                  f"FROM {table} WHERE trade_date <= %s{where} GROUP BY 1 "
                  f"ORDER BY 1", [last] + ([] if every else [SNAPS]))}
    return out


def save(conn, args) -> None:
    if args.file.exists() and not args.overwrite:
        check(f"{args.file} does not exist yet", False,
              "it is your 'before' record; --overwrite replaces it")
        return
    fp = fingerprint(conn, args.all)
    args.file.parent.mkdir(exist_ok=True)
    args.file.write_text(json.dumps(fp, indent=1))
    print(f"  saved {args.file}: through {fp['last']}, "
          + ", ".join(f"{t} {sum(v[0] for v in fp[t].values()):,} rows"
                      for t in OLD))


def compare(conn, args) -> None:
    was = json.loads(args.file.read_text())
    now = fingerprint(conn, was["every"], was["last"])
    for t in OLD:
        diff = sorted(m for m in set(was[t]) | set(now[t])
                      if was[t].get(m) != now[t].get(m))
        check(f"{t}: {len(OLD[t])} existing columns unchanged through "
              f"{was['last']}", not diff, f"changed months: {diff}" if diff
              else f"{len(was[t])} months")


# --- schema -------------------------------------------------------------------
def schema(conn, args) -> None:
    for t, new, want in ((BASE, NEW_BASE, 72), (Z, NEW_Z, 144)):
        have = ms._existing_columns(conn, t)
        n = len(set(new) & have)
        check(f"{t} has the new columns", n == want, f"{n} of {want}")
    try:
        ms.check_catalog_drift(conn)
        check("tables and registry agree", True)
    except ms.SchemaNotInitialised as exc:
        check("tables and registry agree", False, str(exc))
    n = query(conn, "SELECT count(*) FROM equity_metrics_catalog "
                    "WHERE family IN ('skew_raw', 'skew_rel')")[0][0]
    check("catalog describes them", n == 216, f"{n} of 216")


# --- z-scores -----------------------------------------------------------------
def _old_history(conn, ticker, first, last) -> list:
    """The history query as it was before it was bounded."""
    return [(r[0], r[1:]) for r in query(
        conn, f"SELECT trade_date, {', '.join(ms._Z_BASES)} FROM {BASE} "
              f"WHERE ticker = %s AND snapshot = %s AND trade_date <= %s "
              f"ORDER BY trade_date", (ticker, BASELINE_SNAPSHOT, last))]


def _sample(conn, args) -> list:
    """[(ticker, [dates], snapshot)]: random dates plus each ticker's first
    scored ones, where windows are incomplete."""
    rnd = random.Random(args.seed)
    tickers = [r[0] for r in query(
        conn, f"SELECT DISTINCT ticker FROM {BASE} WHERE trade_date = "
              f"(SELECT max(trade_date) FROM {BASE}) ORDER BY 1")]
    out = []
    for tk in rnd.sample(tickers, min(args.n, len(tickers))):
        keys = query(conn, f"SELECT trade_date, snapshot FROM {Z} "
                           f"WHERE ticker = %s ORDER BY 1, 2", (tk,))
        days = sorted({d for d, _ in keys})
        if not days:
            continue
        snap = rnd.choice(sorted({s for d, s in keys if d == days[-1]}))
        out.append((tk, [d for d in days if (d, snap) in set(keys)][-3:], snap))
        out.append((tk, sorted(set(rnd.sample(days, min(6, len(days)))
                                   + days[18:24] + days[60:66])),
                    BASELINE_SNAPSHOT))
    return out


def bounded(conn, args) -> None:
    n = diff = rows = 0
    new_loader = ms._load_metric_history
    for tk, days, snap in _sample(conn, args):
        for group in [days] + [[d] for d in days]:       # batch and live shapes
            a = ms.zscore_rows(conn, tk, snap, group)
            ms._load_metric_history = _old_history
            try:
                b = ms.zscore_rows(conn, tk, snap, group)
            finally:
                ms._load_metric_history = new_loader
            rows += len(a)
            n += len(a) * len(Z_NAMES)
            diff += abs(len(a) - len(b)) + sum(
                x[c] != y[c] for x, y in zip(a, b) for c in Z_NAMES)
    check("bounded history gives exactly the old z-scores", rows > 0
          and diff == 0, f"{n:,} values over {rows} rows, {diff} differ")


def z(conn, args) -> None:
    n = diff = have = old_n = old_same = 0
    for tk, days, snap in _sample(conn, args):
        rows = {r["trade_date"]: r
                for r in ms.zscore_rows(conn, tk, snap, days)}
        for r in query(conn, f"SELECT trade_date, {', '.join(Z_NAMES)} FROM "
                             f"{Z} WHERE ticker = %s AND snapshot = %s "
                             f"AND trade_date = ANY(%s)", (tk, snap, days)):
            stored, want = dict(zip(Z_NAMES, r[1:])), rows.get(r[0], {})
            for c in NEW_Z:
                n += 1
                have += stored[c] is not None
                diff += stored[c] != want.get(c)
            for c in OLD[Z]:
                old_n += 1
                old_same += stored[c] == want.get(c)
    check("stored new z = the live calculation, exactly", have > 0
          and diff == 0, f"{n:,} compared, {diff} differ, {have:,} non-NULL")
    print(f"  [info] existing z recomputed the same way: {old_same:,} of "
          f"{old_n:,} identical. Less than all is normal where history was "
          f"rebuilt later.")


# --- base ---------------------------------------------------------------------
def _pending(conn, extra: str, label: str) -> None:
    rows, bad, filled = query(
        conn, f"SELECT count(*), count(*) FILTER (WHERE {PENDING}), "
              f"count(m.skew_rel_30d_25p_atm) FROM {BASE} m WHERE true{extra}"
    )[0]
    check(f"{label} match their stored IVs", bad == 0 and filled > 0,
          f"{rows:,} rows, {bad:,} wrong or unfilled, {filled:,} with a "
          f"30d 25p/atm value")


def baseline(conn, args) -> None:
    _pending(conn, f" AND m.snapshot = '{BASELINE_SNAPSHOT}'",
             f"{BASELINE_SNAPSHOT} rows")


def base(conn, args) -> None:
    _pending(conn, "", "all rows")
    bad = query(conn, f"SELECT count(*) FROM {BASE} m WHERE "
                      f"abs((skew_rel_30d_25p_25c * iv_30d_25c) + rr_30d_25) "
                      f"> 1e-9 OR abs((skew_rel_30d_10p_10c * iv_30d_10c) "
                      f"+ rr_30d_10) > 1e-9")[0][0]
    check("put/call skew = minus the existing risk reversal (30d)", bad == 0,
          f"{bad} differ")


# --- live ---------------------------------------------------------------------
def live(conn, args) -> None:
    day = query(conn, f"SELECT max(trade_date) FROM {BASE}")[0][0]
    snap = args.snapshot or query(
        conn, f"SELECT max(snapshot) FROM {BASE} WHERE trade_date = %s",
        (day,))[0][0]
    _pending(conn, f" AND m.trade_date = '{day}' AND m.snapshot = '{snap}'",
             f"rows of {day} {snap}")
    r = query(conn, f"SELECT count(*), count(z.iv_30d_atm_z_63), "
                    f"count(z.skew_raw_30d_25p_atm_z_63), "
                    f"count(z.iv_30d_atm_z_252), "
                    f"count(z.skew_raw_30d_25p_atm_z_252) FROM {Z} z "
                    f"WHERE trade_date = %s AND snapshot = %s", (day, snap))[0]
    check("new z filled for about as many tickers as iv_30d_atm",
          r[2] >= 0.9 * r[1] > 0 and r[4] >= 0.9 * r[3],
          f"{r[0]} rows; 63: {r[2]} vs {r[1]}; 252: {r[4]} vs {r[3]}")


COMMANDS = {f.__name__: f for f in (save, schema, bounded, baseline, base, z,
                                    compare, live)}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Read-only skew rollout checks.")
    ap.add_argument("command", choices=list(COMMANDS))
    ap.add_argument("--n", type=int, default=12, help="tickers to sample")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--file", type=Path, default=STATE)
    ap.add_argument("--all", action="store_true",
                    help="save: hash every snapshot")
    ap.add_argument("--snapshot", help="live: default = the latest")
    ap.add_argument("--overwrite", action="store_true")
    args = ap.parse_args(argv)
    _bad.clear()
    conn = get_connection()
    conn.set_session(readonly=True, autocommit=True)
    query(conn, "SET jit = off; SELECT 1")
    try:
        COMMANDS[args.command](conn, args)
    finally:
        conn.close()
    print("FAILED: " + "; ".join(_bad) if _bad else "PASSED")
    return 1 if _bad else 0


if __name__ == "__main__":
    sys.exit(main())
