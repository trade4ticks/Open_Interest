"""
test_skew_metrics.py — raw / relative skew, the bounded z history, and the
backfill.

Sections 1-2 need no database. The rest BUILD AND DROP TABLES, so they run only
when SKEW_TEST_DSN names a disposable database whose name contains 'test':

    SKEW_TEST_DSN="host=... dbname=skewtest user=..." python test_skew_metrics.py

They never use the project's own connection settings.
"""
from __future__ import annotations

import os
import random
import sys
from datetime import date, datetime, timedelta
from pathlib import Path
from unittest import mock

import lib.metrics_compute as C
import lib.metrics_config as M
import lib.metrics_store as ms

PASS, FAIL = [], []


def check(name, got, want=True):
    ok = got == want
    (PASS if ok else FAIL).append(name)
    print(f"  [{'ok  ' if ok else 'FAIL'}] {name}"
          + ("" if ok else f"   got={got!r} want={want!r}"))


def near(name, got, want):
    check(name, got is not None and abs(got - want) < 1e-12)


print("\n=== 1. definitions, units, signs ===")
IV = {(30, "10p"): 0.40, (30, "25p"): 0.32, (30, "atm"): 0.25,
      (30, "25c"): 0.24, (30, "10c"): 0.26}
s = C._skew_spread(IV)
near("raw 10p/25p = 0.40 - 0.32", s["skew_raw_30d_10p_25p"], 0.08)
near("raw 25p/atm = 0.32 - 0.25", s["skew_raw_30d_25p_atm"], 0.07)
near("raw 10p/atm = 0.40 - 0.25", s["skew_raw_30d_10p_atm"], 0.15)
near("raw 25c/atm is NEGATIVE when the call is cheaper",
     s["skew_raw_30d_25c_atm"], -0.01)
near("raw 10c/atm", s["skew_raw_30d_10c_atm"], 0.01)
near("rel 25p/atm = 0.32/0.25 - 1, a ratio, not percent",
     s["skew_rel_30d_25p_atm"], 0.28)
near("rel 10p/25p", s["skew_rel_30d_10p_25p"], 0.25)
near("rel 25p/25c = 0.32/0.24 - 1", s["skew_rel_30d_25p_25c"], 0.32 / 0.24 - 1)
near("rel 10p/10c = 0.40/0.26 - 1", s["skew_rel_30d_10p_10c"], 0.40 / 0.26 - 1)
rr = C._risk_reversal(IV)
near("raw 25p/25c would be -rr_30d_25", rr["rr_30d_25"], -(0.32 - 0.24))
near("  so rel 25p/25c * iv_25c = -rr_30d_25",
     s["skew_rel_30d_25p_25c"] * 0.24, -rr["rr_30d_25"])
near("  and the 10-delta pair likewise",
     s["skew_rel_30d_10p_10c"] * 0.26, -rr["rr_30d_10"])
check("those raw pairs are not stored",
      [n for n in M.BASE_NAMES if n.startswith("skew_raw_")
       and n.endswith(("25p_25c", "10p_10c"))], [])
check("a missing tenor is NULL", s["skew_raw_7d_25p_atm"], None)
gone = C._skew_spread({**IV, (30, "atm"): None})
check("a missing ATM is NULL in both forms",
      (gone["skew_raw_30d_25p_atm"], gone["skew_rel_30d_25p_atm"]),
      (None, None))
check("  and leaves the pairs without ATM alone",
      gone["skew_rel_30d_25p_25c"], s["skew_rel_30d_25p_25c"])
for bad in (0.0, -0.1, 1e-300):
    z0 = C._skew_spread({**IV, (30, "atm"): bad})
    check(f"rel is NULL on a reference IV of {bad}",
          z0["skew_rel_30d_25p_atm"], None)

snap = {"nodes": {30: {25: {"iv": 0.32, "strike": 90.0, "extrapolated": True},
                       50: {"iv": 0.99, "strike": 100.0,
                            "extrapolated": False}}},
        "atm": {30: {"atm_iv": 0.25, "atm_strike": 100.0}}, "diag": []}
row, iv, _, ex = C._level(snap)
near("ATM is equity_atm.atm_iv, not the 50-delta node (planted at 0.99)",
     C._skew_spread(iv)["skew_raw_30d_25p_atm"], 0.32 - 0.25)
check("an extrapolated node is used, and stays flagged",
      ex[(30, "25p")], True)

print("\n=== 2. registry ===")
NEW_BASE = [n for n, *_ in M.SKEW_SPREADS]
NEW_Z = [f"{n}_z_{w}" for w in M.Z_WINDOWS for n in NEW_BASE]
check("30 raw + 42 relative", (sum("_raw_" in n for n in NEW_BASE),
                               sum("_rel_" in n for n in NEW_BASE)), (30, 42))
check("all in the base registry, once", len(NEW_BASE), len(
    set(NEW_BASE) & set(M.BASE_NAMES)))
check("144 z columns registered", len(set(NEW_Z) & set(M.Z_NAMES)), 144)
check("existing columns still there: 289 base, 478 z",
      (len(M.BASE_NAMES) - 72, len(M.Z_NAMES) - 144), (289, 478))
check("units", {(c.family, c.units) for c in M.BASE_COLUMNS
                if c.name in set(NEW_BASE)},
      {("skew_raw", "vol_decimal"), ("skew_rel", "ratio")})


# =============================================================================
# Reference: the z-score code as it was before this change
# =============================================================================
def legacy_z(conn, ticker, snapshot, dates):
    from bisect import bisect_left
    cols = ", ".join(ms._Z_BASES)
    with conn.cursor() as cur:
        cur.execute(f"SELECT trade_date, {cols} FROM equity_metrics WHERE "
                    f"ticker = %s AND snapshot = %s AND trade_date <= %s "
                    f"ORDER BY trade_date", (ticker, "1545", max(dates)))
        hist = [(r[0], r[1:]) for r in cur.fetchall()]
    vals = ms._load_scored_values(conn, ticker, snapshot, dates)
    hd, out = [d for d, _ in hist], []
    for d in sorted(dates):
        if d not in vals or bisect_left(hd, d) == 0:
            continue
        end = bisect_left(hd, d)
        o = {"ticker": ticker, "trade_date": d, "snapshot": snapshot}
        for w in M.Z_WINDOWS:
            need = max(M.Z_MIN_OBS[w], M.BASELINE_MIN_N)
            for j, base in enumerate(ms._Z_BASES):
                v = [r[j] for _, r in hist[max(0, end - w): end]
                     if r[j] is not None]
                today, z = vals[d][j], None
                if today is not None and len(v) >= need:
                    m = sum(v) / len(v)
                    var = sum((x - m) ** 2 for x in v) / (len(v) - 1)
                    if var ** 0.5 > 1e-12:
                        z = (today - m) / var ** 0.5
                o[f"{base}_z_{w}"] = z
        out.append(o)
    return out


def database_tests(dsn: str) -> None:
    import psycopg2
    import db
    import backfill_skew_metrics as B
    import validate_skew_metrics as V
    from build_equity_metrics import run_for_snapshot

    def connect():
        return psycopg2.connect(dsn)

    db.get_connection = V.get_connection = connect
    conn = connect()
    name = conn.info.dbname
    if "test" not in name:
        raise SystemExit(f"refusing: database {name!r} is not a test database")

    def q(sql, p=()):
        with conn.cursor() as cur:
            cur.execute(sql, p or None)
            return cur.fetchall() if cur.description else None

    def bf(*argv):
        return B.run(conn, B.parse(list(argv) + ["--force", "--min-free-gb",
                                                 "0"]))

    def validate(cmd, *extra):
        return V.main([cmd, "--file", str(state), *extra])

    state = Path(os.environ.get("TEMP", "/tmp")) / f"skew_fp_{os.getpid()}.json"
    sql = Path(__file__).resolve().parent / "sql"

    print("\n=== 3. migrate a database that already holds data ===")
    q("DROP SCHEMA public CASCADE")
    q("CREATE SCHEMA public")
    for f in ("08_equity_surface.sql", "09_equity_metrics.sql",
              "10_earnings_calendar.sql"):
        q((sql / f).read_text(encoding="utf-8"))
    q("CREATE TABLE underlying_ohlc (ticker text, trade_date date, open float8,"
      " high float8, low float8, close float8, PRIMARY KEY (ticker, trade_date))")
    conn.commit()
    old_b = [c for c in M.BASE_COLUMNS if c.name not in set(NEW_BASE)]
    old_z = [c for c in M.Z_COLUMNS if c.name not in set(NEW_Z)]
    with mock.patch.object(ms, "BASE_COLUMNS", old_b), \
            mock.patch.object(ms, "Z_COLUMNS", old_z):
        ms.sync_metrics_schema(conn)

    # AAA full history; BBB with missing days and NULL IVs; CCC starts late;
    # DDD has a zero reference IV and a constant metric.
    rnd = random.Random(7)
    days, d = [], date(2025, 3, 3)
    while len(days) < 330:
        if d.weekday() < 5:
            days.append(d)
        d += timedelta(days=1)
    live = set(days[-6:])
    intraday = [f"{h:02d}{m:02d}" for h in (10, 11, 12) for m in range(0, 60, 5)]
    ivs = [f"iv_{t}d_{x}" for t in M.TENORS for x in M.DELTA_LABELS]
    base_rows, z_rows = [], []
    for tk in ("AAA", "BBB", "CCC", "DDD"):
        for i, d in enumerate(days):
            if (tk == "CCC" and i < 290) or (tk == "BBB" and i % 11 == 0):
                continue
            for sn in ["0945", "1545"] + (intraday if d in live else []):
                r = {"ticker": tk, "trade_date": d, "snapshot": sn}
                r.update({c: 0.2 + 0.2 * rnd.random() for c in ivs})
                if tk == "BBB":
                    for c in ivs:
                        if rnd.random() < 0.4 or c.endswith("90d_10p"):
                            r[c] = None
                if tk == "DDD":
                    r["iv_7d_atm"], r["iv_14d_25p"] = 0.0, 0.3
                    r["iv_14d_atm"] = 0.25
                for t in M.TENORS:
                    for n in (25, 10):
                        c, p = r[f"iv_{t}d_{n}c"], r[f"iv_{t}d_{n}p"]
                        r[f"rr_{t}d_{n}"] = (None if None in (c, p) else c - p)
                r["vov_30d_1m"] = rnd.random()
                base_rows.append(r)
                if i:
                    z_rows.append({**{k: r[k] for k in M.KEY_COLUMNS},
                                   "iv_30d_atm_z_63": rnd.random()})
    for m in {d.replace(day=1) for d in days}:
        ms.ensure_partition(conn, m)
        q("SELECT ensure_equity_surface_partition(%s), "
          "ensure_equity_atm_partition(%s)", (m, m))
    ms._upsert(conn, "equity_metrics", [c.name for c in old_b], base_rows)
    ms._upsert(conn, "equity_metrics_z", [c.name for c in old_z], z_rows)
    conn.commit()

    check("save fingerprint before the migration", validate("save"), 0)
    ms.sync_all(conn)
    check("schema check passes after the sync", validate("schema"), 0)
    check("existing values unchanged by the sync", validate("compare"), 0)

    def snapshot_new():
        """Every new value, and the physical row version."""
        return [q(f"SELECT ticker, trade_date, snapshot, xmin::text, "
                  f"{', '.join(c)} FROM {t} ORDER BY 1, 2, 3")
                for t, c in (("equity_metrics", NEW_BASE),
                             ("equity_metrics_z", NEW_Z))]

    print("\n=== 4. backfill: dry run, order, atomic baseline, restart ===")
    empty = snapshot_new()
    n_dry = bf("baseline")
    check("baseline dry run finds work", n_dry > 900)
    bf("base")
    check("dry runs write nothing", snapshot_new() == empty)
    for stage in ("z",):
        try:
            bf(stage, "--apply")
            check("z refuses before the baseline", False)
        except SystemExit:
            check("z refuses before the baseline", True)

    calls = {"n": 0}

    def stop_on(k):
        calls["n"] = 0

        def g(args):
            calls["n"] += 1
            if args.apply and calls["n"] > k:
                raise B.Stop("test interruption")
        return g

    def interrupted(stage, k):
        with mock.patch.object(B, "guard", stop_on(k)):
            try:
                bf(stage, "--apply")
                return False
            except B.Stop:
                return True

    check("baseline interrupted after 5 months",
          interrupted("baseline", 6))
    check("  leaves nothing behind", snapshot_new() == empty)
    check("baseline applied", bf("baseline", "--apply"), n_dry)
    check("validate baseline", validate("baseline"), 0)
    try:
        bf("z", "--apply")
        check("z refuses before the base stage", False)
    except SystemExit:
        check("z refuses before the base stage", True)
    check("base interrupted part-way", interrupted("base", 4))
    left = bf("base")
    check("  some rows are done, some are not", 0 < left < len(base_rows))
    check("  restart does only the rest", bf("base", "--apply"), left)
    check("validate base", validate("base"), 0)
    check("z interrupted part-way", interrupted("z", 4))
    check("z limited to one month stops cleanly", _stops(
        B, lambda: bf("z", "--apply", "--max-months", "1")))
    bf("z", "--apply", "--tickers", "AAA", "--start", "20260101")
    bf("z", "--apply")
    check("validate z", validate("z", "--n", "4"), 0)
    done = snapshot_new()
    check("a second run finds nothing",
          [bf(x, "--apply") for x in ("baseline", "base", "z")], [0, 0, 0])
    check("  and rewrites no row (same xmin)", snapshot_new() == done)
    check("existing values unchanged by the backfill", validate("compare"), 0)

    print("\n=== 5. z parity ===")
    zcols = ["trade_date"] + M.Z_NAMES
    bad = checked = nonnull = sparse = 0
    for tk in ("AAA", "BBB", "CCC", "DDD"):
        have = [r[0] for r in q("SELECT DISTINCT trade_date FROM equity_metrics"
                                " WHERE ticker = %s ORDER BY 1", (tk,))]
        for sn, ds in (("1545", have), ("1100", sorted(live & set(have)))):
            want = legacy_z(conn, tk, sn, ds)
            bad += ms.zscore_rows(conn, tk, sn, ds) != want
            for d in ds[::29] + ds[-2:]:
                one = ms.zscore_rows(conn, tk, sn, [d])
                bad += one != [r for r in want if r["trade_date"] == d]
            stored = {r[0]: dict(zip(zcols, r)) for r in q(
                f"SELECT {', '.join(zcols)} FROM equity_metrics_z WHERE "
                f"ticker = %s AND snapshot = %s", (tk, sn))}
            for w in want:
                for c in NEW_Z:
                    checked += 1
                    nonnull += w[c] is not None
                    sparse += w[c] is None
                    bad += stored[w["trade_date"]][c] != w[c]
    check(f"bounded = legacy, and backfill = legacy "
          f"({checked:,} new z, {nonnull:,} set, {sparse:,} NULL)",
          (bad, nonnull > 10000, sparse > 10000), (0, True, True))
    check("validate bounded", validate("bounded", "--n", "4"), 0)
    check("zero reference IV gives NULL", q(
        "SELECT count(skew_rel_7d_25p_atm), count(skew_raw_7d_25p_atm) > 0 "
        "FROM equity_metrics WHERE ticker = 'DDD'"), [(0, True)])
    check("a constant metric gives NULL z", q(
        "SELECT count(skew_raw_14d_25p_atm_z_63) FROM equity_metrics_z "
        "WHERE ticker = 'DDD'"), [(0,)])

    print("\n=== 6. the live path and the backfill agree ===")
    T = days[-1]
    for t in M.TENORS:
        q("INSERT INTO equity_atm (ticker, trade_date, snapshot, dte, "
          "atm_put_delta, atm_strike, atm_iv, atm_forward, underlying_price, "
          "price) VALUES ('AAA', %s, '1330', %s, -0.49, 100, %s, 100, 100, 3)",
          (T, t, 0.2 + rnd.random() / 10))
        for node in (5, 10, 25, 50, 75, 90):
            q("INSERT INTO equity_surface (ticker, trade_date, snapshot, dte, "
              "put_delta, iv, strike, price, call_price, extrapolated) VALUES "
              "('AAA', %s, '1330', %s, %s, %s, %s, 1, 1, %s)",
              (T, t, node, 0.2 + rnd.random() / 5, 80 + node / 3, node == 10))
    conn.commit()
    check("run_for_snapshot writes both rows",
          run_for_snapshot(conn, "AAA", T, "1330"),
          {"metrics": 1, "z": 1, "reason": None})
    check("validate live", validate("live", "--snapshot", "1330"), 0)

    def stored_live():
        return [q(f"SELECT {', '.join(c)} FROM {t} WHERE ticker = 'AAA' AND "
                  f"trade_date = %s AND snapshot = '1330'", (T,))[0]
                for t, c in (("equity_metrics", NEW_BASE),
                             ("equity_metrics_z", NEW_Z))]
    was = stored_live()
    check("  every new value is set", all(v is not None for r in was
                                          for v in r))
    check("  10p is flagged extrapolated and still used", q(
        "SELECT extrap_10p_30d, skew_raw_30d_10p_atm = iv_30d_10p - iv_30d_atm "
        "FROM equity_metrics WHERE ticker = 'AAA' AND trade_date = %s AND "
        "snapshot = '1330'", (T,)), [(True, True)])
    check("the backfill leaves live rows alone",
          (bf("base", "--apply"), bf("z", "--apply")), (0, 0))
    for t, c in (("equity_metrics", NEW_BASE), ("equity_metrics_z", NEW_Z)):
        q(f"UPDATE {t} SET {', '.join(x + ' = NULL' for x in c)} WHERE "
          f"ticker = 'AAA' AND trade_date = %s AND snapshot = '1330'", (T,))
    conn.commit()
    check("wiped, then backfilled", (bf("base", "--apply"),
                                     bf("z", "--apply")), (1, 1))
    check("  gives bit-identical values", stored_live(), was)

    print("\n=== 7. guards ===")
    a = B.parse(["base", "--apply", "--min-free-gb", "0"])
    for when, want in ((datetime(2026, 12, 29, 11), True),
                       (datetime(2026, 12, 29, 17), False),
                       (datetime(2026, 12, 26, 11), False)):
        check(f"live window at {when:%a %H:%M}", B.in_live_window(when), want)
    with mock.patch.object(B, "in_live_window", lambda now: True):
        check("stops in the live window", _stops(B, lambda: B.guard(a)))
    a = B.parse(["base", "--apply", "--force", "--pg-path", str(sql),
                 "--min-free-gb", "1e9"])
    check("stops when the disk is short", _stops(B, lambda: B.guard(a)))
    for argv in (["baseline", "--start", "20260101"],):
        try:
            with mock.patch("sys.stderr"):
                B.parse(argv)
            check("baseline refuses a date range", False)
        except SystemExit:
            check("baseline refuses a date range", True)
    other = connect()
    with other.cursor() as cur:
        cur.execute("SELECT pg_advisory_lock(%s)", (B.LOCK_KEY,))
    try:
        bf("base")
        check("a second concurrent backfill is refused", False)
    except SystemExit:
        check("a second concurrent backfill is refused", True)
    other.close()
    conn.close()
    state.unlink(missing_ok=True)


def _stops(B, fn) -> bool:
    try:
        fn()
        return False
    except B.Stop:
        return True


if os.environ.get("SKEW_TEST_DSN"):
    database_tests(os.environ["SKEW_TEST_DSN"])
else:
    print("\nSKIPPED: database tests (set SKEW_TEST_DSN to a disposable "
          "database)")

print(f"\nPASSED {len(PASS)} / {len(PASS) + len(FAIL)}")
if FAIL:
    print("\n".join(f"  - {f}" for f in FAIL))
    sys.exit(1)
print("ALL GREEN")
