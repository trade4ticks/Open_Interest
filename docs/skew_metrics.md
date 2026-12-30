# Raw and relative skew: definitions, rollout, rollback

| Family | Column | Formula | Units |
|---|---|---|---|
| `skew` (existing) | `skew_{t}d_{a}_{b}` | `sqrt(t/365) * (iv_b - iv_a) / ln(K_b/K_a)` | vol per log-strike |
| `skew_raw` | `skew_raw_{t}d_{a}_{b}` | `iv_a - iv_b` | `vol_decimal` |
| `skew_rel` | `skew_rel_{t}d_{a}_{b}` | `iv_a / iv_b - 1` | `ratio` (0.25 = 25%) |

Positive means A has the higher IV. The normalised slope has the opposite sign
convention. `atm` is the forward ATM. Z-scores add `_z_63` / `_z_252`. Raw
25p/25c and 10p/10c are not stored: they are `-rr_{t}d_25` and `-rr_{t}d_10`.
Extrapolated nodes are used, as in every other family; `extrap_*` flags them.

The single definition is `SKEW_SPREADS` in `lib/metrics_config.py`.

## Rollout

Everything up to and including the `baseline` stage must finish between one
session's close and the next open. Start after 16:30 ET, or at a weekend: once
the code is pulled, a live cycle fails its metrics stage until the columns
exist. The base and z stages can run on later nights.

```bash
cd /Open_Interest
git pull --ff-only
.venv/bin/python validate_skew_metrics.py save

# 1. columns and catalog
.venv/bin/python build_equity_metrics.py catalog
.venv/bin/python validate_skew_metrics.py schema
.venv/bin/python validate_skew_metrics.py bounded

# 2. 15:45 history, one transaction. MUST pass before the next session.
.venv/bin/python backfill_skew_metrics.py baseline
.venv/bin/python backfill_skew_metrics.py baseline --apply
.venv/bin/python validate_skew_metrics.py baseline

# 3. everything else, newest month first; resumable
.venv/bin/python backfill_skew_metrics.py base
.venv/bin/python backfill_skew_metrics.py base --apply
.venv/bin/python validate_skew_metrics.py base
.venv/bin/python backfill_skew_metrics.py z --apply
.venv/bin/python validate_skew_metrics.py z
.venv/bin/python validate_skew_metrics.py compare

# 4. during the next session, after a few cycles
.venv/bin/python validate_skew_metrics.py live
```

If the baseline stage cannot finish in time the new z-scores are NULL, not
wrong; run it the next evening and the z stage fills the gap.

## Rollback

Code only: `git revert` the commit. The previous live code runs unchanged
against the wider tables, so this is safe at any time. The leftover columns
stop only `build_equity_metrics.py batch` and `catalog`, whose drift check
refuses unknown columns, until they are dropped.

Dropping the columns, outside the session, after the revert:

```sql
BEGIN;
DROP VIEW IF EXISTS equity_metrics_compat, equity_metrics_z_compat;
DO $$ DECLARE c record; BEGIN
  FOR c IN SELECT table_name, column_name FROM equity_metrics_catalog
           WHERE family IN ('skew_raw', 'skew_rel') LOOP
    EXECUTE format('ALTER TABLE %I DROP COLUMN IF EXISTS %I',
                   c.table_name, c.column_name);
  END LOOP;
END $$;
COMMIT;
```

then `python build_equity_metrics.py catalog`, which rebuilds the views and
clears the catalog rows. A dropped column returns no disk space by itself and
keeps counting towards the 1,600-column limit; the space comes back only by
rewriting each partition (`VACUUM FULL`).
