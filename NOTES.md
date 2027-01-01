# crypto-data-warehouse — Notes

Dated decisions and outcomes, newest first.

## 2027-01-01 — HL repair paging designed (T-039.1)

Design: the `candle_repair` sentinel beats through a run, and counts straight runs without a cursor advance, written at each start. The job sends one page at a count of 2. Reason: a gate on finish times can't tell a slow catch-up from a dead job, because a 429 halves the rate for the rest of a run. Decision (David): a run that loses its database connection ends, and the next day's run recovers it. The monitor and its 36 h gate don't change. Affects: nothing yet; `plans/hl-repair-paging.md` holds the proposed SPEC text.

## 2026-12-31 — The state files live in Git

Decision (David): AGENTS.md, SPEC.md, TASKS.md and NOTES.md are tracked here. Reason: every repository should carry its own state. Affects: they are public, so AGENTS.md rule 5 applies to them. Deploy rules moved from AGENTS.md to `deploy/README.md`, scope to `ARCHITECTURE.md` and naming conventions to `CONTRIBUTING.md`.

## 2026-12-14 — Funding polls only due symbols, from :10 (T-038.2, v0.28.0)

Decision: Bybit, OKX, HL and dYdX funding loops request a symbol only when its newest stored settlement plus `min(interval, 8 h)` has passed, and every venue's cycle starts at :10, not :01. Reason: hourly polls of every symbol landed on the candle loops' top-of-hour burst. Affects: Bybit funding calls 17,256 → ~3,363 a day and OKX 11,352 → ~2,058 (projected); Binance's one walk is unchanged. Older collector-wide architecture findings, rated low, were left as they are. Detail: [archive](archive/notes-2026.md).

## 2026-12-11 — The funding loop is one cause of Bybit's rate-limit errors, not the only one (T-038.1)

Finding: v0.27.0's per-symbol funding poll added ~17k Bybit calls a day (719 an hour for ~5 inserts), landing on the candle loops' burst at :01. But errors at :00:30 start before funding does, so the candle loops' own overlap also trips the limit. Our peak is ≤ 33 requests/s against a documented 120/s. Decision: step 1, poll only due symbols, mid-hour; step 2, measure 72 h against T-023's gates and, if :00:30 still trips, raise Bybit's limiter from 30 to ~50 ms. Affects: T-038. Detail: [archive](archive/notes-2026.md).

## 2026-11-05 — scripts/move-to-volume.sh places every hypertable on ts_1m (T-012.2)

Decision: move each compressed chunk, chunk primary key and hypertable primary key as its own transaction, under a 5 s lock wait and an execution budget, with the verdict read from the catalog. Reason: attaching a tablespace doesn't place primary keys, and a chunk compresses into its own tablespace, so old chunks would stay on root. Found: pg_restore leaves `tablespace_id_seq` at 1, so an attachment after a restore collides; the script resets it first. Affects: T-012, and any restore. No version bump, because no image changes. Detail: [archive](archive/notes-2026.md).

## 2026-11-04 — First 14-day stability scorecard passes (T-034.2)

Outcome for 10-21 → 11-04: `SCORECARD: PASS (measured checks only)`. Candle capture 100.000 % of 41.4 M slots (27 bars short), funding-slot occupancy 100.000 % of 175,048, OI bucket occupancy 97.482 % of 10.9 M, API p95 0.133 s. It is the first measurement of the stability gate. Affects: OI on the 300 s venues misses about 1 bucket in 28, which passes the 95 % target. Detail: [archive](archive/notes-2026.md).

## 2026-11-03 — T-035.2: repaired funding verifies exact on Binance, Bybit, OKX and dYdX

Post-repair reports (`--until 2026-10-28T17:00:00Z`, read-only) show 0 differ, missing, unmatched, pre_depth and tail_unmatched on every venue:

| venue | ok | unfetchable | equal | interval_unverified |
|---|---|---|---|---|
| binance | 862 | 39 | 761,582 | 0 |
| bybit | 780 | 57 | 654,087 | 2 (IBKR, MP) |
| okx | 485 | 11 | 179,775 | 4 (AMGN, IBKR, PANW, VST) |
| dydx | 1 | 0 | 4,876 | 0 |

## 2026-10-29 — The funding repair forces a custom plan (v0.27.1)

Decision: `replace_rows` runs `SET LOCAL plan_cache_mode = force_custom_plan` before its DELETE. Reason: psycopg prepares the DELETE on its 5th run and Postgres then uses a generic plan, so TimescaleDB decompresses every batch in range and hits its 100,000-tuple limit (39 rows deleted under a custom plan; 2,228,465 decompressed under a generic one). PGOPTIONS can't carry the setting, because `connect_db` overrides it. Affects: `funding_repair`, SPEC 0.42.2's Failure Modes and an integration check that fails without the fix. Commit `12d7e41`. Detail: [archive](archive/notes-2026.md).

## 2026-10-29 — What the pre-repair funding rows held (T-035.2)

Finding: most stored rows differed from venue history. dYdX rates were right but carried millisecond times or a wrong interval; sampled Bybit symbols held a wrong interval or a rate that was not the settled one; OKX held 187,284 rows older than its ~92-day history. Decision (10-23): `--apply` deletes OKX's older rows, and the pre-apply CSV keeps them. Reason: the venue can no longer confirm them. Affects: every venue's `funding_rates` history before 2026-10-28. Detail: [archive](archive/notes-2026.md).

## 2026-10-28 — T-030.2: a killed feed thread restarts its collector

A live collector had one feed thread killed with `PyThreadState_SetAsyncExc(SystemExit)`. The exception fired when the thread's sleep ended at its 14:30:30 slot. Timings:
- detection: CRITICAL "Feed thread dydx-5m stopped" at 14:30:34.837, inside the 10 s poll;
- exit to restart: `die exitCode=1`, `StartedAt` 14:30:34.999 (0.16 s);
- restart to first startup line: "Starting collector" at 14:30:35.800 (0.8 s);
- first write of the killed feed: `[dydx/5m] Poll BTC: fetched=1 inserted=1` at 14:30:37.642 (2.6 s after restart).

## 2026-10-28 — Fixed-rate pacing passes its 72 h check (T-023.2, v0.25.0)

Outcome for 10-24 14:22 → 10-27 14:20 UTC: 0 pacing violations across six collectors, Binance 5m settlement success-gap p99 544 s (gate < 633), 0 HL 429s, and 2,045 Bybit "Too many visits" (gate ≤ 3,208). One HL OI minute, 10-25 09:33, was lost to an HL-wide outage, not to request weight. Every gate passed. Affects: every REST poll loop, and T-038 uses these gates. Detail: [archive](archive/notes-2026.md).

## 2026-10-26 — T-037: one HTTP 502 stopped the HL candle repair advancing for a day

The 10-25 run got an HTTP 502 on kBONK at 09:32 and ended `incomplete=1 advanced=False`, because `paced()` retries only a 429. The cursor stayed at 10-24 13:08, so the `candle_repair` sentinel crossed 36 h at 10-26 01:09 and the monitor sent a loop-liveness alert every hour, 01:09 → 19:16 (19 alerts). Today's run covered both days (window 10-24 04:28Z..10-26 06:28Z) and took 13 h, 06:30 → 19:31, `incomplete=0 http429=0 advanced=True`; the alerts stopped. Data was never at risk; the page and the doubled run were the cost. T-037.1 retries a 5xx.
