# crypto-data-warehouse — Notes

Dated decisions and outcomes, newest first.

## 2026-12-14 — T-038.2 step 1 built and released as v0.28.0

- **What:** the per-symbol venues' funding loops (Bybit, OKX, HL, dYdX) request a symbol only when `is_due`: newest stored settlement plus `min(interval, 8 h)` ≤ now; no cursor or no interval is due. Every venue's cycle starts at :10, not :01. Binance's one walk is unchanged. Projected: Bybit funding calls 17,256 → ~3,363 a day, OKX 11,352 → ~2,058. The rejected 00/08/16 full sweep and the 8 h cap are in SPEC's T-038 Decision.
- **Verification:** 849 passed, 2 skipped; ruff clean. Eight unit mutants killed: due filter removed, 8 h cap removed, `<=`→`<`, offset 60, this hour's :10, NULL interval not due, Binance gated by `is_due`, markets resolved before the filter. `check_funding_repair.py` passed 20/20 on a throwaway TimescaleDB 2.26.2; with the cursor SQL ordered ASC its new check failed.
- **Architecture LOWs left as they are** (pre-existing, collector-wide; the review rated them low): broad catches with failure-as-zero, text logs, positional tuples in old test lines, per-thread db writers, `main.py` feed registration, module-level test dicts, no `__all__`, hourly cadence held in two places.

## 2026-12-11 — T-038.1: the per-symbol funding loop is one cause of the Bybit rate-limit errors, not the only one

- **T-038.1 findings (Bybit collector log, 12-01..12-11):**
  - **Not our pair count.** Distinct Bybit 1m symbols stored per sample hour: 738 (10-20), 742 (10-27), 739 (11-10), 729 (11-25), 721 (12-10). The 1m loop logs 706 → 719 active over 11-29..12-11.
  - **Errors sit at the top of the hour.** By minute: :00 12,648, :01 12,351, then :30 2,427, :15 1,437, :45 1,231, :02 1,079; everything else under 300. Hours 00/04/08/12/16/20 run highest (4h and 12h boundaries; 00h 3,788 over 10 days). All on candle loops: 1m 14,157, 5m 4,324, 15m 4,268, 30m 4,202, 1h 2,183, 2h 1,414, 4h 1,035, 12h 93.
  - **10 s bins over :00–:02:** :00:30–:00:39 4.0k, when 5m/15m/30m join 1m. :01:00–:01:09 5.8k, the peak, when the 1h loop *and* the funding poll start. Then it tails off to ~0 by :02:30.
  - **v0.27.0 (deployed 10-28 16:20) made funding per-symbol on Bybit.** v0.26.1 used `_poll_bulk`: one `fetch_funding_rates` call an hour. `_poll_per_symbol` calls every active symbol each hour from :01:00 to ~:04, with no due check: 719 calls an hour for ~5 inserts ("Poll: 6 funding rates inserted (719 pairs)"). That's ~17k extra Bybit calls a day, landing on the candle loops' boundary burst.
  - **But the :00:30 bin fires before funding starts.** Minute :00 alone now averages 53 errors an hour, about T-023's whole-hour p95 (50). So the same candle overlap trips more than it did in October. Bybit may have tightened, or something I can't see changed: the docker log starts 11-29, so there's no pre-deploy log to compare.
  - **The 1m loop takes 142 s a pass** (p50 over 48 h; p90 162, max 201), ~5 req/s. That's round-trip-bound, far under the 30 ms limiter (33 req/s). Only overlapping loops reach the limiter's rate.
  - **Bybit's docs** (v5/rate-limit, v5/error, fetched 12-11): the IP limit is 600 req per 5 s (120/s). Breaching it returns 403 or retCode 10018. 10006 is the per-second-per-UID limit, and the docs don't say whether unsigned public requests get it. Our peak is ≤ 33 req/s, so we break no documented limit.
  - OKX and HL show 0 rate-limit errors over 10 days, matched on error text only (not ` 429`: millisecond stamps).
- **Proposed fix (T-038.2):**
  1. Funding polls a symbol only when a settlement is due (newest stored + its interval ≤ now), plus a full sweep at 00/08/16 to catch interval changes, and starts mid-hour (e.g. :10), off the candle burst. This cuts ~17k calls a day to ~2–4k and takes them out of :00–:02.
  2. Measure 72 h against T-023's gates. If the :00:30 bin still trips, Bybit tightened: lower Bybit's limiter (30 → ~50 ms) to spread the candle overlap, and re-measure.

## 2026-11-05 — T-012.2: scripts/move-to-volume.sh places every hypertable on ts_1m

- **Why it's more than "move the chunks".** Probes on TimescaleDB 2.26.2:
  - An attachment places a new chunk's heap and indexes but not its primary key, which follows the hypertable's PK index.
  - A chunk compresses into its own tablespace, so old root chunks compress onto root even after the attach.
  - `move_chunk` moves a compressed chunk whole, refuses an uncompressed one without a reorder, and can't run in a transaction. A cancelled one rolls back cleanly.
  - The hypertable PK's `ALTER INDEX … SET TABLESPACE` rewrites every chunk PK in one transaction.
- **Design.** One SQL file (`\gexec` items in autocommit, each under a 5 s lock wait and a budget: 120 s move, 30 s chunk PK, 10 s hypertable PK). Order: attach → move compressed chunks → chunk PKs on placed chunks → hypertable PK once nothing is left to copy. The verdict comes from the catalog: `MOVE: DONE | PENDING <date> | INCOMPLETE`. Uncompressed pre-attach chunks wait for compression, then pass 2 moves them. `--stop` terminates the session; `--only` is for the pilots. `ts_1m` keeps its name.
- **Found:** pg_restore leaves `_timescaledb_catalog.tablespace_id_seq` at 1, so a new attachment after any restore collides with a restored one (duplicate key on `tablespace_pkey`). Step 1 setvals it past max(id). This matters for DR: a pre-move snapshot would otherwise fail once, and a new hypertable after a post-move restore up to 7 times.
- **Verified:**
  - `tests/integration/check_move_to_volume.sh`: 16 checks, all seven hypertables. Timings on a laptop:

    | item | longest | budget |
    |---|---|---|
    | 123 MB compressed move | 297 ms | 120 s |
    | 105 MB active PK | 247 ms | 30 s |
    | hypertable PK over 111 chunks | 14 ms | 10 s |

  - 19 wrapper tests; full suite 834 passed.
- **No version bump:** no image changes (project rule: a deploy that rebuilds images bumps it).

## 2026-11-04 — T-034.2: first 14-day stability scorecard passes

Window 10-21 13:20 → 11-04 13:20.

- **Result, `SCORECARD: PASS (measured checks only)`:**

  | check | measured | target |
  |---|---|---|
  | config consistent | 6 collectors match the monitor | all |
  | candle capture | 100.000 % of 41.4 M slots | ≥ 99.9 % |
  | funding-slot occupancy | 100.000 % of 175,048 slots; 41 pairs not measured (interval changed) | ≥ 99 % |
  | OI bucket occupancy | 97.482 % of 10.9 M slots | ≥ 95 % |
  | primary keys | all four tables | all |
  | discovery | latest run 11-04, 0 qualifying assets uncollected | ≤ 1 day, 0 |
  | API p95 (500 rows) | 0.133 s | < 0.5 s |

- **Short of 100 %:**
  - Candles: HL 12h 4,725 of 4,739 (14 bars), Bybit 2h 8 bars, Bybit 4h 5 bars.
  - OI: Binance 96.4 %, Bybit 96.3 %, OKX 96.9 %, HL 99.6 %. Passes, but the 300 s venues miss about 1 bucket in 28.

## 2026-11-03 — T-035.2: repaired funding verifies exact on Binance, Bybit, OKX and dYdX

Post-repair reports (`--until 2026-10-28T17:00:00Z`, read-only) show 0 differ, missing, unmatched, pre_depth and tail_unmatched on every venue:

| venue | ok | unfetchable | equal | interval_unverified |
|---|---|---|---|---|
| binance | 862 | 39 | 761,582 | 0 |
| bybit | 780 | 57 | 654,087 | 2 (IBKR, MP) |
| okx | 485 | 11 | 179,775 | 4 (AMGN, IBKR, PANW, VST) |
| dydx | 1 | 0 | 4,876 | 0 |

## 2026-10-29 — v0.27.1: the funding repair's DELETE tripped TimescaleDB's decompression limit

- **Cause:** psycopg prepares `DELETE_SQL` on its 5th run, and Postgres later switches to a generic plan. With the symbol a parameter, TimescaleDB decompresses every batch in range: funding_rates segments by exchange and symbol, with 12 compressed 30-day chunks. Measured on one symbol inside rolled-back transactions: `force_custom_plan` gave DELETE 39, while `force_generic_plan` gave the limit error at 2,228,465.
- **Fix:** `12d7e41` (release `2def317`), in which `replace_rows` runs `SET LOCAL plan_cache_mode = force_custom_plan` first. PGOPTIONS can't carry it, because `connect_db` passes `options=` and that overrides PGOPTIONS. The new integration check runs 7 `replace_rows` under a forced generic session plan with a 200-tuple limit, plus a control showing the bare prepared DELETE trips it. 19/19 checks pass, and the mutant without the SET fails at 208 > 200. 813 unit tests pass. SPEC 0.42.2 adds a Failure Mode row. The release is 0.27.1.

## 2026-10-29 — T-035.2: what the pre-repair funding rows held (`--until 2026-10-28T17:00:00Z`)

| venue | symbols | calls | equal | differ | missing | unmatched | pre_depth | ivl_unverif | took |
|---|---|---|---|---|---|---|---|---|---|
| binance | 861 ok, 38 unfetchable | 5,062 | 114,132 | 563,917 | 83,513 | 194,486 | 39 | 8 | 1.4 h |
| bybit | 781 ok, 53 unfetchable, 1 failed (PHA, retCode 10016) | 22,796 | 99,955 | 486,287 | 70,728 | 488 | 0 | 114 | 4.3 h |
| okx | 484 ok, 8 unfetchable | 25,981 | 40,477 | 123,042 | 16,036 | 102 | 187,284 | 212 | 5.5 h |
| dydx | 1 ok | 64 | 1 | 4,825 | 50 | 0 | 0 | 0 | 1 min |

All tail_unmatched counts are 0.

A sampled diagnostic shows what the `differ` rows are:
- **dYdX:** rates are right. The times carry milliseconds and the interval is 8 where it should be 1 (4,820 rows), or the interval alone is wrong (5).
- **Bybit:** PENGU has the interval wrong (8 for 4) on every row, and 537 of 1,319 hold a 5e-05 placeholder rate instead of the settled one. PEOPLE has 315 rows at 1e-4 where the settled rate was signed.
- **OKX:** the 187k `pre_depth` rows sit across 394 symbols, older than its ~92-day history. Decided 10-23: `--apply` deletes them, and the CSV keeps them. OKX `BTC/USDT:USDT` was deactivated on 2026-04-19 (OKX BTC is collected as `BTC/USD:BTC`): its 138 stored rows are all pre_depth, and the apply inserts its 280 venue settlements.

## 2026-10-28 — T-030.2: a killed feed thread restarts its collector

A live collector had one feed thread killed with `PyThreadState_SetAsyncExc(SystemExit)`. The exception fired when the thread's sleep ended at its 14:30:30 slot. Timings:
- detection: CRITICAL "Feed thread dydx-5m stopped" at 14:30:34.837, inside the 10 s poll;
- exit to restart: `die exitCode=1`, `StartedAt` 14:30:34.999 (0.16 s);
- restart to first startup line: "Starting collector" at 14:30:35.800 (0.8 s);
- first write of the killed feed: `[dydx/5m] Poll BTC: fetched=1 inserted=1` at 14:30:37.642 (2.6 s after restart).

## 2026-10-28 — T-023.2: fixed-rate pacing passes its 72 h check (v0.25.0)

Window 10-24 14:22 → 10-27 14:20 UTC.

- **Analyzer:** the pacing check over all six collectors' cycle-end lines: PASS (exit 0), 0 violations, every expected label covered. Late starts are the known overrunners: binance/1m 1392/1392, bybit/1m 1940/1940, hyperliquid/5m 582/656, hyperliquid/15m 42/287, binance/5m 39/863, binance/premium 40/863.
- **Binance 5m settlement success-gap p99: 544 s** (gate < 633; T-017 baseline p99 633 / max 697). Max 599. Off-settlement p99 400, max 698. Binance 1m settlement p99 527 (baseline 608), max 579. Bybit 1m settlement p99 190, 5m p99 332. A gap is between consecutive `Poll SYM: fetched=` lines of one pair; it counts as a settlement gap if it ends in the first 30 min after 00/08/16.
- **HL 429: 0** in the collector (no 418/429, no Traceback, no ERROR/CRITICAL on any collector). The repair's `http429=0` on all five runs, 10-24 → 10-28.
- **Bybit "Too many visits": 2,045** over 73 hours (gate ≤ 3,208). Hourly max 119 (rollback trigger 188), p95 71.
- **HL gate 2 (10-25 06:30 repair, 06:30 → 13:08):** repair `http429=0`, collector 429 0. One HL OI minute is missing: 10-25 09:33, the only one in the whole 72 h for BTC. The cause was an HL-wide outage, 09:32:47 → ~09:36: 502/504 from HL's nginx and CloudFront on every REST call, the WS handshake and the 09:33:30 `metaAndAssetCtxs` ("Error in HL OI cycle: HTTP Error 502"). It's the same outage that cost the repair kBONK (T-037). Not weight: no 429 anywhere.

## 2026-10-26 — T-037: one HTTP 502 stopped the HL candle repair advancing for a day

The 10-25 run got an HTTP 502 on kBONK at 09:32 and ended `incomplete=1 advanced=False`, because `paced()` retries only a 429. The cursor stayed at 10-24 13:08, so the `candle_repair` sentinel crossed 36 h at 10-26 01:09 and the monitor sent a loop-liveness alert every hour, 01:09 → 19:16 (19 alerts). Today's run covered both days (window 10-24 04:28Z..10-26 06:28Z) and took 13 h, 06:30 → 19:31, `incomplete=0 http429=0 advanced=True`; the alerts stopped. Data was never at risk; the page and the doubled run were the cost. T-037.1 retries a 5xx.
