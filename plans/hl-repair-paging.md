---
version: 0.8.0
updated: 2027-01-01
---

# Plan: HL repair paging (T-039)

**Status:** reviewing (plan review GREEN at r8; the build starts at step 3, the SPEC edit)
**Phase-start SHA:** not captured; this is the design only
**SPEC version:** 0.44.1 → 0.45.0 when built

## Goal

A day on which the HL 1m repair doesn't advance its cursor pages nobody, because the next run recovers it. Two such runs in a row send one page.

Today the sentinel's `last_success` moves only when the cursor advances. One held day takes it past the monitor's 36 h gate at about 00:30 UTC, and the loop-liveness page then repeats hourly until the next run finishes, about 18 h later (2026-10-25).

## Non-goals

- No change to the repair's window, pacing, retries, completeness rule or exit codes, nor to the lost-span alert.
- No change to the monitor or its 36 h gate. The gate now means that no run has shown a sign of life for 36 h.
- No migration: `collection_status` already has the columns.

## Approach

Two questions are split that one timestamp answers today. *Is the job alive?* is `last_success`, a beat the run makes as it works. *Is the cursor moving?* is `error_count`, the straight runs that haven't advanced it, written before the run does anything that can fail.

| When | `last_success` | `error_count` | `last_error` | `last_timestamp` (cursor) |
|---|---|---|---|---|
| start of a run | now | previous + 1 | `unfinished` | unchanged |
| after each coin's slice, whatever its result | now | unchanged | unchanged | unchanged |
| end, held | now | this run's count (1 if its page wasn't delivered) | the reason | unchanged |
| end, advanced | now | 0 | NULL | the run's end |

**Which runs write this.** A run that holds the lock and covers the required window (`start <= win.req`). The start row is written after the cursor is read or bootstrapped, before any HL call. A manual `--hours` run short of the window, and a run that found the lock held, write none of it. Bootstrap itself is unchanged.

**What ends held.** Every end `run` handles without advancing: an incomplete coin, an undelivered lost-span alert, an empty universe, any meta `FetchError`. The exit code plays no part: a run that advances after a recovered 429, or rebases past a delivered lost span, exits 1 and clears the count.

**A run that dies** (an exception, a kill, a lost lock or database) needs no handler once its start row is committed: the row already counted it, and `unfinished` stays as its reason. An attempt counts from that commit. A run that dies before it is not counted, like a run that never started; only the 36 h gate covers those.

**The page.** The job sends it, through the `send_alert` it already uses for a lost span, when the count is 2 at either of two points:

- a run ends held with count 2;
- a run starts and finds count 2 with `unfinished`: the second run died before it could page.

It gives the cursor, the reason and the latest start of a run that loses nothing: the cursor plus 72 h and the 2 min end margin. Delivered, the count stands (2 at the end of a run, 3 for the run now starting), so nothing sends again until an advance resets it. Not delivered, the run logs an error and writes the count one lower (1 at the end, 2 at the start), so the next hold sends it. An advance drops an undelivered page: nothing is left to act on.

So `error_count` on this row is also paging state: 3 or more, or 2 with a real reason, means paged.

**Writes and lost connections.** Each write sets absolute values and commits. The advisory lock keeps runs apart while the connection lives, and it ends with the connection, so no run resumes on a new one (ruling, 2027-01-01). Once a run holds the lock, a lost connection ends it, manual runs included: no reconnect, no further send or write, exit 1. `Session.call`'s one reconnect goes; `connect_db`'s retries while first connecting stay. If the start row is committed, the run counts as one that died, and the next day's run recovers its minutes.

A run can lose its connection without noticing while it waits on HL. So before it sends a page it makes one database round trip on the same connection. If that fails, the run ends as above, and the next start sends the page. What is left is a connection lost in the seconds between that round trip and the send.

At a start, the order is read, send if due, then write the new count, so a pending page is never overwritten before it is tried. Delivery is at least once. A page repeats if the run or its connection dies between the round trip and the write after it, or if the webhook accepts it but its answer times out.

**Why in-run beats.** Runs differ too much in length for a gate on finish times. A hold can end at once, a two-slice catch-up takes 13 h, and a 429 halves the rate for the rest of a run, so a catch-up that succeeds can end 50 h after the last one. With a beat per coin, a live run's beats are minutes apart even at the lowest rate, and the longest normal gap is from one run's end to the next start, under 24 h. The beats can't hide a job that keeps dying, because the count is written first.

**Why the job and not the monitor.** The monitor's cooldowns are in memory and hourly, so "once" there needs a dedup that a restart forgets. In the job, the persisted count is the dedup.

**When the page lands.** Cursor at day 0, 06:28 UTC; runs at 06:30. Day 3's window reaches back exactly 72 h, so it is the last run that loses nothing, with no slack for a late start.

| Sequence | First page |
|---|---|
| day 1 held, day 2 advances, at any rate | none |
| day 1 held or died, day 2 held | the end of day 2's run: about 19:30 at the normal rate, 11 h before day 3's |
| the same, with day 2 slowed past 24 h by a 429, so day 3 is skipped on the lock; day 2 held | the end of day 2's run, after loss has begun |
| day 1 held or died, day 2 died | the start of day 3's run |
| day 1's run takes 27 h (every snapshot fails), so day 2 is skipped on the lock; day 3 held | the end of day 3's run, after loss has begun |
| day 1 held, day 2 died before its start row, day 3 advances | none from the job: one counted hold, and nothing is lost. The monitor pages if day 1's last beat is more than 36 h before day 3's start, which a run that ends before 18:30 is |
| cron or Docker never starts the job after day 0 | the monitor, about 00:30 on day 2, as today |

**Accepted:** one held day followed by a run that never gets as far as its start row can still page hourly from the monitor, because nothing showed life for 36 h. That is two bad days, and the gate is doing its job. Early warning is the normal-rate case, not a promise. It is missing when the second run dies, when a run outlasts a day and the next is skipped on the lock, and when a run dies before its start row. In each, the lost-span alert names what went, if anything did. The weekly status ping sums `error_count`, so a repair in progress or held adds its count there. Without a working webhook nothing pages, as for every page this system sends.

## SPEC changes

Proposed; SPEC.md is not edited by this design.

- **Decision.** In the context of the HL 1m repair's sentinel, facing one held day that loses nothing yet paged hourly for 18 h, because one timestamp answered both "is the job alive" and "is the cursor moving", we chose a beat through the run for the first and a count of straight runs without an advance, written at the start, for the second, with one page sent by the job at a count of 2, to achieve silence for a day that heals itself and one page for two that don't, accepting that the page comes about 19 h later than today's at the normal rate, can come after loss has begun when a run dies or outlasts a day, and that a dropped database connection costs that day's run.
- **Data model, `collection_status`.** The `candle_repair` exception, as the table and the paging-state line above.
- **The T-019 Decision and the HL 1m repair failure-mode rows:** "pages after 36 h without success" becomes "pages on the second straight run without an advance, or after 36 h with no sign of a run". The claim that a never-successful bootstrap pages while its anchor is ~62 h old holds only when the first run stops at once and none follows. The gate runs from the last beat, so a 27 h first run that is held, with none after it, pages at ~89 h, past the cap.
- **The existing reconnect text** in the HL 1m repair criterion and failure modes (a reconnect that can't re-take the lock aborts) becomes: a connection lost once the lock is held ends the run.
- **Acceptance criterion, HL repair paging.** Tests on `run` with fakes: one hold sends nothing, leaves the cursor and writes count 1 and the reason; a second sends one page naming the deadline; a third sends nothing; two runs that raise send one page at the third's start, and a held third sends nothing more; a hold then a raise, and a raise then a hold, each send one; an undelivered page is sent by the next hold, from either point; an advance clears count and reason and drops an undelivered page, also when it exits 1 after a 429 or a delivered rebase; an empty universe, a retried-out meta and a refused meta are holds; a short manual run and a held lock write none of it; a connection lost at any database call after the lock ends the run with exit 1, no reconnect and nothing sent or written after it, for daily and manual runs; lost unnoticed during meta retries, it is caught by the round trip, so a run that has been replaced sends nothing; lost after a delivered page, in the start or the end write that follows it, the next start sends that page again, the documented repeat; a start that finds `unfinished` at 2 sends before it writes, shown by failing the write. On the clock: a hold followed by a successful two-slice catch-up at half rate never has beats more than 24 h apart; a run slowed to the 5 weight/min floor by repeated 429s, with retries exhausted and later slices expired, beats after every coin attempt, never reads stale while it runs, and sends no page as a first hold (mutation: no beat on a failed slice); a hold, then a run that dies before its start row, goes stale only when the next start is more than 36 h after the last beat, checked on both sides. In the collector image against a throwaway TimescaleDB, read from a second connection: start, beat, hold, start, advance, with `last_timestamp` moving only on the advance.
- **Failure mode.** A run dies before its start row commits: it isn't counted, so two bad days can read as one. The monitor pages once 36 h pass without a beat, if an active sentinel exists; a fresh install whose first run never commits its bootstrap has none, and nothing pages.
- **Failure mode.** The page isn't delivered: two holds would go unseen. The count is written one lower, so the next hold retries, and the run logs the failure.

## Open questions

- Q1: Is a page at about 19:30 UTC on the second day early enough, at the normal rate? Default: yes. About 11 h remain before the last loss-free run.
- Q2: Should later holds page again? Default: no. Once minutes are lost, the lost-span alert pages on its own.

## Chunks

- [ ] 1. `status.py`: two helpers, `beat_loop(conn, …)` setting `last_success` alone, and `record_loop_attempt(conn, …, count, reason)` setting `last_success`, `error_count` and `last_error`. Neither touches `last_timestamp` or the transaction → verify: the transaction-neutral test covers both, and a SQL pin shows the untouched columns
- [ ] 2. `hl_candles_repair.py`: the start row, the beat per coin, one function for every held end, the page at its two points, no reconnect once the lock is held, the round trip before a page → verify: the job and clock tests in the criterion, each mutation-checked; `test_failed_bootstrap_pages_before_its_anchor_reaches_the_cap` split into a first run that stops at once and one that is held after 27 h; `test_reconnect_without_the_lock_aborts` replaced by the lost-connection tests
- [ ] 3. `tests/integration/check_hl_candles_repair.py`: the sequence in the criterion → verify: run it in the collector image
- [ ] 4. Docs: `ARCHITECTURE.md` (loop heartbeat, the repair's Outcome), the `CANDLE_REPAIR` comment in `config.py`, the Paging line in `deploy/README.md` → verify: no text still says the sentinel records only success
- [ ] 5. Release, by the operator, as `deploy/README.md` § Code updates says: a minor version, built images for `hl-candles-repair` and `api`, `api` recreated, after a run that advanced → verify: the reported version; after the next run, the sentinel matches its log: count 0 and a new cursor, or count 1, a reason and the old cursor

Rollback: the same procedure to the previous tag. The old code reads only the cursor, and its next success clears the count. Until then a fresh `last_success` may be a beat, so check the cursor's age by hand.

## Reviews

- Plan review r1: RED · open 1 red, 3 yellow. A hold that ends at once, then a 13 h catch-up, passes the 36 h gate. Tried a 48 h gate. Also settled: which ends are holds, the sentinel's SPEC text, and the webhook's place outside the database retry.
- Plan review r2: RED · open 1 red, 2 yellow. A 429 halves the rate, so a successful catch-up can pass 48 h too. Replaced the gate change with in-run beats and a count written at the start. Mixed hold and crash sequences are now in the timing table, and the release step follows `deploy/README.md`.
- Plan review r3: YELLOW · open 0 red, 4 yellow. The state machine holds. Added the takeover check after a reconnect, the run that dies before its start row, the slowed second run, and the bootstrap timing. The exit rule would let these stand; they were fixed because the nightly rule merges only on GREEN.
- Plan review r4: YELLOW · open 0 red, 2 yellow. The takeover check moved into the reconnect path, so it guards every replay. The run that dies before its start row can also page from the monitor; now stated and tested.
- Plan review r5: YELLOW · open 0 red, 2 yellow. Stopped here: the nightly limit is five rounds.
- Open after r5: [MEDIUM] "Writes and reconnects": a run that lost its connection during meta retries can send its page before it finds that another run took over. [MEDIUM] same section: the (count, reason, cursor) comparison can mistake another run's start row for this run's own.
- After r5: ruling that a run doesn't resume after losing its database connection. Both open findings are answered by removing resumption.
- Plan review r6: YELLOW · open 0 red, 2 yellow. The ruling now covers every run once it holds the lock, with no exception before the first read or for manual runs, and the tests separate a connection lost before a page from one lost after it.
- Plan review r7: YELLOW · open 0 red, 0 yellow, 1 low. Added the test that failed and expired slices beat too.
- Plan review r8: GREEN · open 0 red, 0 yellow.
- Red fix attempts: the gate, 2/3, cleared in r3

## Log

- A gate on finish times alone is a dead end: no fixed value separates a slow catch-up from a dead job.
- Paused after r5. Ruling, 2027-01-01: a run that loses its database connection ends, and the next day's run recovers it. The takeover check is gone.
