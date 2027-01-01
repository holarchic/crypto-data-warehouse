## Status — 2027-01-01

Collection, the read API and nightly offsite backups worked at the December server checks, and the API reported v0.27.0 on 2026-12-24. In progress: v0.28.0 (due-only funding polls) is released but was not deployed at that check, the last move-to-volume run had not started, and quieter paging for the HL repair (T-039) has a design in review. Blocked: T-038's 72 h error count waits on the v0.28.0 deploy, and T-039's design on David's answer about dropped database connections.

## Tasks

### T-012 — Capacity check: DB size + growth trajectory · P2
for: user · src: user · done: heavy non-1m hypertables moved onto the `ts_1m` volume; root headroom durable
- [ ] .3 one watched move-to-volume run, all tables (0 pending chunks on 12-11) → MOVE: DONE

### T-018 — Private API access over Tailscale (or similar) · P2
for: user · src: user · done: API reachable only over the tailnet; no public inbound except SSH
- [ ] .1 pick tailnet (Tailscale vs WireGuard/Headscale), join the server + consumers, bind api to the tailnet IP

### T-038 — Bybit 10006 rate-limit errors back under T-023's gates · P2
for: user · src: you · done: Bybit "Too many visits" ≤ 3,208 per 72 h and no hour over 188, with 0 Bybit gaps
- [ ] .3 Deploy v0.28.0 (due-only funding at :10), read 72 h of Bybit errors vs done; a miss → step 2, Bybit limiter

### T-039 — HL repair holds page hourly for ~18 h though nothing is lost · P2
for: user · src: you · done: a one-day repair hold sends no page; two runs without an advance page once
- [ ] .1 Design: `plans/hl-repair-paging.md`, paused after review round 5; David decides whether a run resumes after losing its database connection
- [ ] .2 Build it, its SPEC edit first
