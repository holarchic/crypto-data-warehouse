# Tasks

<!-- NOW-START -->
## Now

- Next:  T-012.3 — one watched move-to-volume run, all tables (0 pending chunks on 12-11) → MOVE: DONE
- Soon:  T-018.1 — pick tailnet (Tailscale vs WireGuard/Headscale), join the server + consumers, bind api to the tailnet IP
- Later:
         T-038.3 — Deploy v0.28.0 (due-only funding at :10), read 72 h of Bybit errors vs done; a miss → s… (see T-NNN)
         T-039.1 — Design: a sentinel beat per finished repair run; page on 2 straight non-advances, not the 36 h floor

<!-- NOW-END -->

## Tasks
### T-012 — Capacity check: DB size + growth trajectory · P2
  done: heavy non-1m hypertables moved onto the `ts_1m` volume; root headroom durable
- [ ] .3 one watched move-to-volume run, all tables (0 pending chunks on 12-11) → MOVE: DONE
### T-018 — Private API access over Tailscale (or similar) · P2
  done: API reachable only over the tailnet; no public inbound except SSH
- [ ] .1 pick tailnet (Tailscale vs WireGuard/Headscale), join the server + consumers, bind api to the tailnet IP
### T-038 — Bybit 10006 rate-limit errors back under T-023's gates · P2
  done: Bybit "Too many visits" ≤ 3,208 per 72 h and no hour over 188, with 0 Bybit gaps
- [ ] .3 Deploy v0.28.0 (due-only funding at :10), read 72 h of Bybit errors vs done; a miss → step 2, Bybit limiter
### T-039 — HL repair holds page hourly for ~18 h though nothing is lost · P2
  done: a one-day repair hold sends no page; two runs without an advance page once
- [ ] .1 Design: a sentinel beat per finished repair run; page on 2 straight non-advances, not the 36 h floor
