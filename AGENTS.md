All timestamps UTC.
Parameterize all SQL.
Never commit .env.
Data integrity over speed.
Every tracked file is public, AGENTS, SPEC, TASKS and NOTES included, and so are commit messages. Nothing private goes in: no server IPs, hostnames, SSH aliases or key names; no names of other private projects; no money amounts; no strategy rationale; no personal details or locations. Downstream consumers are "a backtester".

# crypto-data-warehouse — Centralized OHLCV Data Service

Shared candle infrastructure. Historical data warehouse, not a live feed proxy — live systems keep their own real-time feeds.

**Repo:** `origin` = github.com/holarchic/crypto-data-warehouse, MIT open source. Check the diff and commit messages against the top-of-file rule before pushing.

## Quick Reference

```bash
docker compose up -d db && ./scripts/migrate.sh && docker compose up -d   # Start: db, migrations, services
docker compose --profile discovery run --rm discovery
docker compose logs -f api                        # Tail one service
curl http://localhost:8000/health                 # API health
uv run ruff check . && uv run pytest -x -q        # Pre-commit
```

Full ops + API + prod commands in `deploy/README.md`.

## Scope

- **Historical warehouse**, not a live feed. Consumers keep their own real-time WSS/REST.
- **6 CEXs/DEXs active** (Binance, Bybit, OKX, Coinbase, HyperLiquid, dYdX). Tier 2 exchanges + Lighter/Kraken per `SPEC.md`.
- **Canonical symbol format**: ccxt-normalized (`BTC/USDT:USDT`), with `asset_id` as canonical base (`BTC`, `ETH`).

## Conventions

- All timestamps UTC, candle-open time.
- Symbol format: ccxt-normalized (`BTC/USDT:USDT`); `asset_id` is canonical base (`BTC`).
- `INSERT ON CONFLICT DO NOTHING` for idempotent writes.
- Parameterize all SQL — no string interpolation.
- kebab-case for files, snake_case for Python.
- Functions over classes. Guard clauses, early returns.

## Boundaries

- **SPEC.md is authoritative** for exchange list and data sources. Do not re-document in other files.
- **Never write directly to the prod DB from a local shell.** Use API reads. A schema change is a new `db/migrations/NNN-<name>.sql`, applied on the server by `scripts/migrate.sh`; `db/init.sql` is frozen at the 001–013 baseline.

## Deploy

- **Server checkout:** tracks `origin/main` over HTTPS; the repo is public, so fetching needs no key.
- **Code updates never touch the db container.** On the server: `git pull` → `build` only the services whose code/config changed (incl. profile one-shots `discovery`/`liquidations-hl`/`hl-candles-repair` — they bake `collector/` + `exchanges.yaml`) → `up -d --no-deps <svc…>`.
- **Every server compose command takes the prod override:** `docker compose -f docker-compose.yml -f docker-compose.prod.yml …` — it carries collector log rotation and memory limits, and a bare `up -d` recreate drops them. In a zsh script hold it in an array (`DC=(docker compose -f …)`, run `"${DC[@]}"`), never a scalar.
- Deploy mid-interval (e.g. xx:20–xx:40), away from the 00/08/16 UTC funding settlements.
- **One release version, tagged at each deploy.** `pyproject.toml` holds it and the API reports it; nothing else carries its own (SPEC's frontmatter versions the document, not the software). A deploy that rebuilds images bumps it (minor for a feature, patch for a fix) and tags the deployed commit `vX.Y.Z`, so a rollback has a tag to rebuild to.
- Restart the HyperLiquid collector only outside a repair run: not while `hl-candles-repair` is running (`docker ps`), not within 1 min of its exit, and not from 06:15 until the 06:30 cron run exits. Its first funding poll runs at once and reads only due pairs, one ≤ 21-weight `fundingHistory` call per 18 h a pair is behind; a restart between :10 and the next hour finds few due, any other nearly all ~177. It shares HL's per-IP weight budget with the repair.
- `deploy/deploy.sh` is for fresh installs / full redeploys only: its `compose pull db` + stack-wide `up -d` can recreate the db onto a moved `latest-pg16`.

## References

- `README.md` — public overview (what it collects, quick start, API, limits)
- `SPEC.md` — full specification (authoritative for data sources)
- `ARCHITECTURE.md` — components, data flow, data model (candles, collection_status, funding_rates, open_interest)
- `TASKS.md` — open work, most important first
- `NOTES.md` — dated decisions and outcomes, newest first
- `deploy/README.md` — environment, local dev, API queries, production, firewall, cron
- `collector/exchanges.yaml` — exchange + timeframe + discovery definitions
- `collector/symbols.py` — `asset_id` normalization rules
