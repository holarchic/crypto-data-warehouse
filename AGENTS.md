# crypto-data-warehouse — historical candle, funding and open-interest data service

**Phase:** running

## Rules

1. All timestamps are UTC, candle-open time.
2. Parameterize all SQL. No string interpolation.
3. Never commit `.env`.
4. Data integrity over speed.
5. Every tracked file, commit message and pull request branch is public. Keep out server IPs, hostnames, SSH aliases, key names, other private projects, money amounts, strategy rationale, personal details and locations. Downstream consumers are "a backtester".
6. Never write directly to the prod DB from a local shell: use API reads. A schema change is a new `db/migrations/NNN-<name>.sql`, applied on the server by `scripts/migrate.sh`.
7. Never push to `main`: open a pull request. Check the diff and commit messages against rule 5 first.

## Run and test

```bash
docker compose up -d db && ./scripts/migrate.sh && docker compose up -d   # start: db, migrations, services
docker compose --profile discovery run --rm discovery
docker compose logs -f api                        # tail one service
curl http://localhost:8000/health                 # API health
uv run ruff check . && uv run pytest -x -q        # before each commit
```

## Where things are

- `README.md`: public overview, quick start, API, limits
- `SPEC.md`: full specification; the only authority for the exchange list and data sources, so don't restate them elsewhere
- `ARCHITECTURE.md`: scope, components, data flow, data model
- `CONTRIBUTING.md`: code conventions, schema changes, adding an exchange
- `deploy/README.md`: environment, API queries, production commands, deploy and restart rules, cron, backups
- `TASKS.md`: status and open work
- `NOTES.md`: decisions and outcomes; longer versions in `archive/notes-2026.md`
- `collector/exchanges.yaml`: exchange, timeframe and discovery definitions
- `collector/symbols.py`: `asset_id` normalization rules
