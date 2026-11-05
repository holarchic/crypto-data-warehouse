#!/usr/bin/env bash
# scripts/move-to-volume.sql against a real TimescaleDB built from init.sql + ledger.sql, shaped like
# prod (ts_1m exists, candles_1m attached, every hypertable seeded with compressed and uncompressed
# chunks): placement after each pass, the PENDING date, integrity, a held lock, --stop during an item, an
# over-budget move cancelled mid-copy, measured reader and writer waits, a compression race, a lost attachment, and
# placement through pg_dump/pg_restore. Runs outside pytest, from the project root, with Docker:
#
#     ./tests/integration/check_move_to_volume.sh
#
# Prints one line per check, exits non-zero on the first failure, and removes its containers.
# Takes a few minutes: one chunk is seeded past 100 MB compressed so the timings mean something.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
IMAGE=timescale/timescaledb:2.26.2-pg16
SQL_FILE="$ROOT/scripts/move-to-volume.sql"
WORK=$(mktemp -d)
CONTAINERS=()
DB=""

cleanup() {
    local c
    for c in "${CONTAINERS[@]}"; do
        docker rm -fv "$c" > /dev/null 2>&1 || echo "WARN could not remove container $c" >&2
    done
    rm -rf "$WORK"
}
trap cleanup EXIT

die() { echo "FAIL $*" >&2; exit 1; }
ok() { echo "ok   $*"; }

psql_in() { docker exec -i "$DB" psql -X -U candles -d candle_collector "$@"; }
# One value from the database, failing the check on a SQL error.
q() { psql_in -At -v ON_ERROR_STOP=1 "$@" || die "query failed: $*"; }
# The script under test; its output lands in $WORK/<name>.log, and its psql exit status is returned.
move() {
    local name=$1; shift
    local rc=0
    psql_in "$@" < "$SQL_FILE" > "$WORK/$name.log" 2>&1 || rc=$?
    return "$rc"
}
# The same, failing the check (with the log's tail) when psql fails.
run_move() { move "$@" || { tail -20 "$WORK/$1.log" >&2; die "$1: psql failed"; }; }
verdict() { grep -E '^MOVE: ' "$WORK/$1.log" || true; }
expect_verdict() {
    local got
    got=$(verdict "$1")
    [ "$got" = "$2" ] || { grep -B3 -A3 -m5 'ERROR' "$WORK/$1.log" >&2; tail -25 "$WORK/$1.log" >&2; die "$1: verdict '${got}', expected '$2'"; }
}

# Ready over TCP: the image's first-start init server listens on the socket only.
wait_ready() {
    for _ in $(seq 90); do
        docker exec "$1" pg_isready -q -h 127.0.0.1 -U candles && return 0
        sleep 2
    done
    die "$1 never accepted TCP connections"
}
make_tablespace() {
    docker exec "$1" sh -c 'mkdir -p /var/lib/postgresql/ts_1m && chown postgres:postgres /var/lib/postgresql/ts_1m'
    docker exec -i "$1" psql -X -q -U candles -d postgres -v ON_ERROR_STOP=1 \
        -c "CREATE TABLESPACE ts_1m LOCATION '/var/lib/postgresql/ts_1m'" > /dev/null
}
ts_bytes() { docker exec "$DB" du -sb /var/lib/postgresql/ts_1m | cut -f1; }
# The background scheduler would compress chunks on its own clock; every check drives it by hand.
pause_jobs() {
    q > /dev/null <<'SQL'
SELECT alter_job(job_id, scheduled => false) FROM timescaledb_information.jobs WHERE proc_name = 'policy_compression';
SQL
}

# Placement read independently of the script's view: every relation behind each chunk of a hypertable
# (heap, TOAST, TOAST index, indexes; the same for its compressed chunk) that is off ts_1m, one
# "<chunk> <part> <kind>" line each. Pass a WHERE fragment over (chunk, is_compressed) to narrow it.
off_ts() {
    q -v ht="$1" <<SQL
WITH ts AS (SELECT oid FROM pg_tablespace WHERE spcname = 'ts_1m'),
ch AS (
    SELECT inhrelid::regclass AS chunk, c.compressed_chunk_id IS NOT NULL AS is_compressed,
           (SELECT format('%I.%I', x.schema_name, x.table_name)::regclass FROM _timescaledb_catalog.chunk x
            WHERE x.id = c.compressed_chunk_id) AS comp
    FROM pg_inherits JOIN pg_class r ON r.oid = inhrelid
    JOIN _timescaledb_catalog.chunk c ON c.table_name = r.relname AND c.schema_name = r.relnamespace::regnamespace::text
    WHERE inhparent = :'ht'::regclass
), base AS (
    SELECT chunk, is_compressed, 'chunk' AS part, chunk::oid AS rel FROM ch
    UNION ALL SELECT chunk, is_compressed, 'compressed', comp::oid FROM ch WHERE comp IS NOT NULL
), obj AS (
    SELECT chunk, is_compressed, part, 'heap' AS kind, rel AS o FROM base
    UNION ALL SELECT chunk, is_compressed, part, CASE WHEN i.indisprimary THEN 'pk' ELSE 'index' END, i.indexrelid
        FROM base JOIN pg_index i ON i.indrelid = base.rel
    UNION ALL SELECT chunk, is_compressed, part, 'toast', c.reltoastrelid
        FROM base JOIN pg_class c ON c.oid = base.rel WHERE c.reltoastrelid <> 0
    UNION ALL SELECT chunk, is_compressed, part, 'toast index', i.indexrelid
        FROM base JOIN pg_class c ON c.oid = base.rel JOIN pg_index i ON i.indrelid = c.reltoastrelid
)
SELECT chunk || ' ' || part || ' ' || kind FROM obj JOIN pg_class p ON p.oid = obj.o
WHERE p.reltablespace <> (SELECT oid FROM ts) AND (${2:-true}) ORDER BY 1;
SQL
}
pk_on_ts() {
    q -v ht="$1" <<'SQL'
SELECT c.reltablespace = (SELECT oid FROM pg_tablespace WHERE spcname = 'ts_1m')
FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid WHERE i.indrelid = :'ht'::regclass AND i.indisprimary;
SQL
}
attached() { q -v ht="$1" <<< "SELECT 'ts_1m' = ANY (SELECT * FROM show_tablespaces(:'ht'));"; }
# Row count and an order-independent hash of every row, per hypertable.
TABLES="candles candles_1m funding_rates open_interest hl_asset_ctxs liquidations premium_index"
integrity() {
    local t
    for t in $TABLES; do
        printf '%s ' "$t"; q -c "SELECT count(*) || ' ' || coalesce(sum(hashtext(x::text)::bigint), 0) FROM $t x"
    done
}
# Assertions over the oracle queries above. Each captures its value first and fails on a failed query,
# so an error can't pass for an empty or matching result in any calling context.
expect_off() {  # expect_off <none|some> <hypertable> <where> <message>
    local out
    out=$(off_ts "$2" "$3") || die "$4: the placement query failed"
    case "$1" in
        none) [ -z "$out" ] || die "$4: $(head -3 <<< "$out")" ;;
        some) [ -n "$out" ] || die "$4" ;;
    esac
}
expect_eq() {  # expect_eq <expected> <message> <command...>
    local out
    out=$("${@:3}") || die "$2: the query failed"
    [ "$out" = "$1" ] || die "$2 (got '${out}')"
}
# Every hypertable's off-ts_1m relations, hashed: a placement snapshot.
placement() {
    local t out all=""
    for t in $TABLES; do
        out=$(off_ts "$t") || die "placement query failed for $t"
        all+="$out"$'\n'
    done
    md5sum <<< "$all"
}
# Timed statements in their own session (autocommit, one transaction each), in the background; any SQL
# error stops the loop. loop_max checks every statement ran and prints the longest (ms).
LOOP_PIDS=()
timed_loop() {  # timed_loop <name> <statement> <count>
    local name=$1 stmt=$2 n=$3
    {
        echo '\set ON_ERROR_STOP on'
        echo '\timing on'
        for _ in $(seq "$n"); do echo "$stmt"; echo '\! sleep 0.05'; done
    } > "$WORK/$name.sql"
    psql_in -q -At < "$WORK/$name.sql" > "$WORK/$name.out" 2>&1 &
    LOOP_PIDS+=($!)
}
# Wait until every named loop has timed a statement, so they overlap what runs next from its start.
loops_started() {
    local name
    for name in "$@"; do
        for _ in $(seq 100); do grep -q '^Time:' "$WORK/$name.out" 2> /dev/null && break; sleep 0.1; done
        grep -q '^Time:' "$WORK/$name.out" || die "$name: no statement ran: $(head -3 "$WORK/$name.out")"
    done
}
# Every loop still running, so it overlapped what just finished to its end; then reap them.
loops_outlasted() {
    local p
    for p in "${LOOP_PIDS[@]}"; do kill -0 "$p" 2> /dev/null || die "$1: a timed loop ended before it did; no overlap"; done
    for p in "${LOOP_PIDS[@]}"; do wait "$p" || die "$1: a timed loop failed"; done
    LOOP_PIDS=()
}
loop_max() {  # loop_max <name> <count>
    local samples
    samples=$(grep -c '^Time:' "$WORK/$1.out" || true)
    [ "$samples" = "$2" ] || die "$1: ${samples} of $2 statements succeeded: $(grep -m3 ERROR "$WORK/$1.out")"
    awk '/^Time:/ { t = $2 + 0; if (t > max) max = t } END { print max }' "$WORK/$1.out"
}
# The longest item of a kind in a script log (ms): the echoed statement, then its Time line.
item_ms() {
    local v
    v=$(awk -v pat="$2" '$0 ~ pat { s = 1; next } s && /^Time:/ { t = $2 + 0; if (t > max) max = t; s = 0; n++ } END { if (n) print max }' \
        "$WORK/$1.log")
    [ -n "$v" ] || die "$1: no timed item matching '$2'"
    echo "$v"
}
under() { awk -v a="$1" -v b="$2" 'BEGIN { exit !(a < b) }'; }

# --- The database ------------------------------------------------------------------------------------

mkdir -p "$WORK/init"
cp "$ROOT/db/init.sql" "$WORK/init/01-init.sql"
cp "$ROOT/db/ledger.sql" "$WORK/init/02-ledger.sql"
DB=cc-move-check
docker rm -fv "$DB" > /dev/null 2>&1 || true
docker run -d --name "$DB" -e POSTGRES_USER=candles -e POSTGRES_PASSWORD=check -e POSTGRES_DB=candle_collector \
    -v "$WORK/init:/docker-entrypoint-initdb.d:ro" "$IMAGE" > /dev/null
CONTAINERS+=("$DB")
wait_ready "$DB"
sleep 2
wait_ready "$DB"
make_tablespace "$DB"
pause_jobs
q -c "SELECT attach_tablespace('ts_1m', 'candles_1m')" > /dev/null

# Seed. candles: one chunk filled past 100 MB compressed (240 symbols x 1 minute x its whole week, random
# prices), the oldest, so it is the first move; sparse older weeks; the last ten days uncompressed.
# candles_1m: 110 daily chunks, older than 7 days compressed (on ts_1m from the attachment), and the
# current day dense enough for a ~70 MB chunk PK. The rest: 40 days at 5 minutes, older than 7 days
# compressed; funding hourly over 120 days in its 30-day chunks.
q -c "INSERT INTO candles VALUES ('binance','perp','S0','S0/USDT:USDT','S0USDT','5m', now() - interval '60 days', 1,1,1,1,1,NULL,NULL)" > /dev/null
big_start=$(q -c "SELECT range_start FROM timescaledb_information.chunks WHERE hypertable_name = 'candles' ORDER BY range_start LIMIT 1")
big_end=$(q -c "SELECT range_end FROM timescaledb_information.chunks WHERE hypertable_name = 'candles' ORDER BY range_start LIMIT 1")
q -v s="$big_start" -v e="$big_end" > /dev/null <<'SQL'
INSERT INTO candles
SELECT 'binance', 'perp', 'S' || n, 'S' || n || '/USDT:USDT', 'S' || n || 'USDT', '5m', g,
       random(), random(), random(), random(), random(), random(), NULL
FROM generate_series(1, 240) n, generate_series(:'s'::timestamptz, :'e'::timestamptz - interval '1 minute', interval '1 minute') g
ON CONFLICT DO NOTHING;
INSERT INTO candles
SELECT 'binance', 'perp', 'BTC', 'BTC/USDT:USDT', 'BTCUSDT', '5m', g, random(), 2, 0.5, 1.5, 10, NULL, NULL
FROM generate_series(now() - interval '45 days', now(), interval '5 minutes') g;
INSERT INTO candles_1m
SELECT 'binance', 'perp', 'BTC', 'BTC/USDT:USDT', 'BTCUSDT', '1m', g, 1, 2, 0.5, 1.5, 10, NULL, NULL
FROM generate_series(date_trunc('day', now()) - interval '110 days', date_trunc('day', now()) - interval '1 minute', interval '1 hour') g;
INSERT INTO candles_1m
SELECT 'binance', 'perp', 'A' || n, 'A' || n || '/USDT:USDT', 'A' || n || 'USDT', '1m', g, 1, 2, 0.5, 1.5, 10, NULL, NULL
FROM generate_series(1, 1000) n, generate_series(date_trunc('day', now()), date_trunc('day', now()) + interval '1000 minutes', interval '1 minute') g;
INSERT INTO funding_rates
SELECT 'binance', a, a || '/USDT:USDT', g, 0.0001, NULL, 1
FROM unnest(ARRAY['BTC', 'ETH']) a, generate_series(now() - interval '120 days', now(), interval '1 hour') g;
INSERT INTO open_interest
SELECT 'binance', a, a || '/USDT:USDT', g, random(), random()
FROM unnest(ARRAY['BTC', 'ETH', 'SOL']) a, generate_series(now() - interval '40 days', now(), interval '5 minutes') g;
INSERT INTO hl_asset_ctxs
SELECT a, a, g, random(), random(), random(), random(), random(), random(), random(), random(), random(), random()
FROM unnest(ARRAY['BTC', 'ETH']) a, generate_series(now() - interval '40 days', now(), interval '5 minutes') g;
INSERT INTO premium_index
SELECT 'binance', a, a || '/USDT:USDT', a || 'USDT', g, random(), random(), random(), random()
FROM unnest(ARRAY['BTC', 'ETH']) a, generate_series(now() - interval '40 days', now(), interval '5 minutes') g;
INSERT INTO liquidations (timestamp, venue, grade, asset_id, px, sz, oid, tid)
SELECT g, 'hyperliquid', 'a', a, random(), random(), (extract(epoch FROM g))::bigint, 1
FROM unnest(ARRAY['BTC', 'ETH']) a, generate_series(now() - interval '40 days', now(), interval '5 minutes') g;
SELECT count(compress_chunk(c)) FROM timescaledb_information.hypertables h,
     LATERAL show_chunks(format('%I.%I', h.hypertable_schema, h.hypertable_name)::regclass, older_than => interval '7 days') c;
SQL
big_chunk=$(q -c "SELECT c FROM show_chunks('candles') c ORDER BY 1 LIMIT 1")
big_total_mb=$(q -c "SELECT (sum(pg_total_relation_size(r)) / 1e6)::int FROM (SELECT format('%I.%I', schema_name, table_name)::regclass r FROM _timescaledb_catalog.chunk WHERE id = (SELECT compressed_chunk_id FROM _timescaledb_catalog.chunk WHERE format('%I.%I', schema_name, table_name)::regclass = '$big_chunk'::regclass)) x")
[ "$big_total_mb" -ge 100 ] || die "the big candles chunk is ${big_total_mb} MB compressed, not >= 100"
toast_bytes=$(q -c "SELECT sum(pg_relation_size(c.reltoastrelid)) FROM _timescaledb_catalog.chunk x JOIN pg_class c ON c.oid = format('%I.%I', x.schema_name, x.table_name)::regclass WHERE c.relname LIKE 'compress_hyper_%' AND c.reltoastrelid <> 0")
[ "$toast_bytes" -gt 0 ] || die "no compressed chunk has TOAST data; the TOAST checks would be vacuous"
active_pk_mb=$(q -c "SELECT (pg_relation_size(i.indexrelid) / 1e6)::int FROM pg_index i WHERE i.indisprimary AND i.indrelid = (SELECT c FROM show_chunks('candles_1m') c ORDER BY 1 DESC LIMIT 1)")
[ "$active_pk_mb" -ge 50 ] || die "the active candles_1m chunk PK is ${active_pk_mb} MB, not >= 50"
chunks_1m=$(q -c "SELECT count(*) FROM show_chunks('candles_1m')")
[ "$chunks_1m" -ge 100 ] || die "candles_1m has ${chunks_1m} chunks, not >= 100"
expect_off none candles_1m "part = 'compressed' OR kind <> 'pk'" "candles_1m is not in prod's shape (only its PKs off ts_1m)"
# The harness itself: a failing oracle query must fail an assertion, not pass as an empty result.
if (expect_off none no_such_table true "self-check") 2> /dev/null; then die "a failing placement query passed an assertion"; fi
ok "harness: a failing placement query fails its assertion"
ok "seeded: big candles chunk ${big_total_mb} MB compressed, TOAST ${toast_bytes} B, candles_1m ${chunks_1m} chunks, active PK ${active_pk_mb} MB"
integrity > "$WORK/integrity.before"

# --- 1. Dry run --------------------------------------------------------------------------------------

before=$(placement)
run_move dry -v dry_run=true
expect_verdict dry "MOVE: INCOMPLETE"
after=$(placement)
[ "$after" = "$before" ] || die "dry run changed placement"
! grep -qE '^(SELECT move_chunk|ALTER INDEX|SELECT attach_tablespace)' "$WORK/dry.log" || die "dry run issued an item"
expect_eq f "dry run attached candles" attached candles
ok "dry run: INCOMPLETE, no item issued, placement unchanged"

docker exec "$DB" pg_dump -U candles --format=custom --compress=0 candle_collector > "$WORK/pre-move.dump" 2> /dev/null
[ -s "$WORK/pre-move.dump" ] || die "pre-move dump is empty"

# --- 6. --stop during an item: the big chunk's move waits on a held lock --------------------------------

( psql_in -q -c "BEGIN; LOCK TABLE $big_chunk IN ACCESS SHARE MODE; SELECT pg_sleep(30); COMMIT;" > /dev/null 2>&1 ) &
locker=$!
sleep 1
move stopped -v only=candles -v lock_wait=60s &
mover=$!
waiting=""
for _ in $(seq 100); do
    waiting=$(q -c "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'move-to-volume' AND query LIKE 'SELECT move_chunk%' AND wait_event_type = 'Lock'")
    [ "$waiting" = 1 ] && break
    sleep 0.1
done
[ "$waiting" = 1 ] || die "--stop: the big move never waited on the held lock"
move stop -v stop=true || { tail -20 "$WORK/stop.log" >&2; die "--stop: the stop run failed"; }
expect_verdict stop "MOVE: STOPPED"
rc=0; wait "$mover" || rc=$?
[ "$rc" = 2 ] || die "--stop: the stopped run's psql exited ${rc}, not 2 (lost connection)"
[ -z "$(verdict stopped)" ] || die "--stop: the stopped run printed a verdict"
[ "$(grep -c '^SELECT move_chunk' "$WORK/stopped.log")" = 1 ] || die "--stop: a later item started"
expect_off some candles "chunk = '$big_chunk'::regclass AND part = 'compressed' AND kind = 'heap'" "--stop: the big chunk moved"
q -c "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE query LIKE 'BEGIN; LOCK TABLE%' AND pid <> pg_backend_pid()" > /dev/null
wait "$locker" 2> /dev/null || true
integrity | cmp -s - "$WORK/integrity.before" || die "--stop: rows changed"
ok "--stop during an item: it rolled back, no later item started, psql exit 2, no verdict"

# --- 8. Over budget mid-copy, then the measured moves ---------------------------------------------------

ts_before=$(ts_bytes)
run_move overbudget -v only=candles -v move_budget=50ms
expect_verdict overbudget "MOVE: INCOMPLETE"
grep -A3 -F "SELECT move_chunk(chunk => '$big_chunk'" "$WORK/overbudget.log" | grep -q 'canceling statement due to statement timeout' \
    || die "over budget: the big chunk's move was not cancelled by its budget"
expect_off some candles "chunk = '$big_chunk'::regclass AND part = 'compressed' AND kind = 'heap'" "over budget: the big chunk moved"
big_rows=$(q -c "SELECT count(*) FROM candles WHERE timestamp >= '$big_start' AND timestamp < '$big_end'")
[ "$big_rows" -gt 2000000 ] || die "over budget: the big chunk reads ${big_rows} rows"
integrity | cmp -s - "$WORK/integrity.before" || die "over budget: rows changed"
# Whatever smaller chunk moves got through count toward ts_1m's growth; the cancelled copy must add nothing.
ts_moved=$(q <<'SQL'
SELECT coalesce(sum(pg_total_relation_size(r.oid)), 0)
FROM _timescaledb_catalog.chunk x JOIN pg_class r ON r.oid = format('%I.%I', x.schema_name, x.table_name)::regclass
WHERE r.reltablespace = (SELECT oid FROM pg_tablespace WHERE spcname = 'ts_1m')
  AND x.hypertable_id IN (SELECT id FROM _timescaledb_catalog.hypertable WHERE table_name = 'candles'
                          UNION SELECT compressed_hypertable_id FROM _timescaledb_catalog.hypertable WHERE table_name = 'candles');
SQL
)
ts_after=$(ts_bytes)
under $(( ts_after - ts_before )) $(( ts_moved + 8388608 )) \
    || die "over budget: ts_1m grew $(( ts_after - ts_before )) bytes for ${ts_moved} bytes of moved candles chunks; the cancelled copy left files"
ok "over budget: the big move was cancelled mid-copy and rolled back, readable, no files left, INCOMPLETE"

newest_candle=$(q -c "SELECT max(timestamp) FROM candles WHERE symbol = 'BTC/USDT:USDT'")
timed_loop read_big "SELECT count(*) FROM candles WHERE timestamp >= '$big_start' AND timestamp < '$big_start'::timestamptz + interval '1 hour';" 300
timed_loop write_active "INSERT INTO candles VALUES ('binance','perp','W','W/USDT:USDT','WUSDT','5m', '$newest_candle'::timestamptz - random() * interval '1 day', 1,1,1,1,1,NULL,NULL) ON CONFLICT DO NOTHING;" 300
loops_started read_big write_active
run_move candles -v only=candles
loops_outlasted "measured candles"
move_ms=$(item_ms candles '^SELECT move_chunk')
expect_off none candles "is_compressed" "measured candles: a compressed chunk is still off ts_1m"
under "$move_ms" 120000 || die "measured candles: the longest move took ${move_ms} ms, over its 120 s budget"
read_ms=$(loop_max read_big 300)
write_ms=$(loop_max write_active 300)
under "$read_ms" "$(( ${move_ms%.*} + 2000 ))" || die "measured candles: a reader of the moving chunk waited ${read_ms} ms (move ${move_ms} ms)"
under "$write_ms" 1000 || die "measured candles: a writer of another chunk waited ${write_ms} ms"
ok "compressed move: longest ${move_ms} ms; reader of that chunk ${read_ms} ms; writer of another chunk ${write_ms} ms"

newest_1m=$(q -c "SELECT max(timestamp) FROM candles_1m")
timed_loop read_1m "SELECT count(*) FROM candles_1m WHERE timestamp > '$newest_1m'::timestamptz - interval '10 minutes';" 300
timed_loop write_1m "INSERT INTO candles_1m VALUES ('binance','perp','W','W/USDT:USDT','WUSDT','1m', '$newest_1m'::timestamptz - random() * interval '10 hours', 1,1,1,1,1,NULL,NULL) ON CONFLICT DO NOTHING;" 300
loops_started read_1m write_1m
run_move pks -v only=candles_1m
loops_outlasted "measured PKs"
pk_ms=$(item_ms pks '^ALTER INDEX _timescaledb_internal')
table_pk_ms=$(item_ms pks '^ALTER INDEX candles_1m_pkey')
expect_eq t "measured PKs: the candles_1m PK is off ts_1m" pk_on_ts candles_1m
expect_off none candles_1m true "measured PKs: candles_1m still has relations off ts_1m"
under "$pk_ms" 30000 || die "measured PKs: the longest chunk PK move took ${pk_ms} ms, over 30 s"
under "$table_pk_ms" 10000 || die "measured PKs: the hypertable PK step took ${table_pk_ms} ms, over 10 s"
read_ms=$(loop_max read_1m 300)
write_ms=$(loop_max write_1m 300)
under "$write_ms" "$(( ${pk_ms%.*} + 2000 ))" || die "measured PKs: an active-chunk writer waited ${write_ms} ms (PK move ${pk_ms} ms)"
under "$read_ms" "$(( ${pk_ms%.*} + 2000 ))" || die "measured PKs: an active-chunk reader waited ${read_ms} ms (PK move ${pk_ms} ms)"
ok "PK moves: longest chunk PK ${pk_ms} ms (active ${active_pk_mb} MB), hypertable PK ${table_pk_ms} ms over ${chunks_1m} chunks; writer ${write_ms} ms, reader ${read_ms} ms"

# A statement waits on the hypertable-PK step no longer than the step holds its locks.
under "$table_pk_ms" 2000 || die "the hypertable PK step over ${chunks_1m} chunks took ${table_pk_ms} ms, over 2 s"
ok "hypertable PK step over ${chunks_1m} chunks: ${table_pk_ms} ms, which bounds any reader's or writer's wait on it"

# --- 2 and 5. Run 1, with a lock held on one compressed chunk ----------------------------------------

integrity > "$WORK/integrity.run1"
held=$(q -c "SELECT c FROM show_chunks('premium_index') c ORDER BY 1 LIMIT 1")
( psql_in -q -c "BEGIN; LOCK TABLE $held IN ACCESS SHARE MODE; SELECT pg_sleep(12); COMMIT;" > /dev/null 2>&1 ) &
locker=$!
sleep 1
run_move run1-held -v lock_wait=1s
expect_verdict run1-held "MOVE: INCOMPLETE"
grep -q 'canceling statement due to lock timeout' "$WORK/run1-held.log" || die "run 1 (held): no lock timeout"
expect_off some premium_index "chunk = '$held'::regclass" "run 1 (held): the locked chunk moved"
expect_off none premium_index "is_compressed AND chunk <> '$held'::regclass" "run 1 (held): other premium_index chunks did not move"
wait "$locker"
ok "held lock: that item timed out, the rest moved, INCOMPLETE"

run_move run1
# The latest pending chunk: an uncompressed chunk created before the attachment, compressible a day after
# range_end + compress_after (7 days on every table).
funding_date=$(q -c "SELECT to_char(max(range_end) + interval '8 days', 'YYYY-MM-DD') FROM timescaledb_information.chunks WHERE hypertable_name <> 'candles_1m' AND NOT is_compressed")
expect_verdict run1 "MOVE: PENDING ${funding_date}"
for t in $TABLES; do
    expect_eq t "run 1: ${t} is not attached" attached "$t"
    expect_off none "$t" "is_compressed" "run 1: ${t} has a compressed chunk off ts_1m"
    stray=$(off_ts "$t" "NOT is_compressed") || die "run 1: the placement query failed for ${t}"
    for c in $(awk '{print $1}' <<< "$stray" | sort -u); do
        expect_eq t "run 1: ${t} ${c} is partly moved" q -c "SELECT reltablespace = 0 FROM pg_class WHERE oid = '$c'::regclass"
    done
done
for t in candles funding_rates open_interest hl_asset_ctxs premium_index; do
    expect_eq f "run 1: ${t}'s PK moved while it has pending chunks" pk_on_ts "$t"
done
expect_eq t "run 1: candles_1m's PK is off ts_1m" pk_on_ts candles_1m
sed -n '/^=== Pending chunks/,/^===/p' "$WORK/run1.log" | grep -q '_hyper_' || die "run 1: no pending chunk listed"
integrity | cmp -s - "$WORK/integrity.run1" || die "run 1: rows changed"
ok "run 1: every compressed chunk whole on ts_1m, pending chunks untouched, PENDING ${funding_date}, rows unchanged"

# --- 3 and 7. A new chunk, and a compression racing a run -------------------------------------------

q -c "INSERT INTO open_interest VALUES ('binance','BTC','BTC/USDT:USDT', now() + interval '15 days', 1, 1)" > /dev/null
new=$(q -c "SELECT c FROM show_chunks('open_interest') c ORDER BY 1 DESC LIMIT 1")
expect_eq "$new chunk pk" "new chunk: placement" off_ts open_interest "chunk = '$new'::regclass"
q -c "SELECT compress_chunk('$new')" > /dev/null
expect_eq "$new chunk pk" "new chunk: compressed placement" off_ts open_interest "chunk = '$new'::regclass"
ok "new chunk after the attachment: heap and indexes on ts_1m (PK follows the hypertable's), compresses onto ts_1m"

q -c "INSERT INTO open_interest VALUES ('binance','BTC','BTC/USDT:USDT', now() + interval '22 days', 1, 1)" > /dev/null
racing=$(q -c "SELECT c FROM show_chunks('open_interest') c ORDER BY 1 DESC LIMIT 1")
( psql_in -q -v ON_ERROR_STOP=1 -c "BEGIN; SELECT compress_chunk('$racing'); SELECT pg_sleep(8); COMMIT;" > "$WORK/race.log" 2>&1 ) &
racer=$!
sleep 1
run_move race -v lock_wait=1s
expect_verdict race "MOVE: INCOMPLETE"
expect_off none open_interest "chunk = '$new'::regclass" "race: the earlier new chunk's PK did not move"
wait "$racer" || die "race: the compression failed: $(cat "$WORK/race.log")"
run_move after-race
expect_verdict after-race "MOVE: PENDING ${funding_date}"
expect_off none open_interest "chunk = '$racing'::regclass" "after race: the raced chunk is off ts_1m"
ok "compression race: the raced item waited out, INCOMPLETE; after the compression a rerun placed it"

# --- 4. Pass 2: the pending chunks compress, then move -------------------------------------------------

q > /dev/null <<'SQL'
SELECT count(compress_chunk(c, if_not_compressed => true)) FROM timescaledb_information.hypertables h,
     LATERAL show_chunks(format('%I.%I', h.hypertable_schema, h.hypertable_name)::regclass) c;
SQL
integrity > "$WORK/integrity.pass2"
run_move run2
expect_verdict run2 "MOVE: DONE"
for t in $TABLES; do
    expect_off none "$t" true "run 2: ${t} has relations off ts_1m"
done
for t in candles candles_1m funding_rates open_interest hl_asset_ctxs premium_index; do
    expect_eq t "run 2: ${t}'s PK is off ts_1m" pk_on_ts "$t"
done
integrity | cmp -s - "$WORK/integrity.pass2" || die "run 2: rows changed"
run_move run3
expect_verdict run3 "MOVE: DONE"
! grep -qE '^(SELECT move_chunk|ALTER INDEX)' "$WORK/run3.log" || die "run 3 issued an item"
q -c "INSERT INTO candles VALUES ('binance','perp','BTC','BTC/USDT:USDT','BTCUSDT','5m', now() + interval '30 days', 1,1,1,1,1,NULL,NULL)" > /dev/null
newest=$(q -c "SELECT c FROM show_chunks('candles') c ORDER BY 1 DESC LIMIT 1")
expect_off none candles "chunk = '$newest'::regclass" "after DONE: a new chunk has relations off ts_1m"
ok "pass 2: DONE, every relation and hypertable PK on ts_1m, rows unchanged; run 3 issues nothing; a new chunk lands whole on ts_1m"

# --- 8b. A lost attachment ------------------------------------------------------------------------------

q -c "SELECT detach_tablespace('ts_1m', 'premium_index')" > /dev/null
run_move detached -v dry_run=true
expect_verdict detached "MOVE: INCOMPLETE"
run_move reattach
expect_verdict reattach "MOVE: DONE"
expect_eq t "reattach: premium_index is not attached" attached premium_index
ok "lost attachment: INCOMPLETE, and a run attaches it again"

# --- 9. Through pg_dump/pg_restore ------------------------------------------------------------------

docker exec "$DB" pg_dump -U candles --format=custom --compress=0 candle_collector > "$WORK/post-move.dump" 2> /dev/null
integrity > "$WORK/integrity.post"
# restore_into <container> <dump>: a fresh target like the drill's. The caller registers the container for
# cleanup and points DB at it.
restore_into() {
    local name=$1
    docker rm -fv "$name" > /dev/null 2>&1 || true
    docker run -d --name "$name" -e POSTGRES_USER=candles -e POSTGRES_PASSWORD=check -v "$WORK:/work:ro" "$IMAGE" > /dev/null
    wait_ready "$name"; sleep 2; wait_ready "$name"
    make_tablespace "$name"
    docker exec -i "$name" psql -X -q -U candles -d postgres -v ON_ERROR_STOP=1 -c 'CREATE DATABASE candle_collector TEMPLATE template0' > /dev/null
    docker exec -i "$name" psql -X -q -U candles -d candle_collector -v ON_ERROR_STOP=1 \
        -c 'CREATE EXTENSION timescaledb' -c 'SELECT timescaledb_pre_restore()' > /dev/null
    docker exec "$name" pg_restore -U candles -d candle_collector --exit-on-error "/work/$2" \
        || die "restore of $2 failed"
    docker exec -i "$name" psql -X -q -U candles -d candle_collector -v ON_ERROR_STOP=1 -c 'SELECT timescaledb_post_restore()' > /dev/null
}
CONTAINERS+=(cc-move-check-post)
restore_into cc-move-check-post post-move.dump
DB=cc-move-check-post
pause_jobs
run_move restored-post -v dry_run=true
expect_verdict restored-post "MOVE: DONE"
integrity | cmp -s - "$WORK/integrity.post" || die "restored post-move: rows differ"
q -c "INSERT INTO open_interest VALUES ('binance','BTC','BTC/USDT:USDT', now() + interval '40 days', 1, 1)" > /dev/null
newest=$(q -c "SELECT c FROM show_chunks('open_interest') c ORDER BY 1 DESC LIMIT 1")
expect_off none open_interest "chunk = '$newest'::regclass" "restored post-move: a new chunk has relations off ts_1m"
ok "post-move dump restored: DONE, rows equal, a new chunk lands whole on ts_1m"

CONTAINERS+=(cc-move-check-pre)
restore_into cc-move-check-pre pre-move.dump
DB=cc-move-check-pre
pause_jobs
integrity | cmp -s - "$WORK/integrity.before" || die "restored pre-move: rows differ"
# pg_restore leaves the attachment id sequence at its start, behind candles_1m's restored attachment.
expect_eq t "restored pre-move: the attachment id sequence is not behind; the collision check would be vacuous" \
    q -c "SELECT (SELECT CASE WHEN is_called THEN last_value + 1 ELSE last_value END FROM _timescaledb_catalog.tablespace_id_seq) <= max(id) FROM _timescaledb_catalog.tablespace"
pre_date=$(q -c "SELECT to_char(max(range_end) + interval '8 days', 'YYYY-MM-DD') FROM timescaledb_information.chunks WHERE hypertable_name <> 'candles_1m' AND NOT is_compressed")
run_move restored-pre
expect_verdict restored-pre "MOVE: PENDING ${pre_date}"
for t in $TABLES; do
    expect_off none "$t" "is_compressed" "restored pre-move: ${t} has a compressed chunk off ts_1m"
done
integrity | cmp -s - "$WORK/integrity.before" || die "restored pre-move: rows changed by the move"
ok "pre-move dump restored (attachment id sequence behind), then moved in one run: PENDING ${pre_date}, compressed chunks on ts_1m, rows unchanged"

echo "all move-to-volume checks passed"
