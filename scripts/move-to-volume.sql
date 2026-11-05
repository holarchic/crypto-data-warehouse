-- Places every hypertable on the volume tablespace (default ts_1m): run by scripts/move-to-volume.sh.
-- Variables (psql -v): ts, only (one hypertable for steps 1-4, '' for all), dry_run, stop, lock_wait,
-- and the execution budgets move_budget, pk_budget and table_pk_budget (statement_timeout values). Idempotent: each run moves what is left and reports placement read
-- from the catalog, ending in exactly one line `MOVE: DONE`, `MOVE: PENDING <date>`, `MOVE: INCOMPLETE`
-- or, for a stop request, `MOVE: STOPPED`.
--
-- Each move is one autocommit statement issued by \gexec. ON_ERROR_STOP is off only around a generating
-- query and its \gexec, so a lock timeout, a budget overrun or any other failure there rolls back that
-- item alone and the report shows it as left. Everything else (preflight, the views, each budget, the
-- sequence repair, the report) runs with ON_ERROR_STOP on and fails the run.
\set ON_ERROR_STOP on
\set AUTOCOMMIT on
\if :{?ts} \else \set ts ts_1m \endif
\if :{?only} \else \set only '' \endif
\if :{?dry_run} \else \set dry_run false \endif
\if :{?stop} \else \set stop false \endif
\if :{?lock_wait} \else \set lock_wait 5s \endif
\if :{?move_budget} \else \set move_budget 120s \endif
\if :{?pk_budget} \else \set pk_budget 30s \endif
\if :{?table_pk_budget} \else \set table_pk_budget 10s \endif

\if :stop
-- End a running move session: its current item rolls back, and psql exits on the lost connection, so
-- no later item starts.
SELECT count(pg_terminate_backend(pid)) AS terminated
FROM pg_stat_activity WHERE application_name = 'move-to-volume' AND pid <> pg_backend_pid();
-- pg_stat_activity is snapshotted once per transaction, so each look clears the snapshot first.
DO $$
BEGIN
    FOR _ IN 1..60 LOOP
        PERFORM pg_stat_clear_snapshot();
        EXIT WHEN NOT EXISTS (SELECT 1 FROM pg_stat_activity WHERE application_name = 'move-to-volume');
        PERFORM pg_sleep(0.5);
    END LOOP;
    PERFORM pg_stat_clear_snapshot();
    IF EXISTS (SELECT 1 FROM pg_stat_activity WHERE application_name = 'move-to-volume') THEN
        RAISE EXCEPTION 'a move-to-volume session is still running after 30 s';
    END IF;
END $$;
\set QUIET on
\pset format unaligned
\pset footer off
\pset tuples_only on
SELECT 'MOVE: STOPPED';
\quit
\endif

SET application_name = 'move-to-volume';
SET lock_timeout = :'lock_wait';

SELECT EXISTS (SELECT 1 FROM pg_tablespace WHERE spcname = :'ts') AS ts_exists,
       :'only' = '' OR EXISTS (SELECT 1 FROM timescaledb_information.hypertables WHERE hypertable_name = :'only') AS only_ok
\gset
\if :ts_exists \else
\warn 'tablespace ' :ts ' does not exist'
\quit
\endif
\if :only_ok \else
\warn 'no hypertable named ' :only
\quit
\endif

-- Every relation behind every chunk of every hypertable: the chunk's heap, its TOAST table and TOAST
-- index, its indexes, and the same for its compressed chunk. It reads the catalog only and takes no
-- relation lock, so a chunk being compressed doesn't stall the items queued for other chunks. A chunk is
-- pending when it is uncompressed
-- and its heap is off the tablespace: it was created before the attachment, compresses where it is,
-- and moves whole once compressed. A chunk with no compression policy to compress it is never pending.
CREATE TEMP VIEW chunk_rel AS
WITH ts AS (SELECT oid FROM pg_tablespace WHERE spcname = :'ts'),
chunks AS (
    SELECT i.hypertable_schema, i.hypertable_name, format('%I.%I', i.chunk_schema, i.chunk_name)::regclass AS chunk,
           i.range_start, i.range_end, c.compressed_chunk_id IS NOT NULL AS is_compressed,
           CASE WHEN c.compressed_chunk_id IS NOT NULL
                THEN (SELECT format('%I.%I', cc.schema_name, cc.table_name)::regclass
                      FROM _timescaledb_catalog.chunk cc WHERE cc.id = c.compressed_chunk_id) END AS compressed
    FROM timescaledb_information.chunks i
    JOIN _timescaledb_catalog.chunk c ON c.schema_name = i.chunk_schema AND c.table_name = i.chunk_name
),
bases AS (
    SELECT ch.*, 'chunk' AS part, ch.chunk AS base FROM chunks ch
    UNION ALL
    SELECT ch.*, 'compressed', ch.compressed FROM chunks ch WHERE ch.compressed IS NOT NULL
),
objects AS (
    SELECT b.*, b.base::oid AS obj, 'heap' AS kind FROM bases b
    UNION ALL
    SELECT b.*, i.indexrelid, CASE WHEN i.indisprimary THEN 'pk' ELSE 'index' END
    FROM bases b JOIN pg_index i ON i.indrelid = b.base
    UNION ALL
    SELECT b.*, c.reltoastrelid, 'toast' FROM bases b JOIN pg_class c ON c.oid = b.base WHERE c.reltoastrelid <> 0
    UNION ALL
    SELECT b.*, i.indexrelid, 'toast index'
    FROM bases b JOIN pg_class c ON c.oid = b.base JOIN pg_index i ON i.indrelid = c.reltoastrelid
    WHERE c.reltoastrelid <> 0
)
SELECT o.hypertable_schema, o.hypertable_name, o.chunk, o.range_start, o.range_end, o.is_compressed,
       o.part, o.kind, o.obj::regclass AS rel,
       r.reltablespace = (SELECT oid FROM ts) AS on_ts,
       NOT o.is_compressed AND o.compressible_by IS NOT NULL
           AND (SELECT h.reltablespace <> (SELECT oid FROM ts) FROM pg_class h WHERE h.oid = o.chunk) AS pending,
       o.compressible_by
FROM (
    SELECT objects.*,
           range_end + (SELECT (j.config->>'compress_after')::interval FROM timescaledb_information.jobs j
                        WHERE j.proc_name = 'policy_compression' AND j.hypertable_schema = objects.hypertable_schema
                          AND j.hypertable_name = objects.hypertable_name) + interval '1 day' AS compressible_by
    FROM objects
) o JOIN pg_class r ON r.oid = o.obj;

-- Each hypertable's own PK index: its tablespace is where new chunks' PKs land.
CREATE TEMP VIEW table_pk AS
SELECT h.hypertable_schema, h.hypertable_name, i.indexrelid::regclass AS rel,
       c.reltablespace = (SELECT oid FROM pg_tablespace WHERE spcname = :'ts') AS on_ts
FROM timescaledb_information.hypertables h
JOIN pg_index i ON i.indrelid = format('%I.%I', h.hypertable_schema, h.hypertable_name)::regclass AND i.indisprimary
JOIN pg_class c ON c.oid = i.indexrelid;

\if :dry_run \else
\timing on
\set ECHO queries

-- 1. Attach: new chunks (heap and indexes) land on the tablespace. pg_dump doesn't carry TimescaleDB's
--    attachment id sequence, so after a restore it restarts at 1 and each new attachment would collide
--    with a restored one; it first moves past the highest attachment id.
SET statement_timeout = :'table_pk_budget';
SELECT setval('_timescaledb_catalog.tablespace_id_seq', max(id))
FROM _timescaledb_catalog.tablespace
HAVING max(id) >= (SELECT CASE WHEN is_called THEN last_value + 1 ELSE last_value END
                   FROM _timescaledb_catalog.tablespace_id_seq);
\set ON_ERROR_STOP off
SELECT format('SELECT attach_tablespace(%L, %L, if_not_attached => true)', :'ts',
              format('%I.%I', hypertable_schema, hypertable_name))
FROM timescaledb_information.hypertables
WHERE :'only' IN ('', hypertable_name)
ORDER BY hypertable_name
\gexec
\set ON_ERROR_STOP on

-- 2. Each compressed chunk with anything but its own PK off the tablespace moves whole, oldest first.
--    A compressed chunk whose only stray is its (8 kB) PK is left to step 3, not rewritten.
SET statement_timeout = :'move_budget';
\set ON_ERROR_STOP off
SELECT format('SELECT move_chunk(chunk => %L, destination_tablespace => %L, index_destination_tablespace => %L)',
              chunk, :'ts', :'ts')
FROM chunk_rel
WHERE is_compressed AND NOT on_ts AND NOT (part = 'chunk' AND kind = 'pk') AND :'only' IN ('', hypertable_name)
GROUP BY chunk, range_start
ORDER BY range_start, chunk
\gexec
\set ON_ERROR_STOP on

-- 3. Each chunk PK still off the tablespace, on a chunk whose heap is on it.
SET statement_timeout = :'pk_budget';
\set ON_ERROR_STOP off
SELECT format('ALTER INDEX %s SET TABLESPACE %I', rel, :'ts')
FROM chunk_rel
WHERE part = 'chunk' AND kind = 'pk' AND NOT on_ts AND NOT pending AND :'only' IN ('', hypertable_name)
ORDER BY range_start, rel
\gexec
\set ON_ERROR_STOP on

-- 4. The hypertable's PK, once every chunk PK is on the tablespace: the change recurses into every
--    chunk PK in one transaction, so it must find nothing to copy.
SET statement_timeout = :'table_pk_budget';
\set ON_ERROR_STOP off
SELECT format('ALTER INDEX %s SET TABLESPACE %I', t.rel, :'ts')
FROM table_pk t
WHERE NOT t.on_ts AND :'only' IN ('', t.hypertable_name)
  AND NOT EXISTS (SELECT 1 FROM chunk_rel c WHERE c.hypertable_schema = t.hypertable_schema
                    AND c.hypertable_name = t.hypertable_name AND c.part = 'chunk' AND c.kind = 'pk' AND NOT c.on_ts)
ORDER BY t.hypertable_name
\gexec
\set ON_ERROR_STOP on

\unset ECHO
\timing off
RESET statement_timeout;
\endif

-- Report. Sizes need a lock on each relation, so the report waits out a running compression.
SET lock_timeout = '60s';
\echo
\echo '=== Off the tablespace, by hypertable ==='
SELECT hypertable_name AS hypertable, part, kind, count(*) AS relations,
       pg_size_pretty(sum(pg_relation_size(rel))) AS size, bool_and(pending) AS pending
FROM chunk_rel WHERE NOT on_ts
GROUP BY 1, 2, 3 ORDER BY 1, 2, 3;

\echo '=== Pending chunks (uncompressed, created before the attachment) ==='
SELECT hypertable_name AS hypertable, chunk, range_end, compressible_by,
       pg_size_pretty(sum(pg_relation_size(rel))) AS size
FROM chunk_rel WHERE pending
GROUP BY 1, 2, 3, 4 ORDER BY 4, 2;

\echo '=== Hypertables without the attachment, or with their PK off the tablespace ==='
SELECT h.hypertable_name AS hypertable,
       :'ts' = ANY (SELECT * FROM show_tablespaces(format('%I.%I', h.hypertable_schema, h.hypertable_name)::regclass))
           AS attached,
       t.on_ts AS pk_on_tablespace
FROM timescaledb_information.hypertables h
LEFT JOIN table_pk t USING (hypertable_schema, hypertable_name)
WHERE NOT (:'ts' = ANY (SELECT * FROM show_tablespaces(format('%I.%I', h.hypertable_schema, h.hypertable_name)::regclass)))
   OR NOT coalesce(t.on_ts, true)
ORDER BY 1;

-- DONE: attached everywhere, every hypertable PK and every chunk relation on the tablespace.
-- PENDING: attached everywhere, and all that is off belongs to pending chunks, or is the PK of a
-- hypertable that still has one. INCOMPLETE: anything else.
\set QUIET on
\pset format unaligned
\pset footer off
\pset tuples_only on
WITH unattached AS (
    SELECT 1 FROM timescaledb_information.hypertables h
    WHERE NOT (:'ts' = ANY (SELECT * FROM show_tablespaces(format('%I.%I', h.hypertable_schema, h.hypertable_name)::regclass)))
), pending_tables AS (
    SELECT DISTINCT hypertable_schema, hypertable_name FROM chunk_rel WHERE pending
)
SELECT CASE
    WHEN EXISTS (SELECT 1 FROM unattached) THEN 'MOVE: INCOMPLETE'
    WHEN NOT EXISTS (SELECT 1 FROM chunk_rel WHERE NOT on_ts) AND NOT EXISTS (SELECT 1 FROM table_pk WHERE NOT on_ts)
        THEN 'MOVE: DONE'
    WHEN NOT EXISTS (SELECT 1 FROM chunk_rel WHERE NOT on_ts AND NOT pending)
         AND NOT EXISTS (SELECT 1 FROM table_pk t WHERE NOT t.on_ts
                         AND (t.hypertable_schema, t.hypertable_name) NOT IN (SELECT * FROM pending_tables))
        THEN 'MOVE: PENDING ' || (SELECT to_char(max(compressible_by) AT TIME ZONE 'UTC', 'YYYY-MM-DD')
                                  FROM chunk_rel WHERE pending)
    ELSE 'MOVE: INCOMPLETE'
END;
