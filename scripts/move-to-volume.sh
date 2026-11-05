#!/usr/bin/env bash
# Places every hypertable's storage on the volume tablespace (ts_1m): attaches it, moves each
# compressed chunk, then each chunk's primary key, then each hypertable's. Idempotent; rerun it until it
# reports DONE. deploy/README.md § Volume placement says when to run it and how to watch it.
#
#     ./scripts/move-to-volume.sh [--dry-run | --stop | --only <hypertable>]
#
#   --dry-run          report placement only
#   --stop             end a running move: its current item rolls back and no later item starts
#   --only <table>     move one hypertable (the report still covers all of them)
#
# Exit status: 0 on `MOVE: DONE` or `MOVE: PENDING <date>` (uncompressed chunks created before the
# attachment wait to compress; rerun on that date) and on `MOVE: STOPPED`; 1 on `MOVE: INCOMPLETE`, a
# failed run or a run that was stopped (no verdict line).
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=scripts/ops-lib.sh
. "$SCRIPT_DIR/ops-lib.sh"

usage() {
    echo "usage: $0 [--dry-run | --stop | --only <hypertable>]" >&2
    exit 1
}

dry_run=false
stop=false
only=""
while [ $# -gt 0 ]; do
    case "$1" in
        --dry-run) dry_run=true; shift ;;
        --stop) stop=true; shift ;;
        --only) [ $# -ge 2 ] && [ -n "$2" ] || usage; only="$2"; shift 2 ;;
        *) usage ;;
    esac
done
[ "$dry_run$stop" != truetrue ] || usage

log=$(mktemp)
trap 'rm -f "$log"' EXIT
status=0
# Identifiers travel as psql variables, quoted by psql inside the SQL; nothing is spliced into it here.
"${DB_TOOL[@]}" psql -X -v dry_run="$dry_run" -v stop="$stop" -v only="$only" \
    < "$SCRIPT_DIR/move-to-volume.sql" 2>&1 | tee "$log" || status=$?

# Exactly one line may start with `MOVE: `, it must be a verdict, and psql must have exited 0; the exit
# status comes from that same line.
markers=$(grep -E '^MOVE: ' "$log" || true)
count=$(grep -c . <<< "$markers" || true)
if [ "$status" -ne 0 ] || [ "$count" -ne 1 ] \
        || ! grep -qxE 'MOVE: (DONE|PENDING [0-9]{4}-[0-9]{2}-[0-9]{2}|INCOMPLETE|STOPPED)' <<< "$markers"; then
    echo "move-to-volume: FAIL (psql exit ${status}; expected one verdict line, found ${count})" >&2
    exit 1
fi
[ "$markers" != "MOVE: INCOMPLETE" ]
