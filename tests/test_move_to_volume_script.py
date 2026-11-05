"""scripts/move-to-volume.sh through real bash, with a stub `docker` on PATH: argument checks, how it
reaches the database, and its exit status from the verdict line. The SQL itself runs against
TimescaleDB in tests/integration/check_move_to_volume.sh."""

import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "scripts" / "move-to-volume.sh"
COMPOSE_PROD = ["compose", "-f", f"{ROOT}/docker-compose.yml", "-f", f"{ROOT}/docker-compose.prod.yml"]

pytestmark = pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")

# Logs each call's argv as one "argv:" line (arguments joined by \x1f) and psql's stdin under "stdin:";
# psql prints $FAKE_PSQL_OUT and exits $FAKE_PSQL_EXIT.
STUB_DOCKER = r"""#!/bin/bash
(IFS=$'\x1f'; echo "argv: $*") >> "$DOCKER_LOG"
case " $* " in
    *" psql "*)
        printf 'stdin:\n%s\n' "$(cat)" >> "$DOCKER_LOG"
        printf '%s\n' "$FAKE_PSQL_OUT"
        exit "${FAKE_PSQL_EXIT:-0}" ;;
esac
"""


@pytest.fixture
def host(tmp_path):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "docker").write_text(STUB_DOCKER)
    (bin_dir / "docker").chmod(0o755)
    return tmp_path


def run(host, *args, out="=== report ===\nMOVE: DONE", exit_code=0):
    env = {
        "PATH": f"{host / 'bin'}:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin",
        "DOCKER_LOG": str(host / "docker.log"),
        "FAKE_PSQL_OUT": out,
        "FAKE_PSQL_EXIT": str(exit_code),
    }
    return subprocess.run(["bash", str(SCRIPT), *args], env=env, capture_output=True, text=True, timeout=60)


def calls(host):
    log = host / "docker.log"
    if not log.exists():
        return []
    return [line[len("argv: "):].split("\x1f") for line in log.read_text().splitlines() if line.startswith("argv: ")]


@pytest.mark.parametrize("args", [["--only"], ["--only", ""], ["--weeks"], ["--dry-run", "--stop"]])
def test_bad_arguments_stop_before_any_call(host, args):
    result = run(host, *args)
    assert result.returncode == 1
    assert "usage:" in result.stderr
    assert calls(host) == []


def test_psql_runs_the_sql_file_through_db_tool_with_its_variables(host):
    run(host, "--only", "open_interest")
    [psql] = calls(host)
    assert psql[:5] == COMPOSE_PROD
    assert psql[5:8] == ["exec", "-T", "db"] and psql[8] == "sh"
    assert "dry_run=false" in psql and "stop=false" in psql and "only=open_interest" in psql
    log = (host / "docker.log").read_text()
    assert (ROOT / "scripts" / "move-to-volume.sql").read_text().strip() in log


def test_a_hypertable_name_reaches_psql_as_one_variable_never_as_sql(host):
    name = "x'; DROP TABLE candles; --"
    run(host, "--only", name)
    [psql] = calls(host)
    assert f"only={name}" in psql
    stdin = (host / "docker.log").read_text().split("stdin:\n", 1)[1]
    assert "DROP TABLE" not in stdin


@pytest.mark.parametrize("flag, var", [("--dry-run", "dry_run=true"), ("--stop", "stop=true")])
def test_modes_set_their_variable(host, flag, var):
    run(host, flag, out="MOVE: STOPPED" if flag == "--stop" else "MOVE: INCOMPLETE")
    assert var in calls(host)[0]


@pytest.mark.parametrize("verdict, code", [
    ("MOVE: DONE", 0),
    ("MOVE: PENDING 2026-11-20", 0),
    ("MOVE: STOPPED", 0),
    ("MOVE: INCOMPLETE", 1),
])
def test_exit_status_follows_the_verdict(host, verdict, code):
    result = run(host, out=f"=== report ===\n{verdict}")
    assert result.returncode == code, result.stdout + result.stderr
    assert verdict in result.stdout


@pytest.mark.parametrize("out", [
    "=== report ===",                              # stopped mid-run: psql lost its connection
    "MOVE: DONE\nMOVE: DONE",                      # more than one verdict
    "MOVE: PENDING soon",                          # a malformed date
    " MOVE: DONE",                                 # not a whole line
    "MOVE: INCOMPLETE\nMOVE: PENDING soon",          # a verdict plus a malformed one
])
def test_a_missing_duplicate_or_malformed_verdict_fails(host, out):
    result = run(host, out=out)
    assert result.returncode == 1
    assert "expected one verdict line" in result.stderr


def test_a_lost_connection_fails_even_after_output(host):
    result = run(host, out="ALTER INDEX\nconnection to server was lost", exit_code=2)
    assert result.returncode == 1
    assert "psql exit 2" in result.stderr


def test_a_failed_psql_fails_even_with_a_valid_verdict(host):
    result = run(host, out="MOVE: DONE", exit_code=3)
    assert result.returncode == 1
    assert "psql exit 3" in result.stderr
