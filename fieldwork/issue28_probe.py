#!/usr/bin/env python3
"""Deterministic DuckDB boundary probes for Fieldwork issue 28."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import tempfile
import threading
import time
import traceback
from typing import Any, Callable

import duckdb

ROWS = 50_000
LONG_ROWS = 10_000_000
SPILL_ROWS = 1_500_000


def error_record(exc: BaseException) -> dict[str, str]:
    return {"type": type(exc).__name__, "message": str(exc)}


def row_dicts(cursor: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
    columns = [item[0] for item in cursor.description]
    return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]


class QueryGate:
    """Block the first UDF call until the controller requests release."""

    def __init__(self) -> None:
        self.entered = threading.Event()
        self.release = threading.Event()
        self.calls = 0
        self.lock = threading.Lock()

    def __call__(self, value: int) -> int:
        with self.lock:
            self.calls += 1
            first = self.calls == 1
        if first:
            self.entered.set()
            if not self.release.wait(timeout=30):
                raise RuntimeError("controller failed to release deterministic query gate")
        return value


def run_threaded(operation: Callable[[], Any]) -> tuple[threading.Thread, dict[str, Any]]:
    outcome: dict[str, Any] = {}

    def target() -> None:
        try:
            outcome["value"] = operation()
        except BaseException as exc:
            outcome["error"] = error_record(exc)

    thread = threading.Thread(target=target, daemon=True)
    thread.start()
    return thread, outcome


def install_gate(connection: duckdb.DuckDBPyConnection, gate: QueryGate) -> None:
    connection.create_function(
        "fieldwork_gate",
        gate,
        [duckdb.sqltypes.BIGINT],
        duckdb.sqltypes.BIGINT,
        side_effects=True,
    )


def probe_explicit_transaction_interrupt(root: Path) -> dict[str, Any]:
    database = root / "explicit_interrupt.duckdb"
    connection = duckdb.connect(str(database))
    connection.execute("CREATE TABLE facts(id BIGINT PRIMARY KEY)")
    connection.execute("INSERT INTO facts VALUES (0)")
    gate = QueryGate()
    install_gate(connection, gate)
    connection.execute("BEGIN TRANSACTION")
    connection.execute("INSERT INTO facts SELECT i FROM range(1, 101) t(i)")

    thread, outcome = run_threaded(
        lambda: connection.execute(
            f"SELECT sum(fieldwork_gate(i)) FROM range({LONG_ROWS}) t(i)"
        ).fetchone()
    )
    if not gate.entered.wait(timeout=30):
        raise RuntimeError("explicit-transaction query never reached deterministic gate")
    connection.interrupt()
    gate.release.set()
    thread.join(timeout=30)
    if thread.is_alive():
        raise RuntimeError("explicit-transaction query failed to stop after interrupt")

    try:
        post_interrupt: dict[str, Any] = {
            "value": connection.execute("SELECT count(*) FROM facts").fetchone()[0]
        }
    except BaseException as exc:
        post_interrupt = {"error": error_record(exc)}

    try:
        connection.execute("ROLLBACK")
        rollback: dict[str, Any] = {"ok": True}
    except BaseException as exc:
        rollback = {"ok": False, "error": error_record(exc)}
    connection.close()

    verification = duckdb.connect(str(database), read_only=True)
    persisted_count = verification.execute("SELECT count(*) FROM facts").fetchone()[0]
    verification.close()
    return {
        "query_outcome": outcome,
        "gate_calls": gate.calls,
        "post_interrupt": post_interrupt,
        "rollback": rollback,
        "persisted_count": persisted_count,
        "invariants": {
            "interrupt_raised": "error" in outcome,
            "transaction_requires_rollback": "error" in post_interrupt,
            "rollback_succeeds": rollback.get("ok") is True,
            "uncommitted_rows_absent": persisted_count == 1,
        },
    }


def probe_autocommit_insert_interrupt(root: Path) -> dict[str, Any]:
    database = root / "autocommit_interrupt.duckdb"
    connection = duckdb.connect(str(database))
    connection.execute("CREATE TABLE atomic_target(id BIGINT)")
    connection.execute("INSERT INTO atomic_target VALUES (-1)")
    gate = QueryGate()
    install_gate(connection, gate)

    thread, outcome = run_threaded(
        lambda: connection.execute(
            f"INSERT INTO atomic_target SELECT fieldwork_gate(i) FROM range({LONG_ROWS}) t(i)"
        )
    )
    if not gate.entered.wait(timeout=30):
        raise RuntimeError("autocommit insert never reached deterministic gate")
    connection.interrupt()
    gate.release.set()
    thread.join(timeout=30)
    if thread.is_alive():
        raise RuntimeError("autocommit insert failed to stop after interrupt")

    count_after = connection.execute("SELECT count(*) FROM atomic_target").fetchone()[0]
    reusable_value = connection.execute("SELECT 42").fetchone()[0]
    connection.close()
    return {
        "query_outcome": outcome,
        "gate_calls": gate.calls,
        "count_after": count_after,
        "reusable_value": reusable_value,
        "invariants": {
            "interrupt_raised": "error" in outcome,
            "statement_atomic": count_after == 1,
            "connection_reusable": reusable_value == 42,
        },
    }


def child_crash(database: Path, commit: bool) -> None:
    connection = duckdb.connect(str(database))
    connection.execute("BEGIN TRANSACTION")
    connection.execute(f"INSERT INTO durable SELECT i FROM range(1, {ROWS + 1}) t(i)")
    if commit:
        connection.execute("COMMIT")
    os._exit(18 if commit else 17)


def wal_state(database: Path) -> dict[str, Any]:
    wal = Path(str(database) + ".wal")
    return {"exists": wal.exists(), "size": wal.stat().st_size if wal.exists() else 0}


def run_crash_case(root: Path, name: str, commit: bool) -> dict[str, Any]:
    database = root / f"{name}.duckdb"
    connection = duckdb.connect(str(database))
    connection.execute("CREATE TABLE durable(id BIGINT PRIMARY KEY)")
    connection.execute("INSERT INTO durable VALUES (0)")
    connection.close()
    completed = subprocess.run(
        [sys.executable, __file__, "--child", str(database), "commit" if commit else "uncommitted"],
        check=False,
        capture_output=True,
        text=True,
        timeout=60,
    )
    before_reopen = wal_state(database)
    verification = duckdb.connect(str(database))
    count = verification.execute("SELECT count(*) FROM durable").fetchone()[0]
    checksum = verification.execute("SELECT sum(id) FROM durable").fetchone()[0]
    verification.close()
    after_reopen = wal_state(database)
    expected_count = ROWS + 1 if commit else 1
    expected_checksum = ROWS * (ROWS + 1) // 2 if commit else 0
    return {
        "child_returncode": completed.returncode,
        "child_stdout": completed.stdout,
        "child_stderr": completed.stderr,
        "wal_before_reopen": before_reopen,
        "wal_after_reopen": after_reopen,
        "count": count,
        "checksum": checksum,
        "invariants": {
            "child_exited_abruptly": completed.returncode in {17, 18},
            "visibility_matches_commit": count == expected_count,
            "checksum_matches_commit": checksum == expected_checksum,
        },
    }


def probe_crash_recovery(root: Path) -> dict[str, Any]:
    return {
        "uncommitted": run_crash_case(root, "crash_uncommitted", False),
        "committed": run_crash_case(root, "crash_committed", True),
    }


def directory_snapshot(path: Path) -> dict[str, Any]:
    files = []
    total = 0
    if path.exists():
        for entry in sorted(path.rglob("*")):
            if entry.is_file():
                size = entry.stat().st_size
                total += size
                files.append({"path": str(entry.relative_to(path)), "size": size})
    return {"total_bytes": total, "files": files}


def probe_memory_spill_and_parquet(root: Path) -> dict[str, Any]:
    database = root / "spill.duckdb"
    temp_directory = root / "duckdb_temp"
    output = root / "sorted.parquet"
    temp_directory.mkdir()
    connection = duckdb.connect(str(database))
    connection.execute("SET threads = 1")
    connection.execute("SET memory_limit = '24MB'")
    connection.execute("SET preserve_insertion_order = false")
    escaped_temp = str(temp_directory).replace("'", "''")
    connection.execute(f"SET temp_directory = '{escaped_temp}'")
    extension_before = row_dicts(
        connection.execute(
            "SELECT extension_name, loaded, installed, install_mode, installed_from "
            "FROM duckdb_extensions() WHERE extension_name = 'parquet'"
        )
    )

    monitoring = threading.Event()
    observations: list[dict[str, Any]] = []

    def monitor() -> None:
        while not monitoring.is_set():
            observations.append(directory_snapshot(temp_directory))
            time.sleep(0.005)
        observations.append(directory_snapshot(temp_directory))

    monitor_thread = threading.Thread(target=monitor, daemon=True)
    monitor_thread.start()
    query_error: dict[str, str] | None = None
    try:
        escaped_output = str(output).replace("'", "''")
        connection.execute(
            f"COPY (SELECT i, md5(i::VARCHAR) AS payload "
            f"FROM range({SPILL_ROWS}) t(i) ORDER BY hash(i)) "
            f"TO '{escaped_output}' (FORMAT PARQUET, COMPRESSION ZSTD)"
        )
    except BaseException as exc:
        query_error = error_record(exc)
    finally:
        monitoring.set()
        monitor_thread.join(timeout=10)

    max_snapshot = max(
        observations,
        key=lambda item: item["total_bytes"],
        default={"total_bytes": 0, "files": []},
    )
    extension_after = row_dicts(
        connection.execute(
            "SELECT extension_name, loaded, installed, install_mode, installed_from "
            "FROM duckdb_extensions() WHERE extension_name = 'parquet'"
        )
    )
    if query_error is None:
        escaped_output = str(output).replace("'", "''")
        count, checksum = connection.execute(
            f"SELECT count(*), sum(i) FROM read_parquet('{escaped_output}')"
        ).fetchone()
    else:
        count, checksum = None, None
    after_query = directory_snapshot(temp_directory)
    connection.close()
    after_close = directory_snapshot(temp_directory)

    second = duckdb.connect(str(database))
    second_before = row_dicts(
        second.execute(
            "SELECT extension_name, loaded, installed, install_mode, installed_from "
            "FROM duckdb_extensions() WHERE extension_name = 'parquet'"
        )
    )
    escaped_output = str(output).replace("'", "''")
    second_count = (
        second.execute(f"SELECT count(*) FROM read_parquet('{escaped_output}')").fetchone()[0]
        if output.exists()
        else None
    )
    second_after = row_dicts(
        second.execute(
            "SELECT extension_name, loaded, installed, install_mode, installed_from "
            "FROM duckdb_extensions() WHERE extension_name = 'parquet'"
        )
    )
    second.close()

    expected_checksum = SPILL_ROWS * (SPILL_ROWS - 1) // 2
    return {
        "query_error": query_error,
        "row_count": count,
        "checksum": checksum,
        "peak_temp": max_snapshot,
        "temp_after_query": after_query,
        "temp_after_close": after_close,
        "extension_first_connection_before": extension_before,
        "extension_first_connection_after": extension_after,
        "extension_second_connection_before": second_before,
        "extension_second_connection_after": second_after,
        "second_connection_count": second_count,
        "invariants": {
            "query_succeeded": query_error is None,
            "result_count": count == SPILL_ROWS,
            "result_checksum": checksum == expected_checksum,
            "spill_observed": max_snapshot["total_bytes"] > 0,
            "temporary_files_cleaned": after_close["total_bytes"] == 0,
            "parquet_read_reopens": second_count == SPILL_ROWS,
        },
    }


def probe_connection_visibility(root: Path) -> dict[str, Any]:
    database = root / "connections.duckdb"
    first = duckdb.connect(str(database))
    second = duckdb.connect(str(database))
    first.execute("CREATE TABLE shared(id BIGINT)")
    first.execute("INSERT INTO shared VALUES (0)")
    first.execute("BEGIN TRANSACTION")
    first.execute("INSERT INTO shared SELECT i FROM range(1, 101) t(i)")
    first_local = first.execute("SELECT count(*) FROM shared").fetchone()[0]
    second_before = second.execute("SELECT count(*) FROM shared").fetchone()[0]
    first.execute("COMMIT")
    second_after = second.execute("SELECT count(*) FROM shared").fetchone()[0]

    gate = QueryGate()
    install_gate(first, gate)
    thread, outcome = run_threaded(
        lambda: first.execute(
            f"SELECT sum(fieldwork_gate(i)) FROM range({LONG_ROWS}) t(i)"
        ).fetchone()
    )
    if not gate.entered.wait(timeout=30):
        raise RuntimeError("connection-isolation query never reached deterministic gate")
    sibling_value = second.execute("SELECT 84").fetchone()[0]
    first.interrupt()
    gate.release.set()
    thread.join(timeout=30)
    if thread.is_alive():
        raise RuntimeError("connection-isolation query failed to stop after interrupt")
    second_after_interrupt = second.execute("SELECT count(*) FROM shared").fetchone()[0]
    first.close()
    second.close()
    return {
        "first_local_count": first_local,
        "second_before_commit": second_before,
        "second_after_commit": second_after,
        "interrupted_query": outcome,
        "sibling_value_during_block": sibling_value,
        "second_after_interrupt": second_after_interrupt,
        "invariants": {
            "uncommitted_changes_connection_local": first_local == 101 and second_before == 1,
            "commit_visible_to_sibling": second_after == 101,
            "interrupt_targets_connection": "error" in outcome and sibling_value == 84,
            "sibling_remains_reusable": second_after_interrupt == 101,
        },
    }


def all_invariants(value: Any) -> list[bool]:
    checks: list[bool] = []
    if isinstance(value, dict):
        for key, child in value.items():
            if key == "invariants" and isinstance(child, dict):
                checks.extend(bool(item) for item in child.values())
            else:
                checks.extend(all_invariants(child))
    elif isinstance(value, list):
        for child in value:
            checks.extend(all_invariants(child))
    return checks


def run(output: Path) -> int:
    with tempfile.TemporaryDirectory(prefix="fieldwork-duckdb-28-") as temp:
        root = Path(temp)
        version_connection = duckdb.connect(":memory:")
        library_version = version_connection.execute(
            "SELECT library_version FROM pragma_version()"
        ).fetchone()[0]
        version_connection.close()
        results: dict[str, Any] = {
            "environment": {
                "duckdb_python_version": duckdb.__version__,
                "duckdb_library_version": library_version,
                "python": sys.version,
                "platform": platform.platform(),
                "processor": platform.processor(),
                "constants": {
                    "rows": ROWS,
                    "long_rows": LONG_ROWS,
                    "spill_rows": SPILL_ROWS,
                    "memory_limit": "24MB",
                    "threads": 1,
                },
            },
            "probes": {},
        }
        probes: list[tuple[str, Callable[[Path], dict[str, Any]]]] = [
            ("explicit_transaction_interrupt", probe_explicit_transaction_interrupt),
            ("autocommit_insert_interrupt", probe_autocommit_insert_interrupt),
            ("crash_recovery", probe_crash_recovery),
            ("memory_spill_and_parquet", probe_memory_spill_and_parquet),
            ("connection_visibility", probe_connection_visibility),
        ]
        for name, probe in probes:
            try:
                results["probes"][name] = probe(root)
            except BaseException as exc:
                results["probes"][name] = {
                    "probe_error": error_record(exc),
                    "traceback": traceback.format_exc(),
                    "invariants": {"probe_completed": False},
                }
        checks = all_invariants(results["probes"])
        results["summary"] = {
            "invariant_count": len(checks),
            "invariant_pass_count": sum(checks),
            "all_invariants_passed": bool(checks) and all(checks),
        }
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(results, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        print(output.read_text(encoding="utf-8"))
        return 0 if results["summary"]["all_invariants_passed"] else 1


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("fieldwork/results/issue28-latest.json"),
    )
    parser.add_argument("--child", type=Path)
    parser.add_argument("child_mode", nargs="?", choices=["commit", "uncommitted"])
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if args.child is not None:
        child_crash(args.child, args.child_mode == "commit")
        return 99
    return run(args.output)


if __name__ == "__main__":
    raise SystemExit(main())
