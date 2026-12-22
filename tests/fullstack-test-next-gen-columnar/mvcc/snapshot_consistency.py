# Copyright 2026 PingCAP, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Keep a columnar snapshot stable while a 1PC or async-commit write is in flight.

Readers take TiFlash scan and FTS snapshots during COMMIT, then replay the same
timestamps after the write is applied. pingcap/ticse#7475 is the missing
ConcurrencyManager check: a snapshot can miss an in-memory 1PC or async-commit
lock and later return a different version at the same read_ts. Writer
linearizability stays on, because that client TSO bound only hides the
snapshot-first schedule. Ordinary 2PC is the control path.
"""

import json
import shlex
import signal
import subprocess
import sys
import threading
from contextlib import contextmanager
from itertools import zip_longest


TABLE = "test.columnar_mvcc_snapshot"
SCAN = f"select id, body, payload from {TABLE} order by id"
FTS = f"select id from {TABLE} where fts_match_word('alpha', body) order by id"
ROWS = 200
READERS = 4
# One overlap can miss the in-flight window. Repeat the fast-commit modes so an
# unfixed store still fails, while a fixed store must keep every attempt stable.
FAST_COMMIT_ATTEMPTS = 8
MODES = (
    ("1pc", "on", "off", "1pc"),
    ("async", "off", "on", "async_commit"),
    ("2pc", "off", "off", "2pc"),
)


@contextmanager
def session(command):
    # Keep the transaction open between calls. The marker separates batches even
    # when the query returns no rows. In batch mode SQL errors stop the client.
    args = command + [
        "--batch",
        "--skip-column-names",
        "--unbuffered",
        "--raw",
        "--skip-reconnect",
    ]
    with subprocess.Popen(
        args,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        encoding="utf-8",
    ) as client:

        def execute(sql):
            print(f"{sql}; select '__end__';", file=client.stdin, flush=True)
            rows = []
            for line in client.stdout:
                if line == "__end__\n":
                    return rows
                rows.append(line.rstrip("\n"))
            raise RuntimeError(f"MySQL client exited during {sql}")

        try:
            yield execute
        finally:
            client.terminate()


def old_scan():
    return [f"{i}\talpha\t{i * 100}" for i in range(1, ROWS + 1)]


def new_scan():
    return [f"{i}\tbeta\t{i * 100 + 10000}" for i in range(1, ROWS + 1)]


def old_fts():
    return [str(i) for i in range(1, ROWS + 1)]


def new_fts():
    return []


def force_tiflash(read):
    read("set session transaction isolation level repeatable read")
    read("set tidb_isolation_read_engines='tiflash', tidb_allow_fallback_to_tikv=''")


def split_snapshot(rows):
    try:
        fts_at = rows.index("__fts__")
    except ValueError as err:
        raise RuntimeError(f"snapshot markers missing: {rows}") from err
    return rows[0], rows[1:fts_at], rows[fts_at + 1 :]


def read_snapshot(read):
    return split_snapshot(
        read(
            f"begin optimistic; select @@tidb_current_ts; {SCAN}; "
            f"select '__fts__'; {FTS}; commit"
        )
    )


def require_tiflash_scan(read):
    plan = read(f"explain format='brief' {SCAN}")
    if not any("tiflash" in line.lower() and "TableFullScan" in line for line in plan):
        raise RuntimeError(f"Expected a TiFlash table scan, got {plan}")
    fts_plan = read(f"explain format='brief' {FTS}")
    if not any("tiflash" in line.lower() for line in fts_plan):
        raise RuntimeError(f"Expected a TiFlash FTS plan, got {fts_plan}")


def compare(name, expected, actual, errors):
    for index, (want, got) in enumerate(zip_longest(expected, actual), 1):
        if want != got:
            errors.append(f"{name} row {index}: expected {want!r}, got {got!r}")
            return


def restore_rows(write):
    write(f"update {TABLE} set body='alpha', payload=id*100")


def check_mode(command, mode, enable_1pc, enable_async, expect_commit_mode):
    with session(command) as write, session(command) as setup:
        restore_rows(write)
        force_tiflash(setup)
        require_tiflash_scan(setup)
        if setup(SCAN) != old_scan() or setup(FTS) != old_fts():
            raise RuntimeError(f"{mode}: unexpected initial TiFlash rows")

        write(
            "set tidb_enable_1pc={enable_1pc}, tidb_enable_async_commit={enable_async}".format(
                enable_1pc=enable_1pc, enable_async=enable_async
            )
        )
        write(
            f"begin optimistic; update {TABLE} "
            "set body='beta', payload=payload+10000"
        )

        done = threading.Event()
        holder = {}
        samples = []
        errors = []
        lock = threading.Lock()
        readers = [session(command) for _ in range(READERS)]
        reader_execs = [reader.__enter__() for reader in readers]
        try:
            for read in reader_execs:
                force_tiflash(read)
                read_snapshot(read)

            def run_commit():
                try:
                    holder["info"] = write("commit; select @@tidb_last_txn_info")[0]
                except Exception as err:  # noqa: BLE001
                    holder["error"] = err
                finally:
                    done.set()

            def run_reader(read):
                local = []
                try:
                    while not done.is_set():
                        local.append(read_snapshot(read))
                except Exception as err:  # noqa: BLE001
                    with lock:
                        errors.append(f"{mode}: reader failed: {err}")
                else:
                    with lock:
                        samples.extend(local)

            threads = [threading.Thread(target=run_commit)] + [
                threading.Thread(target=run_reader, args=(read,))
                for read in reader_execs
            ]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
        finally:
            for reader in readers:
                reader.__exit__(None, None, None)

        if "error" in holder:
            raise RuntimeError(f"{mode}: commit failed: {holder['error']}")
        if errors:
            raise RuntimeError(errors[0])
        if not samples:
            raise RuntimeError(f"{mode}: no snapshot was taken during commit")

        txn = json.loads(holder["info"])
        print(
            f"mode={mode} samples={len(samples)} txn={holder['info']}",
            flush=True,
        )
        if txn["txn_commit_mode"] != expect_commit_mode:
            raise RuntimeError(
                f"{mode}: expected commit mode {expect_commit_mode}, got {txn}"
            )
        if mode == "1pc" and txn["one_pc_fallback"]:
            raise RuntimeError(f"{mode}: 1PC fell back to 2PC: {txn}")
        if mode == "async" and txn["async_commit_fallback"]:
            raise RuntimeError(f"{mode}: async commit fell back to 2PC: {txn}")

        mismatches = []
        with session(command) as replay:
            force_tiflash(replay)
            for snapshot, scan, fts in samples:
                replay(f"set tidb_snapshot='{int(snapshot)}'")
                replay_scan = replay(SCAN)
                replay_fts = replay(FTS)
                if scan != replay_scan or fts != replay_fts:
                    mismatches.append(
                        f"{mode}: snapshot {snapshot} changed after commit_ts "
                        f"{txn['commit_ts']}: scan {scan[:2]} -> {replay_scan[:2]}, "
                        f"fts {fts[:4]} -> {replay_fts[:4]}"
                    )
                    break
            replay("set tidb_snapshot=''")
            latest_scan = replay(SCAN)
            latest_fts = replay(FTS)

        compare(f"{mode} latest scan", new_scan(), latest_scan, mismatches)
        compare(f"{mode} latest fts", new_fts(), latest_fts, mismatches)
        return mismatches


def timeout(signum, frame):
    raise TimeoutError("Timed out waiting for the snapshot consistency check")


if __name__ == "__main__":
    # run-test.py passes the suite's mysql command, including the trailing -e.
    command = shlex.split(sys.argv[1])
    if command.pop() != "-e":
        sys.exit("Expected the test runner's mysql -e command")
    signal.signal(signal.SIGALRM, timeout)
    signal.alarm(120)
    failures = []
    for mode, enable_1pc, enable_async, expect_commit_mode in MODES:
        attempts = 1 if mode == "2pc" else FAST_COMMIT_ATTEMPTS
        for attempt in range(1, attempts + 1):
            mode_errors = check_mode(
                command, mode, enable_1pc, enable_async, expect_commit_mode
            )
            if mode_errors:
                failures.extend(
                    [f"{mode} attempt {attempt}/{attempts}"] + mode_errors
                )
                break
    if failures:
        sys.exit("\n".join(failures))
