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

"""Keep a columnar snapshot stable across a later 1PC or async-commit write.

A TiFlash scan or FTS query at read_ts R must keep seeing the same committed
versions after the writer commits. pingcap/ticse#7475 is the snapshot-first
race: if the snapshot handler neither publishes R to ConcurrencyManager.max_ts
nor checks in-memory locks, the writer can commit at commit_ts <= R and change
the same snapshot. Ordinary 2PC is the control path.
"""

import json
import shlex
import signal
import subprocess
import sys
from contextlib import contextmanager
from itertools import zip_longest


TABLE = "test.columnar_mvcc_snapshot"
SCAN = f"select id, body, payload from {TABLE} order by id"
FTS = f"select id from {TABLE} where fts_match_word('alpha', body) order by id"
# Background max_ts updaters can close a single snapshot-first window. Repeat
# the fast-commit modes so an unfixed store still fails, while a fixed store
# must keep every attempt stable.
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
    return [f"{i}\talpha\t{i * 100}" for i in range(1, 17)]


def new_scan():
    rows = old_scan()
    rows[1] = "2\tbeta\t10200"
    return rows


def old_fts():
    return [str(i) for i in range(1, 17)]


def new_fts():
    return [str(i) for i in range(1, 17) if i != 2]


def force_tiflash(read):
    read("set session transaction isolation level repeatable read")
    read("set tidb_isolation_read_engines='tiflash', tidb_allow_fallback_to_tikv=''")


def split_snapshot(rows):
    # One client round trip keeps the snapshot-first window inside the
    # resolved-ts interval that otherwise advances max_ts in the background.
    try:
        scan_at = rows.index("__scan__")
        fts_at = rows.index("__fts__")
    except ValueError as err:
        raise RuntimeError(f"snapshot markers missing: {rows}") from err
    snapshot = rows[0]
    scan = rows[scan_at + 1 : fts_at]
    fts = rows[fts_at + 1 :]
    return snapshot, scan, fts


def read_snapshot(read, begin):
    prefix = "begin optimistic; " if begin else ""
    return split_snapshot(
        read(
            f"{prefix}select @@tidb_current_ts; select '__scan__'; {SCAN}; "
            f"select '__fts__'; {FTS}"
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


def restore_row(write):
    write(f"update {TABLE} set body='alpha', payload=200 where id=2")


def check_mode(write, read, mode, enable_1pc, enable_async, expect_commit_mode):
    restore_row(write)
    force_tiflash(read)
    require_tiflash_scan(read)

    if read(SCAN) != old_scan() or read(FTS) != old_fts():
        raise RuntimeError(f"{mode}: unexpected initial TiFlash rows")

    # Keep linearizability on for the reader. On the writer, turn it off so
    # 1PC and async commit do not take an extra TSO before prewrite. That extra
    # timestamp would become min_commit_ts and hide the race. With the bound
    # removed, commit_ts is more likely to be chosen from the store-side max_ts.
    write(
        "set tidb_enable_1pc={enable_1pc}, tidb_enable_async_commit={enable_async}, "
        "tidb_guarantee_linearizability=off".format(
            enable_1pc=enable_1pc, enable_async=enable_async
        )
    )
    [start] = write(
        f"begin optimistic; update {TABLE} "
        "set body='beta', payload=payload+10000 where id=2; select @@tidb_current_ts"
    )

    # Finish the snapshot before COMMIT. Extra round trips here let resolved-ts
    # publish a newer max_ts and hide the regression. Earlier TiKV reads,
    # including the GC check for tidb_snapshot, can do the same.
    snapshot, first_scan, first_fts = read_snapshot(read, begin=True)
    [info] = write("commit; select @@tidb_last_txn_info")
    txn = json.loads(info)
    repeated_ts, repeated_scan, repeated_fts = read_snapshot(read, begin=False)
    read("commit")
    if snapshot != repeated_ts:
        raise RuntimeError(f"{mode}: read timestamp changed from {snapshot} to {repeated_ts}")

    # Replay outside the transaction, with an independent TiKV MVCC reference.
    read(f"set tidb_snapshot='{int(snapshot)}'")
    replay_scan = read(SCAN)
    replay_fts = read(FTS)
    # FTS_MATCH_WORD is TiFlash-only, so TiKV is the MVCC reference for the scan.
    read("set tidb_isolation_read_engines='tikv'")
    reference_scan = read(SCAN)
    read("set tidb_snapshot='', tidb_isolation_read_engines='tiflash'")
    latest_scan = read(SCAN)
    latest_fts = read(FTS)

    print(
        f"mode={mode} start_ts={start} read_ts={snapshot} txn={info}",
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
    if txn["start_ts"] != int(start) or not 0 < int(start) < int(snapshot):
        raise RuntimeError(f"{mode}: writer must start before the reader")

    errors = []
    # 2PC takes commit_ts from TSO after prewrite, so it is the control path.
    # 1PC and async commit can still choose commit_ts <= read_ts when the
    # columnar snapshot neither publishes max_ts nor checks memory locks.
    if mode != "2pc" and txn["commit_ts"] <= int(snapshot):
        errors.append(
            f"{mode}: commit_ts {txn['commit_ts']} <= read_ts {snapshot} after the first snapshot"
        )
    for name, expected, actual in [
        ("first scan", old_scan(), first_scan),
        ("first fts", old_fts(), first_fts),
        ("repeated scan", first_scan, repeated_scan),
        ("repeated fts", first_fts, repeated_fts),
        ("replay scan", first_scan, replay_scan),
        ("replay fts", first_fts, replay_fts),
        ("TiKV scan", first_scan, reference_scan),
        ("latest scan", new_scan(), latest_scan),
        ("latest fts", new_fts(), latest_fts),
    ]:
        compare(f"{mode} {name}", expected, actual, errors)
    return errors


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
    with session(command) as writer, session(command) as reader:
        for mode, enable_1pc, enable_async, expect_commit_mode in MODES:
            attempts = 1 if mode == "2pc" else FAST_COMMIT_ATTEMPTS
            mode_errors = []
            for attempt in range(1, attempts + 1):
                mode_errors = check_mode(
                    writer, reader, mode, enable_1pc, enable_async, expect_commit_mode
                )
                if mode_errors:
                    failures.extend(
                        [f"{mode} attempt {attempt}/{attempts}"] + mode_errors
                    )
                    break
    if failures:
        sys.exit("\n".join(failures))
